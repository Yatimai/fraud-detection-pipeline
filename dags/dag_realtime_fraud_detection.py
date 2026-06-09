"""
DAG 1 - Pipeline de détection de fraude en temps réel.

Schedule : Toutes les minutes (*/1 * * * *)

Pipeline ETL :
    1. EXTRACT  - Appel API paiements temps réel
    2. TRANSFORM - Nettoyage + feature engineering
    3. PREDICT  - Inférence avec le modèle ML
    4. LOAD     - Écriture des prédictions en base PostgreSQL
    5. NOTIFY   - Alerte si fraude détectée

Auteur : Gilles Turpin
"""

import logging
from datetime import datetime, timedelta

import joblib
import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException

# Imports projet
import sys
sys.path.insert(0, "/opt/airflow")
from config.config import (
    PAYMENT_API_URL,
    MODEL_PATH,
    SCALER_PATH,
    MODEL_FEATURES,
    FRAUD_THRESHOLD,
    AIRFLOW_POSTGRES_CONN_ID,
    SLACK_WEBHOOK_URL,
    SMTP_HOST,
    SMTP_PORT,
    SMTP_USER,
    SMTP_PASSWORD,
    ALERT_RECIPIENTS,
    DAG_DEFAULT_ARGS,
    REALTIME_DAG_SCHEDULE,
)
from scripts.preprocessing import (
    preprocess_for_prediction,
    validate_schema,
    detect_volume_anomaly,
)
from scripts.notify import send_fraud_alert

logger = logging.getLogger(__name__)


# =============================================================================
# Default args
# =============================================================================
default_args = {
    "owner": DAG_DEFAULT_ARGS["owner"],
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": True,
    "email": ALERT_RECIPIENTS,
}


# =============================================================================
# Task functions
# =============================================================================

def extract_payments(**context):
    """
    EXTRACT - Récupère les paiements depuis l'API temps réel.
    """
    # Appel API
    logger.info(f"Appel API : {PAYMENT_API_URL}")
    response = requests.get(PAYMENT_API_URL, timeout=30)
    response.raise_for_status()
    
    data = response.json()
    
    # Vérifier qu'on a reçu des données
    if not data:
        raise AirflowSkipException("Aucune nouvelle transaction reçue de l'API")
    
    df = pd.DataFrame(data)
    logger.info(f"✅ {len(df)} transactions extraites de l'API")
    
    # Passer les données au task suivant via XCom
    context["ti"].xcom_push(key="raw_payments", value=data)
    context["ti"].xcom_push(key="transaction_count", value=len(df))
    
    return len(df)


def transform_and_validate(**context):
    """
    TRANSFORM - Nettoie les données, effectue le feature engineering
    et valide le schéma.
    """
    # Récupérer les données du task précédent
    raw_data = context["ti"].xcom_pull(task_ids="extract_payments", key="raw_payments")
    df = pd.DataFrame(raw_data)
    
    # Validation du schéma
    expected_cols = ["amount", "oldbalanceOrg", "newbalanceOrig",
                     "oldbalanceDest", "newbalanceDest", "type"]
    validation = validate_schema(df, expected_cols)
    
    if not validation["valid"]:
        error_msg = f"Erreurs de validation : {validation['errors']}"
        logger.error(error_msg)
        raise ValueError(error_msg)
    
    logger.info(f"✅ Schéma validé - {validation['row_count']} lignes")
    
    # Preprocessing complet
    df_processed = preprocess_for_prediction(df, MODEL_FEATURES)
    
    logger.info(f"✅ Preprocessing terminé - {len(df_processed)} lignes prêtes")
    
    # Passer les données transformées
    context["ti"].xcom_push(
        key="processed_payments",
        value=df_processed.to_dict(orient="records")
    )
    context["ti"].xcom_push(
        key="original_payments",
        value=df.to_dict(orient="records")
    )


def predict_fraud(**context):
    """
    PREDICT - Charge le modèle ML et effectue les prédictions
    sur les nouvelles transactions.
    """
    # Récupérer les données transformées
    processed_data = context["ti"].xcom_pull(
        task_ids="transform_and_validate", key="processed_payments"
    )
    original_data = context["ti"].xcom_pull(
        task_ids="transform_and_validate", key="original_payments"
    )
    
    df_features = pd.DataFrame(processed_data)
    df_original = pd.DataFrame(original_data)
    
    # Charger le modèle et le scaler
    logger.info("Chargement du modèle ML...")
    model = joblib.load(MODEL_PATH)
    scaler = joblib.load(SCALER_PATH)
    
    # Prédiction
    X = df_features[MODEL_FEATURES]
    X_scaled = pd.DataFrame(
        scaler.transform(X),
        columns=X.columns,
        index=X.index,
    )
    
    probabilities = model.predict_proba(X_scaled)[:, 1]
    predictions = (probabilities >= FRAUD_THRESHOLD).astype(int)
    
    # Enrichir les données originales avec les prédictions
    df_original["fraud_probability"] = probabilities
    df_original["is_fraud_predicted"] = predictions
    df_original["prediction_timestamp"] = datetime.utcnow().isoformat()
    
    fraud_count = predictions.sum()
    logger.info(
        f"✅ Prédictions terminées - {fraud_count} fraude(s) détectée(s) "
        f"sur {len(predictions)} transactions"
    )
    
    # Passer les résultats
    context["ti"].xcom_push(
        key="predictions",
        value=df_original.to_dict(orient="records")
    )
    context["ti"].xcom_push(key="fraud_count", value=int(fraud_count))


def load_to_database(**context):
    """
    LOAD - Écrit les prédictions dans la base PostgreSQL.
    Déduplication sur la base du champ transaction_id (ou nameOrig + step).
    """
    predictions_data = context["ti"].xcom_pull(
        task_ids="predict_fraud", key="predictions"
    )
    df = pd.DataFrame(predictions_data)
    
    # Connexion PostgreSQL via Airflow hook
    pg_hook = PostgresHook(postgres_conn_id=AIRFLOW_POSTGRES_CONN_ID)
    engine = pg_hook.get_sqlalchemy_engine()
    
    # Création de la table si elle n'existe pas
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS predictions (
        id SERIAL PRIMARY KEY,
        step INTEGER,
        type VARCHAR(50),
        amount NUMERIC,
        name_orig VARCHAR(100),
        name_dest VARCHAR(100),
        old_balance_orig NUMERIC,
        new_balance_orig NUMERIC,
        old_balance_dest NUMERIC,
        new_balance_dest NUMERIC,
        fraud_probability NUMERIC,
        is_fraud_predicted INTEGER,
        prediction_timestamp TIMESTAMP,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(name_orig, step, amount)
    );
    """
    pg_hook.run(create_table_sql)
    
    # Insertion avec gestion des doublons (ON CONFLICT DO NOTHING)
    inserted_count = 0
    for _, row in df.iterrows():
        insert_sql = """
        INSERT INTO predictions (
            step, type, amount, name_orig, name_dest,
            old_balance_orig, new_balance_orig,
            old_balance_dest, new_balance_dest,
            fraud_probability, is_fraud_predicted,
            prediction_timestamp
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (name_orig, step, amount) DO NOTHING;
        """
        result = pg_hook.run(insert_sql, parameters=(
            row.get("step"),
            row.get("type"),
            row.get("amount"),
            row.get("nameOrig"),
            row.get("nameDest"),
            row.get("oldbalanceOrg"),
            row.get("newbalanceOrig"),
            row.get("oldbalanceDest"),
            row.get("newbalanceDest"),
            row.get("fraud_probability"),
            row.get("is_fraud_predicted"),
            row.get("prediction_timestamp"),
        ))
        inserted_count += 1
    
    logger.info(f"✅ {inserted_count} prédictions insérées en base PostgreSQL")


def notify_if_fraud(**context):
    """
    NOTIFY - Envoie une alerte pour chaque fraude détectée.
    """
    predictions_data = context["ti"].xcom_pull(
        task_ids="predict_fraud", key="predictions"
    )
    fraud_count = context["ti"].xcom_pull(
        task_ids="predict_fraud", key="fraud_count"
    )
    
    if fraud_count == 0:
        logger.info("✅ Aucune fraude détectée - pas de notification")
        return
    
    df = pd.DataFrame(predictions_data)
    frauds = df[df["is_fraud_predicted"] == 1]
    
    # Config SMTP
    smtp_config = None
    if SMTP_USER and SMTP_PASSWORD:
        smtp_config = {
            "host": SMTP_HOST,
            "port": SMTP_PORT,
            "user": SMTP_USER,
            "password": SMTP_PASSWORD,
            "recipients": ALERT_RECIPIENTS,
        }
    
    # Envoyer une alerte par fraude détectée
    for _, fraud in frauds.iterrows():
        send_fraud_alert(
            transaction_data=fraud.to_dict(),
            fraud_probability=fraud["fraud_probability"],
            smtp_config=smtp_config,
            slack_webhook_url=SLACK_WEBHOOK_URL or None,
        )
    
    logger.info(f"🚨 {len(frauds)} alerte(s) de fraude envoyée(s)")


# =============================================================================
# DAG Definition
# =============================================================================
with DAG(
    dag_id="realtime_fraud_detection",
    description="Pipeline temps réel de détection de fraude - Extract → Transform → Predict → Load → Notify",
    default_args=default_args,
    schedule_interval=REALTIME_DAG_SCHEDULE,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["fraud-detection", "real-time", "etl"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_payments",
        python_callable=extract_payments,
        sla=timedelta(minutes=2),
    )

    t_transform = PythonOperator(
        task_id="transform_and_validate",
        python_callable=transform_and_validate,
    )

    t_predict = PythonOperator(
        task_id="predict_fraud",
        python_callable=predict_fraud,
    )

    t_load = PythonOperator(
        task_id="load_to_database",
        python_callable=load_to_database,
    )

    t_notify = PythonOperator(
        task_id="notify_if_fraud",
        python_callable=notify_if_fraud,
    )

    # Dépendances : Extract → Transform → Predict → [Load, Notify]
    t_extract >> t_transform >> t_predict >> [t_load, t_notify]
