"""
DAG 2 - Rapport quotidien de fraude.

Schedule : Chaque jour à 7h UTC (0 7 * * *)

Pipeline :
    1. QUERY     - Requête PostgreSQL : paiements et prédictions de J-1
    2. AGGREGATE - Calcul des métriques (nb transactions, fraudes, taux, montants)
    3. GENERATE  - Génération du rapport CSV + HTML
    4. ARCHIVE   - Archivage du rapport en local
    5. DISTRIBUTE - Envoi par email/Slack aux parties prenantes

Auteur : Gilles Turpin
"""

import csv
import io
import json
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException

# Imports projet
import sys
sys.path.insert(0, "/opt/airflow")
from config.config import (
    AIRFLOW_POSTGRES_CONN_ID,
    SLACK_WEBHOOK_URL,
    SMTP_HOST,
    SMTP_PORT,
    SMTP_USER,
    SMTP_PASSWORD,
    ALERT_RECIPIENTS,
    DAG_DEFAULT_ARGS,
    DAILY_DAG_SCHEDULE,
)
from scripts.notify import send_daily_report

logger = logging.getLogger(__name__)

REPORTS_DIR = "/opt/airflow/reports"


# =============================================================================
# Default args
# =============================================================================
default_args = {
    "owner": DAG_DEFAULT_ARGS["owner"],
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ALERT_RECIPIENTS,
}


# =============================================================================
# Task functions
# =============================================================================

def query_yesterday_data(**context):
    """
    QUERY - Récupère toutes les prédictions de la veille depuis PostgreSQL.
    """
    execution_date = context["execution_date"]
    yesterday = (execution_date - timedelta(days=1)).strftime("%Y-%m-%d")
    today = execution_date.strftime("%Y-%m-%d")
    
    logger.info(f"Requête des données du {yesterday}")
    
    pg_hook = PostgresHook(postgres_conn_id=AIRFLOW_POSTGRES_CONN_ID)
    
    query = """
    SELECT 
        step, type, amount, name_orig, name_dest,
        old_balance_orig, new_balance_orig,
        old_balance_dest, new_balance_dest,
        fraud_probability, is_fraud_predicted,
        prediction_timestamp, created_at
    FROM predictions
    WHERE DATE(prediction_timestamp) = %s
    ORDER BY prediction_timestamp;
    """
    
    df = pg_hook.get_pandas_df(query, parameters=(yesterday,))
    
    if df.empty:
        logger.warning(f"Aucune donnée pour le {yesterday}")
        raise AirflowSkipException(f"Pas de données pour {yesterday}")
    
    logger.info(f"✅ {len(df)} enregistrements récupérés pour {yesterday}")
    
    context["ti"].xcom_push(key="yesterday_data", value=df.to_dict(orient="records"))
    context["ti"].xcom_push(key="report_date", value=yesterday)


def aggregate_metrics(**context):
    """
    AGGREGATE - Calcule les métriques agrégées pour le rapport.
    """
    data = context["ti"].xcom_pull(task_ids="query_yesterday_data", key="yesterday_data")
    report_date = context["ti"].xcom_pull(task_ids="query_yesterday_data", key="report_date")
    
    df = pd.DataFrame(data)
    
    # Métriques globales
    total_transactions = len(df)
    total_frauds = int(df["is_fraud_predicted"].sum())
    fraud_rate = total_frauds / total_transactions if total_transactions > 0 else 0
    total_amount = float(df["amount"].sum())
    
    fraud_df = df[df["is_fraud_predicted"] == 1]
    total_fraud_amount = float(fraud_df["amount"].sum()) if not fraud_df.empty else 0
    avg_fraud_amount = float(fraud_df["amount"].mean()) if not fraud_df.empty else 0
    max_fraud_amount = float(fraud_df["amount"].max()) if not fraud_df.empty else 0
    
    # Métriques par type de transaction
    type_stats = (
        df.groupby("type")
        .agg(
            count=("amount", "count"),
            fraud_count=("is_fraud_predicted", "sum"),
            total_amount=("amount", "sum"),
        )
        .reset_index()
        .to_dict(orient="records")
    )
    
    # Distribution des probabilités de fraude
    avg_fraud_prob = float(df["fraud_probability"].mean())
    max_fraud_prob = float(df["fraud_probability"].max())
    
    metrics = {
        "date": report_date,
        "total_transactions": total_transactions,
        "total_frauds": total_frauds,
        "fraud_rate": fraud_rate,
        "total_amount": total_amount,
        "total_fraud_amount": total_fraud_amount,
        "avg_fraud_amount": avg_fraud_amount,
        "max_fraud_amount": max_fraud_amount,
        "avg_fraud_probability": avg_fraud_prob,
        "max_fraud_probability": max_fraud_prob,
        "stats_by_type": type_stats,
    }
    
    logger.info(
        f"✅ Métriques agrégées - "
        f"{total_transactions} transactions, "
        f"{total_frauds} fraudes ({fraud_rate:.2%}), "
        f"montant fraudes: {total_fraud_amount:,.2f}€"
    )
    
    context["ti"].xcom_push(key="metrics", value=metrics)


def generate_report(**context):
    """
    GENERATE - Génère le rapport sous forme CSV et HTML.
    """
    metrics = context["ti"].xcom_pull(task_ids="aggregate_metrics", key="metrics")
    data = context["ti"].xcom_pull(task_ids="query_yesterday_data", key="yesterday_data")
    report_date = metrics["date"]
    
    os.makedirs(REPORTS_DIR, exist_ok=True)
    
    # ---- Rapport CSV (données détaillées) ----
    csv_path = os.path.join(REPORTS_DIR, f"fraud_report_{report_date}.csv")
    df = pd.DataFrame(data)
    df.to_csv(csv_path, index=False)
    logger.info(f"✅ Rapport CSV généré : {csv_path}")
    
    # ---- Rapport HTML (résumé) ----
    html_path = os.path.join(REPORTS_DIR, f"fraud_report_{report_date}.html")
    
    type_rows = ""
    for stat in metrics.get("stats_by_type", []):
        type_rows += f"""
        <tr>
            <td style="padding: 8px; border-bottom: 1px solid #eee;">{stat['type']}</td>
            <td style="padding: 8px; border-bottom: 1px solid #eee; text-align: right;">{stat['count']:,}</td>
            <td style="padding: 8px; border-bottom: 1px solid #eee; text-align: right; color: #E63946;">{int(stat['fraud_count']):,}</td>
            <td style="padding: 8px; border-bottom: 1px solid #eee; text-align: right;">{stat['total_amount']:,.2f}€</td>
        </tr>
        """
    
    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head><meta charset="UTF-8"><title>Rapport Fraude - {report_date}</title></head>
    <body style="font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px;">
        <div style="background: #1A1F36; color: white; padding: 20px; border-radius: 8px;">
            <h1 style="margin: 0;">📊 Rapport Quotidien - Détection de Fraude</h1>
            <p style="margin: 5px 0 0 0; opacity: 0.8;">{report_date}</p>
        </div>
        
        <div style="display: flex; gap: 15px; margin-top: 20px; flex-wrap: wrap;">
            <div style="flex: 1; min-width: 150px; background: #F4F5F9; padding: 20px; border-radius: 8px; text-align: center;">
                <div style="font-size: 32px; font-weight: bold; color: #1A1F36;">{metrics['total_transactions']:,}</div>
                <div style="color: #6B7280;">Transactions</div>
            </div>
            <div style="flex: 1; min-width: 150px; background: #FFE0E3; padding: 20px; border-radius: 8px; text-align: center;">
                <div style="font-size: 32px; font-weight: bold; color: #E63946;">{metrics['total_frauds']:,}</div>
                <div style="color: #6B7280;">Fraudes</div>
            </div>
            <div style="flex: 1; min-width: 150px; background: #E0F7F5; padding: 20px; border-radius: 8px; text-align: center;">
                <div style="font-size: 32px; font-weight: bold; color: #2EC4B6;">{metrics['fraud_rate']:.2%}</div>
                <div style="color: #6B7280;">Taux de fraude</div>
            </div>
            <div style="flex: 1; min-width: 150px; background: #FFF3E0; padding: 20px; border-radius: 8px; text-align: center;">
                <div style="font-size: 32px; font-weight: bold; color: #F4A261;">{metrics['total_fraud_amount']:,.0f}€</div>
                <div style="color: #6B7280;">Montant fraudes</div>
            </div>
        </div>
        
        <h2 style="margin-top: 30px; color: #1A1F36;">Détail par type de transaction</h2>
        <table style="width: 100%; border-collapse: collapse;">
            <thead>
                <tr style="background: #1A1F36; color: white;">
                    <th style="padding: 10px; text-align: left;">Type</th>
                    <th style="padding: 10px; text-align: right;">Transactions</th>
                    <th style="padding: 10px; text-align: right;">Fraudes</th>
                    <th style="padding: 10px; text-align: right;">Montant total</th>
                </tr>
            </thead>
            <tbody>
                {type_rows}
            </tbody>
        </table>
        
        <p style="color: #888; font-size: 12px; margin-top: 40px; border-top: 1px solid #eee; padding-top: 10px;">
            Rapport généré automatiquement par le pipeline Fraud Detection - Apache Airflow
        </p>
    </body>
    </html>
    """
    
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_content)
    
    logger.info(f"✅ Rapport HTML généré : {html_path}")
    
    context["ti"].xcom_push(key="csv_path", value=csv_path)
    context["ti"].xcom_push(key="html_path", value=html_path)


def archive_report(**context):
    """
    ARCHIVE - Sauvegarde les rapports dans le répertoire d'archivage.
    """
    csv_path = context["ti"].xcom_pull(task_ids="generate_report", key="csv_path")
    html_path = context["ti"].xcom_pull(task_ids="generate_report", key="html_path")
    report_date = context["ti"].xcom_pull(task_ids="query_yesterday_data", key="report_date")
    
    archive_dir = os.path.join(REPORTS_DIR, "archive", report_date)
    os.makedirs(archive_dir, exist_ok=True)
    
    import shutil
    for filepath in [csv_path, html_path]:
        filename = os.path.basename(filepath)
        dest = os.path.join(archive_dir, filename)
        shutil.copy2(filepath, dest)
        logger.info(f"✅ Archivé dans {dest}")


def distribute_report(**context):
    """
    DISTRIBUTE - Envoie le rapport aux parties prenantes (email + Slack).
    """
    metrics = context["ti"].xcom_pull(task_ids="aggregate_metrics", key="metrics")
    csv_path = context["ti"].xcom_pull(task_ids="generate_report", key="csv_path")
    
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
    
    send_daily_report(
        report_data=metrics,
        report_file_path=csv_path,
        smtp_config=smtp_config,
        slack_webhook_url=SLACK_WEBHOOK_URL or None,
    )
    
    logger.info("✅ Rapport distribué aux parties prenantes")


# =============================================================================
# DAG Definition
# =============================================================================
with DAG(
    dag_id="daily_fraud_report",
    description="Rapport quotidien - Query → Aggregate → Generate → Archive → Distribute",
    default_args=default_args,
    schedule_interval=DAILY_DAG_SCHEDULE,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["fraud-detection", "daily-report", "etl"],
) as dag:

    t_query = PythonOperator(
        task_id="query_yesterday_data",
        python_callable=query_yesterday_data,
    )

    t_aggregate = PythonOperator(
        task_id="aggregate_metrics",
        python_callable=aggregate_metrics,
    )

    t_generate = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    t_archive = PythonOperator(
        task_id="archive_report",
        python_callable=archive_report,
    )

    t_distribute = PythonOperator(
        task_id="distribute_report",
        python_callable=distribute_report,
    )

    # Pipeline linéaire : Query → Aggregate → Generate → [Archive, Distribute]
    t_query >> t_aggregate >> t_generate >> [t_archive, t_distribute]
