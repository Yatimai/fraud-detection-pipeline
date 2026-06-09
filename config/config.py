"""
Configuration centralisée du projet Fraud Detection.
Les valeurs peuvent être surchargées via des variables d'environnement
ou des Airflow Variables.
"""

import os


# =============================================================================
# API Configuration
# =============================================================================
PAYMENT_API_URL = os.getenv(
    "PAYMENT_API_URL",
    "https://real-time-payments-api.herokuapp.com/current-transactions"
)

# =============================================================================
# Database Configuration
# =============================================================================
DB_CONNECTION_STRING = os.getenv(
    "DB_CONNECTION_STRING",
    "postgresql://airflow:airflow@postgres:5432/fraud_db"
)

# Airflow connection ID (configuré dans Airflow UI)
AIRFLOW_POSTGRES_CONN_ID = "fraud_postgres"

# =============================================================================
# ML Model Configuration
# =============================================================================
MODEL_PATH = os.getenv("MODEL_PATH", "/opt/airflow/models/fraud_model.joblib")
SCALER_PATH = os.getenv("SCALER_PATH", "/opt/airflow/models/scaler.joblib")
FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.5"))

# Features attendues par le modèle (dans l'ordre)
MODEL_FEATURES = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "amount_ratio_orig",
    "balance_diff_orig",
    "balance_diff_dest",
    "type_CASH_OUT",
    "type_DEBIT",
    "type_PAYMENT",
    "type_TRANSFER",
]

# =============================================================================
# Notification Configuration
# =============================================================================
SMTP_HOST = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")

ALERT_RECIPIENTS = os.getenv(
    "ALERT_RECIPIENTS", "fraud-team@company.com"
).split(",")

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")

# =============================================================================
# DAG Configuration
# =============================================================================
REALTIME_DAG_SCHEDULE = "*/1 * * * *"  # Toutes les minutes
DAILY_DAG_SCHEDULE = "0 7 * * *"       # Chaque jour à 7h UTC

DAG_DEFAULT_ARGS = {
    "owner": "fraud-detection-team",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay_minutes": 2,
    "email_on_failure": True,
    "email": ALERT_RECIPIENTS,
}
