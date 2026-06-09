# Real-Time Fraud Detection Pipeline

A fraud-detection platform for payment transactions, orchestrated by Apache Airflow. It runs
two complementary pipelines: a real-time DAG that scores incoming payments every minute and
raises alerts on suspected fraud, and a daily batch DAG that aggregates activity and sends a
summary report. Predictions come from a scikit-learn model, and the whole stack runs in Docker
with PostgreSQL as the operational store.

## Architecture

```
Sources               Orchestration            Storage              Outputs
┌──────────┐       ┌──────────────────┐     ┌────────────┐      ┌──────────────┐
│ Payments │──────▶│   Apache Airflow │────▶│ Model       │────▶│ Fraud alert  │
│ API      │       │                  │     │ (volume)    │      │ (email/Slack)│
└──────────┘       │ DAG 1: real-time │     ├────────────┤      └──────────────┘
                   │ DAG 2: daily     │────▶│ PostgreSQL  │      ┌──────────────┐
┌──────────┐       │                  │     │ (predictions│────▶│ Daily report │
│ Historical│      └────────┬─────────┘     │  + history) │      │ (email)      │
│ dataset   │               │               └────────────┘      └──────────────┘
└──────────┘        ┌───────┴────────┐
                    │ scikit-learn   │
                    │ model          │
                    └────────────────┘
```

- **DAG 1 (real-time)** runs every minute: it pulls the latest payments from the API, applies
  feature engineering and the trained model, writes predictions to PostgreSQL, and notifies the
  fraud team when a transaction is flagged.
- **DAG 2 (daily batch)** runs each morning: it aggregates the day's payments and detected fraud,
  then generates and emails a summary report.

## Tech Stack

- **Orchestration**: Apache Airflow (real-time DAG every minute, daily batch DAG)
- **Storage**: PostgreSQL (predictions and history)
- **ML**: scikit-learn (Random Forest classifier with balanced class weights)
- **Containerization**: Docker and Docker Compose
- **Notifications**: email (SMTP) and Slack webhook

## Project Structure

```
fraud-detection-pipeline/
├── dags/
│   ├── dag_realtime_fraud_detection.py   # DAG 1: real-time scoring pipeline
│   └── dag_daily_report.py               # DAG 2: daily aggregation and report
├── scripts/
│   ├── preprocessing.py                  # Cleaning and feature engineering
│   ├── train_model.py                    # Model training
│   ├── notify.py                         # Email and Slack notification helpers
│   └── mock_api.py                       # Local mock payments API
├── config/
│   └── config.py                         # Centralized configuration
├── tests/
│   ├── test_preprocessing.py             # Preprocessing unit tests
│   └── test_pipeline.py                  # Pipeline tests
├── init-db.sql                           # PostgreSQL schema bootstrap
├── docker-compose.yml                    # Airflow + PostgreSQL stack
├── Dockerfile                            # Custom Airflow image
├── requirements.txt
├── .env.example
└── .gitignore
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.9+

### Dataset

The pipeline is built for the PaySim synthetic mobile-money transactions dataset (no real
customer data), available on Kaggle:
https://www.kaggle.com/datasets/ealaxi/paysim1

Download the CSV and place it under `data/` (this directory is gitignored, so the data is never
committed).

### Configuration

```bash
cp .env.example .env
```

No real secret is committed. `.env` is gitignored. Key variables:

- `PAYMENT_API_URL`: payments source (defaults to the local mock API).
- `FRAUD_THRESHOLD`: probability threshold above which a transaction is flagged.
- `AIRFLOW_SECRET_KEY`: Airflow webserver secret. A demo default is provided; override it in your
  `.env` (the value is injected into `docker-compose.yml` at startup, not hard-coded).
- `SMTP_*` and `ALERT_RECIPIENTS`: email notifications.
- `SLACK_WEBHOOK_URL`: optional Slack notifications.

### Model

The trained model (`fraud_model.joblib`) and scaler are not committed. Generate them from the
dataset:

```bash
pip install -r requirements.txt
python scripts/train_model.py --data-path data/your_dataset.csv --output-dir models
```

Training prints a classification report, confusion matrix, ROC-AUC, and F1 score on a held-out
test split.

### Running

```bash
# 1. Start the local mock payments API (optional, if not using a real source)
python scripts/mock_api.py

# 2. Start the Airflow + PostgreSQL stack
docker-compose up -d
```

Airflow UI is available at `http://localhost:8081` (default local credentials `airflow` /
`airflow`). Enable the `realtime_fraud_detection` and `daily_fraud_report` DAGs.

### Tests

```bash
python -m pytest tests/ -v
```

## Design Notes

- **Real-time and batch separation**: low-latency scoring runs on a one-minute schedule, while
  heavier aggregation and reporting run once daily. This keeps the hot path cheap and the
  reporting path thorough.
- **Class imbalance**: fraud is rare, so the Random Forest uses `class_weight="balanced"` and the
  train/test split is stratified on the target. The model is evaluated with ROC-AUC and F1 rather
  than raw accuracy, which is misleading on imbalanced data.
- **Feature engineering**: balance-difference and amount-ratio features are derived from the raw
  transaction fields, and categorical transaction types are one-hot encoded.

## License

MIT
