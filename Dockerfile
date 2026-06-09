FROM apache/airflow:2.8.1-python3.10

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copier les dépendances et installer
COPY requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt

# Copier le code du projet
COPY config/ /opt/airflow/config/
COPY scripts/ /opt/airflow/scripts/
COPY dags/ /opt/airflow/dags/
COPY models/ /opt/airflow/models/

# Variables d'environnement Airflow
ENV AIRFLOW__CORE__LOAD_EXAMPLES=False
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags
