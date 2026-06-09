-- Création de la base de données pour le projet Fraud Detection
-- Exécuté automatiquement au démarrage de PostgreSQL via Docker

CREATE DATABASE fraud_db;

\c fraud_db;

-- Table des prédictions (alimentée par DAG 1)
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

-- Index pour optimiser les requêtes du rapport quotidien
CREATE INDEX idx_predictions_date ON predictions (prediction_timestamp);
CREATE INDEX idx_predictions_fraud ON predictions (is_fraud_predicted);
