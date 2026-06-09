"""
Script d'entraînement du modèle de détection de fraude.

Utilise le dataset historique de paiements labellisés pour entraîner
un classifieur Random Forest avec scikit-learn.

Usage :
    python scripts/train_model.py [--data-path PATH] [--output-dir DIR]
"""

import argparse
import logging
import os
import sys

import joblib
import pandas as pd
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    roc_auc_score,
    precision_recall_curve,
    f1_score,
)

# Ajouter le répertoire parent au path pour les imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from scripts.preprocessing import clean_data, engineer_features
from config.config import MODEL_FEATURES, MODEL_PATH, SCALER_PATH

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def load_dataset(data_path: str) -> pd.DataFrame:
    """Charge le dataset historique de paiements."""
    logger.info(f"Chargement du dataset : {data_path}")
    df = pd.read_csv(data_path)
    logger.info(f"Dataset chargé : {len(df)} lignes, {len(df.columns)} colonnes")
    logger.info(f"Distribution de la cible : \n{df['isFraud'].value_counts(normalize=True)}")
    return df


def prepare_data(df: pd.DataFrame) -> tuple:
    """
    Prépare les données pour l'entraînement.
    
    Returns:
        (X_train, X_test, y_train, y_test, scaler)
    """
    logger.info("Nettoyage des données...")
    df = clean_data(df)
    
    logger.info("Feature engineering...")
    df = engineer_features(df)
    
    # Sélection des features et de la cible
    X = df[MODEL_FEATURES].copy()
    y = df["isFraud"].copy()
    
    # Split train/test (stratifié car dataset déséquilibré)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    logger.info(f"Train : {len(X_train)} | Test : {len(X_test)}")
    
    # Standardisation
    scaler = StandardScaler()
    X_train_scaled = pd.DataFrame(
        scaler.fit_transform(X_train),
        columns=X_train.columns,
        index=X_train.index
    )
    X_test_scaled = pd.DataFrame(
        scaler.transform(X_test),
        columns=X_test.columns,
        index=X_test.index
    )
    
    return X_train_scaled, X_test_scaled, y_train, y_test, scaler


def train_model(X_train, y_train) -> RandomForestClassifier:
    """
    Entraîne un Random Forest Classifier.
    
    Utilise class_weight='balanced' pour gérer le déséquilibre des classes.
    """
    logger.info("Entraînement du modèle Random Forest...")
    
    model = RandomForestClassifier(
        n_estimators=100,
        max_depth=15,
        min_samples_split=10,
        min_samples_leaf=5,
        class_weight="balanced",  # Gère le déséquilibre fraude/non-fraude
        random_state=42,
        n_jobs=-1,
    )
    
    model.fit(X_train, y_train)
    logger.info("Modèle entraîné avec succès")
    
    return model


def evaluate_model(model, X_test, y_test) -> dict:
    """Évalue le modèle et affiche les métriques."""
    logger.info("Évaluation du modèle...")
    
    y_pred = model.predict(X_test)
    y_proba = model.predict_proba(X_test)[:, 1]
    
    # Métriques
    report = classification_report(y_test, y_pred, target_names=["Non-Fraude", "Fraude"])
    cm = confusion_matrix(y_test, y_pred)
    roc_auc = roc_auc_score(y_test, y_proba)
    f1 = f1_score(y_test, y_pred)
    
    logger.info(f"\n{'='*60}")
    logger.info(f"Classification Report :\n{report}")
    logger.info(f"Matrice de confusion :\n{cm}")
    logger.info(f"ROC AUC Score : {roc_auc:.4f}")
    logger.info(f"F1 Score (Fraude) : {f1:.4f}")
    logger.info(f"{'='*60}")
    
    # Feature importance
    importances = pd.Series(
        model.feature_importances_,
        index=MODEL_FEATURES
    ).sort_values(ascending=False)
    logger.info(f"\nFeature Importances :\n{importances.to_string()}")
    
    return {
        "roc_auc": roc_auc,
        "f1_score": f1,
        "confusion_matrix": cm.tolist(),
        "feature_importances": importances.to_dict(),
    }


def save_artifacts(model, scaler, output_dir: str):
    """Sauvegarde le modèle et le scaler."""
    os.makedirs(output_dir, exist_ok=True)
    
    model_path = os.path.join(output_dir, "fraud_model.joblib")
    scaler_path = os.path.join(output_dir, "scaler.joblib")
    
    joblib.dump(model, model_path)
    joblib.dump(scaler, scaler_path)
    
    logger.info(f"Modèle sauvegardé : {model_path}")
    logger.info(f"Scaler sauvegardé : {scaler_path}")


def main():
    parser = argparse.ArgumentParser(description="Entraînement du modèle de détection de fraude")
    parser.add_argument(
        "--data-path", type=str,
        default="data/fraud_dataset.csv",
        help="Chemin vers le dataset CSV"
    )
    parser.add_argument(
        "--output-dir", type=str,
        default="models",
        help="Répertoire de sortie pour le modèle"
    )
    args = parser.parse_args()
    
    # Pipeline d'entraînement
    df = load_dataset(args.data_path)
    X_train, X_test, y_train, y_test, scaler = prepare_data(df)
    model = train_model(X_train, y_train)
    metrics = evaluate_model(model, X_test, y_test)
    save_artifacts(model, scaler, args.output_dir)
    
    logger.info("Entraînement terminé avec succès !")
    return metrics


if __name__ == "__main__":
    main()
