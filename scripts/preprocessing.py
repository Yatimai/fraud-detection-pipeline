"""
Module de preprocessing et feature engineering pour la détection de fraude.

Ce module est utilisé à la fois pour :
- L'entraînement du modèle (train_model.py)
- L'inférence en temps réel (DAG 1)

Cela garantit la cohérence du preprocessing entre entraînement et production.
"""

import logging
import pandas as pd
import numpy as np

logger = logging.getLogger(__name__)


# =============================================================================
# Nettoyage des données
# =============================================================================

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Nettoie les données brutes de paiements.
    
    - Supprime les doublons
    - Gère les valeurs manquantes
    - Filtre les lignes invalides (montants négatifs)
    
    Args:
        df: DataFrame brut des paiements
        
    Returns:
        DataFrame nettoyé
    """
    initial_count = len(df)
    
    # Supprimer les doublons exacts
    df = df.drop_duplicates()
    
    # Supprimer les lignes avec montant manquant ou négatif
    df = df.dropna(subset=["amount"])
    df = df[df["amount"] >= 0]
    
    # Remplir les balances manquantes par 0
    balance_cols = [
        "oldbalanceOrg", "newbalanceOrig",
        "oldbalanceDest", "newbalanceDest"
    ]
    for col in balance_cols:
        if col in df.columns:
            df[col] = df[col].fillna(0)
    
    removed = initial_count - len(df)
    if removed > 0:
        logger.info(f"Nettoyage : {removed} lignes supprimées sur {initial_count}")
    
    return df.reset_index(drop=True)


# =============================================================================
# Feature Engineering
# =============================================================================

def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Crée les features dérivées pour le modèle ML.
    
    Features créées :
    - amount_ratio_orig : ratio montant / ancien solde (origine)
    - balance_diff_orig : différence de solde (origine)
    - balance_diff_dest : différence de solde (destination)
    - Encodage one-hot du type de transaction
    
    Args:
        df: DataFrame nettoyé
        
    Returns:
        DataFrame avec les nouvelles features
    """
    df = df.copy()
    
    # Ratio montant / solde d'origine (protégé contre division par zéro)
    df["amount_ratio_orig"] = np.where(
        df["oldbalanceOrg"] > 0,
        df["amount"] / df["oldbalanceOrg"],
        0
    )
    
    # Différences de solde
    df["balance_diff_orig"] = df["oldbalanceOrg"] - df["newbalanceOrig"]
    df["balance_diff_dest"] = df["newbalanceDest"] - df["oldbalanceDest"]
    
    # Encodage one-hot du type de transaction
    if "type" in df.columns:
        transaction_types = ["CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
        for t in transaction_types:
            df[f"type_{t}"] = (df["type"] == t).astype(int)
    
    return df


# =============================================================================
# Pipeline complet
# =============================================================================

def preprocess_for_prediction(df: pd.DataFrame, feature_columns: list) -> pd.DataFrame:
    """
    Pipeline complet de preprocessing pour l'inférence.
    
    Enchaîne nettoyage + feature engineering + sélection des features.
    
    Args:
        df: DataFrame brut
        feature_columns: Liste des colonnes attendues par le modèle
        
    Returns:
        DataFrame prêt pour .predict()
    """
    df = clean_data(df)
    df = engineer_features(df)
    
    # S'assurer que toutes les features sont présentes
    for col in feature_columns:
        if col not in df.columns:
            df[col] = 0
            logger.warning(f"Feature manquante ajoutée avec valeur 0 : {col}")
    
    return df


def validate_schema(df: pd.DataFrame, expected_columns: list) -> dict:
    """
    Valide le schéma des données reçues.
    
    Vérifie :
    - Présence des colonnes attendues
    - Types de données
    - Pas de DataFrame vide
    
    Args:
        df: DataFrame à valider
        expected_columns: Colonnes attendues minimales
        
    Returns:
        dict avec 'valid' (bool) et 'errors' (list)
    """
    errors = []
    
    if df.empty:
        errors.append("DataFrame vide - aucune donnée reçue de l'API")
    
    missing_cols = set(expected_columns) - set(df.columns)
    if missing_cols:
        errors.append(f"Colonnes manquantes : {missing_cols}")
    
    # Vérifier que les colonnes numériques sont bien numériques
    numeric_cols = ["amount", "oldbalanceOrg", "newbalanceOrig",
                    "oldbalanceDest", "newbalanceDest"]
    for col in numeric_cols:
        if col in df.columns and not pd.api.types.is_numeric_dtype(df[col]):
            errors.append(f"Colonne '{col}' n'est pas numérique")
    
    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "row_count": len(df),
        "columns": list(df.columns),
    }


def detect_volume_anomaly(
    current_count: int,
    historical_mean: float,
    historical_std: float,
    threshold_sigma: float = 3.0
) -> bool:
    """
    Détecte si le volume de transactions est anormalement bas ou élevé.
    
    Utilise un seuil basé sur l'écart-type (z-score).
    
    Args:
        current_count: Nombre de transactions reçues
        historical_mean: Moyenne historique
        historical_std: Écart-type historique
        threshold_sigma: Nombre d'écarts-types pour le seuil (défaut : 3)
        
    Returns:
        True si anomalie détectée
    """
    if historical_std == 0:
        return False
    
    z_score = abs(current_count - historical_mean) / historical_std
    is_anomaly = z_score > threshold_sigma
    
    if is_anomaly:
        logger.warning(
            f"Anomalie de volume détectée : {current_count} transactions "
            f"(moyenne={historical_mean:.0f}, z-score={z_score:.1f})"
        )
    
    return is_anomaly
