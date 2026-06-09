"""
Tests unitaires pour le module de preprocessing.
"""

import pytest
import pandas as pd
import numpy as np

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scripts.preprocessing import (
    clean_data,
    engineer_features,
    preprocess_for_prediction,
    validate_schema,
    detect_volume_anomaly,
)
from config.config import MODEL_FEATURES


# =============================================================================
# Fixtures
# =============================================================================

@pytest.fixture
def sample_data():
    """Crée un jeu de données de test."""
    return pd.DataFrame({
        "step": [1, 2, 3, 4, 5],
        "type": ["TRANSFER", "CASH_OUT", "PAYMENT", "TRANSFER", "DEBIT"],
        "amount": [100.0, 250.0, 50.0, 1000.0, 75.0],
        "nameOrig": ["C001", "C002", "C003", "C004", "C005"],
        "nameDest": ["D001", "D002", "D003", "D004", "D005"],
        "oldbalanceOrg": [500.0, 300.0, 200.0, 0.0, 100.0],
        "newbalanceOrig": [400.0, 50.0, 150.0, 0.0, 25.0],
        "oldbalanceDest": [0.0, 100.0, 50.0, 500.0, 200.0],
        "newbalanceDest": [100.0, 350.0, 100.0, 1500.0, 275.0],
        "isFraud": [0, 1, 0, 1, 0],
    })


@pytest.fixture
def dirty_data():
    """Jeu de données avec des problèmes."""
    return pd.DataFrame({
        "step": [1, 1, 2, 3],
        "type": ["TRANSFER", "TRANSFER", "CASH_OUT", "PAYMENT"],
        "amount": [100.0, 100.0, -50.0, None],  # doublon, négatif, NaN
        "nameOrig": ["C001", "C001", "C002", "C003"],
        "nameDest": ["D001", "D001", "D002", "D003"],
        "oldbalanceOrg": [500.0, 500.0, 300.0, None],
        "newbalanceOrig": [400.0, 400.0, 350.0, None],
        "oldbalanceDest": [0.0, 0.0, 100.0, 50.0],
        "newbalanceDest": [100.0, 100.0, 50.0, 50.0],
    })


# =============================================================================
# Tests - clean_data
# =============================================================================

class TestCleanData:
    
    def test_removes_duplicates(self, dirty_data):
        result = clean_data(dirty_data)
        assert len(result) < len(dirty_data)
    
    def test_removes_negative_amounts(self, dirty_data):
        result = clean_data(dirty_data)
        assert (result["amount"] >= 0).all()
    
    def test_removes_null_amounts(self, dirty_data):
        result = clean_data(dirty_data)
        assert result["amount"].notna().all()
    
    def test_fills_missing_balances(self, dirty_data):
        result = clean_data(dirty_data)
        assert result["oldbalanceOrg"].notna().all()
    
    def test_preserves_valid_data(self, sample_data):
        result = clean_data(sample_data)
        assert len(result) == len(sample_data)


# =============================================================================
# Tests - engineer_features
# =============================================================================

class TestEngineerFeatures:
    
    def test_creates_amount_ratio(self, sample_data):
        result = engineer_features(sample_data)
        assert "amount_ratio_orig" in result.columns
    
    def test_amount_ratio_zero_balance(self, sample_data):
        """Le ratio doit être 0 quand le solde d'origine est 0."""
        result = engineer_features(sample_data)
        zero_balance_rows = result[sample_data["oldbalanceOrg"] == 0]
        assert (zero_balance_rows["amount_ratio_orig"] == 0).all()
    
    def test_creates_balance_diffs(self, sample_data):
        result = engineer_features(sample_data)
        assert "balance_diff_orig" in result.columns
        assert "balance_diff_dest" in result.columns
    
    def test_creates_type_encoding(self, sample_data):
        result = engineer_features(sample_data)
        assert "type_CASH_OUT" in result.columns
        assert "type_TRANSFER" in result.columns
        assert "type_PAYMENT" in result.columns
        assert "type_DEBIT" in result.columns
    
    def test_type_encoding_values(self, sample_data):
        result = engineer_features(sample_data)
        # La première ligne est TRANSFER
        assert result.iloc[0]["type_TRANSFER"] == 1
        assert result.iloc[0]["type_CASH_OUT"] == 0


# =============================================================================
# Tests - validate_schema
# =============================================================================

class TestValidateSchema:
    
    def test_valid_schema(self, sample_data):
        expected = ["amount", "type", "oldbalanceOrg"]
        result = validate_schema(sample_data, expected)
        assert result["valid"] is True
        assert result["errors"] == []
    
    def test_missing_columns(self, sample_data):
        expected = ["amount", "nonexistent_col"]
        result = validate_schema(sample_data, expected)
        assert result["valid"] is False
        assert len(result["errors"]) > 0
    
    def test_empty_dataframe(self):
        df = pd.DataFrame()
        result = validate_schema(df, ["amount"])
        assert result["valid"] is False


# =============================================================================
# Tests - detect_volume_anomaly
# =============================================================================

class TestDetectVolumeAnomaly:
    
    def test_normal_volume(self):
        assert detect_volume_anomaly(100, 100, 10) is False
    
    def test_anomalous_high_volume(self):
        assert detect_volume_anomaly(200, 100, 10) is True
    
    def test_anomalous_low_volume(self):
        assert detect_volume_anomaly(10, 100, 10) is True
    
    def test_zero_std(self):
        assert detect_volume_anomaly(100, 100, 0) is False


# =============================================================================
# Tests - preprocess_for_prediction (pipeline complet)
# =============================================================================

class TestPreprocessForPrediction:
    
    def test_output_has_all_features(self, sample_data):
        result = preprocess_for_prediction(sample_data, MODEL_FEATURES)
        for col in MODEL_FEATURES:
            assert col in result.columns, f"Feature manquante : {col}"
    
    def test_no_missing_values_in_features(self, sample_data):
        result = preprocess_for_prediction(sample_data, MODEL_FEATURES)
        for col in MODEL_FEATURES:
            assert result[col].notna().all(), f"Valeurs manquantes dans {col}"
