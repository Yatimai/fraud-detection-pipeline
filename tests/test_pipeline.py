"""
Tests d'intégration pour les pipelines.
Vérifie que les DAGs sont valides et que les tâches sont correctement configurées.
"""

import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


class TestDAGStructure:
    """Vérifie la structure et la validité des DAGs."""
    
    def test_dag1_realtime_loads(self):
        """Le DAG temps réel doit se charger sans erreur."""
        from dags.dag_realtime_fraud_detection import dag
        assert dag is not None
        assert dag.dag_id == "realtime_fraud_detection"
    
    def test_dag1_has_correct_tasks(self):
        """Le DAG temps réel doit contenir les 5 tâches attendues."""
        from dags.dag_realtime_fraud_detection import dag
        task_ids = [t.task_id for t in dag.tasks]
        expected = [
            "extract_payments",
            "transform_and_validate",
            "predict_fraud",
            "load_to_database",
            "notify_if_fraud",
        ]
        for task_id in expected:
            assert task_id in task_ids, f"Tâche manquante : {task_id}"
    
    def test_dag1_task_dependencies(self):
        """Les dépendances du DAG 1 doivent être correctes."""
        from dags.dag_realtime_fraud_detection import dag
        
        extract = dag.get_task("extract_payments")
        transform = dag.get_task("transform_and_validate")
        predict = dag.get_task("predict_fraud")
        load = dag.get_task("load_to_database")
        notify = dag.get_task("notify_if_fraud")
        
        # Extract → Transform
        assert "transform_and_validate" in [t.task_id for t in extract.downstream_list]
        # Transform → Predict
        assert "predict_fraud" in [t.task_id for t in transform.downstream_list]
        # Predict → Load et Notify (parallèle)
        predict_downstream = [t.task_id for t in predict.downstream_list]
        assert "load_to_database" in predict_downstream
        assert "notify_if_fraud" in predict_downstream
    
    def test_dag1_schedule(self):
        """Le DAG 1 doit tourner toutes les minutes."""
        from dags.dag_realtime_fraud_detection import dag
        assert dag.schedule_interval == "*/1 * * * *"
    
    def test_dag2_daily_loads(self):
        """Le DAG quotidien doit se charger sans erreur."""
        from dags.dag_daily_report import dag
        assert dag is not None
        assert dag.dag_id == "daily_fraud_report"
    
    def test_dag2_has_correct_tasks(self):
        """Le DAG quotidien doit contenir les 5 tâches attendues."""
        from dags.dag_daily_report import dag
        task_ids = [t.task_id for t in dag.tasks]
        expected = [
            "query_yesterday_data",
            "aggregate_metrics",
            "generate_report",
            "archive_report",
            "distribute_report",
        ]
        for task_id in expected:
            assert task_id in task_ids, f"Tâche manquante : {task_id}"
    
    def test_dag2_schedule(self):
        """Le DAG 2 doit tourner chaque jour à 7h."""
        from dags.dag_daily_report import dag
        assert dag.schedule_interval == "0 7 * * *"
    
    def test_dag2_catchup_disabled(self):
        """Le catchup doit être désactivé pour éviter les exécutions rétroactives."""
        from dags.dag_daily_report import dag
        assert dag.catchup is False
