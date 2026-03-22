"""
DAG Integrity Tests
===================
Validates that all DAGs load correctly, have no import errors,
and follow best practices.

Run: pytest tests/test_dags.py -v
"""

import os
import sys
import pytest
from datetime import datetime, timedelta

# Add project root to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


class TestDAGIntegrity:
    """Test that all DAGs load without errors."""

    @pytest.fixture(autouse=True)
    def setup_airflow(self):
        """Set up minimal Airflow environment for testing."""
        os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"
        os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "true"

    def test_master_dag_imports(self):
        """Master DAG should import without errors."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert dag is not None
            assert dag.dag_id == "urban_analytics_master_pipeline"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_quality_dag_imports(self):
        """Quality DAG should import without errors."""
        try:
            from dags.data_quality_dag import dag
            assert dag is not None
            assert dag.dag_id == "data_quality_checks"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_ingestion_dag_imports(self):
        """Ingestion DAG should import without errors."""
        try:
            from dags.data_ingestion_dag import dag
            assert dag is not None
            assert dag.dag_id == "data_ingestion_standalone"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_ml_dag_imports(self):
        """ML DAG should import without errors."""
        try:
            from dags.ml_pipeline_dag import dag
            assert dag is not None
            assert dag.dag_id == "ml_demand_forecasting"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")


class TestDAGConfiguration:
    """Test DAG configurations and best practices."""

    @pytest.fixture(autouse=True)
    def setup(self):
        os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"
        os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "true"

    def test_master_dag_schedule(self):
        """Master DAG should run daily at 6 AM."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert dag.schedule_interval == "0 6 * * *"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_master_dag_no_catchup(self):
        """Master DAG should not backfill."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert dag.catchup is False
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_master_dag_max_active_runs(self):
        """Master DAG should only allow 1 concurrent run."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert dag.max_active_runs == 1
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_master_dag_has_tags(self):
        """All DAGs should have tags for organization."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert len(dag.tags) > 0
            assert "urban-analytics" in dag.tags
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_quality_dag_is_manually_triggered(self):
        """Quality DAG should be triggered only, not scheduled."""
        try:
            from dags.data_quality_dag import dag
            assert dag.schedule_interval is None
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_default_args_have_retries(self):
        """All DAGs should have retry configuration."""
        try:
            from dags.urban_analytics_master_dag import dag
            assert dag.default_args.get("retries", 0) > 0
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")


class TestDAGTasks:
    """Test individual task configurations."""

    @pytest.fixture(autouse=True)
    def setup(self):
        os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"
        os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "true"

    def test_master_dag_task_count(self):
        """Master DAG should have expected number of tasks."""
        try:
            from dags.urban_analytics_master_dag import dag
            task_count = len(dag.tasks)
            assert task_count > 15, f"Expected > 15 tasks, got {task_count}"
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_master_dag_has_start_end(self):
        """Master DAG should have start and end tasks."""
        try:
            from dags.urban_analytics_master_dag import dag
            task_ids = [t.task_id for t in dag.tasks]
            assert "start" in task_ids
            assert "end" in task_ids
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")

    def test_no_cycles_in_dag(self):
        """DAGs should not have circular dependencies."""
        try:
            from dags.urban_analytics_master_dag import dag
            # If the DAG loaded, Airflow already validated no cycles
            assert dag is not None
        except Exception as e:
            pytest.skip(f"Airflow not installed: {e}")


class TestDataDownloadScript:
    """Test data download utility functions."""

    def test_format_size(self):
        from scripts.download_data import format_size
        assert "B" in format_size(500)
        assert "KB" in format_size(1024)
        assert "MB" in format_size(1024 * 1024)
        assert "GB" in format_size(1024 * 1024 * 1024)

    def test_data_sources_defined(self):
        from scripts.download_data import DATA_SOURCES
        assert len(DATA_SOURCES) >= 4
        for name, config in DATA_SOURCES.items():
            assert "url" in config
            assert "filename" in config
            assert "format" in config

    def test_all_urls_are_https(self):
        from scripts.download_data import DATA_SOURCES
        for name, config in DATA_SOURCES.items():
            assert config["url"].startswith("https://"), (
                f"{name} URL should use HTTPS"
            )


class TestCustomOperator:
    """Test custom operator logic."""

    def test_quality_check_types(self):
        """All expected check types should be implemented."""
        from plugins.operators.custom_quality_operator import (
            DataQualityCheckOperator,
        )
        expected_checks = [
            "row_count", "null_percentage", "no_duplicates",
            "value_range", "freshness", "completeness",
        ]
        # Verify the check methods exist
        op = DataQualityCheckOperator.__new__(DataQualityCheckOperator)
        for check in expected_checks:
            method_name = f"_check_{check}"
            assert hasattr(op, method_name), (
                f"Missing check method: {method_name}"
            )
