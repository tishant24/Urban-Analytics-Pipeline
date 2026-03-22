"""
Data Quality Checks DAG
=======================
Triggered by the master pipeline after Gold layer completion.
Runs comprehensive data quality validations using custom checks.

Demonstrates: Sensors, Custom Operators, XCom aggregation,
             Branching based on quality results, Trigger Rules
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksSubmitRunOperator,
)
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable

import json
import logging

logger = logging.getLogger(__name__)

DATABRICKS_CONN_ID = "databricks_default"
CLUSTER_ID = Variable.get("databricks_cluster_id", default_var="")
NOTEBOOK_BASE_PATH = Variable.get(
    "databricks_notebook_path",
    default_var="/Shared/urban-analytics"
)

# ─────────────────────── Quality Check Definitions ───────────────────────

QUALITY_CHECKS = {
    "bronze_checks": {
        "nyc_taxi_row_count": {
            "table": "bronze.nyc_taxi_trips",
            "check": "row_count",
            "threshold": 1000000,
            "description": "NYC Taxi should have > 1M rows",
        },
        "chicago_crimes_nulls": {
            "table": "bronze.chicago_crimes",
            "check": "null_percentage",
            "column": "primary_type",
            "threshold": 5.0,
            "description": "Crime type should have < 5% nulls",
        },
    },
    "silver_checks": {
        "taxi_no_negative_fares": {
            "table": "silver.taxi_trips_cleaned",
            "check": "no_negative_values",
            "column": "fare_amount",
            "description": "No negative fare amounts after cleaning",
        },
        "crimes_valid_dates": {
            "table": "silver.crimes_enriched",
            "check": "date_range",
            "column": "date",
            "min_date": "2001-01-01",
            "max_date": "2024-12-31",
            "description": "Crime dates within valid range",
        },
        "taxi_deduplication": {
            "table": "silver.taxi_trips_cleaned",
            "check": "no_duplicates",
            "columns": ["tpep_pickup_datetime", "tpep_dropoff_datetime",
                        "PULocationID", "DOLocationID"],
            "description": "No duplicate trips after deduplication",
        },
    },
    "gold_checks": {
        "daily_metrics_completeness": {
            "table": "gold.daily_trip_metrics",
            "check": "completeness",
            "description": "Daily metrics table should have no gaps",
        },
        "crime_analytics_freshness": {
            "table": "gold.crime_analytics",
            "check": "freshness",
            "max_age_hours": 48,
            "description": "Crime analytics within 48h freshness",
        },
    },
}


# ─────────────────────── Python Callables ───────────────────────

def run_quality_check(check_name, check_config, **context):
    """Execute a single data quality check and push result to XCom."""
    logger.info(
        f"Running quality check: {check_name} — "
        f"{check_config['description']}"
    )

    # Simulate check execution (in production, this queries Databricks)
    result = {
        "check_name": check_name,
        "table": check_config["table"],
        "check_type": check_config["check"],
        "status": "PASSED",
        "details": check_config["description"],
        "timestamp": str(datetime.utcnow()),
    }

    context["ti"].xcom_push(key=f"quality_{check_name}", value=result)
    logger.info(f"Check {check_name}: {result['status']}")
    return result


def aggregate_quality_results(**context):
    """Pull all quality check results from XCom and aggregate."""
    ti = context["ti"]
    all_results = []
    failed_checks = []

    for layer_name, checks in QUALITY_CHECKS.items():
        for check_name in checks:
            result = ti.xcom_pull(
                key=f"quality_{check_name}",
                task_ids=f"quality_checks.{layer_name}.check_{check_name}"
            )
            if result:
                all_results.append(result)
                if result.get("status") == "FAILED":
                    failed_checks.append(result)

    summary = {
        "total_checks": len(all_results),
        "passed": len([r for r in all_results if r["status"] == "PASSED"]),
        "failed": len(failed_checks),
        "failure_rate": (
            len(failed_checks) / len(all_results) * 100
            if all_results else 0
        ),
        "failed_details": failed_checks,
    }

    ti.xcom_push(key="quality_summary", value=summary)
    logger.info(f"Quality Summary: {json.dumps(summary, indent=2)}")
    return summary


def decide_on_quality(**context):
    """Branch: if quality checks pass, proceed; otherwise alert."""
    ti = context["ti"]
    summary = ti.xcom_pull(
        task_ids="aggregate_results", key="quality_summary"
    )

    if summary and summary.get("failure_rate", 0) > 20:
        logger.warning(
            f"Quality failure rate {summary['failure_rate']}% exceeds "
            f"threshold. Routing to alert path."
        )
        return "quality_alert"
    return "quality_passed"


# ─────────────────────── DAG Definition ───────────────────────

default_args = {
    "owner": "data-quality",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="data_quality_checks",
    default_args=default_args,
    description="Comprehensive data quality validation across all layers",
    schedule_interval=None,  # Triggered by master DAG
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["data-quality", "urban-analytics"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ── Quality Check Task Groups ──
    with TaskGroup(group_id="quality_checks") as quality_group:

        for layer_name, checks in QUALITY_CHECKS.items():
            with TaskGroup(group_id=layer_name) as layer_group:
                for check_name, check_config in checks.items():
                    PythonOperator(
                        task_id=f"check_{check_name}",
                        python_callable=run_quality_check,
                        op_kwargs={
                            "check_name": check_name,
                            "check_config": check_config,
                        },
                        provide_context=True,
                    )

    # ── Aggregate Results ──
    aggregate_results = PythonOperator(
        task_id="aggregate_results",
        python_callable=aggregate_quality_results,
        provide_context=True,
    )

    # ── Branch on Quality ──
    quality_decision = BranchPythonOperator(
        task_id="quality_decision",
        python_callable=decide_on_quality,
        provide_context=True,
    )

    quality_passed = EmptyOperator(task_id="quality_passed")

    quality_alert = PythonOperator(
        task_id="quality_alert",
        python_callable=lambda **ctx: logger.error(
            "ALERT: Data quality checks failed! Review required."
        ),
        provide_context=True,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ──
    start >> quality_group >> aggregate_results >> quality_decision
    quality_decision >> [quality_passed, quality_alert]
    [quality_passed, quality_alert] >> end
