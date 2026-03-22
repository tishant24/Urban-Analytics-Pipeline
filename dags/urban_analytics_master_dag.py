"""
Urban Analytics Master DAG
==========================
Orchestrates the complete data pipeline:
  1. Data Ingestion (download from public sources)
  2. Upload raw data to DBFS (Databricks File System)
  3. Bronze Layer Processing (raw ingestion into Delta tables)
  4. Silver Layer Processing (cleaning, deduplication, enrichment)
  5. Gold Layer Processing (aggregations, business metrics)
  6. Data Quality Checks (Great Expectations)
  7. ML Pipeline (demand forecasting model)
  8. Notification on success/failure

Demonstrates: DAG dependencies, Task Groups, XCom, Branching,
             Sensors, SLA, Retries, Trigger Rules, Callbacks
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksSubmitRunOperator,
    DatabricksRunNowOperator,
)
from airflow.providers.http.sensors.http import HttpSensor
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable
from airflow.exceptions import AirflowSkipException

import json
import logging

logger = logging.getLogger(__name__)

# ─────────────────────── Configuration ───────────────────────

DATABRICKS_CONN_ID = "databricks_default"
CLUSTER_ID = Variable.get("databricks_cluster_id", default_var="")
NOTEBOOK_BASE_PATH = Variable.get(
    "databricks_notebook_path",
    default_var="/Shared/urban-analytics"
)

DATA_SOURCES = {
    "nyc_taxi": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet",
        "format": "parquet",
        "description": "NYC Yellow Taxi Trip Records (~3M records)",
    },
    "chicago_crimes": {
        "url": "https://data.cityofchicago.org/api/views/ijzp-q8t2/rows.csv?accessType=DOWNLOAD",
        "format": "csv",
        "description": "Chicago Crime Data (~8M records)",
    },
    "weather_data": {
        "url": "https://bulk.meteostat.net/v2/daily/72503.csv.gz",
        "format": "json",
        "description": "NOAA Weather Station Data (daily records)",
    },
    "taxi_zones": {
        "url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
        "format": "csv",
        "description": "NYC Taxi Zone Lookup (geographic reference)",
    },
}

# ─────────────────────── Callbacks ───────────────────────

def on_success_callback(context):
    """Callback triggered on DAG success."""
    dag_id = context["dag"].dag_id
    execution_date = context["execution_date"]
    logger.info(f"DAG {dag_id} succeeded for {execution_date}")


def on_failure_callback(context):
    """Callback triggered on task failure — sends alert."""
    task_instance = context["task_instance"]
    exception = context.get("exception", "Unknown")
    logger.error(
        f"Task {task_instance.task_id} failed in DAG {task_instance.dag_id}. "
        f"Exception: {exception}"
    )


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Callback triggered when SLA is missed."""
    logger.warning(
        f"SLA missed for DAG {dag.dag_id}! "
        f"Tasks: {[t.task_id for t in task_list]}"
    )


# ─────────────────────── Python Callables ───────────────────────

def check_data_freshness(**context):
    """
    Branch: decide whether to re-download data or skip.
    Uses XCom to pass metadata downstream.
    """
    import os

    data_dir = "/opt/airflow/data"
    missing_files = []

    for source_name, source_info in DATA_SOURCES.items():
        ext = source_info["format"]
        filepath = os.path.join(data_dir, f"{source_name}.{ext}")
        if not os.path.exists(filepath):
            missing_files.append(source_name)

    context["ti"].xcom_push(key="missing_files", value=missing_files)
    context["ti"].xcom_push(key="total_sources", value=len(DATA_SOURCES))

    if missing_files:
        logger.info(f"Missing files: {missing_files}. Triggering download.")
        return "download_data_group.download_nyc_taxi"
    else:
        logger.info("All data files present. Skipping download.")
        return "skip_download"


def validate_downloaded_files(**context):
    """Validate that all downloaded files exist and are non-empty."""
    import os

    data_dir = "/opt/airflow/data"
    validation_results = {}

    for source_name, source_info in DATA_SOURCES.items():
        ext = source_info["format"]
        filepath = os.path.join(data_dir, f"{source_name}.{ext}")
        exists = os.path.exists(filepath)
        size = os.path.getsize(filepath) if exists else 0
        validation_results[source_name] = {
            "exists": exists,
            "size_mb": round(size / (1024 * 1024), 2),
            "format": ext,
        }
        if not exists or size == 0:
            raise ValueError(
                f"Validation failed for {source_name}: "
                f"exists={exists}, size={size}"
            )

    context["ti"].xcom_push(key="validation_results", value=validation_results)
    logger.info(f"Validation results: {json.dumps(validation_results, indent=2)}")
    return validation_results


def compute_pipeline_metrics(**context):
    """Aggregate pipeline run metrics from XCom and log summary."""
    ti = context["ti"]
    validation = ti.xcom_pull(
        task_ids="validate_downloads", key="validation_results"
    )
    total_size_mb = sum(
        v.get("size_mb", 0) for v in (validation or {}).values()
    )

    metrics = {
        "total_sources_processed": len(DATA_SOURCES),
        "total_data_size_mb": total_size_mb,
        "pipeline_execution_date": str(context["execution_date"]),
        "pipeline_status": "completed",
    }
    context["ti"].xcom_push(key="pipeline_metrics", value=metrics)
    logger.info(f"Pipeline metrics: {json.dumps(metrics, indent=2)}")


# ─────────────────────── Databricks Notebook Tasks ───────────────────────

def get_notebook_task(notebook_name, params=None):
    """Helper to create Databricks notebook task config."""
    task_config = {
        "existing_cluster_id": CLUSTER_ID,
        "notebook_task": {
            "notebook_path": f"{NOTEBOOK_BASE_PATH}/{notebook_name}",
            "base_parameters": params or {},
        },
    }
    return task_config


# ─────────────────────── DAG Definition ───────────────────────

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["alerts@urbananalytics.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    "sla": timedelta(hours=4),
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="urban_analytics_master_pipeline",
    default_args=default_args,
    description="End-to-end urban analytics pipeline: Ingestion → Bronze → Silver → Gold → ML",
    schedule_interval="0 6 * * *",  # Daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["production", "urban-analytics", "databricks", "delta-lake"],
    on_success_callback=on_success_callback,
    sla_miss_callback=sla_miss_callback,
    doc_md=__doc__,
) as dag:

    # ── Start ──
    start = EmptyOperator(task_id="start")

    # ── Check Data Freshness (Branching) ──
    check_freshness = BranchPythonOperator(
        task_id="check_data_freshness",
        python_callable=check_data_freshness,
        provide_context=True,
    )

    skip_download = EmptyOperator(task_id="skip_download")

    # ── Task Group: Download Data Sources ──
    with TaskGroup(group_id="download_data_group") as download_group:

        download_nyc_taxi = BashOperator(
            task_id="download_nyc_taxi",
            bash_command=(
                'curl -L -o /opt/airflow/data/nyc_taxi.parquet '
                '"{{ var.json.data_sources.nyc_taxi.url }}" '
                '2>/dev/null && echo "NYC Taxi data downloaded"'
            ),
            execution_timeout=timedelta(minutes=30),
        )

        download_chicago_crimes = BashOperator(
            task_id="download_chicago_crimes",
            bash_command=(
                'curl -L -o /opt/airflow/data/chicago_crimes.csv '
                '"{{ var.json.data_sources.chicago_crimes.url }}" '
                '2>/dev/null && echo "Chicago crimes data downloaded"'
            ),
            execution_timeout=timedelta(minutes=60),
        )

        download_weather = BashOperator(
            task_id="download_weather",
            bash_command=(
                'curl -L -o /opt/airflow/data/weather_data.json.gz '
                '"{{ var.json.data_sources.weather_data.url }}" '
                '2>/dev/null && gunzip -f /opt/airflow/data/weather_data.json.gz '
                '&& echo "Weather data downloaded"'
            ),
            execution_timeout=timedelta(minutes=15),
        )

        download_taxi_zones = BashOperator(
            task_id="download_taxi_zones",
            bash_command=(
                'curl -L -o /opt/airflow/data/taxi_zones.csv '
                '"{{ var.json.data_sources.taxi_zones.url }}" '
                '2>/dev/null && echo "Taxi zones data downloaded"'
            ),
            execution_timeout=timedelta(minutes=5),
        )

        [download_nyc_taxi, download_chicago_crimes,
         download_weather, download_taxi_zones]

    # ── Validate Downloads ──
    validate_downloads = PythonOperator(
        task_id="validate_downloads",
        python_callable=validate_downloaded_files,
        provide_context=True,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Upload to DBFS ──
    upload_to_dbfs = BashOperator(
        task_id="upload_to_dbfs",
        bash_command="python /opt/airflow/scripts/upload_to_dbfs.py",
        env={
            "DATABRICKS_HOST": "{{ var.value.databricks_host }}",
            "DATABRICKS_TOKEN": "{{ var.value.databricks_token }}",
        },
    )

    # ── Task Group: Bronze Layer (Raw Ingestion) ──
    with TaskGroup(group_id="bronze_layer") as bronze_group:

        bronze_nyc_taxi = DatabricksSubmitRunOperator(
            task_id="bronze_nyc_taxi",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "01_bronze_ingestion",
                {"source": "nyc_taxi", "format": "parquet"}
            ),
        )

        bronze_chicago_crimes = DatabricksSubmitRunOperator(
            task_id="bronze_chicago_crimes",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "01_bronze_ingestion",
                {"source": "chicago_crimes", "format": "csv"}
            ),
        )

        bronze_weather = DatabricksSubmitRunOperator(
            task_id="bronze_weather",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "01_bronze_ingestion",
                {"source": "weather_data", "format": "json"}
            ),
        )

        bronze_taxi_zones = DatabricksSubmitRunOperator(
            task_id="bronze_taxi_zones",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "01_bronze_ingestion",
                {"source": "taxi_zones", "format": "csv"}
            ),
        )

        [bronze_nyc_taxi, bronze_chicago_crimes,
         bronze_weather, bronze_taxi_zones]

    # ── Task Group: Silver Layer (Cleaning & Enrichment) ──
    with TaskGroup(group_id="silver_layer") as silver_group:

        silver_taxi = DatabricksSubmitRunOperator(
            task_id="silver_taxi_trips",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "02_silver_transformation",
                {"source": "nyc_taxi"}
            ),
        )

        silver_crimes = DatabricksSubmitRunOperator(
            task_id="silver_crimes",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "02_silver_transformation",
                {"source": "chicago_crimes"}
            ),
        )

        silver_weather = DatabricksSubmitRunOperator(
            task_id="silver_weather",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task(
                "02_silver_transformation",
                {"source": "weather_data"}
            ),
        )

        silver_taxi >> silver_crimes >> silver_weather

    # ── Task Group: Gold Layer (Business Aggregations) ──
    with TaskGroup(group_id="gold_layer") as gold_group:

        gold_trip_metrics = DatabricksSubmitRunOperator(
            task_id="gold_trip_metrics",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task("03_gold_aggregation", {"layer": "trip_metrics"}),
        )

        gold_crime_analytics = DatabricksSubmitRunOperator(
            task_id="gold_crime_analytics",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task("03_gold_aggregation", {"layer": "crime_analytics"}),
        )

        gold_weather_impact = DatabricksSubmitRunOperator(
            task_id="gold_weather_impact",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json=get_notebook_task("03_gold_aggregation", {"layer": "weather_impact"}),
        )

        [gold_trip_metrics, gold_crime_analytics, gold_weather_impact]

    # ── Delta Lake Operations ──
    delta_lake_optimize = DatabricksSubmitRunOperator(
        task_id="delta_lake_optimize",
        databricks_conn_id=DATABRICKS_CONN_ID,
        json=get_notebook_task("04_delta_lake_features"),
    )

    # ── Trigger Data Quality DAG ──
    trigger_quality_checks = TriggerDagRunOperator(
        task_id="trigger_data_quality",
        trigger_dag_id="data_quality_checks",
        wait_for_completion=True,
        poke_interval=30,
        execution_date="{{ ds }}",
        reset_dag_run=True,
        conf={"triggered_by": "master_pipeline"},
    )

    # ── ML Pipeline ──
    ml_pipeline = DatabricksSubmitRunOperator(
        task_id="ml_demand_forecasting",
        databricks_conn_id=DATABRICKS_CONN_ID,
        json=get_notebook_task("05_ml_pipeline"),
    )

    # ── SQL Analytics ──
    sql_analytics = DatabricksSubmitRunOperator(
        task_id="sql_analytics_refresh",
        databricks_conn_id=DATABRICKS_CONN_ID,
        json=get_notebook_task("06_sql_analytics"),
    )

    # ── Pipeline Metrics ──
    pipeline_metrics = PythonOperator(
        task_id="compute_pipeline_metrics",
        python_callable=compute_pipeline_metrics,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── End ──
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ─────────────────────── DAG Dependencies ───────────────────────
    start >> check_freshness
    check_freshness >> [download_group, skip_download]
    [download_group, skip_download] >> validate_downloads
    validate_downloads >> upload_to_dbfs
    upload_to_dbfs >> bronze_group
    bronze_group >> silver_group
    silver_group >> gold_group
    gold_group >> delta_lake_optimize
    delta_lake_optimize >> trigger_quality_checks
    trigger_quality_checks >> [ml_pipeline, sql_analytics]
    [ml_pipeline, sql_analytics] >> pipeline_metrics
    pipeline_metrics >> end
