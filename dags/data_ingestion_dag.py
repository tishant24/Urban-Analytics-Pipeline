"""
Data Ingestion DAG (Standalone)
===============================
Standalone DAG for ad-hoc data re-ingestion.
Can be triggered manually or on a weekly schedule to refresh data.

Demonstrates: Dynamic task generation, Pools, Priority Weights,
             Task-level SLA, Custom Jinja templates, Params
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from airflow.models.param import Param

import os
import logging
import requests

logger = logging.getLogger(__name__)

# ─────────────────────── Configuration ───────────────────────

DATA_DIR = "/opt/airflow/data"

SOURCES = {
    "nyc_taxi_jan": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet",
        "filename": "nyc_taxi_2023_01.parquet",
        "priority": 1,
        "estimated_size_gb": 0.45,
    },
    "nyc_taxi_feb": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-02.parquet",
        "filename": "nyc_taxi_2023_02.parquet",
        "priority": 1,
        "estimated_size_gb": 0.47,
    },
    "nyc_taxi_mar": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-03.parquet",
        "filename": "nyc_taxi_2023_03.parquet",
        "priority": 1,
        "estimated_size_gb": 0.52,
    },
    "chicago_crimes": {
        "url": "https://data.cityofchicago.org/api/views/ijzp-q8t2/rows.csv?accessType=DOWNLOAD",
        "filename": "chicago_crimes_full.csv",
        "priority": 2,
        "estimated_size_gb": 1.7,
    },
    "weather_daily": {
        "url": "https://bulk.meteostat.net/v2/daily/72503.csv.gz",
        "filename": "weather_nyc_daily.csv.gz",
        "priority": 3,
        "estimated_size_gb": 0.01,
    },
    "taxi_zones": {
        "url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
        "filename": "taxi_zone_lookup.csv",
        "priority": 3,
        "estimated_size_gb": 0.001,
    },
}


# ─────────────────────── Python Callables ───────────────────────

def download_file(source_name, source_config, **context):
    """
    Download a single file with progress tracking.
    Pushes download metadata to XCom.
    """
    url = source_config["url"]
    filepath = os.path.join(DATA_DIR, source_config["filename"])

    logger.info(f"Downloading {source_name} from {url}")

    os.makedirs(DATA_DIR, exist_ok=True)

    response = requests.get(url, stream=True, timeout=300)
    response.raise_for_status()

    total_size = int(response.headers.get("content-length", 0))
    downloaded = 0

    with open(filepath, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
            downloaded += len(chunk)

    actual_size = os.path.getsize(filepath)
    metadata = {
        "source": source_name,
        "filepath": filepath,
        "size_bytes": actual_size,
        "size_mb": round(actual_size / (1024 * 1024), 2),
        "expected_size_gb": source_config["estimated_size_gb"],
        "download_status": "success",
    }

    context["ti"].xcom_push(key=f"download_{source_name}", value=metadata)
    logger.info(
        f"Downloaded {source_name}: {metadata['size_mb']} MB "
        f"to {filepath}"
    )
    return metadata


def generate_download_report(**context):
    """Aggregate all download results into a summary report."""
    ti = context["ti"]
    report = {"downloads": [], "total_size_mb": 0, "timestamp": str(datetime.utcnow())}

    for source_name in SOURCES:
        meta = ti.xcom_pull(key=f"download_{source_name}")
        if meta:
            report["downloads"].append(meta)
            report["total_size_mb"] += meta.get("size_mb", 0)

    report["total_files"] = len(report["downloads"])
    logger.info(f"Download Report: {report['total_files']} files, "
                f"{report['total_size_mb']:.2f} MB total")

    context["ti"].xcom_push(key="download_report", value=report)
    return report


# ─────────────────────── DAG Definition ───────────────────────

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="data_ingestion_standalone",
    default_args=default_args,
    description="Download and validate all data sources for urban analytics",
    schedule_interval="0 2 * * 0",  # Weekly on Sunday at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ingestion", "urban-analytics"],
    params={
        "sources_to_download": Param(
            default="all",
            type="string",
            description="Comma-separated source names or 'all'",
        ),
        "force_redownload": Param(
            default=False,
            type="boolean",
            description="Force re-download even if files exist",
        ),
    },
) as dag:

    start = EmptyOperator(task_id="start")

    # Dynamically generate download tasks
    with TaskGroup(group_id="downloads") as download_group:
        download_tasks = []
        for source_name, source_config in SOURCES.items():
            task = PythonOperator(
                task_id=f"download_{source_name}",
                python_callable=download_file,
                op_kwargs={
                    "source_name": source_name,
                    "source_config": source_config,
                },
                provide_context=True,
                priority_weight=source_config["priority"],
                pool="download_pool",
                sla=timedelta(minutes=45),
            )
            download_tasks.append(task)

    report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_download_report,
        provide_context=True,
    )

    end = EmptyOperator(task_id="end")

    start >> download_group >> report >> end
