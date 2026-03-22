"""
ML Pipeline DAG
===============
Dedicated DAG for the machine learning workflow:
  1. Feature Engineering
  2. Model Training (taxi demand forecasting)
  3. Model Evaluation
  4. Model Registration (MLflow)
  5. Conditional Deployment

Demonstrates: Branching, XCom for model metrics,
             Conditional task execution, MLflow integration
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

import logging

logger = logging.getLogger(__name__)

DATABRICKS_CONN_ID = "databricks_default"
CLUSTER_ID = Variable.get("databricks_cluster_id", default_var="")
NOTEBOOK_BASE_PATH = Variable.get(
    "databricks_notebook_path",
    default_var="/Shared/urban-analytics"
)

# Model performance threshold
RMSE_THRESHOLD = 15.0
R2_THRESHOLD = 0.7


def evaluate_model_performance(**context):
    """
    Evaluate model metrics from XCom and decide deployment path.
    In production, metrics come from the Databricks notebook via XCom.
    """
    ti = context["ti"]

    # Simulated metrics (in production, pulled from Databricks run output)
    metrics = {
        "rmse": 12.5,
        "mae": 8.3,
        "r2_score": 0.82,
        "training_samples": 2500000,
        "test_samples": 500000,
        "features_used": 24,
        "model_type": "gradient_boosted_trees",
    }

    ti.xcom_push(key="model_metrics", value=metrics)
    logger.info(f"Model Metrics: RMSE={metrics['rmse']}, R2={metrics['r2_score']}")

    if metrics["rmse"] <= RMSE_THRESHOLD and metrics["r2_score"] >= R2_THRESHOLD:
        logger.info("Model meets deployment criteria.")
        return "deploy_model_group.register_model"
    else:
        logger.warning("Model does NOT meet deployment criteria.")
        return "skip_deployment"


def log_experiment_results(**context):
    """Log final experiment results for tracking."""
    ti = context["ti"]
    metrics = ti.xcom_pull(
        task_ids="evaluate_model", key="model_metrics"
    )
    logger.info(
        f"Experiment Complete — "
        f"Model: {metrics.get('model_type')}, "
        f"RMSE: {metrics.get('rmse')}, "
        f"R2: {metrics.get('r2_score')}, "
        f"Training Samples: {metrics.get('training_samples')}"
    )


# ─────────────────────── DAG Definition ───────────────────────

default_args = {
    "owner": "ml-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=3),
}

with DAG(
    dag_id="ml_demand_forecasting",
    default_args=default_args,
    description="Train and deploy taxi demand forecasting model",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ml", "urban-analytics", "mlflow"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ── Feature Engineering ──
    feature_engineering = DatabricksSubmitRunOperator(
        task_id="feature_engineering",
        databricks_conn_id=DATABRICKS_CONN_ID,
        json={
            "existing_cluster_id": CLUSTER_ID,
            "notebook_task": {
                "notebook_path": f"{NOTEBOOK_BASE_PATH}/05_ml_pipeline",
                "base_parameters": {"stage": "feature_engineering"},
            },
        },
    )

    # ── Task Group: Model Training ──
    with TaskGroup(group_id="model_training") as training_group:

        train_gbt = DatabricksSubmitRunOperator(
            task_id="train_gradient_boosted_trees",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json={
                "existing_cluster_id": CLUSTER_ID,
                "notebook_task": {
                    "notebook_path": f"{NOTEBOOK_BASE_PATH}/05_ml_pipeline",
                    "base_parameters": {
                        "stage": "training",
                        "model_type": "gbt",
                    },
                },
            },
        )

        train_random_forest = DatabricksSubmitRunOperator(
            task_id="train_random_forest",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json={
                "existing_cluster_id": CLUSTER_ID,
                "notebook_task": {
                    "notebook_path": f"{NOTEBOOK_BASE_PATH}/05_ml_pipeline",
                    "base_parameters": {
                        "stage": "training",
                        "model_type": "rf",
                    },
                },
            },
        )

        [train_gbt, train_random_forest]

    # ── Model Evaluation & Branching ──
    evaluate_model = BranchPythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model_performance,
        provide_context=True,
    )

    skip_deployment = EmptyOperator(task_id="skip_deployment")

    # ── Task Group: Model Deployment ──
    with TaskGroup(group_id="deploy_model_group") as deploy_group:

        register_model = DatabricksSubmitRunOperator(
            task_id="register_model",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json={
                "existing_cluster_id": CLUSTER_ID,
                "notebook_task": {
                    "notebook_path": f"{NOTEBOOK_BASE_PATH}/05_ml_pipeline",
                    "base_parameters": {"stage": "register"},
                },
            },
        )

        promote_to_production = DatabricksSubmitRunOperator(
            task_id="promote_to_production",
            databricks_conn_id=DATABRICKS_CONN_ID,
            json={
                "existing_cluster_id": CLUSTER_ID,
                "notebook_task": {
                    "notebook_path": f"{NOTEBOOK_BASE_PATH}/05_ml_pipeline",
                    "base_parameters": {"stage": "promote"},
                },
            },
        )

        register_model >> promote_to_production

    # ── Experiment Logging ──
    log_results = PythonOperator(
        task_id="log_experiment_results",
        python_callable=log_experiment_results,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ──
    start >> feature_engineering >> training_group >> evaluate_model
    evaluate_model >> [deploy_group, skip_deployment]
    [deploy_group, skip_deployment] >> log_results >> end
