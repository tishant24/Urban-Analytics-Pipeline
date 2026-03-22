"""
Custom Databricks Hook
======================
Extended Databricks hook with additional functionality
for the Urban Analytics Pipeline.

Demonstrates: Custom Airflow Hooks, Connection management,
             API integration patterns
"""

from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowException

import requests
import time
import json
import logging

logger = logging.getLogger(__name__)


class DatabricksCustomHook(BaseHook):
    """
    Custom hook for Databricks operations beyond standard provider.

    Features:
    - DBFS file management
    - Cluster state monitoring
    - Job submission and tracking
    - Notebook execution with result parsing
    """

    conn_name_attr = "databricks_conn_id"
    default_conn_name = "databricks_default"
    conn_type = "databricks"
    hook_name = "Databricks Custom"

    def __init__(self, databricks_conn_id="databricks_default"):
        super().__init__()
        self.databricks_conn_id = databricks_conn_id
        self._host = None
        self._token = None

    def _get_credentials(self):
        """Extract host and token from Airflow connection."""
        if self._host and self._token:
            return

        conn = self.get_connection(self.databricks_conn_id)
        self._host = conn.host.rstrip("/")
        self._token = conn.extra_dejson.get("token", conn.password)

        if not self._token:
            raise AirflowException(
                f"No token found in connection {self.databricks_conn_id}"
            )

    @property
    def headers(self):
        self._get_credentials()
        return {
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/json",
        }

    def _api_request(self, method, endpoint, data=None, timeout=60):
        """Make authenticated API request to Databricks."""
        self._get_credentials()
        url = f"{self._host}/api/2.0{endpoint}"

        response = getattr(requests, method)(
            url, headers=self.headers, json=data, timeout=timeout
        )

        if response.status_code != 200:
            raise AirflowException(
                f"Databricks API error: {response.status_code} — "
                f"{response.text}"
            )

        return response.json() if response.content else {}

    # ─── Cluster Operations ───

    def get_cluster_state(self, cluster_id):
        """Get current state of a cluster."""
        result = self._api_request("get", f"/clusters/get?cluster_id={cluster_id}")
        return result.get("state", "UNKNOWN")

    def wait_for_cluster(self, cluster_id, target_state="RUNNING",
                         timeout=600, poll_interval=30):
        """Wait for cluster to reach target state."""
        start_time = time.time()
        while time.time() - start_time < timeout:
            state = self.get_cluster_state(cluster_id)
            logger.info(f"Cluster {cluster_id} state: {state}")

            if state == target_state:
                return True
            if state in ("ERROR", "TERMINATED"):
                raise AirflowException(
                    f"Cluster {cluster_id} entered {state} state"
                )

            time.sleep(poll_interval)

        raise AirflowException(
            f"Cluster {cluster_id} did not reach {target_state} "
            f"within {timeout}s"
        )

    def ensure_cluster_running(self, cluster_id):
        """Start cluster if not running, wait until ready."""
        state = self.get_cluster_state(cluster_id)

        if state == "RUNNING":
            logger.info(f"Cluster {cluster_id} already running")
            return True

        if state == "TERMINATED":
            logger.info(f"Starting cluster {cluster_id}...")
            self._api_request("post", "/clusters/start", {
                "cluster_id": cluster_id
            })

        return self.wait_for_cluster(cluster_id)

    # ─── DBFS Operations ───

    def dbfs_list(self, path):
        """List files in DBFS path."""
        result = self._api_request("get", f"/dbfs/list?path={path}")
        return result.get("files", [])

    def dbfs_file_exists(self, path):
        """Check if a file exists in DBFS."""
        try:
            self._api_request("get", f"/dbfs/get-status?path={path}")
            return True
        except AirflowException:
            return False

    def dbfs_get_size(self, path):
        """Get file size in DBFS."""
        result = self._api_request("get", f"/dbfs/get-status?path={path}")
        return result.get("file_size", 0)

    # ─── Notebook Operations ───

    def run_notebook(self, notebook_path, cluster_id, params=None,
                     timeout_seconds=3600):
        """
        Submit a notebook run and wait for completion.
        Returns the notebook output.
        """
        run_config = {
            "run_name": f"pipeline_{notebook_path.split('/')[-1]}",
            "existing_cluster_id": cluster_id,
            "notebook_task": {
                "notebook_path": notebook_path,
                "base_parameters": params or {},
            },
            "timeout_seconds": timeout_seconds,
        }

        # Submit run
        result = self._api_request("post", "/jobs/runs/submit", run_config)
        run_id = result["run_id"]
        logger.info(f"Submitted notebook run: {run_id}")

        # Poll for completion
        while True:
            run_status = self._api_request(
                "get", f"/jobs/runs/get?run_id={run_id}"
            )
            state = run_status["state"]["life_cycle_state"]

            if state == "TERMINATED":
                result_state = run_status["state"]["result_state"]
                if result_state == "SUCCESS":
                    output = self._api_request(
                        "get", f"/jobs/runs/get-output?run_id={run_id}"
                    )
                    return output.get("notebook_output", {}).get("result", "")
                else:
                    raise AirflowException(
                        f"Notebook run {run_id} failed: {result_state}"
                    )
            elif state in ("INTERNAL_ERROR", "SKIPPED"):
                raise AirflowException(
                    f"Notebook run {run_id} error: {state}"
                )

            time.sleep(15)

    # ─── Table Operations ───

    def get_table_row_count(self, table_name, cluster_id):
        """Get row count of a Delta table via notebook execution."""
        query = f"spark.table('{table_name}').count()"
        # In practice, this would run via statement execution API
        logger.info(f"Would query: SELECT COUNT(*) FROM {table_name}")
        return None
