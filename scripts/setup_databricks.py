"""
Databricks Setup Script
=======================
Sets up the Databricks workspace for the Urban Analytics Pipeline:
  - Creates workspace folders
  - Imports notebooks
  - Creates/configures cluster
  - Sets up database and schemas

Usage:
    python scripts/setup_databricks.py --host <host> --token <token>
"""

import os
import sys
import json
import base64
import argparse
import requests
from pathlib import Path


class DatabricksSetup:
    """Configure Databricks workspace for the Urban Analytics Pipeline."""

    def __init__(self, host, token):
        self.host = host.rstrip("/")
        self.token = token
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        self.workspace_path = "/Shared/urban-analytics"
        self.notebooks_dir = Path(__file__).parent.parent / "notebooks"

    def _api_call(self, method, endpoint, data=None):
        url = f"{self.host}/api/2.0{endpoint}"
        response = getattr(requests, method)(
            url, headers=self.headers, json=data, timeout=60
        )
        response.raise_for_status()
        return response.json() if response.content else {}

    def create_workspace_folder(self):
        """Create workspace folder structure."""
        print("\n1. Creating workspace folders...")
        try:
            self._api_call("post", "/workspace/mkdirs", {
                "path": self.workspace_path
            })
            print(f"   Created: {self.workspace_path}")
        except Exception as e:
            print(f"   Folder may already exist: {e}")

    def import_notebooks(self):
        
        print("\n2. Importing notebooks...")

        notebook_files = list(self.notebooks_dir.glob("*.py")) + \
                         list(self.notebooks_dir.glob("*.sql"))

        for nb_path in sorted(notebook_files):
            nb_name = nb_path.stem
            language = "PYTHON" if nb_path.suffix == ".py" else "SQL"

            with open(nb_path, "r", encoding="utf-8") as f:
                content = f.read()

            encoded = base64.b64encode(content.encode("utf-8")).decode("utf-8")

            try:
                self._api_call("post", "/workspace/import", {
                    "path": f"{self.workspace_path}/{nb_name}",
                    "language": language,
                    "content": encoded,
                    "overwrite": True,
                    "format": "SOURCE",
                })
                print(f"   Imported: {nb_name} ({language})")
            except Exception as e:
                print(f"   Error importing {nb_name}: {e}")

    def get_or_create_cluster(self):
        """Get existing cluster or create a new one."""
        print("\n3. Setting up cluster...")

        
        try:
            clusters = self._api_call("get", "/clusters/list")
            for cluster in clusters.get("clusters", []):
                if "urban-analytics" in cluster.get("cluster_name", ""):
                    cluster_id = cluster["cluster_id"]
                    state = cluster["state"]
                    print(f"   Found existing cluster: {cluster_id} (state: {state})")

                    if state == "TERMINATED":
                        self._api_call("post", "/clusters/start", {
                            "cluster_id": cluster_id
                        })
                        print(f"   Starting cluster...")

                    return cluster_id
        except Exception:
            pass

        # Create new cluster (Community Edition compatible)
        cluster_config = {
            "cluster_name": "urban-analytics-pipeline",
            "spark_version": "14.3.x-scala2.12",
            "node_type_id": "i3.xlarge",
            "num_workers": 0, 
            "autotermination_minutes": 60,
            "spark_conf": {
                "spark.databricks.delta.preview.enabled": "true",
                "spark.databricks.delta.schema.autoMerge.enabled": "true",
                "spark.sql.shuffle.partitions": "8",
            },
            "spark_env_vars": {
                "PYSPARK_PYTHON": "/databricks/python3/bin/python3",
            },
        }

        try:
            result = self._api_call("post", "/clusters/create", cluster_config)
            cluster_id = result["cluster_id"]
            print(f"   Created cluster: {cluster_id}")
            return cluster_id
        except Exception as e:
            print(f"   Error creating cluster: {e}")
            print("   For Community Edition, create a cluster manually in the UI")
            return None

    def create_dbfs_directories(self):
        """Create DBFS directory structure."""
        print("\n4. Creating DBFS directories...")
        dirs = [
            "/FileStore/urban-analytics/raw/nyc_taxi",
            "/FileStore/urban-analytics/raw/chicago_crimes",
            "/FileStore/urban-analytics/raw/weather_data",
            "/FileStore/urban-analytics/raw/taxi_zones",
            "/FileStore/urban-analytics/bronze",
            "/FileStore/urban-analytics/silver",
            "/FileStore/urban-analytics/gold",
            "/FileStore/urban-analytics/checkpoints",
            "/FileStore/urban-analytics/ml",
        ]

        for d in dirs:
            try:
                self._api_call("post", "/dbfs/mkdirs", {"path": d})
                print(f"   Created: dbfs:{d}")
            except Exception as e:
                print(f"   {d}: {e}")

    def setup(self):
        """Run complete setup."""
        print(f"\n{'='*60}")
        print("  Databricks Workspace Setup")
        print(f"  Host: {self.host}")
        print(f"  Workspace: {self.workspace_path}")
        print(f"{'='*60}")

        self.create_workspace_folder()
        self.import_notebooks()
        cluster_id = self.get_or_create_cluster()
        self.create_dbfs_directories()

        print(f"\n{'='*60}")
        print("  Setup Complete!")
        if cluster_id:
            print(f"  Cluster ID: {cluster_id}")
            print(f"  Save this in Airflow Variable: databricks_cluster_id")
        print(f"  Notebooks: {self.workspace_path}/")
        print(f"{'='*60}\n")

        return cluster_id


def main():
    parser = argparse.ArgumentParser(description="Set up Databricks workspace")
    parser.add_argument("--host", default=os.environ.get(
        "DATABRICKS_HOST", "https://community.cloud.databricks.com"
    ))
    parser.add_argument("--token", default=os.environ.get("DATABRICKS_TOKEN", ""))
    args = parser.parse_args()

    if not args.token:
        print("ERROR: Databricks token required.")
        print("Usage: python setup_databricks.py --token <your-token>")
        print("Or set DATABRICKS_TOKEN environment variable")
        sys.exit(1)

    setup = DatabricksSetup(args.host, args.token)
    setup.setup()


if __name__ == "__main__":
    main()
