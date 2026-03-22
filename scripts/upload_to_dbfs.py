import os
import sys
import json
import base64
import argparse
import requests
from pathlib import Path

# ─────────────────────── Configuration ───────────────────────

DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "https://community.cloud.databricks.com")
DATABRICKS_TOKEN = os.environ.get("DATABRICKS_TOKEN", "")
DBFS_BASE_PATH = "/FileStore/urban-analytics/raw"
LOCAL_DATA_DIR = os.environ.get("DATA_DIR", "./data")

FILE_MAPPINGS = {
    "nyc_taxi_2023_01.parquet": "nyc_taxi/",
    "nyc_taxi_2023_02.parquet": "nyc_taxi/",
    "nyc_taxi_2023_03.parquet": "nyc_taxi/",
    "chicago_crimes.csv": "chicago_crimes/",
    "weather_nyc_daily.csv.gz": "weather_data/",
    "weather_nyc_daily.csv": "weather_data/",
    "taxi_zone_lookup.csv": "taxi_zones/",
}


class DBFSUploader:
    """Upload files to Databricks File System via REST API."""

    def __init__(self, host, token):
        self.host = host.rstrip("/")
        self.token = token
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        self.chunk_size = 1024 * 1024  # 1MB chunks

    def _api_call(self, endpoint, data):
        """Make an API call to Databricks."""
        url = f"{self.host}/api/2.0/dbfs{endpoint}"
        response = requests.post(url, headers=self.headers, json=data, timeout=60)
        response.raise_for_status()
        return response.json()

    def mkdirs(self, path):
        """Create directory in DBFS."""
        try:
            self._api_call("/mkdirs", {"path": path})
            print(f"  Created directory: {path}")
        except Exception as e:
            print(f"  Directory may already exist: {path} ({e})")

    def upload_file(self, local_path, dbfs_path):
        """Upload a file to DBFS using multipart upload for large files."""
        file_size = os.path.getsize(local_path)
        print(f"\n  Uploading: {os.path.basename(local_path)}")
        print(f"  Size: {file_size / (1024*1024):.2f} MB")
        print(f"  Target: dbfs:{dbfs_path}")

        if file_size <= self.chunk_size:
            # Single-part upload for small files
            with open(local_path, "rb") as f:
                data = base64.b64encode(f.read()).decode("utf-8")
            self._api_call("/put", {
                "path": dbfs_path,
                "contents": data,
                "overwrite": True,
            })
        else:
            # Multipart upload for large files
            handle_response = self._api_call("/create", {
                "path": dbfs_path,
                "overwrite": True,
            })
            handle = handle_response["handle"]

            uploaded = 0
            with open(local_path, "rb") as f:
                while True:
                    chunk = f.read(self.chunk_size)
                    if not chunk:
                        break
                    encoded = base64.b64encode(chunk).decode("utf-8")
                    self._api_call("/add-block", {
                        "handle": handle,
                        "data": encoded,
                    })
                    uploaded += len(chunk)
                    pct = uploaded / file_size * 100
                    print(f"\r  Progress: {pct:.1f}% ({uploaded/(1024*1024):.1f} MB)", end="")

            self._api_call("/close", {"handle": handle})

        print(f"\n  Upload complete: {dbfs_path}")
        return True

    def list_files(self, path):
        """List files in a DBFS directory."""
        try:
            response = self._api_call("/list", {"path": path})
            return response.get("files", [])
        except Exception:
            return []


def upload_via_cli(local_path, dbfs_path):
    """Upload using Databricks CLI (alternative method)."""
    import subprocess

    cmd = f"databricks fs cp {local_path} dbfs:{dbfs_path} --overwrite"
    print(f"  Running: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"  CLI Error: {result.stderr}")
        return False
    print(f"  CLI Upload complete: {dbfs_path}")
    return True


def main():
    parser = argparse.ArgumentParser(description="Upload data to DBFS")
    parser.add_argument("--method", choices=["api", "cli"], default="api",
                        help="Upload method")
    parser.add_argument("--data-dir", default=LOCAL_DATA_DIR,
                        help="Local data directory")
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    if not data_dir.exists():
        print(f"Data directory not found: {data_dir}")
        sys.exit(1)

    print(f"\n{'='*60}")
    print(f"  DBFS Upload — Urban Analytics Pipeline")
    print(f"  Host: {DATABRICKS_HOST}")
    print(f"  Method: {args.method}")
    print(f"  Local Dir: {data_dir.absolute()}")
    print(f"  DBFS Base: {DBFS_BASE_PATH}")
    print(f"{'='*60}")

    if not DATABRICKS_TOKEN:
        print("\nERROR: DATABRICKS_TOKEN environment variable not set.")
        print("Set it with: export DATABRICKS_TOKEN=your_token_here")
        sys.exit(1)

    uploader = DBFSUploader(DATABRICKS_HOST, DATABRICKS_TOKEN)

    # Create base directories
    uploader.mkdirs(DBFS_BASE_PATH)
    for subdir in set(FILE_MAPPINGS.values()):
        uploader.mkdirs(f"{DBFS_BASE_PATH}/{subdir}")

    # Upload files
    results = {}
    for local_filename, dbfs_subdir in FILE_MAPPINGS.items():
        local_path = data_dir / local_filename
        if not local_path.exists():
            print(f"\n  SKIP: {local_filename} not found locally")
            results[local_filename] = "skipped"
            continue

        dbfs_path = f"{DBFS_BASE_PATH}/{dbfs_subdir}{local_filename}"

        try:
            if args.method == "api":
                success = uploader.upload_file(str(local_path), dbfs_path)
            else:
                success = upload_via_cli(str(local_path), dbfs_path)
            results[local_filename] = "success" if success else "failed"
        except Exception as e:
            print(f"\n  ERROR uploading {local_filename}: {e}")
            results[local_filename] = "failed"

    # Summary
    print(f"\n\n{'='*60}")
    print("  UPLOAD SUMMARY")
    print(f"{'='*60}")
    for filename, status in results.items():
        icon = "✓" if status == "success" else "⊘" if status == "skipped" else "✗"
        print(f"  {icon} {filename}: {status}")

    # Verify uploads
    print(f"\n  Verifying DBFS contents...")
    for subdir in set(FILE_MAPPINGS.values()):
        files = uploader.list_files(f"{DBFS_BASE_PATH}/{subdir}")
        for f in files:
            print(f"  DBFS: {f['path']} ({f['file_size']/(1024*1024):.2f} MB)")


if __name__ == "__main__":
    main()
