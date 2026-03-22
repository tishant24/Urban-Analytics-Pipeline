


import os
import sys
import time
import hashlib
import argparse
import requests
from pathlib import Path

# ─────────────────────── Configuration ───────────────────────

DATA_SOURCES = {
    "nyc_taxi_2023_01": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet",
        "filename": "nyc_taxi_2023_01.parquet",
        "format": "parquet",
        "description": "NYC Yellow Taxi Trips — January 2023",
        "expected_min_size_mb": 40,
    },
    "nyc_taxi_2023_02": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-02.parquet",
        "filename": "nyc_taxi_2023_02.parquet",
        "format": "parquet",
        "description": "NYC Yellow Taxi Trips — February 2023",
        "expected_min_size_mb": 40,
    },
    "nyc_taxi_2023_03": {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-03.parquet",
        "filename": "nyc_taxi_2023_03.parquet",
        "format": "parquet",
        "description": "NYC Yellow Taxi Trips — March 2023",
        "expected_min_size_mb": 40,
    },
    "chicago_crimes": {
        "url": "https://data.cityofchicago.org/api/views/ijzp-q8t2/rows.csv?accessType=DOWNLOAD",
        "filename": "chicago_crimes.csv",
        "format": "csv",
        "description": "Chicago Crime Data — All Records (~8M rows)",
        "expected_min_size_mb": 500,
    },
    "weather_nyc": {
        "url": "https://bulk.meteostat.net/v2/daily/72503.csv.gz",
        "filename": "weather_nyc_daily.csv.gz",
        "format": "csv.gz",
        "description": "NYC Area Daily Weather (NOAA Station 72503)",
        "expected_min_size_mb": 0.1,
    },
    "taxi_zones": {
        "url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
        "filename": "taxi_zone_lookup.csv",
        "format": "csv",
        "description": "NYC Taxi Zone Lookup Table",
        "expected_min_size_mb": 0.001,
    },
}


def format_size(size_bytes):
    """Format bytes to human-readable size."""
    for unit in ["B", "KB", "MB", "GB"]:
        if size_bytes < 1024:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.2f} TB"


def download_file(url, filepath, description=""):
    """Download a file with progress bar and resumable support."""
    print(f"\n{'='*60}")
    print(f"Downloading: {description}")
    print(f"URL: {url}")
    print(f"Target: {filepath}")
    print(f"{'='*60}")

    headers = {}
    existing_size = 0

    # Resumable download support
    if os.path.exists(filepath):
        existing_size = os.path.getsize(filepath)
        headers["Range"] = f"bytes={existing_size}-"
        print(f"Resuming from {format_size(existing_size)}")

    try:
        response = requests.get(url, headers=headers, stream=True, timeout=600)

        if response.status_code == 416:
            print("File already fully downloaded.")
            return True

        response.raise_for_status()

        total_size = int(response.headers.get("content-length", 0)) + existing_size
        mode = "ab" if existing_size > 0 else "wb"

        downloaded = existing_size
        start_time = time.time()

        with open(filepath, mode) as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):  # 1MB chunks
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)

                    # Progress bar
                    if total_size > 0:
                        pct = downloaded / total_size * 100
                        elapsed = time.time() - start_time
                        speed = (downloaded - existing_size) / max(elapsed, 1)
                        remaining = (total_size - downloaded) / max(speed, 1)

                        bar_len = 30
                        filled = int(bar_len * downloaded / total_size)
                        bar = "#" * filled + "-" * (bar_len - filled)

                        print(
                            f"\r  [{bar}] {pct:.1f}% "
                            f"({format_size(downloaded)}/{format_size(total_size)}) "
                            f"Speed: {format_size(speed)}/s "
                            f"ETA: {remaining:.0f}s",
                            end="",
                            flush=True,
                        )

        elapsed = time.time() - start_time
        final_size = os.path.getsize(filepath)
        print(f"\n  Completed in {elapsed:.1f}s — {format_size(final_size)}")
        return True

    except requests.exceptions.RequestException as e:
        print(f"\n  ERROR: Download failed — {str(e)}")
        return False


def validate_download(filepath, expected_min_size_mb):
    """Validate downloaded file exists and meets minimum size."""
    if not os.path.exists(filepath):
        return False, "File does not exist"

    actual_size_mb = os.path.getsize(filepath) / (1024 * 1024)
    if actual_size_mb < expected_min_size_mb:
        return False, (
            f"File too small: {actual_size_mb:.2f} MB "
            f"(expected >= {expected_min_size_mb} MB)"
        )

    return True, f"OK — {actual_size_mb:.2f} MB"


def compute_md5(filepath):
    """Compute MD5 checksum for verification."""
    md5 = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5.update(chunk)
    return md5.hexdigest()


def main():
    parser = argparse.ArgumentParser(
        description="Download data sources for Urban Analytics Pipeline"
    )
    parser.add_argument(
        "--source",
        type=str,
        default="all",
        help="Source name to download (or 'all')",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="./data",
        help="Output directory for downloaded files",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip files that already exist",
    )
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Determine which sources to download
    if args.source == "all":
        sources = DATA_SOURCES
    elif args.source in DATA_SOURCES:
        sources = {args.source: DATA_SOURCES[args.source]}
    else:
        print(f"Unknown source: {args.source}")
        print(f"Available: {', '.join(DATA_SOURCES.keys())}")
        sys.exit(1)

    print(f"\n{'#'*60}")
    print(f"  Urban Analytics Pipeline — Data Download")
    print(f"  Sources: {len(sources)}")
    print(f"  Output: {output_dir.absolute()}")
    print(f"{'#'*60}")

    results = {}
    for name, config in sources.items():
        filepath = output_dir / config["filename"]

        if args.skip_existing and filepath.exists():
            valid, msg = validate_download(str(filepath), config["expected_min_size_mb"])
            if valid:
                print(f"\nSkipping {name} — already exists ({msg})")
                results[name] = {"status": "skipped", "message": msg}
                continue

        success = download_file(
            url=config["url"],
            filepath=str(filepath),
            description=config["description"],
        )

        if success:
            valid, msg = validate_download(str(filepath), config["expected_min_size_mb"])
            results[name] = {
                "status": "success" if valid else "warning",
                "message": msg,
                "size": format_size(os.path.getsize(str(filepath))),
            }
        else:
            results[name] = {"status": "failed", "message": "Download failed"}

    # Print summary
    print(f"\n\n{'='*60}")
    print("  DOWNLOAD SUMMARY")
    print(f"{'='*60}")
    for name, result in results.items():
        status_icon = (
            "[OK]" if result["status"] == "success"
            else "[WARN]" if result["status"] == "warning"
            else "[SKIP]" if result["status"] == "skipped"
            else "[FAIL]"
        )
        print(f"  {status_icon} {name}: {result['status']} - {result['message']}")

    failed = [n for n, r in results.items() if r["status"] == "failed"]
    if failed:
        print(f"\n  FAILED: {', '.join(failed)}")
        sys.exit(1)
    else:
        print(f"\n  All downloads completed successfully!")


if __name__ == "__main__":
    main()
