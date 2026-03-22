# Urban Transportation & Safety Analytics Pipeline

A production-grade data engineering pipeline that processes **10M+ records** from multiple public data sources using **Apache Airflow** for orchestration and **Databricks (Delta Lake)** for processing, following the **Medallion Architecture** (Bronze → Silver → Gold).

![Python](https://img.shields.io/badge/Python-3.10-blue)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-green)
![Databricks](https://img.shields.io/badge/Databricks-Community-red)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.0-blue)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                    APACHE AIRFLOW (Orchestration)                     │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────┐   │
│  │ Master   │→ │ Quality  │→ │ ML       │→ │ Ingestion        │   │
│  │ DAG      │  │ DAG      │  │ Pipeline │  │ DAG (standalone) │   │
│  └──────────┘  └──────────┘  └──────────┘  └──────────────────┘   │
└───────────────────────────┬─────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    DATABRICKS (Processing Engine)                     │
│                                                                       │
│  ┌───────────┐    ┌───────────┐    ┌───────────┐                    │
│  │  BRONZE   │ →  │  SILVER   │ →  │   GOLD    │                    │
│  │  Raw Data │    │  Cleaned  │    │ Analytics │                    │
│  │  4 sources│    │  Enriched │    │ Aggregated│                    │
│  └───────────┘    └───────────┘    └───────────┘                    │
│                                                                       │
│  ┌──────────────┐  ┌──────────┐  ┌───────────────┐                 │
│  │ Delta Lake   │  │  MLflow  │  │ SQL Analytics │                 │
│  │ Time Travel  │  │  Model   │  │ Dashboards    │                 │
│  │ MERGE/CDC    │  │  Registry│  │ BI Queries    │                 │
│  └──────────────┘  └──────────┘  └───────────────┘                 │
└─────────────────────────────────────────────────────────────────────┘
```

## Data Sources

| Source | Format | Records | Description |
|--------|--------|---------|-------------|
| NYC Yellow Taxi Trips | Parquet | ~3M/month | Trip records with fares, distances, locations |
| Chicago Crime Data | CSV | ~8M total | Crime incidents with type, location, arrest data |
| NOAA Weather Data | CSV/JSON | ~30K | Daily weather observations (NYC area) |
| NYC Taxi Zone Lookup | CSV | 265 | Geographic zone reference data |

**Total: 10M+ records across 4 different file formats**

## Key Technologies & Concepts

### Apache Airflow
- **4 production DAGs** with complex task dependencies
- **Task Groups** for logical organization
- **BranchPythonOperator** for conditional execution
- **XCom** for inter-task data passing
- **Custom Operators** (DataQualityCheckOperator)
- **Custom Hooks** (DatabricksCustomHook)
- **Custom Sensors** (DBFSFileSensor)
- **TriggerDagRunOperator** for DAG-to-DAG orchestration
- **Trigger Rules** (ALL_DONE, NONE_FAILED_MIN_ONE_SUCCESS)
- **SLA monitoring** with callbacks
- **Retry logic** with exponential backoff
- **Dynamic task generation** from configuration
- **Pools** and **Priority Weights**
- **DAG Params** for manual trigger customization
- **Email notifications** on failure

### Databricks & Delta Lake
- **Medallion Architecture** (Bronze → Silver → Gold)
- **Delta Lake ACID transactions**
- **Time Travel** (query historical versions)
- **Schema Evolution** (mergeSchema)
- **MERGE (Upsert)** for incremental updates
- **OPTIMIZE & Z-ORDER** for query performance
- **VACUUM** for storage management
- **Change Data Feed (CDC)**
- **Table Constraints** for data integrity
- **CLONE** (deep & shallow) for backups
- **Auto Loader** pattern for streaming ingestion
- **Databricks Widgets** for notebook parameterization
- **Spark MLlib** (Pipeline, VectorAssembler, GBT, RF)
- **MLflow** experiment tracking & model registry
- **Cross-Validation** with hyperparameter tuning
- **Spark SQL** for analytics queries
- **Window Functions** for trend analysis

## Project Structure

```
urban-analytics-pipeline/
├── docker-compose.yml          # Airflow infrastructure (Postgres + Webserver + Scheduler)
├── Dockerfile                  # Custom Airflow image
├── requirements.txt            # Python dependencies
├── dags/
│   ├── urban_analytics_master_dag.py   # Main orchestration DAG
│   ├── data_ingestion_dag.py           # Standalone data download DAG
│   ├── data_quality_dag.py             # Quality validation DAG
│   └── ml_pipeline_dag.py             # ML training & deployment DAG
├── notebooks/
│   ├── 01_bronze_ingestion.py          # Raw data → Bronze Delta tables
│   ├── 02_silver_transformation.py     # Cleaning, enrichment, dedup
│   ├── 03_gold_aggregation.py          # Business metrics & aggregations
│   ├── 04_delta_lake_features.py       # Time Travel, MERGE, OPTIMIZE, CDC
│   ├── 05_ml_pipeline.py              # Feature engineering, MLlib, MLflow
│   └── 06_sql_analytics.sql           # BI-ready SQL queries
├── plugins/
│   ├── hooks/
│   │   └── databricks_custom_hook.py   # Extended Databricks API hook
│   ├── operators/
│   │   └── custom_quality_operator.py  # Custom quality check operator
│   └── sensors/
│       └── dbfs_file_sensor.py         # DBFS file availability sensor
├── scripts/
│   ├── download_data.py                # Data download with progress & resume
│   ├── upload_to_dbfs.py              # Upload to Databricks File System
│   └── setup_databricks.py            # Workspace setup automation
├── config/
│   ├── airflow_variables.json          # Airflow variable definitions
│   └── .env.example                    # Environment variable template
├── sql/
│   └── create_tables.sql              # Delta table DDL statements
├── tests/
│   └── test_dags.py                   # DAG integrity & configuration tests
└── data/                               # Local data directory (gitignored)
```

## Setup Instructions

### Prerequisites
- Docker & Docker Compose
- Python 3.10+
- Databricks Community Edition account (free)

### Step 1: Clone & Configure
```bash
git clone https://github.com/YOUR_USERNAME/urban-analytics-pipeline.git
cd urban-analytics-pipeline
cp config/.env.example .env
# Edit .env with your Databricks token
```

### Step 2: Download Data
```bash
pip install requests
python scripts/download_data.py --source all --output-dir ./data
```

### Step 3: Start Airflow
```bash
docker-compose up -d
# Access Airflow UI: http://localhost:8080 (admin/admin)
```

### Step 4: Setup Databricks
```bash
# Get your token from Databricks Community Edition → User Settings → Access Tokens
python scripts/setup_databricks.py --token YOUR_TOKEN
```

### Step 5: Upload Data to DBFS
```bash
python scripts/upload_to_dbfs.py --method api
```

### Step 6: Run the Pipeline
1. Open Airflow UI → Enable `urban_analytics_master_pipeline`
2. Trigger the DAG manually or wait for scheduled run
3. Monitor progress in the DAG Graph view

## DAG Graph

```
start → check_data_freshness ──┬── download_data_group ──┬── validate_downloads
                                └── skip_download ────────┘         │
                                                                     ▼
                                                              upload_to_dbfs
                                                                     │
                                                                     ▼
                                                            ┌── bronze_layer ──┐
                                                            │ (4 parallel)     │
                                                            └─────────┬────────┘
                                                                      ▼
                                                            ┌── silver_layer ──┐
                                                            │ (sequential)     │
                                                            └─────────┬────────┘
                                                                      ▼
                                                            ┌── gold_layer ────┐
                                                            │ (3 parallel)     │
                                                            └─────────┬────────┘
                                                                      ▼
                                                          delta_lake_optimize
                                                                      │
                                                                      ▼
                                                        trigger_data_quality
                                                                      │
                                                            ┌─────────┴─────────┐
                                                            ▼                   ▼
                                                    ml_forecasting      sql_analytics
                                                            └─────────┬─────────┘
                                                                      ▼
                                                          pipeline_metrics → end
```

## Running Tests
```bash
pytest tests/ -v --cov=dags --cov=plugins
```

## License
MIT
