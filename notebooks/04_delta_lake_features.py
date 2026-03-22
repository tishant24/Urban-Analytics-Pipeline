

from pyspark.sql.functions import col, lit, current_timestamp
from delta.tables import DeltaTable
import json

database = "main.urban_analytics"
spark.sql(f"USE {database}")

spark.sql("DESCRIBE HISTORY main.urban_analytics.silver_taxi_trips").show(10, truncate=False)

# COMMAND ----------

# Query a specific version
# df_v0 = spark.read.format("delta").option("versionAsOf", 0).table("silver_taxi_trips")
# print(f"Version 0 row count: {df_v0.count():,}")

# Query as of a specific timestamp
# df_timestamp = (
#     spark.read.format("delta")
#     .option("timestampAsOf", "2024-01-15T00:00:00")
#     .table("silver_taxi_trips")
# )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Time travel with SQL syntax
# MAGIC SELECT COUNT(*) as row_count
# MAGIC FROM main.urban_analytics.silver_taxi_trips VERSION AS OF 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. OPTIMIZE & Z-ORDER — Performance Tuning

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Optimize silver taxi table for common query patterns
# MAGIC OPTIMIZE main.urban_analytics.silver_taxi_trips
# MAGIC ZORDER BY (pickup_date, PULocationID, DOLocationID)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Optimize crime table by year and type (uncomment when crime data is loaded)
# MAGIC -- OPTIMIZE main.urban_analytics.silver_chicago_crimes
# MAGIC -- ZORDER BY (crime_year, primary_type, district)
# MAGIC SELECT 'Crime table OPTIMIZE skipped — no crime data loaded yet' AS note

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. VACUUM — Storage Cleanup

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check current file count before vacuum
# MAGIC DESCRIBE DETAIL main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# Enable short retention for demo (default is 7 days)
# spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# VACUUM with 168 hours (7 days) retention
spark.sql("VACUUM main.urban_analytics.silver_taxi_trips RETAIN 168 HOURS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Schema Evolution

# COMMAND ----------

# Demonstrate adding new columns to existing Delta table
df_taxi = spark.table(f"{database}.silver_taxi_trips")

# Add a new computed column
df_with_new_col = (
    df_taxi
    .withColumn("speed_mph",
                col("trip_distance") / (col("trip_duration_minutes") / 60))
    .withColumn("cost_efficiency_score",
                col("fare_per_mile") * col("tip_percentage") / 100)
)

# Write with schema merge enabled
(
    df_with_new_col.write
    .format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable(f"{database}.silver_taxi_trips")
)

print("Schema evolution applied — new columns: speed_mph, cost_efficiency_score")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify schema evolution
# MAGIC DESCRIBE main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. MERGE (Upsert) — Incremental Updates

# COMMAND ----------

def demonstrate_merge():
    """
    MERGE operation: update existing records and insert new ones.
    Pattern used for slowly changing dimensions (SCD Type 1).
    """
    # Simulate incoming new/updated data
    updates_df = (
        spark.table(f"{database}.silver_taxi_trips")
        .limit(1000)
        .withColumn("fare_amount", col("fare_amount") * 1.05)  # 5% fare increase
        .withColumn("_ingestion_timestamp", current_timestamp())
    )

    # Get Delta table reference
    target_table = DeltaTable.forName(spark, f"{database}.silver_taxi_trips")

    # MERGE operation
    (
        target_table.alias("target")
        .merge(
            updates_df.alias("source"),
            """
            target.tpep_pickup_datetime = source.tpep_pickup_datetime AND
            target.tpep_dropoff_datetime = source.tpep_dropoff_datetime AND
            target.PULocationID = source.PULocationID AND
            target.DOLocationID = source.DOLocationID
            """
        )
        .whenMatchedUpdate(
            set={
                "fare_amount": "source.fare_amount",
                "total_amount": "source.total_amount",
                "_ingestion_timestamp": "source._ingestion_timestamp",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("MERGE operation completed successfully")

# Uncomment to run:
# demonstrate_merge()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Change Data Feed (CDC)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Enable Change Data Feed on a table
# MAGIC ALTER TABLE main.urban_analytics.silver_taxi_trips
# MAGIC SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Read changes from CDF (after enabling)
# MAGIC -- SELECT * FROM table_changes('main.urban_analytics.silver_taxi_trips', 1)
# MAGIC -- LIMIT 100

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Table Constraints

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Add constraints for data integrity
# MAGIC ALTER TABLE main.urban_analytics.silver_taxi_trips
# MAGIC ADD CONSTRAINT fare_non_negative CHECK (fare_amount >= 0);

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE main.urban_analytics.silver_taxi_trips
# MAGIC ADD CONSTRAINT valid_distance CHECK (trip_distance > 0);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View all constraints
# MAGIC DESCRIBE EXTENDED main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. CLONE — Table Duplication

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Deep clone (full copy) for testing/backup
# MAGIC CREATE TABLE IF NOT EXISTS main.urban_analytics.silver_taxi_trips_backup
# MAGIC DEEP CLONE main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Shallow clone (NOT available on Community Edition — paid tier only)
# MAGIC -- Uncomment below if using paid Databricks:
# MAGIC -- CREATE TABLE IF NOT EXISTS main.urban_analytics.silver_taxi_trips_staging
# MAGIC -- SHALLOW CLONE main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Table Properties & Statistics

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compute table statistics for query optimizer
# MAGIC ANALYZE TABLE main.urban_analytics.silver_taxi_trips COMPUTE STATISTICS FOR ALL COLUMNS

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View detailed table info
# MAGIC DESCRIBE DETAIL main.urban_analytics.silver_taxi_trips

# COMMAND ----------

# Summary
dbutils.notebook.exit(json.dumps({
    "status": "success",
    "operations": [
        "time_travel", "optimize_zorder", "vacuum",
        "schema_evolution", "merge_upsert", "change_data_feed",
        "constraints", "clone", "statistics"
    ]
}))
