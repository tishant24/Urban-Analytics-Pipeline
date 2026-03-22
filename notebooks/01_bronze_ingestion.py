
from pyspark.sql.functions import col, lit, current_timestamp, input_file_name, sha2, concat_ws
import json


VOLUME_BASE = "/Volumes/main/urban_analytics/raw_data"
DATABASE = "main.urban_analytics"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Files in Volume

# COMMAND ----------

import os
print("Files in Volume:")
for f in sorted(os.listdir(VOLUME_BASE)):
    size = os.path.getsize(f"{VOLUME_BASE}/{f}")
    print(f"  {f} — {size/(1024*1024):.2f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Table 1: Taxi Zones (CSV)

# COMMAND ----------

df_zones = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{VOLUME_BASE}/taxi_zone_lookup.csv")
)

df_zones_bronze = (
    df_zones
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file", lit("taxi_zone_lookup.csv"))
    .withColumn("_source_name", lit("taxi_zones"))
    .withColumn("_row_hash", sha2(concat_ws("||", *[col(c).cast("string") for c in df_zones.columns]), 256))
)

df_zones_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DATABASE}.bronze_taxi_zones")

count = spark.table(f"{DATABASE}.bronze_taxi_zones").count()
print(f"bronze_taxi_zones: {count} rows")
df_zones_bronze.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Table 2: Weather Data (CSV.GZ)

# COMMAND ----------

# Weather CSV has NO header — assign column names manually
weather_columns = ["date", "tavg", "tmin", "tmax", "prcp", "snow", "wdir", "wspd", "wpgt", "pres", "tsun"]

df_weather = (
    spark.read
    .option("header", "false")
    .option("inferSchema", "true")
    .csv(f"{VOLUME_BASE}/weather_nyc_daily.csv.gz")
    .toDF(*weather_columns)
)

df_weather_bronze = (
    df_weather
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file", lit("weather_nyc_daily.csv.gz"))
    .withColumn("_source_name", lit("weather_data"))
    .withColumn("_row_hash", sha2(concat_ws("||", *[col(c).cast("string") for c in df_weather.columns]), 256))
)

df_weather_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DATABASE}.bronze_weather_data")

count = spark.table(f"{DATABASE}.bronze_weather_data").count()
print(f"bronze_weather_data: {count} rows")
df_weather_bronze.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Table 3: NYC Taxi Trips (Parquet — 9M+ rows)
# MAGIC This cell takes 2-3 minutes. It reads all 3 monthly parquet files.

# COMMAND ----------

# Monthly parquet files have different column types (INT64 vs DOUBLE vs TIMESTAMP_NTZ)
# Read each separately, cast to common types, then union
df1 = spark.read.parquet(f"{VOLUME_BASE}/nyc_taxi_2023_01.parquet")
df2 = spark.read.parquet(f"{VOLUME_BASE}/nyc_taxi_2023_02.parquet")
df3 = spark.read.parquet(f"{VOLUME_BASE}/nyc_taxi_2023_03.parquet")

common_cols = sorted(list(set(df1.columns) & set(df2.columns) & set(df3.columns)))
print(f"Common columns: {len(common_cols)} — {common_cols}")

# Cast all to string first (guarantees union compatibility), then back to proper types
df1_s = df1.select([col(c).cast("string").alias(c) for c in common_cols])
df2_s = df2.select([col(c).cast("string").alias(c) for c in common_cols])
df3_s = df3.select([col(c).cast("string").alias(c) for c in common_cols])

df_taxi = df1_s.union(df2_s).union(df3_s)

# Cast back to proper types — only cast columns that exist in common_cols
type_map = {
    "VendorID": "int",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "double",
    "trip_distance": "double",
    "RatecodeID": "double",
    "PULocationID": "int",
    "DOLocationID": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
    "airport_fee": "double",
    "store_and_fwd_flag": "string",
}

for col_name, col_type in type_map.items():
    if col_name in common_cols:
        df_taxi = df_taxi.withColumn(col_name, col(col_name).cast(col_type))

print(f"Casted columns. Total rows: {df_taxi.count():,}")

# Add metadata columns for lineage tracking
df_taxi_bronze = (
    df_taxi
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file", lit("nyc_taxi_2023_*.parquet"))
    .withColumn("_source_name", lit("nyc_taxi"))
    .withColumn("_row_hash", sha2(concat_ws("||", *[col(c).cast("string") for c in df_taxi.columns]), 256))
)

df_taxi_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DATABASE}.bronze_nyc_taxi")

count = spark.table(f"{DATABASE}.bronze_nyc_taxi").count()
print(f"bronze_nyc_taxi: {count:,} rows")
df_taxi_bronze.show(5)

