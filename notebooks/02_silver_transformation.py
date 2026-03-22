# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Data Cleaning & Enrichment
# MAGIC
# MAGIC **Purpose:** Transform bronze data into clean, enriched silver tables.
# MAGIC
# MAGIC **Concepts Covered:**
# MAGIC - Data cleaning (nulls, outliers, deduplication)
# MAGIC - Delta Lake MERGE (upsert) operations
# MAGIC - Type casting and standardization
# MAGIC - Data enrichment with joins
# MAGIC - Partitioning strategies
# MAGIC - Column-level statistics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, dayofweek, hour, minute,
    to_timestamp, to_date, trim, upper, lower, regexp_replace,
    round as spark_round, abs as spark_abs, datediff,
    count, sum as spark_sum, avg, stddev, min as spark_min,
    max as spark_max, percentile_approx, current_timestamp,
    monotonically_increasing_id, coalesce, expr
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import json

# COMMAND ----------

DATABASE = "main.urban_analytics"
spark.sql(f"USE {DATABASE}")
print(f"Database: {DATABASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## NYC Taxi — Silver Transformation

# COMMAND ----------

def transform_taxi_silver():
    """
    Clean and enrich NYC Taxi trip data:
    - Remove invalid trips (negative fares, zero distance)
    - Cap outliers
    - Add time-based features
    - Join with taxi zones for location names
    - Deduplicate
    """
    # Read bronze table
    df_bronze = spark.table(f"{DATABASE}.bronze_nyc_taxi")

    print(f"Bronze row count: {df_bronze.count():,}")

    # ── Step 1: Basic Cleaning ──
    df_cleaned = (
        df_bronze
        # Remove rows with null critical fields
        .filter(
            col("tpep_pickup_datetime").isNotNull() &
            col("tpep_dropoff_datetime").isNotNull() &
            col("PULocationID").isNotNull() &
            col("DOLocationID").isNotNull()
        )
        # Remove invalid trips
        .filter(col("fare_amount") >= 0)
        .filter(col("trip_distance") > 0)
        .filter(col("total_amount") >= 0)
        .filter(col("passenger_count") > 0)
        # Remove trips with pickup after dropoff
        .filter(col("tpep_pickup_datetime") < col("tpep_dropoff_datetime"))
    )

    # ── Step 2: Outlier Capping ──
    # Cap extreme values using percentile-based approach
    fare_cap = 500.0
    distance_cap = 200.0
    passenger_cap = 9

    df_capped = (
        df_cleaned
        .withColumn("fare_amount",
                     when(col("fare_amount") > fare_cap, fare_cap)
                     .otherwise(col("fare_amount")))
        .withColumn("trip_distance",
                     when(col("trip_distance") > distance_cap, distance_cap)
                     .otherwise(col("trip_distance")))
        .withColumn("passenger_count",
                     when(col("passenger_count") > passenger_cap, passenger_cap)
                     .otherwise(col("passenger_count")))
    )

    # ── Step 3: Feature Engineering ──
    df_enriched = (
        df_capped
        .withColumn("pickup_date", to_date("tpep_pickup_datetime"))
        .withColumn("pickup_year", year("tpep_pickup_datetime"))
        .withColumn("pickup_month", month("tpep_pickup_datetime"))
        .withColumn("pickup_day_of_week", dayofweek("tpep_pickup_datetime"))
        .withColumn("pickup_hour", hour("tpep_pickup_datetime"))
        .withColumn("is_weekend",
                     when(dayofweek("tpep_pickup_datetime").isin(1, 7), True)
                     .otherwise(False))
        .withColumn("is_rush_hour",
                     when(
                         (hour("tpep_pickup_datetime").between(7, 9)) |
                         (hour("tpep_pickup_datetime").between(16, 19)),
                         True
                     ).otherwise(False))
        .withColumn("trip_duration_minutes",
                     spark_round(
                         (col("tpep_dropoff_datetime").cast("long") -
                          col("tpep_pickup_datetime").cast("long")) / 60, 2
                     ))
        .withColumn("fare_per_mile",
                     when(col("trip_distance") > 0,
                          spark_round(col("fare_amount") / col("trip_distance"), 2))
                     .otherwise(0))
        .withColumn("fare_per_minute",
                     when(col("trip_duration_minutes") > 0,
                          spark_round(col("fare_amount") / col("trip_duration_minutes"), 2))
                     .otherwise(0))
        .withColumn("tip_percentage",
                     when(col("fare_amount") > 0,
                          spark_round(col("tip_amount") / col("fare_amount") * 100, 2))
                     .otherwise(0))
    )

    # ── Step 4: Join with Taxi Zones ──
    df_zones = spark.table(f"{DATABASE}.bronze_taxi_zones")

    df_with_zones = (
        df_enriched
        .join(
            df_zones.select(
                col("LocationID").alias("PU_LocationID"),
                col("Borough").alias("pickup_borough"),
                col("Zone").alias("pickup_zone"),
            ),
            df_enriched.PULocationID == col("PU_LocationID"),
            "left"
        )
        .drop("PU_LocationID")
        .join(
            df_zones.select(
                col("LocationID").alias("DO_LocationID"),
                col("Borough").alias("dropoff_borough"),
                col("Zone").alias("dropoff_zone"),
            ),
            df_enriched.DOLocationID == col("DO_LocationID"),
            "left"
        )
        .drop("DO_LocationID")
    )

    # ── Step 5: Deduplication ──
    window_spec = Window.partitionBy(
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "PULocationID", "DOLocationID", "fare_amount"
    ).orderBy(col("_ingestion_timestamp").desc())

    df_deduped = (
        df_with_zones
        .withColumn("_row_num", expr("row_number() OVER (PARTITION BY "
                     "tpep_pickup_datetime, tpep_dropoff_datetime, "
                     "PULocationID, DOLocationID, fare_amount "
                     "ORDER BY _ingestion_timestamp DESC)"))
        .filter(col("_row_num") == 1)
        .drop("_row_num")
    )

    # ── Step 6: Write Silver Table ──
    silver_table_name = f"{DATABASE}.silver_taxi_trips"

    (
        df_deduped.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("pickup_year", "pickup_month")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table_name)
    )

    row_count = spark.table(silver_table_name).count()
    print(f"Silver table '{silver_table_name}' written with {row_count:,} rows")

    # Print data quality summary
    print("\n── Data Quality Summary ──")
    df_deduped.select(
        count("*").alias("total_rows"),
        spark_round(avg("fare_amount"), 2).alias("avg_fare"),
        spark_round(avg("trip_distance"), 2).alias("avg_distance"),
        spark_round(avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
        spark_round(avg("tip_percentage"), 2).alias("avg_tip_pct"),
    ).show(truncate=False)

    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chicago Crimes — Silver Transformation

# COMMAND ----------

def transform_crimes_silver():
    """
    Clean and enrich Chicago Crime data:
    - Parse and standardize date formats
    - Clean text fields
    - Add temporal features
    - Categorize crime severity
    """
    df_bronze = spark.table(f"{DATABASE}.bronze_chicago_crimes")
    print(f"Bronze crimes row count: {df_bronze.count():,}")

    df_cleaned = (
        df_bronze
        # Parse date
        .withColumn("crime_datetime",
                     to_timestamp("Date", "MM/dd/yyyy hh:mm:ss a"))
        .filter(col("crime_datetime").isNotNull())
        # Clean text fields
        .withColumn("primary_type", trim(upper(col("`Primary Type`"))))
        .withColumn("description", trim(col("Description")))
        .withColumn("location_description",
                     trim(col("`Location Description`")))
        # Standardize boolean fields
        .withColumn("arrest",
                     when(col("Arrest") == "true", True).otherwise(False))
        .withColumn("domestic",
                     when(col("Domestic") == "true", True).otherwise(False))
        # Temporal features
        .withColumn("crime_date", to_date("crime_datetime"))
        .withColumn("crime_year", year("crime_datetime"))
        .withColumn("crime_month", month("crime_datetime"))
        .withColumn("crime_hour", hour("crime_datetime"))
        .withColumn("crime_day_of_week", dayofweek("crime_datetime"))
        .withColumn("is_night",
                     when(
                         (hour("crime_datetime") >= 22) |
                         (hour("crime_datetime") <= 5),
                         True
                     ).otherwise(False))
        # Crime severity categorization
        .withColumn("severity",
                     when(col("primary_type").isin(
                         "HOMICIDE", "KIDNAPPING", "HUMAN TRAFFICKING",
                         "CRIMINAL SEXUAL ASSAULT"
                     ), "CRITICAL")
                     .when(col("primary_type").isin(
                         "ROBBERY", "ASSAULT", "BATTERY", "ARSON",
                         "WEAPONS VIOLATION"
                     ), "HIGH")
                     .when(col("primary_type").isin(
                         "BURGLARY", "MOTOR VEHICLE THEFT", "THEFT",
                         "CRIMINAL DAMAGE"
                     ), "MEDIUM")
                     .otherwise("LOW"))
        # Clean coordinates
        .filter(col("Latitude").isNotNull() & col("Longitude").isNotNull())
        .filter((col("Latitude") != 0) & (col("Longitude") != 0))
        .withColumn("latitude", col("Latitude").cast("double"))
        .withColumn("longitude", col("Longitude").cast("double"))
        # Select final columns
        .select(
            col("ID").alias("crime_id"),
            col("`Case Number`").alias("case_number"),
            "crime_datetime", "crime_date", "crime_year", "crime_month",
            "crime_hour", "crime_day_of_week", "is_night",
            "primary_type", "description", "location_description",
            "severity", "arrest", "domestic",
            col("Beat").alias("beat"),
            col("District").alias("district"),
            col("Ward").alias("ward"),
            col("Community Area").alias("community_area"),
            col("`FBI Code`").alias("fbi_code"),
            "latitude", "longitude",
            "_ingestion_timestamp"
        )
    )

    # Write silver table
    silver_table = f"{DATABASE}.silver_chicago_crimes"
    (
        df_cleaned.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("crime_year")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table)
    )

    row_count = spark.table(silver_table).count()
    print(f"Silver crimes table written with {row_count:,} rows")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Weather — Silver Transformation

# COMMAND ----------

def transform_weather_silver():
    """Clean and enrich weather data."""
    df_bronze = spark.table(f"{DATABASE}.bronze_weather_data")

    df_cleaned = (
        df_bronze
        .withColumn("weather_date", to_date("date"))
        .filter(col("weather_date").isNotNull())
        .withColumn("weather_year", year("weather_date"))
        .withColumn("weather_month", month("weather_date"))
        # Temperature classification
        .withColumn("temp_category",
                     when(col("tavg") < 0, "freezing")
                     .when(col("tavg") < 10, "cold")
                     .when(col("tavg") < 20, "mild")
                     .when(col("tavg") < 30, "warm")
                     .otherwise("hot"))
        # Precipitation flag
        .withColumn("has_precipitation",
                     when(col("prcp") > 0, True).otherwise(False))
        .withColumn("has_snow",
                     when(col("snow") > 0, True).otherwise(False))
        # Wind classification
        .withColumn("wind_category",
                     when(col("wspd") < 10, "calm")
                     .when(col("wspd") < 25, "moderate")
                     .when(col("wspd") < 40, "strong")
                     .otherwise("severe"))
        .select(
            "weather_date", "weather_year", "weather_month",
            col("tavg").alias("temp_avg_c"),
            col("tmin").alias("temp_min_c"),
            col("tmax").alias("temp_max_c"),
            col("prcp").alias("precipitation_mm"),
            col("snow").alias("snowfall_mm"),
            col("wspd").alias("wind_speed_kmh"),
            col("wdir").alias("wind_direction"),
            col("pres").alias("pressure_hpa"),
            "temp_category", "has_precipitation", "has_snow",
            "wind_category", "_ingestion_timestamp"
        )
    )

    silver_table = f"{DATABASE}.silver_weather"
    (
        df_cleaned.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(silver_table)
    )

    row_count = spark.table(silver_table).count()
    print(f"Silver weather table written with {row_count:,} rows")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute All Transformations

# COMMAND ----------

# 1. NYC Taxi Silver
print("=" * 60)
print("Starting NYC Taxi Silver Transformation...")
print("=" * 60)
taxi_count = transform_taxi_silver()

# COMMAND ----------

# 2. Weather Silver
print("=" * 60)
print("Starting Weather Silver Transformation...")
print("=" * 60)
weather_count = transform_weather_silver()

# COMMAND ----------

# print("=" * 60)
# print("Starting Chicago Crimes Silver Transformation...")
# print("=" * 60)
# crime_count = transform_crimes_silver()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Silver Tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'silver_taxi_trips' AS table_name, COUNT(*) AS rows FROM main.urban_analytics.silver_taxi_trips
# MAGIC UNION ALL
# MAGIC SELECT 'silver_weather', COUNT(*) FROM main.urban_analytics.silver_weather
# MAGIC ORDER BY table_name
