# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Business Aggregations & Analytics
# MAGIC
# MAGIC **Purpose:** Create business-ready aggregated tables for dashboards and analysis.
# MAGIC
# MAGIC **Concepts Covered:**
# MAGIC - Complex aggregations with window functions
# MAGIC - Cross-dataset joins (taxi + weather + crime)
# MAGIC - Materialized views pattern
# MAGIC - Delta Lake MERGE for incremental updates
# MAGIC - Performance optimization (Z-ORDER, caching)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg, min as spark_min,
    max as spark_max, round as spark_round, when, lit,
    percentile_approx, stddev, first, last,
    dense_rank, row_number, lag, lead, current_timestamp,
    collect_list, array_distinct, size, concat_ws, expr
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import json

# COMMAND ----------

DATABASE = "main.urban_analytics"
spark.sql(f"USE {DATABASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 1: Daily Trip Metrics

# COMMAND ----------

def build_daily_trip_metrics():
    """
    Comprehensive daily metrics for taxi trips.
    Joins with weather data for impact analysis.
    """
    df_taxi = spark.table(f"{DATABASE}.silver_taxi_trips")
    df_weather = spark.table(f"{DATABASE}.silver_weather")

    # ── Daily aggregations ──
    daily_metrics = (
        df_taxi
        .groupBy("pickup_date", "pickup_day_of_week", "is_weekend")
        .agg(
            count("*").alias("total_trips"),
            spark_round(avg("fare_amount"), 2).alias("avg_fare"),
            spark_round(avg("trip_distance"), 2).alias("avg_distance_miles"),
            spark_round(avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
            spark_round(avg("tip_percentage"), 2).alias("avg_tip_pct"),
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
            spark_round(avg("passenger_count"), 2).alias("avg_passengers"),
            spark_sum(when(col("is_rush_hour"), 1).otherwise(0)).alias("rush_hour_trips"),
            spark_round(
                percentile_approx("fare_amount", 0.5), 2
            ).alias("median_fare"),
            spark_round(
                percentile_approx("fare_amount", 0.95), 2
            ).alias("p95_fare"),
            spark_round(stddev("fare_amount"), 2).alias("fare_stddev"),
            # Top pickup/dropoff zones per day
            first("pickup_borough").alias("top_pickup_borough"),
        )
    )

    # ── Window functions for trends ──
    window_7d = Window.orderBy("pickup_date").rowsBetween(-6, 0)
    window_30d = Window.orderBy("pickup_date").rowsBetween(-29, 0)

    daily_with_trends = (
        daily_metrics
        .withColumn("trips_7d_avg",
                     spark_round(avg("total_trips").over(window_7d), 0))
        .withColumn("trips_30d_avg",
                     spark_round(avg("total_trips").over(window_30d), 0))
        .withColumn("revenue_7d_total",
                     spark_round(spark_sum("total_revenue").over(window_7d), 2))
        .withColumn("trips_prev_day",
                     lag("total_trips", 1).over(Window.orderBy("pickup_date")))
        .withColumn("trips_day_over_day_change",
                     when(col("trips_prev_day") > 0,
                          spark_round(
                              (col("total_trips") - col("trips_prev_day")) /
                              col("trips_prev_day") * 100, 2
                          )).otherwise(0))
        .withColumn("revenue_rank",
                     dense_rank().over(
                         Window.orderBy(col("total_revenue").desc())
                     ))
    )

    # ── Join with weather ──
    gold_metrics = (
        daily_with_trends
        .join(
            df_weather.select(
                col("weather_date"),
                "temp_avg_c", "precipitation_mm", "snowfall_mm",
                "wind_speed_kmh", "temp_category", "has_precipitation",
                "has_snow", "wind_category"
            ),
            daily_with_trends.pickup_date == df_weather.weather_date,
            "left"
        )
        .drop("weather_date")
        .withColumn("_updated_at", current_timestamp())
    )

    # ── Write Gold Table ──
    gold_table = f"{DATABASE}.gold_daily_trip_metrics"
    (
        gold_metrics.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_table)
    )

    # Optimize with Z-ORDER for common query patterns
    spark.sql(f"OPTIMIZE {gold_table} ZORDER BY (pickup_date)")

    row_count = spark.table(gold_table).count()
    print(f"Gold daily metrics: {row_count:,} rows")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 2: Crime Analytics

# COMMAND ----------

def build_crime_analytics():
    """
    Aggregated crime analytics with temporal patterns and severity scoring.
    """
    df_crimes = spark.table(f"{DATABASE}.silver_chicago_crimes")

    # ── Monthly crime trends by type ──
    monthly_crimes = (
        df_crimes
        .groupBy("crime_year", "crime_month", "primary_type", "severity")
        .agg(
            count("*").alias("incident_count"),
            spark_sum(when(col("arrest"), 1).otherwise(0)).alias("arrest_count"),
            spark_sum(when(col("domestic"), 1).otherwise(0)).alias("domestic_count"),
            spark_round(avg("latitude"), 6).alias("avg_latitude"),
            spark_round(avg("longitude"), 6).alias("avg_longitude"),
            count(when(col("is_night"), True)).alias("night_incidents"),
        )
        .withColumn("arrest_rate",
                     spark_round(col("arrest_count") / col("incident_count") * 100, 2))
        .withColumn("domestic_rate",
                     spark_round(col("domestic_count") / col("incident_count") * 100, 2))
        .withColumn("night_rate",
                     spark_round(col("night_incidents") / col("incident_count") * 100, 2))
    )

    # ── Year-over-year comparison ──
    window_yoy = Window.partitionBy("crime_month", "primary_type").orderBy("crime_year")

    crime_with_yoy = (
        monthly_crimes
        .withColumn("prev_year_count",
                     lag("incident_count", 12).over(
                         Window.partitionBy("primary_type")
                         .orderBy("crime_year", "crime_month")
                     ))
        .withColumn("yoy_change_pct",
                     when(col("prev_year_count") > 0,
                          spark_round(
                              (col("incident_count") - col("prev_year_count")) /
                              col("prev_year_count") * 100, 2
                          )).otherwise(lit(None)))
        # Severity score (weighted)
        .withColumn("severity_score",
                     when(col("severity") == "CRITICAL", col("incident_count") * 10)
                     .when(col("severity") == "HIGH", col("incident_count") * 5)
                     .when(col("severity") == "MEDIUM", col("incident_count") * 2)
                     .otherwise(col("incident_count") * 1))
        .withColumn("_updated_at", current_timestamp())
    )

    gold_table = f"{DATABASE}.gold_crime_analytics"
    (
        crime_with_yoy.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_table)
    )

    spark.sql(f"OPTIMIZE {gold_table} ZORDER BY (crime_year, crime_month)")

    row_count = spark.table(gold_table).count()
    print(f"Gold crime analytics: {row_count:,} rows")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 3: Weather Impact on Transportation

# COMMAND ----------

def build_weather_impact():
    """
    Cross-dataset analysis: How weather affects taxi demand and crime.
    """
    df_trips = spark.table(f"{DATABASE}.gold_daily_trip_metrics")

    # ── Weather impact categories ──
    weather_impact = (
        df_trips
        .filter(col("temp_category").isNotNull())
        .groupBy("temp_category", "has_precipitation", "has_snow", "wind_category")
        .agg(
            count("*").alias("days_count"),
            spark_round(avg("total_trips"), 0).alias("avg_daily_trips"),
            spark_round(avg("avg_fare"), 2).alias("avg_fare"),
            spark_round(avg("total_revenue"), 2).alias("avg_daily_revenue"),
            spark_round(avg("avg_duration_min"), 2).alias("avg_trip_duration"),
            spark_round(avg("avg_distance_miles"), 2).alias("avg_trip_distance"),
            spark_round(avg("avg_tip_pct"), 2).alias("avg_tip_pct"),
            spark_round(stddev("total_trips"), 0).alias("trips_volatility"),
        )
        .withColumn("revenue_per_trip",
                     spark_round(col("avg_daily_revenue") / col("avg_daily_trips"), 2))
        .withColumn("_updated_at", current_timestamp())
    )

    gold_table = f"{DATABASE}.gold_weather_impact"
    (
        weather_impact.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_table)
    )

    row_count = spark.table(gold_table).count()
    print(f"Gold weather impact: {row_count:,} rows")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute All Gold Layer Builds

# COMMAND ----------

# 1. Daily Trip Metrics (joins taxi + weather)
print("=" * 60)
print("Building Gold: Daily Trip Metrics...")
print("=" * 60)
trip_count = build_daily_trip_metrics()

# COMMAND ----------

# 2. Crime Analytics (uncomment when crime data is uploaded)
# print("=" * 60)
# print("Building Gold: Crime Analytics...")
# print("=" * 60)
# crime_count = build_crime_analytics()

# COMMAND ----------

# 3. Weather Impact
print("=" * 60)
print("Building Gold: Weather Impact...")
print("=" * 60)
weather_count = build_weather_impact()

