-- =============================================
-- Urban Analytics Pipeline — Table Definitions
-- =============================================
-- Run this in Databricks SQL to create the database
-- and table schemas for the medallion architecture.
-- =============================================

-- Create Database
CREATE DATABASE IF NOT EXISTS urban_analytics
COMMENT 'Urban Transportation & Safety Analytics Pipeline'
LOCATION 'dbfs:/FileStore/urban-analytics/';

USE urban_analytics;

-- =============================================
-- BRONZE LAYER — Raw Data Tables
-- =============================================

CREATE TABLE IF NOT EXISTS bronze_nyc_taxi (
    VendorID INT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count DOUBLE,
    trip_distance DOUBLE,
    RatecodeID DOUBLE,
    store_and_fwd_flag STRING,
    PULocationID INT,
    DOLocationID INT,
    payment_type INT,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount DOUBLE,
    congestion_surcharge DOUBLE,
    airport_fee DOUBLE,
    -- Metadata columns
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING,
    _source_name STRING,
    _row_hash STRING
)
USING DELTA
COMMENT 'Raw NYC Yellow Taxi trip records';

CREATE TABLE IF NOT EXISTS bronze_chicago_crimes (
    ID INT,
    `Case Number` STRING,
    Date STRING,
    Block STRING,
    IUCR STRING,
    `Primary Type` STRING,
    Description STRING,
    `Location Description` STRING,
    Arrest STRING,
    Domestic STRING,
    Beat INT,
    District INT,
    Ward INT,
    `Community Area` INT,
    `FBI Code` STRING,
    `X Coordinate` DOUBLE,
    `Y Coordinate` DOUBLE,
    Year INT,
    `Updated On` STRING,
    Latitude DOUBLE,
    Longitude DOUBLE,
    Location STRING,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING,
    _source_name STRING,
    _row_hash STRING
)
USING DELTA
COMMENT 'Raw Chicago crime incident reports';

CREATE TABLE IF NOT EXISTS bronze_weather_data (
    date STRING,
    tavg DOUBLE,
    tmin DOUBLE,
    tmax DOUBLE,
    prcp DOUBLE,
    snow DOUBLE,
    wdir DOUBLE,
    wspd DOUBLE,
    wpgt DOUBLE,
    pres DOUBLE,
    tsun DOUBLE,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING,
    _source_name STRING,
    _row_hash STRING
)
USING DELTA
COMMENT 'Raw weather station data (NOAA)';

CREATE TABLE IF NOT EXISTS bronze_taxi_zones (
    LocationID INT,
    Borough STRING,
    Zone STRING,
    service_zone STRING,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING,
    _source_name STRING,
    _row_hash STRING
)
USING DELTA
COMMENT 'NYC taxi zone reference lookup table';

-- =============================================
-- SILVER LAYER — Cleaned & Enriched Tables
-- =============================================

-- Silver tables are created dynamically by the
-- 02_silver_transformation notebook with full
-- schema, partitioning, and data quality rules.

-- =============================================
-- GOLD LAYER — Business Aggregation Tables
-- =============================================

-- Gold tables are created dynamically by the
-- 03_gold_aggregation notebook with optimized
-- Z-ORDER indexes for query performance.

-- =============================================
-- Verify Setup
-- =============================================

SHOW TABLES IN urban_analytics;
