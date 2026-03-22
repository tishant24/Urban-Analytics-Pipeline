USE main.urban_analytics;

-- Daily KPI summary with rolling averages
WITH daily_kpis AS (
    SELECT
        pickup_date,
        total_trips,
        total_revenue,
        avg_fare,
        avg_tip_pct,
        avg_duration_min,
        temp_avg_c,
        has_precipitation,
        -- Rolling metrics
        AVG(total_trips) OVER (
            ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS trips_7d_rolling_avg,
        AVG(total_revenue) OVER (
            ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS revenue_7d_rolling_avg,
        -- Rank
        RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank
    FROM gold_daily_trip_metrics
)
SELECT
    pickup_date,
    total_trips,
    ROUND(total_revenue, 2) AS total_revenue,
    ROUND(trips_7d_rolling_avg, 0) AS trips_7d_avg,
    ROUND(revenue_7d_rolling_avg, 2) AS revenue_7d_avg,
    ROUND(avg_fare, 2) AS avg_fare,
    ROUND(avg_tip_pct, 1) AS tip_pct,
    temp_avg_c,
    has_precipitation
FROM daily_kpis
ORDER BY pickup_date DESC
LIMIT 30;

-- Top performing pickup zones by revenue
SELECT
    pickup_borough,
    pickup_zone,
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(tip_percentage), 2) AS avg_tip_pct,
    ROUND(AVG(trip_distance), 2) AS avg_distance,
    ROUND(AVG(trip_duration_minutes), 2) AS avg_duration,
    -- Revenue per trip
    ROUND(SUM(total_amount) / COUNT(*), 2) AS revenue_per_trip
FROM silver_taxi_trips
WHERE pickup_borough IS NOT NULL
GROUP BY pickup_borough, pickup_zone
HAVING COUNT(*) > 100
ORDER BY total_revenue DESC
LIMIT 25;


-- Trips by day-of-week and hour (heatmap format)
SELECT
    CASE pickup_day_of_week
        WHEN 1 THEN 'Sunday'
        WHEN 2 THEN 'Monday'
        WHEN 3 THEN 'Tuesday'
        WHEN 4 THEN 'Wednesday'
        WHEN 5 THEN 'Thursday'
        WHEN 6 THEN 'Friday'
        WHEN 7 THEN 'Saturday'
    END AS day_name,
    pickup_day_of_week,
    pickup_hour,
    COUNT(*) AS trip_count,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(tip_percentage), 2) AS avg_tip_pct
FROM silver_taxi_trips
GROUP BY pickup_day_of_week, pickup_hour
ORDER BY pickup_day_of_week, pickup_hour;



-- How weather affects taxi usage
SELECT
    temp_category,
    has_precipitation,
    has_snow,
    days_count,
    avg_daily_trips,
    avg_fare,
    ROUND(avg_daily_revenue, 2) AS avg_daily_revenue,
    ROUND(revenue_per_trip, 2) AS revenue_per_trip,
    ROUND(avg_tip_pct, 2) AS avg_tip_pct,
    -- Compare to overall average
    ROUND(
        (avg_daily_trips - (SELECT AVG(total_trips) FROM gold_daily_trip_metrics)) /
        (SELECT AVG(total_trips) FROM gold_daily_trip_metrics) * 100,
        2
    ) AS trips_vs_avg_pct
FROM gold_weather_impact
ORDER BY avg_daily_trips DESC;

-- Revenue ranking by pickup borough with running totals
WITH borough_daily AS (
    SELECT
        pickup_date,
        pickup_borough,
        COUNT(*) AS trips,
        ROUND(SUM(total_amount), 2) AS revenue
    FROM silver_taxi_trips
    WHERE pickup_borough IS NOT NULL
    GROUP BY pickup_date, pickup_borough
)
SELECT
    pickup_borough,
    COUNT(*) AS days_active,
    SUM(trips) AS total_trips,
    ROUND(SUM(revenue), 2) AS total_revenue,
    ROUND(AVG(trips), 0) AS avg_daily_trips,
    ROUND(AVG(revenue), 2) AS avg_daily_revenue,
    ROUND(SUM(revenue) / SUM(trips), 2) AS revenue_per_trip
FROM borough_daily
GROUP BY pickup_borough
ORDER BY total_revenue DESC;

-- Quick data quality overview across all tables
SELECT 'bronze_nyc_taxi' AS table_name, COUNT(*) AS row_count FROM bronze_nyc_taxi
UNION ALL
SELECT 'bronze_weather_data', COUNT(*) FROM bronze_weather_data
UNION ALL
SELECT 'bronze_taxi_zones', COUNT(*) FROM bronze_taxi_zones
UNION ALL
SELECT 'silver_taxi_trips', COUNT(*) FROM silver_taxi_trips
UNION ALL
SELECT 'silver_weather', COUNT(*) FROM silver_weather
UNION ALL
SELECT 'gold_daily_trip_metrics', COUNT(*) FROM gold_daily_trip_metrics
UNION ALL
SELECT 'gold_weather_impact', COUNT(*) FROM gold_weather_impact
ORDER BY table_name;
