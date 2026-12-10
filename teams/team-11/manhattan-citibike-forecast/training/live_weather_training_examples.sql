-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Which live forecasts can we learn from?
-- MAGIC I saved the weather when I issued the forecast. Once a trip file finishes loading, I can join those weather values to the actual rental counts for that dock and hour. I use the same rule for short gaps as I use when I check the live forecasts.

-- COMMAND ----------

USE CATALOG IDENTIFIER(split_part(:project_schema, '.', 1));
USE SCHEMA IDENTIFIER(split_part(:project_schema, '.', 2));

CREATE OR REPLACE VIEW live_weather_training_examples AS
WITH observed AS (
    SELECT p.release_name, p.station_code, p.hour_utc, SUM(p.rental_count) AS rental_count
    FROM rental_backfill_parts AS p
    WHERE p.row_type = 'count'
      AND p.station_code <> 'Lab - NYC - Monolith'
      AND EXISTS (
          SELECT 1
          FROM trip_release_status AS r
          WHERE r.release_name = p.release_name AND r.ingested_at_utc IS NOT NULL
      )
    GROUP BY p.release_name, p.station_code, p.hour_utc
), gaps AS (
    SELECT *, LAG(hour_utc) OVER (PARTITION BY release_name, station_code ORDER BY hour_utc) AS previous_hour
    FROM observed
)
SELECT
    a.release_name,
    f.station_code,
    f.forecast_origin_utc,
    f.target_hour_utc,
    f.forecast_horizon,
    CAST(f.forecast_temperature_f AS FLOAT) AS forecast_temperature_f,
    CAST(f.forecast_precipitation_in AS FLOAT) AS forecast_precipitation_in,
    CAST(CASE WHEN f.target_hour_utc = a.hour_utc THEN a.rental_count ELSE 0 END AS FLOAT) AS rental_count,
    f.target_hour_utc < a.hour_utc AS zero_filled,
    f.weather_fetched_at_utc,
    f.weather_source,
    f.model_id AS issued_model_id
FROM station_hour_forecasts AS f
JOIN gaps AS a
  ON f.station_code = a.station_code
 AND f.target_hour_utc BETWEEN
     CASE WHEN a.hour_utc <= a.previous_hour + INTERVAL 168 HOURS
          THEN a.previous_hour + INTERVAL 1 HOUR ELSE a.hour_utc END
     AND a.hour_utc
WHERE f.forecast_temperature_f IS NOT NULL AND NOT ISNAN(f.forecast_temperature_f)
  AND f.forecast_precipitation_in IS NOT NULL AND NOT ISNAN(f.forecast_precipitation_in)
  AND f.weather_fetched_at_utc >= f.forecast_origin_utc
  AND f.weather_fetched_at_utc < f.target_hour_utc
  AND f.forecast_horizon IN (1, 2, 3)
  AND f.target_hour_utc = TIMESTAMPADD(HOUR, f.forecast_horizon, f.forecast_origin_utc);
