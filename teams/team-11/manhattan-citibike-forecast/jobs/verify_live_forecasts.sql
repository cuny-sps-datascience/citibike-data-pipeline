-- Databricks notebook source
-- MAGIC %md
-- MAGIC # What happened after the forecast?
-- MAGIC Once the monthly file is in, I can check how many rentals actually started at each dock and hour I forecasted. I check the hours with records first, then run it again with zeros inferred from gaps of up to seven days. I use bias to see if the forecasts usually ran high or low.

-- COMMAND ----------

CREATE WIDGET TEXT project_schema DEFAULT 'workspace.manhattan_citibike';

-- COMMAND ----------

USE CATALOG IDENTIFIER(split_part(:project_schema, '.', 1));
USE SCHEMA IDENTIFIER(split_part(:project_schema, '.', 2));

CREATE OR REPLACE TABLE live_forecast_verification_metrics
USING DELTA AS
WITH observed AS (
    SELECT p.release_name, p.station_code, p.hour_utc, SUM(p.rental_count) AS rentals
    FROM rental_backfill_parts AS p
    WHERE p.row_type = 'count'
      AND p.station_code <> 'Lab - NYC - Monolith'
      AND EXISTS (
          SELECT 1
          FROM trip_release_status AS r
          WHERE r.release_name = p.release_name AND r.ingested_at_utc IS NOT NULL
      )
    GROUP BY p.release_name, p.station_code, p.hour_utc
),
gaps AS (
    SELECT *, LAG(hour_utc) OVER (
        PARTITION BY release_name, station_code ORDER BY hour_utc
    ) AS previous_hour
    FROM observed
),
matched AS (
    SELECT
        a.release_name,
        f.model_id,
        f.forecast_horizon,
        f.target_hour_utc < a.hour_utc AS inferred_zero,
        CASE WHEN f.target_hour_utc = a.hour_utc THEN a.rentals ELSE 0 END AS actual,
        f.predicted_rentals AS predicted
    FROM station_hour_forecasts AS f
    JOIN gaps AS a
      ON f.station_code = a.station_code
     AND f.target_hour_utc BETWEEN
         CASE WHEN a.hour_utc <= a.previous_hour + INTERVAL 168 HOURS
              THEN a.previous_hour + INTERVAL 1 HOUR ELSE a.hour_utc END
         AND a.hour_utc
    WHERE f.predicted_rentals IS NOT NULL
),
evaluations AS (
    SELECT *, 'with_inferred_zeros' AS evaluation FROM matched
    UNION ALL
    SELECT *, 'observed_only' AS evaluation FROM matched WHERE NOT inferred_zero
)
SELECT
    release_name,
    model_id,
    forecast_horizon,
    evaluation,
    COUNT(*) AS evaluated_rows,
    COUNT_IF(inferred_zero) AS inferred_zero_rows,
    AVG(ABS(predicted - actual)) AS mae,
    SQRT(AVG(POWER(predicted - actual, 2))) AS rmse,
    100.0 * SUM(predicted - actual) / NULLIF(SUM(actual), 0) AS bias_pct
FROM evaluations
GROUP BY release_name, model_id, forecast_horizon, evaluation;

-- COMMAND ----------

SELECT *
FROM live_forecast_verification_metrics
ORDER BY release_name DESC, model_id, forecast_horizon, evaluation;
