-- ============================================================================
-- Workshop 3 — KPI queries for the dashboard
-- ============================================================================
-- These queries back the four required KPIs:
--   1. Average prediction error (MAE)
--   2. Predictions by country
--   3. Predicted vs actual score
--   4. Prediction trends over time
-- The dashboard must connect to PostgreSQL (NOT to CSV files).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- KPI 1: Average prediction error (MAE), RMSE and total predictions
-- ----------------------------------------------------------------------------
SELECT
    COUNT(*)                                                 AS total_predictions,
    AVG(ABS(prediction_error))                               AS mae,
    SQRT(AVG(prediction_error * prediction_error))           AS rmse,
    AVG(prediction_error)                                    AS mean_signed_error
FROM fact_predictions;

-- ----------------------------------------------------------------------------
-- KPI 2: Predictions by country
-- ----------------------------------------------------------------------------
SELECT
    c.country_name,
    COUNT(*)                       AS prediction_count,
    AVG(f.predicted_score)         AS avg_predicted,
    AVG(f.actual_score)            AS avg_actual,
    AVG(ABS(f.prediction_error))   AS mae_country
FROM fact_predictions f
JOIN dim_country c USING (country_id)
GROUP BY c.country_name
ORDER BY prediction_count DESC;

-- ----------------------------------------------------------------------------
-- KPI 3: Predicted vs actual score (scatter source)
-- ----------------------------------------------------------------------------
SELECT
    c.country_name,
    d.year,
    f.actual_score,
    f.predicted_score,
    f.prediction_error,
    f.prediction_timestamp
FROM fact_predictions f
JOIN dim_country c USING (country_id)
JOIN dim_date    d USING (date_id);

-- ----------------------------------------------------------------------------
-- KPI 4: Prediction trends over time (by minute of arrival)
-- ----------------------------------------------------------------------------
SELECT
    date_trunc('minute', prediction_timestamp) AS minute,
    COUNT(*)                                   AS predictions,
    AVG(predicted_score)                       AS avg_predicted,
    AVG(ABS(prediction_error))                 AS mae
FROM fact_predictions
GROUP BY 1
ORDER BY 1;

-- ----------------------------------------------------------------------------
-- Diagnostic: distribution of processing_status in the raw table
-- ----------------------------------------------------------------------------
SELECT processing_status, COUNT(*) AS n
FROM raw_happiness_events
GROUP BY processing_status
ORDER BY n DESC;
