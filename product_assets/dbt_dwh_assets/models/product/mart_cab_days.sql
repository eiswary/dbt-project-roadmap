{% set run_date = var('run_date', none) %}
{% set lookback_days = var('lookback_days', 14) %}
{% set anchor_years = var('anchor_years', 4) %}   -- how far back the replay anchor sits from today
{% set window_years = var('window_years', 4) %}
{% set break_minutes = var('break_hours', 8) * 60 %}

{% set anchor = "date('" ~ run_date ~ "')" if run_date
   else "date_sub(date_sub(current_date('Asia/Singapore'), interval " ~ anchor_years ~ " year), interval 1 day)"
%}

{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
        partition_by = {
            'field': 'report_date',
            'data_type': 'date',
            'granularity': 'day'
        },
    cluster_by=['taxi_id'],
    on_schema_change='append_new_columns'
) }}

WITH

cab_cte AS (
    SELECT
        trip_start_date AS report_date,
        taxi_id,
        trip_start_timestamp,
        trip_end_timestamp,
        trip_total,
        tips,
        TIMESTAMP_ADD(
            trip_start_timestamp,
            INTERVAL IF(trip_seconds > 0, trip_seconds, 0) SECOND
        ) AS trip_end_timestamp_calc,
        IF(trip_seconds > 0, trip_seconds, 0) AS trip_seconds,
        IF(trip_seconds > 0, 1, 0) AS is_trip_with_duration
    FROM {{ ref('stg_chicago_taxi_trips') }}
    WHERE
        trip_start_date > DATE_SUB({{ anchor }}, INTERVAL {{ window_years }} YEAR)
        AND trip_start_date <= {{ anchor }}
        {% if is_incremental() %}
            AND trip_start_date >= DATE_SUB({{ anchor }}, INTERVAL {{ lookback_days }} DAY)
        {% endif %}
        AND taxi_id IS NOT NULL
),

trips AS (
    SELECT
        *,
        TIMESTAMP_DIFF(trip_end_timestamp_calc, trip_end_timestamp, MINUTE) AS end_diff_minutes,
        TIMESTAMP_DIFF(
            trip_start_timestamp,
            --the latest known trip end time before this row
            MAX(trip_end_timestamp_calc) OVER (
                PARTITION BY report_date, taxi_id
                ORDER BY trip_start_timestamp, trip_end_timestamp_calc ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ), MINUTE
        ) AS intraday_trip_gap_minute
    FROM cab_cte
)

SELECT
    report_date,
    taxi_id,
    COUNT(*) AS trips,
    SUM(is_trip_with_duration) AS trips_with_duration,
    SAFE_DIVIDE(SUM(is_trip_with_duration), COUNT(*)) AS duration_coverage,
    SUM(trip_seconds) AS trip_seconds,
    SUM(trip_total) AS revenue,
    SUM(tips) AS tips,
    MIN(trip_start_timestamp) AS first_start_at,
    MAX(trip_end_timestamp) AS last_end_at_raw,
    MAX(trip_end_timestamp_calc) AS last_end_at_calc,
    GREATEST(COALESCE(MAX(intraday_trip_gap_minute), 0), 0) AS max_intraday_break_minutes,
    COUNTIF(ABS(end_diff_minutes) > 60) AS trips_end_mismatch
FROM trips
GROUP BY report_date, taxi_id
