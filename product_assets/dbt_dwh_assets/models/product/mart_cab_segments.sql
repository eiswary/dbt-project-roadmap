{% set run_date = var('run_date', none) %}
{% set lookback_days = var('lookback_days', 14) %}
{% set anchor_years = var('anchor_years', 4) %}
{% set window_years = var('window_years', 4) %}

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
    cluster_by=['dimension', 'dimension_value']
) }}

WITH

base AS (
    SELECT
        s.trip_start_date AS report_date,
        s.taxi_id,
        s.trip_total,
        s.fare,
        s.tips,
        s.tolls,
        s.extras,
        s.trip_miles,
        s.company,
        s.payment_type,
        s.pickup_zip_code,
        s.dropoff_zip_code,
        h.holiday_name
    FROM {{ ref('stg_chicago_taxi_trips') }} AS s
    LEFT JOIN {{ ref('dim_us_holiday') }} AS h
        ON s.trip_start_date = h.holiday_date
    WHERE
        s.trip_start_date > DATE_SUB({{ anchor }}, INTERVAL {{ window_years }} YEAR)
        AND s.trip_start_date <= {{ anchor }}
        {% if is_incremental() %}
            AND s.trip_start_date >= DATE_SUB({{ anchor }}, INTERVAL {{ lookback_days }} DAY)
        {% endif %}
        AND s.taxi_id IS NOT NULL
),

segmented AS (
    SELECT
        b.report_date,
        b.taxi_id,
        b.trip_total,
        b.fare,
        b.tips,
        b.tolls,
        b.extras,
        b.trip_miles,
        seg.dimension,
        seg.dimension_value
    FROM base AS b,
        UNNEST([
            STRUCT('company' AS dimension, COALESCE(b.company, '(none)') AS dimension_value),
            STRUCT('payment_type', COALESCE(b.payment_type, '(none)')),
            STRUCT('pickup_zipcode', COALESCE(CAST(b.pickup_zip_code AS STRING), '(none)')),
            STRUCT('dropoff_zipcode', COALESCE(CAST(b.dropoff_zip_code AS STRING), '(none)')),
            STRUCT('is_holiday', IF(b.holiday_name IS NOT NULL, 'holiday', 'not_holiday'))
        ]) AS seg
)

SELECT
    report_date,
    dimension,
    dimension_value,
    COUNT(*) AS trips,
    SUM(trip_total) AS revenue,
    SUM(fare) AS fare,
    SUM(tips) AS tips,
    SUM(tolls) AS tolls,
    SUM(extras) AS extras,
    SUM(trip_miles) AS trip_miles,
    COUNT(DISTINCT taxi_id) AS cabs
FROM segmented
GROUP BY report_date, dimension, dimension_value
