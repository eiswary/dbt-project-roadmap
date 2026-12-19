{% set run_date = var('run_date', none) %}
{% set lookback_days = var('lookback_days', 90) %}
{% set anchor = "date('" ~ run_date ~ "')" if run_date
   else "date_sub(date_sub(current_date('Asia/Singapore'), interval 4 year), interval 1 day)"
%}

--POTENTIAL FOR CHANGING INTO SCD2 TO REDUCE AMBIGUITY WHEN L7D METRICS CHANGE
--BUT JOIN DOWNSTREAM WILL NEED TO BE UPDATED THEN
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by = {
        'field': 'trip_start_date',
        'data_type': 'date',
        'granularity': 'day'
    },
    cluster_by=['taxi_id']
) }}

WITH trip_label AS (
    SELECT
        unique_key,
        taxi_id,
        trip_start_date,
        CASE
            WHEN trip_end_timestamp < trip_start_timestamp
                THEN 'end_time_before_start_time'
        END AS is_excluded_reason
    FROM {{ ref('stg_chicago_taxi_trips') }}
    WHERE
        trip_start_date >= '2018-01-01'
        AND trip_start_date <= {{ anchor }}
        {% if is_incremental() %}
            AND trip_start_date >= DATE_SUB({{ anchor }}, INTERVAL {{ lookback_days }} DAY)
        {% endif %}
)

SELECT *
FROM trip_label
WHERE is_excluded_reason IS NOT NULL
