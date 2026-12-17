{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='event_id',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['category']
) }}

{% set lookback_days = var('lookback_days', 3) %}
{% set cutoff_date = '1900-01-01' %}
{% if is_incremental() and execute %}
    {% set cutoff_query %}
        SELECT COALESCE(CAST(DATE_SUB(MAX(event_date), INTERVAL {{ lookback_days }} DAY) AS STRING), '1900-01-01')
        FROM {{ this }}
    {% endset %}
    {% set cutoff_date = run_query(cutoff_query).columns[0].values()[0] %}
{% endif %}

SELECT
    event_id,
    event_date,
    category,
    amount
FROM {{ ref('stg_sample_events') }}
{% if is_incremental() %}
    WHERE event_date >= '{{ cutoff_date }}'
{% endif %}
