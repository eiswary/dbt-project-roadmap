{% set run_date = var('run_date', none) %}
{% set lookback_days = var('lookback_days', 90) %}
{% set anchor = "date('" ~ run_date ~ "')" if run_date
   else "date_sub(date_sub(current_date('Asia/Singapore'), interval 4 year), interval 1 day)"
%}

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

with trip_label as (
    select
        unique_key,
        taxi_id,
        trip_start_date,
        case
            when trip_end_timestamp < trip_start_timestamp
                then 'end_time_before_start_time'
        end as is_excluded_reason
    from {{ ref('stg_chicago_taxi_trips') }}
    where trip_start_date >= '2018-01-01'
      and trip_start_date <= {{ anchor }}
      {% if is_incremental() %}
      and trip_start_date >= date_sub({{ anchor }}, interval {{ lookback_days }} day)
      {% endif %}
)

select *
from trip_label
where is_excluded_reason is not null