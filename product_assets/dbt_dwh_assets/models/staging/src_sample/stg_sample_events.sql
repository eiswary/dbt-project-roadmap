{{
    config(
        materialized="view"
    )
}}

SELECT
    CAST(event_id AS INT64) AS event_id,
    CAST(event_date AS DATE) AS event_date,
    CAST(amount AS NUMERIC) AS amount,
    TRIM(category) AS category
FROM {{ ref('sample_events') }}
