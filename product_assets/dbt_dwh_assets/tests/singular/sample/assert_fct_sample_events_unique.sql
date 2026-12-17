SELECT
    event_id,
    COUNT(*) AS row_count
FROM {{ ref('fct_sample_events') }}
GROUP BY event_id
HAVING COUNT(*) > 1
