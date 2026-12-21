--yoy metrics will not make sense because there are full gap accross years
WITH d AS (
    SELECT DISTINCT DATE(trip_start_timestamp) AS day
    FROM `bigquery-public-data.chicago_taxi_trips.taxi_trips`
    WHERE trip_start_timestamp >= '2018-01-01'
),

g AS (
    SELECT
        day,
        DATE_SUB(day, INTERVAL ROW_NUMBER() OVER (ORDER BY day) DAY) AS grp
    FROM d
)

SELECT
    MIN(day) AS first_day,
    MAX(day) AS last_day,
    COUNT(*) AS days
FROM g
GROUP BY grp
ORDER BY first_day;
