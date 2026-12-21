--COLUMN : trip_seconds
--Q : Is there any duration with > 24 hours. If yes need to cap
--SQL
SELECT
    COUNT(*) AS trips,
    COUNTIF(trip_seconds > 0) AS trips_with_duration,
    COUNTIF(trip_seconds > 24 * 3600) AS duration_over_24h,
    MAX(trip_seconds / 3600) AS max_t
FROM dbt-project-roadmap-518004.dwh_prod_staging.stg_chicago_taxi_trips
WHERE
    trip_start_date BETWEEN '2018-01-01' AND '2022-12-20'
    AND trip_seconds > 0;
--
--Answer : None. Seems source already did the cap, so no such need to be handled here
-- [{
--   "trips": "38272737",
--   "trips_with_duration": "38272737",
--   "duration_over_24h": "0",
--   "f0_": "23.996666666666666"
-- }]
