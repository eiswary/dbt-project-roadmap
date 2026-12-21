{{ config(
    materialized='view',
) }}

WITH

us_holidays AS (
    SELECT
        region,
        holiday_name,
        primary_date,
        CASE EXTRACT(DAYOFWEEK FROM primary_date)
            -- https://www.ca2.uscourts.gov/clerk/calendars/federal_holidays.html
            --if saturday, move to friday
            WHEN 7 THEN DATE_SUB(primary_date, INTERVAL 1 DAY)
            --if sunday move to monday
            WHEN 1 THEN DATE_ADD(primary_date, INTERVAL 1 DAY)
            ELSE primary_date
        END AS observed_date
    FROM {{ source('bq_public_ml_datasets', 'holidays_and_events_for_forecasting') }}
    WHERE region = 'US'
)

SELECT
    region,
    primary_date,
    observed_date,
    STRING_AGG(DISTINCT holiday_name, ', ' ORDER BY holiday_name) AS holiday_name
FROM us_holidays
GROUP BY 1, 2, 3
