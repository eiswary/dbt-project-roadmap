{% set run_date = var('run_date', none) %}
{% set lookback_days = var('lookback_days', 90) %}
{% set anchor = "date('" ~ run_date ~ "')" if run_date 
   else "date_sub(date_sub(current_date('Asia/Singapore'), interval 4 year), interval 1 day)" 
%}

{{
    config(
        materialized="incremental",
        incremental_strategy = 'merge',
        unique_key = 'unique_key',
        partition_by = {
            'field': 'trip_start_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=[
            "company",
            "pickup_zip_code"
        ],
        require_partition_filter = true,
        incremental_predicates = [
            "DBT_INTERNAL_DEST.trip_start_date >= date_sub(" ~ anchor ~ ", interval " ~ lookback_days ~ " day) 
            AND DBT_INTERNAL_DEST.trip_start_date <= " ~ anchor
        ]
    )
}}

WITH dedup_source AS (
    SELECT
        unique_key,
        taxi_id,
        trip_start_timestamp,
        trip_end_timestamp,
        trip_seconds,
        trip_miles,
        pickup_census_tract,
        dropoff_census_tract,
        pickup_community_area,
        dropoff_community_area,
        fare,
        tips,
        tolls,
        extras,
        trip_total,
        company,
        payment_type,
        pickup_latitude,
        pickup_longitude,
        dropoff_latitude,
        dropoff_longitude,
        DATE(trip_start_timestamp) AS trip_start_date
    FROM {{ source('dwh_ingestion', 'raw_chicago__taxi_trips') }}
    {% if is_incremental() %}
        WHERE
            trip_start_timestamp >= TIMESTAMP(DATE_SUB({{ anchor }}, INTERVAL {{ lookback_days }} DAY))
            AND trip_start_timestamp < TIMESTAMP(DATE_ADD({{ anchor }}, INTERVAL 1 DAY))
    {% else %}
        WHERE trip_start_timestamp < TIMESTAMP(DATE_ADD({{ anchor }}, INTERVAL 1 DAY))
    {% endif %}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY unique_key
        ORDER BY ingestion_time DESC
    ) = 1
),

points AS (
    SELECT
        pickup_latitude AS latitude,
        pickup_longitude AS longitude
    FROM dedup_source
    UNION DISTINCT
    SELECT
        dropoff_latitude,
        dropoff_longitude
    FROM dedup_source
),

geo AS (
    SELECT
        p.latitude,
        p.longitude,
        z.zip_code,
        z.city,
        z.county,
        z.state_name
    FROM points AS p
    LEFT JOIN {{ source('geo_us_boundaries', 'zip_codes') }} AS z
        ON ST_INTERSECTS(z.zip_code_geom, ST_GEOGPOINT(p.longitude, p.latitude))
    WHERE
        p.latitude IS NOT NULL
        AND p.longitude IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY CAST(p.latitude AS STRING), CAST(p.longitude AS STRING)
        ORDER BY z.zip_code
    ) = 1
)

SELECT
    s.*,
    pg.zip_code AS pickup_zip_code,
    pg.city AS pickup_city,
    pg.county AS pickup_county,
    pg.state_name AS pickup_state,
    dg.zip_code AS dropoff_zip_code,
    dg.city AS dropoff_city,
    dg.county AS dropoff_county,
    dg.state_name AS dropoff_state
FROM dedup_source AS s
LEFT JOIN geo AS pg
    ON
        s.pickup_latitude = pg.latitude
        AND s.pickup_longitude = pg.longitude
LEFT JOIN geo AS dg
    ON
        s.dropoff_latitude = dg.latitude
        AND s.dropoff_longitude = dg.longitude
