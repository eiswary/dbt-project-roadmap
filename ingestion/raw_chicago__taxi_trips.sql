--Ran in bq gui.
--onetime to limit the query size everytime the table is called (else its ~72gb per call)
CREATE TABLE IF NOT EXISTS dwh_ingestion.raw_chicago__taxi_trips
PARTITION BY TIMESTAMP_TRUNC(trip_start_timestamp, DAY)
CLUSTER BY taxi_id
OPTIONS (require_partition_filter = TRUE)
AS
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
  payment_type, 
  company, 
  pickup_latitude, 
  pickup_longitude, 
  pickup_location, 
  dropoff_latitude, 
  dropoff_longitude,
  dropoff_location,
  CURRENT_TIMESTAMP() AS ingestion_time
FROM `bigquery-public-data.chicago_taxi_trips.taxi_trips`