SHOW tables in nyc_taxi_db;

describe nyc_taxi_db.yellow_taxi;

select *
from nyc_taxi_db.yellow_taxi
limit 10;

select *
from nyc_taxi_db.taxi_zone
limit 10;

select count(*) as total_zone
from nyc_taxi_db.taxi_zone;

-- To find missing values 
select 
count(*) as total_records,
count(borough) as borough_present,
count(zone) as zone_present,
count(service_zone) as service_zone_present
from nyc_taxi_db.taxi_zone;


select
pulocationid,
count(*) as total_pickups
from nyc_taxi_db.yellow_taxi
group by pulocationid
order by total_pickups desc
limit 10;

SELECT
    t.pulocationid,
    z.Borough,
    z.Zone,
    z.service_zone,
    COUNT(*) AS total_pickups
FROM nyc_taxi_db.yellow_taxi t
LEFT JOIN nyc_taxi_db.taxi_zone z
    ON t.pulocationid = z.LocationID
GROUP BY
    t.pulocationid,
    z.Borough,
    z.Zone,
    z.service_zone
ORDER BY total_pickups DESC
LIMIT 10;
-- total trip_distance
SELECT COUNT(*) AS total_trips
FROM nyc_taxi_db.yellow_taxi;

-- total zones
SELECT COUNT(*) AS total_zones
FROM nyc_taxi_db.taxi_zone;

-- Missing cases, NULL values and invalid records

SELECT
    COUNT(*) AS total_records,

    -- Missing values
    COUNT_IF(fare_amount IS NULL)
        AS missing_fare_amount,

    COUNT_IF(total_amount IS NULL)
        AS missing_total_amount,

    COUNT_IF(PULocationID IS NULL)
        AS missing_pickup_location,

    COUNT_IF(DOLocationID IS NULL)
        AS missing_dropoff_location,

    -- Invalid values
    COUNT_IF(trip_distance <= 0)
        AS invalid_trip_distance,

    COUNT_IF(fare_amount < 0)
        AS negative_fare,

    COUNT_IF(total_amount < 0)
        AS negative_total_amount,

    COUNT_IF(tpep_dropoff_datetime < tpep_pickup_datetime)
        AS invalid_trip_time

FROM nyc_taxi_db.yellow_taxi;
SELECT
    t.PULocationID,
    z.borough,
    z.zone,

    COUNT(*) AS total_pickups,

    ROUND(AVG(t.total_amount), 2)
        AS average_trip_amount

FROM nyc_taxi_db.yellow_taxi t

LEFT JOIN nyc_taxi_db.taxi_zone z
    ON CAST(t.PULocationID AS BIGINT) = z.locationid

GROUP BY
    t.PULocationID,
    z.borough,
    z.zone

ORDER BY total_pickups DESC

LIMIT 20;

SELECT

t.pulocationid,
COUNT(*) AS unmatched_trips

FROM nyc_taxi_db.yellow_taxi t

LEFT JOIN nyc_taxi_db.taxi_zone z

ON CAST(t.pulocationid AS BIGINT)

= z.locationid
WHERE z.locationid IS NULL

GROUP BY t.pulocationid

ORDER BY unmatched_trips DESC;
SHOW COLUMNS IN taxi_zone;
SELECT
    locationid,
    borough,
    zone,
    service_zone
FROM taxi_zone
ORDER BY locationid;
SHOW COLUMNS IN yellow_taxi;
SELECT DISTINCT
    CAST(date_format(tpep_pickup_datetime, '%Y%m%d') AS INTEGER) AS date_id,
    CAST(tpep_pickup_datetime AS DATE) AS full_date,
    day(tpep_pickup_datetime) AS day,
    month(tpep_pickup_datetime) AS month,
    date_format(tpep_pickup_datetime, '%M') AS month_name,
    quarter(tpep_pickup_datetime) AS quarter,
    year(tpep_pickup_datetime) AS year,
    date_format(tpep_pickup_datetime, '%W') AS day_name,
    CASE
        WHEN day_of_week(tpep_pickup_datetime) IN (6, 7)
        THEN true
        ELSE false
    END AS is_weekend
FROM yellow_taxi
WHERE tpep_pickup_datetime IS NOT NULL
ORDER BY date_id;
SELECT COUNT(*) AS total_trips
FROM yellow_taxi;
SELECT
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    pulocationid,
    dolocationid,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount
FROM yellow_taxi
LIMIT 10;
SELECT
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    pulocationid,
    dolocationid,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount
FROM yellow_taxi;
                     
