

CREATE TABLE dim_date (
    date_id INT PRIMARY KEY,
    full_date DATE NOT NULL,
    day INT,
    month INT,
    month_name VARCHAR(20),
    quarter INT,
    year INT,
    day_name VARCHAR(20),
    is_weekend BOOLEAN
);

CREATE TABLE dim_location (
    location_key SERIAL PRIMARY KEY,
    location_id INT UNIQUE NOT NULL,
    borough VARCHAR(50),
    zone VARCHAR(100),
    service_zone VARCHAR(50)
);

CREATE TABLE dim_payment (
    payment_key SERIAL PRIMARY KEY,
    payment_type_code INT UNIQUE NOT NULL,
    payment_type_name VARCHAR(50)
);

CREATE TABLE fact_trips (
    trip_id BIGSERIAL PRIMARY KEY,

    pickup_date_id INT,
    pickup_location_key INT,
    dropoff_location_key INT,
    payment_key INT,

    pickup_datetime TIMESTAMP NOT NULL,
    dropoff_datetime TIMESTAMP,

    passenger_count INT,
    trip_distance NUMERIC(10,2),
    fare_amount NUMERIC(10,2),
    tip_amount NUMERIC(10,2),
    total_amount NUMERIC(10,2),

    CONSTRAINT fk_pickup_date
        FOREIGN KEY (pickup_date_id)
        REFERENCES dim_date(date_id),

    CONSTRAINT fk_pickup_location
        FOREIGN KEY (pickup_location_key)
        REFERENCES dim_location(location_key),

    CONSTRAINT fk_dropoff_location
        FOREIGN KEY (dropoff_location_key)
        REFERENCES dim_location(location_key),

    CONSTRAINT fk_payment
        FOREIGN KEY (payment_key)
        REFERENCES dim_payment(payment_key)
);

INSERT INTO dim_payment (payment_type_code, payment_type_name)
VALUES
(1, 'Credit Card'),
(2, 'Cash'),
(3, 'No Charge'),
(4, 'Dispute'),
(5, 'Unknown'),
(6, 'Voided Trip')
ON CONFLICT (payment_type_code) DO NOTHING;
SELECT * FROM dim_payment;
SELECT * FROM dim_location
ORDER BY location_id;
SELECT COUNT(*) FROM dim_date;
CREATE TABLE staging_trips (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    passenger_count INT,
    trip_distance NUMERIC(10,2),
    pulocationid INT,
    dolocationid INT,
    payment_type INT,
    fare_amount NUMERIC(10,2),
    tip_amount NUMERIC(10,2),
    total_amount NUMERIC(10,2)
);
SELECT COUNT(*) AS total_records
FROM staging_trips;
INSERT INTO fact_trips (
    pickup_date_id,
    pickup_location_key,
    dropoff_location_key,
    payment_key,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount
)
SELECT
    d.date_id,
    pl.location_key,
    dl.location_key,
    p.payment_key,
    s.pickup_datetime,
    s.dropoff_datetime,
    s.passenger_count,
    s.trip_distance,
    s.fare_amount,
    s.tip_amount,
    s.total_amount
FROM staging_trips s
LEFT JOIN dim_date d
    ON d.full_date = s.pickup_datetime::DATE
LEFT JOIN dim_location pl
    ON pl.location_id = s.pulocationid
LEFT JOIN dim_location dl
    ON dl.location_id = s.dolocationid
LEFT JOIN dim_payment p
    ON p.payment_type_code = s.payment_type
WHERE s.pickup_datetime IS NOT NULL;
SELECT
    full_date,
    COUNT(*) AS duplicate_count
FROM dim_date
GROUP BY full_date
HAVING COUNT(*) > 1;
SELECT
    (SELECT COUNT(*) FROM staging_trips) AS staging_count,
    (SELECT COUNT(*) FROM fact_trips) AS fact_count;
SELECT
    COUNT(*) AS joined_records,
    COUNT(DISTINCT s.ctid) AS unique_staging_records
FROM staging_trips s
LEFT JOIN dim_date d
    ON d.full_date = s.pickup_datetime::DATE
LEFT JOIN dim_location pl
    ON pl.location_id = s.pulocationid
LEFT JOIN dim_location dl
    ON dl.location_id = s.dolocationid
LEFT JOIN dim_payment p
    ON p.payment_type_code = s.payment_type;
SELECT COUNT(*) AS staging_total
FROM staging_trips;
SELECT 'staging_trips' AS table_name, COUNT(*) AS total_records
FROM staging_trips

UNION ALL

SELECT 'fact_trips', COUNT(*)
FROM fact_trips;
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT (
        pickup_datetime,
        dropoff_datetime,
        pulocationid,
        dolocationid,
        trip_distance,
        fare_amount,
        total_amount
    )) AS unique_trips
FROM staging_trips;
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT (
        pickup_datetime,
        dropoff_datetime,
        passenger_count,
        trip_distance,
        pulocationid,
        dolocationid,
        payment_type,
        fare_amount,
        tip_amount,
        total_amount
    )) AS unique_rows
FROM staging_trips;
CREATE TABLE staging_trips_backup AS
TABLE staging_trips;

CREATE TABLE fact_trips_backup AS
TABLE fact_trips;
CREATE TABLE staging_trips_clean AS
SELECT DISTINCT
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    pulocationid,
    dolocationid,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount
FROM staging_trips;
select count(*) as total from staging_trips_clean;
BEGIN;

TRUNCATE TABLE fact_trips RESTART IDENTITY;

INSERT INTO fact_trips (
    pickup_date_id,
    pickup_location_key,
    dropoff_location_key,
    payment_key,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount
)
SELECT
    d.date_id,
    pl.location_key,
    dl.location_key,
    p.payment_key,
    s.pickup_datetime,
    s.dropoff_datetime,
    s.passenger_count,
    s.trip_distance,
    s.fare_amount,
    s.tip_amount,
    s.total_amount
FROM staging_trips_clean s
LEFT JOIN dim_date d
    ON d.full_date = s.pickup_datetime::DATE
LEFT JOIN dim_location pl
    ON pl.location_id = s.pulocationid
LEFT JOIN dim_location dl
    ON dl.location_id = s.dolocationid
LEFT JOIN dim_payment p
    ON p.payment_type_code = s.payment_type
WHERE s.pickup_datetime IS NOT NULL;

COMMIT;
select count(*) as total_fact_trips from fact_trips;

