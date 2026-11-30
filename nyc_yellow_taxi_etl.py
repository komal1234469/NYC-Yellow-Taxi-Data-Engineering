
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast


# ==================================================
# 1. GLUE JOB INITIALIZATION
# ==================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print("Starting NYC Yellow Taxi ETL Job...")


# ==================================================
# 2. S3 BUCKET CONFIGURATION
# ==================================================

BUCKET = "s3://taxi-data-buckets"

RAW_TRIPS_PATH = f"{BUCKET}/raw/yellow-taxi/"
RAW_ZONES_PATH = f"{BUCKET}/raw/taxi-zone/"

CURATED_PATH = f"{BUCKET}/curated/yellow-taxi/"
WASTE_PATH = f"{BUCKET}/waste/yellow-taxi/"

print("Raw Trips Path:", RAW_TRIPS_PATH)
print("Raw Zones Path:", RAW_ZONES_PATH)
print("Curated Path:", CURATED_PATH)
print("Waste Path:", WASTE_PATH)


# ==================================================
# 3. READ RAW YELLOW TAXI DATA
# ==================================================

print("Reading Yellow Taxi Parquet data...")

trips = spark.read.parquet(RAW_TRIPS_PATH)

print("Reading Taxi Zone CSV data...")

zones = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(RAW_ZONES_PATH)
)


# ==================================================
# 4. VALIDATE REQUIRED COLUMNS
# ==================================================

required_columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "total_amount"
]

missing_columns = [
    col for col in required_columns
    if col not in trips.columns
]

if missing_columns:
    raise Exception(
        f"Missing required columns: {missing_columns}"
    )

print("Required columns validation successful.")


# ==================================================
# 5. DATA TYPE CONVERSION
# ==================================================

trips = (
    trips
    .withColumn(
        "tpep_pickup_datetime",
        F.to_timestamp("tpep_pickup_datetime")
    )
    .withColumn(
        "tpep_dropoff_datetime",
        F.to_timestamp("tpep_dropoff_datetime")
    )
    .withColumn(
        "trip_distance",
        F.col("trip_distance").cast("double")
    )
    .withColumn(
        "fare_amount",
        F.col("fare_amount").cast("double")
    )
    .withColumn(
        "total_amount",
        F.col("total_amount").cast("double")
    )
    .withColumn(
        "PULocationID",
        F.col("PULocationID").cast("int")
    )
    .withColumn(
        "DOLocationID",
        F.col("DOLocationID").cast("int")
    )
)


# ==================================================
# 6. DATA QUALITY CHECKS
# ==================================================

trips = trips.withColumn(
    "reject_reason",
    F.concat_ws(
        ",",
        F.when(
            F.col("tpep_pickup_datetime").isNull(),
            F.lit("missing_pickup_datetime")
        ),
        F.when(
            F.col("tpep_dropoff_datetime").isNull(),
            F.lit("missing_dropoff_datetime")
        ),
        F.when(
            F.col("tpep_pickup_datetime") >
            F.col("tpep_dropoff_datetime"),
            F.lit("pickup_after_dropoff")
        ),
        F.when(
            F.col("trip_distance").isNull() |
            (F.col("trip_distance") < 0),
            F.lit("invalid_trip_distance")
        )
    )
)


# ==================================================
# 7. SPLIT VALID AND REJECTED RECORDS
# ==================================================

valid_trips = (
    trips
    .filter(F.col("reject_reason") == "")
    .drop("reject_reason")
)

rejected_trips = trips.filter(
    F.col("reject_reason") != ""
)

print("Data quality checks completed.")


# ==================================================
# 8. PREPARE PICKUP AND DROPOFF ZONES
# ==================================================

pickup_zones = zones.select(
    F.col("LocationID").cast("int").alias("PULocationID"),
    F.col("Borough").alias("PU_Borough"),
    F.col("Zone").alias("PU_Zone"),
    F.col("service_zone").alias("PU_service_zone")
)

dropoff_zones = zones.select(
    F.col("LocationID").cast("int").alias("DOLocationID"),
    F.col("Borough").alias("DO_Borough"),
    F.col("Zone").alias("DO_Zone"),
    F.col("service_zone").alias("DO_service_zone")
)


# ==================================================
# 9. JOIN TAXI ZONE DATA
# ==================================================

print("Joining pickup and dropoff zones...")

enriched_trips = (
    valid_trips
    .join(
        broadcast(pickup_zones),
        on="PULocationID",
        how="left"
    )
    .join(
        broadcast(dropoff_zones),
        on="DOLocationID",
        how="left"
    )
)


# ==================================================
# 10. ADD DERIVED COLUMNS
# ==================================================

enriched_trips = (
    enriched_trips
    .withColumn(
        "pickup_year",
        F.year("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_month",
        F.month("tpep_pickup_datetime")
    )
    .withColumn(
        "trip_duration_minutes",
        (
            F.unix_timestamp("tpep_dropoff_datetime")
            - F.unix_timestamp("tpep_pickup_datetime")
        ) / 60
    )
)


# ==================================================
# 11. WRITE CURATED DATA TO S3
# ==================================================

print("Writing curated data...")

(
    enriched_trips
    .write
    .mode("overwrite")
    .partitionBy("pickup_year", "pickup_month")
    .parquet(CURATED_PATH)
)

print("Curated data written successfully.")


# ==================================================
# 12. WRITE REJECTED DATA TO S3
# ==================================================

print("Writing rejected data...")

(
    rejected_trips
    .write
    .mode("overwrite")
    .parquet(WASTE_PATH)
)

print("Rejected data written successfully.")


# ==================================================
# 13. JOB SUMMARY
# ==================================================

total_records = trips.count()
valid_records = valid_trips.count()
rejected_records = rejected_trips.count()

print("====================================")
print("NYC YELLOW TAXI ETL JOB SUMMARY")
print("====================================")

print("Total Records:", total_records)
print("Valid Records:", valid_records)
print("Rejected Records:", rejected_records)

print("Curated Output:", CURATED_PATH)
print("Waste Output:", WASTE_PATH)

print("NYC Yellow Taxi ETL completed successfully!")


# ==================================================
# 14. COMMIT GLUE JOB
# ==================================================

job.commit()

print("Glue Job committed successfully.")
