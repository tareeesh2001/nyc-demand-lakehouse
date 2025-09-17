from pyspark.sql import SparkSession, functions as F
import os

# Params: lock to Jan 2023
YEAR  = 2023
MONTH = 1

BUCKET = os.getenv("S3_BUCKET", "nyc-lakehouse")
SRC    = f"s3a://{BUCKET}/bronze/tlc/year={YEAR}/month={MONTH:02d}/*.parquet"
DST    = f"s3a://{BUCKET}/silver/tlc/"

spark = (
    SparkSession.builder
    .appName("bronze_to_silver")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", True)
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", False)
    .config("spark.hadoop.fs.s3a.access.key", "minio")
    .config("spark.hadoop.fs.s3a.secret.key", "minio123")
    .getOrCreate()
)

print("[spark] Reading", SRC)
df = spark.read.parquet(SRC)

# Normalize
df = (
    df.withColumnRenamed("tpep_pickup_datetime", "pickup_ts")
      .withColumnRenamed("tpep_dropoff_datetime", "dropoff_ts")
      .withColumn("pickup_ts", F.to_timestamp("pickup_ts"))
      .withColumn("dropoff_ts", F.to_timestamp("dropoff_ts"))
      .withColumn("passenger_count", F.col("passenger_count").cast("int"))
      .withColumn("trip_distance", F.col("trip_distance").cast("double"))
      .withColumn("total_amount", F.col("total_amount").cast("double"))
      .withColumn("pickup_date", F.to_date("pickup_ts"))
)

# Date guardrails: keep only Jan 2023 and drop obviously bogus dates
df = df.filter((F.col("pickup_date") >= F.lit("2023-01-01")) & (F.col("pickup_date") <= F.lit("2023-01-31")))

# Basic cleaning
clean = (
    df.filter(F.col("trip_distance") > 0)
      .filter(F.col("trip_distance") <= 100)
      .filter(F.col("total_amount") >= 0)
)

print("[spark] Clean rows:", clean.count())
print("[spark] Writing", DST)

(clean
 .repartition(1)
 .write
 .mode("overwrite")
 .partitionBy("pickup_date")
 .parquet(DST))

print("[spark] Done.")
spark.stop()
