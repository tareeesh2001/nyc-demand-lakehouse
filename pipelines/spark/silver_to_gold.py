from pyspark.sql import SparkSession, functions as F
import os

BUCKET = os.getenv("S3_BUCKET", "nyc-lakehouse")
SRC    = f"s3a://{BUCKET}/silver/tlc/"
DST    = f"s3a://{BUCKET}/gold/daily_metrics/"

spark = (
    SparkSession.builder
    .appName("silver_to_gold_daily_metrics")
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

# Keep Jan 2023 only (matches what we wrote to silver)
df = df.filter((F.col("pickup_date") >= F.lit("2023-01-01")) & (F.col("pickup_date") <= F.lit("2023-01-31")))

metrics = (
    df.groupBy("pickup_date")
      .agg(
          F.count("*").alias("trips"),
          F.avg("trip_distance").alias("avg_trip_distance"),
          F.avg("total_amount").alias("avg_total_amount"),
          F.sum((F.col("total_amount") == 0).cast("int")).alias("free_trips")
      )
      .orderBy("pickup_date")
)

print("[spark] Writing", DST)
(metrics
    .repartition(1)
    .write.mode("overwrite")
    .partitionBy("pickup_date")
    .parquet(DST))

print("[spark] Done.")
spark.stop()
