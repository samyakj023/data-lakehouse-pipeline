"""
ingest.py — Download NYC Yellow Taxi trip data and write to Delta Lake format.

Uses a small parquet slice (~1M rows) so it runs fast locally.
Demonstrates: schema definition, partitioned Delta writes, overwrite semantics.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, LongType
)
import os
import urllib.request

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DATA_DIR = "/opt/data"
DELTA_RAW = "/opt/delta-lake/raw/yellow_taxi"
PARQUET_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_2023-01.parquet"
)
PARQUET_PATH = os.path.join(DATA_DIR, "yellow_tripdata_2023-01.parquet")


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("LakehouseIngest")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def download_dataset():
    """Download the parquet file if it doesn't already exist."""
    os.makedirs(DATA_DIR, exist_ok=True)
    if not os.path.exists(PARQUET_PATH):
        print(f"⬇  Downloading dataset to {PARQUET_PATH} ...")
        urllib.request.urlretrieve(PARQUET_URL, PARQUET_PATH)
        print("✅ Download complete.")
    else:
        print("📂 Dataset already present, skipping download.")


def ingest(spark: SparkSession):
    """Read raw parquet, add metadata columns, write as partitioned Delta."""
    df = spark.read.parquet(PARQUET_PATH)

    # Add ingestion metadata
    df = (
        df
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    )

    print(f"📊 Ingesting {df.count():,} rows into Delta Lake ...")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("pickup_date")
        .save(DELTA_RAW)
    )

    print(f"✅ Raw Delta table written to {DELTA_RAW}")
    print(f"   Partitions: {len(os.listdir(DELTA_RAW)) - 1}")  # minus _delta_log


if __name__ == "__main__":
    download_dataset()
    spark = get_spark()
    ingest(spark)
    spark.stop()
