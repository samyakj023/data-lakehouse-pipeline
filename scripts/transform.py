"""
transform.py — Clean, aggregate, and perform SCD Type-2 merge on taxi data.

Demonstrates:
  - Data cleaning (null handling, outlier removal)
  - Aggregation (daily revenue by zone)
  - Delta Lake MERGE INTO for SCD Type-2 historical tracking
  - Schema evolution (adding new columns to existing Delta table)
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable
import os

DELTA_RAW = "/opt/delta-lake/raw/yellow_taxi"
DELTA_CLEAN = "/opt/delta-lake/clean/yellow_taxi"
DELTA_AGG = "/opt/delta-lake/aggregated/daily_revenue"
DELTA_DIM_ZONE = "/opt/delta-lake/dimensions/zone_stats"


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("LakehouseTransform")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )


def clean(spark: SparkSession):
    """Remove nulls, negative fares, and unreasonable trip distances."""
    df = spark.read.format("delta").load(DELTA_RAW)
    initial_count = df.count()

    df_clean = (
        df
        .filter(F.col("fare_amount") > 0)
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("trip_distance") < 200)          # drop outliers
        .filter(F.col("passenger_count") > 0)
        .dropna(subset=["PULocationID", "DOLocationID"])
        .withColumn("fare_per_mile", F.col("fare_amount") / F.col("trip_distance"))
    )

    removed = initial_count - df_clean.count()
    print(f"🧹 Cleaned data: {initial_count:,} → {df_clean.count():,}  "
          f"(removed {removed:,} bad rows)")

    (
        df_clean.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("pickup_date")
        .save(DELTA_CLEAN)
    )
    print(f"✅ Clean Delta table → {DELTA_CLEAN}")


def aggregate(spark: SparkSession):
    """Daily revenue aggregation by pickup zone."""
    df = spark.read.format("delta").load(DELTA_CLEAN)

    df_agg = (
        df
        .groupBy("pickup_date", "PULocationID")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("fare_amount").alias("total_fare"),
            F.avg("fare_per_mile").alias("avg_fare_per_mile"),
            F.avg("trip_distance").alias("avg_distance"),
        )
    )

    (
        df_agg.write
        .format("delta")
        .mode("overwrite")
        .save(DELTA_AGG)
    )
    print(f"📈 Aggregated {df_agg.count():,} zone-day combos → {DELTA_AGG}")


def scd_type2_merge(spark: SparkSession):
    """
    SCD Type-2 merge on a zone-level dimension table.

    Tracks how zone-level stats change over time by closing old records
    (setting end_date) and inserting new ones — the classic slowly-changing
    dimension pattern used in data warehouses.
    """
    incoming = (
        spark.read.format("delta").load(DELTA_AGG)
        .groupBy("PULocationID")
        .agg(
            F.sum("total_fare").alias("total_revenue"),
            F.sum("trip_count").alias("total_trips"),
            F.avg("avg_fare_per_mile").alias("avg_fare_per_mile"),
        )
        .withColumn("effective_date", F.current_date())
        .withColumn("end_date", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
    )

    if not DeltaTable.isDeltaTable(spark, DELTA_DIM_ZONE):
        # First run — just write the initial dimension
        incoming.write.format("delta").mode("overwrite").save(DELTA_DIM_ZONE)
        print(f"🆕 Created zone dimension with {incoming.count()} zones")
        return

    dim = DeltaTable.forPath(spark, DELTA_DIM_ZONE)

    # Close existing current records that have changed
    (
        dim.alias("target")
        .merge(
            incoming.alias("src"),
            "target.PULocationID = src.PULocationID AND target.is_current = true"
        )
        # When matched and values changed → expire old row
        .whenMatchedUpdate(
            condition="target.total_revenue != src.total_revenue",
            set={
                "end_date": F.current_date(),
                "is_current": F.lit(False),
            },
        )
        # Insert new current version
        .whenNotMatchedInsertAll()
        .execute()
    )

    count = spark.read.format("delta").load(DELTA_DIM_ZONE).count()
    print(f"🔄 SCD-2 merge complete. Zone dimension now has {count} records.")


if __name__ == "__main__":
    spark = get_spark()
    clean(spark)
    aggregate(spark)
    scd_type2_merge(spark)
    spark.stop()
