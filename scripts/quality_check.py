"""
quality_check.py — Data quality validation layer for the lakehouse pipeline.

Demonstrates:
  - Row count validation (source vs target)
  - Null detection on critical columns
  - Schema drift alerting (compare expected vs actual schema)
  - Delta Lake time travel for auditing
  - Statistical outlier checks
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable
import sys

DELTA_RAW = "/opt/delta-lake/raw/yellow_taxi"
DELTA_CLEAN = "/opt/delta-lake/clean/yellow_taxi"
DELTA_AGG = "/opt/delta-lake/aggregated/daily_revenue"

EXPECTED_CLEAN_COLUMNS = {
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "fare_amount", "pickup_date", "ingestion_ts", "fare_per_mile",
}


class QualityReport:
    def __init__(self):
        self.checks = []

    def add(self, name: str, passed: bool, detail: str = ""):
        status = "✅ PASS" if passed else "❌ FAIL"
        self.checks.append((name, passed, detail))
        print(f"  {status}  {name}  {detail}")

    @property
    def all_passed(self) -> bool:
        return all(p for _, p, _ in self.checks)

    def summary(self):
        total = len(self.checks)
        passed = sum(1 for _, p, _ in self.checks if p)
        failed = total - passed
        print(f"\n{'='*60}")
        print(f"  Quality Report: {passed}/{total} passed, {failed} failed")
        print(f"{'='*60}")


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("LakehouseQualityCheck")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def run_checks(spark: SparkSession) -> QualityReport:
    report = QualityReport()

    # ── 1. Row count: raw should be >= clean (cleaning removes rows) ──
    raw_count = spark.read.format("delta").load(DELTA_RAW).count()
    clean_count = spark.read.format("delta").load(DELTA_CLEAN).count()
    report.add(
        "Row count (raw >= clean)",
        raw_count >= clean_count,
        f"raw={raw_count:,}  clean={clean_count:,}",
    )

    # ── 2. No negative fares in clean layer ──
    df_clean = spark.read.format("delta").load(DELTA_CLEAN)
    neg_fares = df_clean.filter(F.col("fare_amount") <= 0).count()
    report.add("No negative fares", neg_fares == 0, f"found={neg_fares}")

    # ── 3. Null check on critical columns ──
    critical_cols = ["PULocationID", "DOLocationID", "fare_amount", "trip_distance"]
    for col_name in critical_cols:
        null_count = df_clean.filter(F.col(col_name).isNull()).count()
        report.add(f"No nulls in {col_name}", null_count == 0, f"nulls={null_count}")

    # ── 4. Schema drift detection ──
    actual_cols = set(df_clean.columns)
    missing = EXPECTED_CLEAN_COLUMNS - actual_cols
    extra = actual_cols - EXPECTED_CLEAN_COLUMNS
    schema_ok = len(missing) == 0
    detail = ""
    if missing:
        detail += f"missing={missing} "
    if extra:
        detail += f"extra={extra}"
    report.add("Schema drift check", schema_ok, detail.strip())

    # ── 5. Aggregation sanity: total fare should be positive ──
    df_agg = spark.read.format("delta").load(DELTA_AGG)
    neg_agg = df_agg.filter(F.col("total_fare") <= 0).count()
    report.add("Aggregated fares positive", neg_agg == 0, f"negative={neg_agg}")

    # ── 6. Statistical outlier check: avg fare per mile ──
    stats = df_clean.select(
        F.mean("fare_per_mile").alias("mean"),
        F.stddev("fare_per_mile").alias("std"),
    ).first()
    upper_bound = stats["mean"] + 3 * stats["std"]
    outliers = df_clean.filter(F.col("fare_per_mile") > upper_bound).count()
    pct = (outliers / clean_count) * 100 if clean_count > 0 else 0
    report.add(
        "Outliers < 5% of data",
        pct < 5,
        f"outliers={outliers:,} ({pct:.2f}%)",
    )

    # ── 7. Delta Lake time travel: verify history exists ──
    dt = DeltaTable.forPath(spark, DELTA_CLEAN)
    history_count = dt.history().count()
    report.add(
        "Delta history available",
        history_count >= 1,
        f"versions={history_count}",
    )

    return report


if __name__ == "__main__":
    spark = get_spark()
    print("\n🔍 Running Data Quality Checks ...\n")
    report = run_checks(spark)
    report.summary()
    spark.stop()

    if not report.all_passed:
        sys.exit(1)
