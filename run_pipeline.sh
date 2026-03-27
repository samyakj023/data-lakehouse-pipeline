#!/bin/bash
# run_pipeline.sh — Execute the full lakehouse pipeline inside the Spark container.
#
# Usage:
#   podman-compose up -d
#   ./run_pipeline.sh

set -e

CONTAINER="lakehouse-spark"
SPARK_SUBMIT="/opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.1.0"

echo "============================================"
echo "  🏗  Data Lakehouse Pipeline"
echo "============================================"

echo ""
echo "▶ Step 1/3: Ingesting raw data into Delta Lake ..."
podman exec $CONTAINER $SPARK_SUBMIT /opt/scripts/ingest.py

echo ""
echo "▶ Step 2/3: Cleaning, aggregating & SCD-2 merge ..."
podman exec $CONTAINER $SPARK_SUBMIT /opt/scripts/transform.py

echo ""
echo "▶ Step 3/3: Running data quality checks ..."
podman exec $CONTAINER $SPARK_SUBMIT /opt/scripts/quality_check.py

echo ""
echo "============================================"
echo "  ✅  Pipeline complete!"
echo "============================================"
