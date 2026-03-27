# Data Lakehouse Pipeline

An end-to-end batch data pipeline that processes NYC Yellow Taxi trip data through a **Medallion Architecture** (Bronze → Silver → Gold) using **PySpark** and **Delta Lake**. Features SCD Type-2 dimension tracking, automated data quality gates, and runs entirely in containers via Podman.

## Architecture

```
┌──────────────┐     ┌─────────────────────────────────────────────────────┐
│  NYC TLC     │     │           Podman Container (Spark 3.5)              │
│  Parquet     │────▶│                                                     │
│  Endpoint    │     │  ┌───────────┐  ┌──────────────┐  ┌─────────────┐  │
└──────────────┘     │  │ ingest.py │─▶│ transform.py │─▶│ quality_    │  │
                     │  │           │  │              │  │ check.py    │  │
                     │  └─────┬─────┘  └──┬───┬───┬──┘  └──┬───┬──┬──┘  │
                     │        │           │   │   │         │   │  │     │
                     │        ▼           ▼   │   ▼         ▼   │  ▼     │
                     │  ┌──────────┐ ┌──────┐ │ ┌──────┐ ┌──────────┐   │
                     │  │  Bronze  │ │Silver│ │ │ Gold │ │ Validate │   │
                     │  │  (Raw)   │ │(Clean│ │ │(Agg) │ │ All      │   │
                     │  └──────────┘ └──────┘ │ └──────┘ │ Layers   │   │
                     │                        ▼          └──────────┘   │
                     │                   ┌──────────┐                    │
                     │                   │Dimension │                    │
                     │                   │(SCD-2)   │                    │
                     │                   └──────────┘                    │
                     └─────────────────────────────────────────────────────┘
```

## Medallion Architecture

| Layer | Path | Description |
|-------|------|-------------|
| **Bronze** | `delta-lake/raw/` | Raw NYC taxi data + ingestion metadata. Immutable source of truth. |
| **Silver** | `delta-lake/clean/` | Cleaned data — nulls removed, outliers filtered, `fare_per_mile` derived. |
| **Gold** | `delta-lake/aggregated/` | Daily revenue metrics grouped by pickup zone. |
| **Dimension** | `delta-lake/dimensions/` | SCD Type-2 zone statistics with full historical tracking. |

## Tech Stack

- **Processing**: Apache Spark 3.5 (PySpark)
- **Storage Format**: Delta Lake 3.1 (ACID transactions, time travel, schema evolution)
- **Containerization**: Podman + podman-compose
- **Dataset**: NYC Yellow Taxi Trip Data (Jan 2023, ~3M rows)

## Key Features

- **Delta Lake MERGE** for atomic SCD Type-2 upserts (expire old records + insert new in one transaction)
- **Partition pruning** on `pickup_date` for efficient date-range queries
- **Schema evolution** via `autoMerge` — new columns added without rewriting existing data
- **Time travel** — query any previous version of a table via Delta's transaction log
- **Data quality gates** — 10 automated checks including row count invariants, null detection, schema drift, and statistical outlier analysis
- **Idempotent pipeline** — safe to re-run; overwrite semantics ensure consistent results

## Quick Start

### Prerequisites
- [Podman](https://podman.io/getting-started/installation) installed and running
- [podman-compose](https://github.com/containers/podman-compose) (`brew install podman-compose`)

### Run
```bash
# Start Spark container
cd data-lakehouse-pipeline
podman-compose up -d

# Execute the full pipeline
chmod +x run_pipeline.sh
./run_pipeline.sh

# Stop when done
podman-compose down
```

The pipeline downloads the dataset automatically on first run (~50MB).

## Pipeline Steps

1. **Ingest** (`ingest.py`) — Downloads NYC taxi parquet, adds `ingestion_ts` and `pickup_date` metadata, writes partitioned Bronze Delta table
2. **Transform** (`transform.py`) — Cleans invalid records (negative fares, zero distance, null zones), aggregates daily revenue by zone, performs SCD-2 merge on zone dimension
3. **Quality Check** (`quality_check.py`) — Validates row counts, null constraints, schema integrity, statistical bounds, and Delta version history. Exits non-zero on failure.

## Project Structure

```
data-lakehouse-pipeline/
├── podman-compose.yml       # Spark container environment
├── run_pipeline.sh          # One-command pipeline orchestrator
├── scripts/
│   ├── ingest.py            # Bronze layer — download + ingest
│   ├── transform.py         # Silver/Gold layers — clean, aggregate, SCD-2
│   └── quality_check.py     # Quality gates — 10 automated validations
├── data/                    # Downloaded parquet files (gitignored)
└── delta-lake/              # Delta Lake tables (gitignored)
    ├── raw/                 # Bronze
    ├── clean/               # Silver
    ├── aggregated/          # Gold
    └── dimensions/          # SCD-2 zone dimension
```

## Data Quality Checks

| # | Check | What it validates |
|---|-------|-------------------|
| 1 | Row count invariant | `raw_count >= clean_count` (cleaning only removes rows) |
| 2 | No negative fares | All `fare_amount > 0` in Silver |
| 3 | Null constraints | No nulls in `PULocationID`, `DOLocationID`, `fare_amount`, `trip_distance` |
| 4 | Schema drift | Actual columns match expected column set |
| 5 | Aggregation sanity | All `total_fare > 0` in Gold |
| 6 | Statistical outliers | `fare_per_mile` outliers (>3σ) are < 5% of data |
| 7 | Delta time travel | Version history exists (≥1 version) |

## Design Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Table format | Delta Lake over Iceberg/Hudi | Simplest local setup (single JAR, no catalog server), first-class MERGE API |
| Processing | Batch over streaming | Covers core DE patterns without Kafka/checkpointing complexity |
| Partitioning | By `pickup_date` | Aligns with query patterns, ~31 partitions/month avoids small-file problem |
| Dimension tracking | SCD Type-2 | Preserves full history with `effective_date`/`end_date`/`is_current` flags |
| Containerization | Podman | Daemonless, rootless, Docker-compatible CLI |
