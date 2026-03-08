# Data Storage Optimization Simulator

A config-driven benchmark framework that measures how file format, compression, and partitioning affect storage size and query speed on NYC Taxi trip data. Built around Polars, DuckDB, and PyArrow so it runs locally without Spark or cloud services.

## Quick Start

```bash
pip install -r requirements.txt
python scripts/download_data.py --sample    # Generate 500K-row sample (~30 sec)
python -m src.main --fresh                  # Run benchmarks (~2–3 min)
python scripts/generate_report.py           # Build REPORT.md
```

## Layout

```
config.yaml         # Define experiments (formats, compression, partitions)
src/
  data_ingestion.py       # Download/generate NYC Taxi + Reddit samples
  data_transformation.py  # Write Parquet, ORC, CSV with partitioning
  benchmarking.py         # Run experiments, collect metrics
  queries.py              # Analytical query definitions
  main.py                 # Orchestrator
scripts/
  download_data.py
  generate_report.py
results/
  benchmarks.csv          # Output metrics
  *.png                  # Charts
REPORT.md                # Generated analysis
```

## Configuration

`config.yaml` drives which combinations get tested. Example:

```yaml
experiments:
  - format: parquet
    compression: zstd
    partition_strategy: year_month
    target_file_size_mb: 256
```

Supported values:
- **format**: csv, parquet, orc
- **compression** (parquet/orc): snappy, gzip, zstd
- **partition_strategy**: unpartitioned, year_month, ratecode_id

Add or remove experiment blocks without touching the code.

## Data

- **NYC Taxi**: Yellow trip data. The download script tries the official TLC URLs first. If that fails, `--sample` builds synthetic data with the same schema (500K rows by default).
- **Reddit**: Sample generator included; full Pushshift ingest needs manual setup since the public API changed.

## ORC on Windows

ORC write uses PyArrow and needs an IANA timezone database. Install `tzdata` and the framework sets `TZDIR` for you. If ORC writes still fail, you may need to run under WSL or Docker.

DuckDB’s ORC extension is unavailable on Windows, so ORC query benchmarking loads files via PyArrow and runs queries through DuckDB on the in-memory DataFrame.

## Queries

Five analytical queries are run per configuration:

1. Full table scan (COUNT)
2. Filter on non-partitioned column (PULocationID)
3. Filter on partition columns (year/month or RatecodeID)
4. GROUP BY high-cardinality (PULocationID)
5. GROUP BY low-cardinality (RatecodeID)

Each query gets 1 warmup + 5 timed runs; the average is stored.

## Cost Model

The report uses:

- Storage: $0.023/GB/month
- Compute: $5.00 per TB scanned

You can override these in `config.yaml` under `cost_model`.

## Reproducibility

Use `--fresh` to clear previous processed data before re-running benchmarks. Results go to `results/benchmarks.csv` and `results/benchmarks.json`.
