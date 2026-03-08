# Data Storage Cost and Query Performance Optimization Report

## Executive Summary

This report analyzes the impact of file format, compression, and partitioning on storage costs and query performance using NYC Yellow Taxi trip data. The benchmark framework tested multiple configurations and quantified trade-offs between storage footprint, write latency, and analytical query speed.

## Methodology

- **Dataset**: NYC Yellow Taxi trip data (5 years, ~500K–2M+ rows depending on sample)
- **Formats**: CSV (baseline), Parquet, ORC
- **Compression**: None, Snappy, Gzip, ZSTD (for columnar formats)
- **Partitioning**: Unpartitioned, year/month, RatecodeID
- **Queries**: Full scan, selective filters (partitioned/non-partitioned), GROUP BY (high/low cardinality)
- **Measurement**: 1 warmup + 5 measured runs per query, average reported

## Key Findings

### Storage Reduction

| Configuration | Storage (GB) | Reduction vs CSV |
|---------------|--------------|------------------|
| csv_none_unpartitioned | 0.0541 | 0.0% |
| parquet_snappy_unpartitioned | 0.0169 | 68.8% |
| parquet_snappy_year_month | 0.0146 | 72.9% |
| parquet_snappy_ratecode_id | 0.0170 | 68.6% |
| parquet_gzip_unpartitioned | 0.0112 | 79.2% |
| parquet_zstd_unpartitioned | 0.0108 | 80.0% |
| parquet_zstd_year_month | 0.0098 | 81.8% |
| orc_snappy_unpartitioned | 0.0149 | 72.4% |
| orc_gzip_unpartitioned | 0.0100 | 81.4% |
| orc_zstd_unpartitioned | 0.0100 | 81.6% |

Parquet and ORC with compression achieve significant size reduction versus raw CSV due to columnar layout and dictionary encoding. ZSTD typically yields the smallest files; Snappy trades some compression for faster write/read.

### Write Performance

ZSTD and Gzip compression increase write time compared to Snappy because they prioritize size over speed. Snappy offers a good balance. Partitioning adds overhead as data is split across directories.

### Query Performance

Partition pruning (e.g., filtering by year/month on partitioned data) dramatically reduces data scanned. Queries that align with partition columns can achieve 20x+ speedup versus unpartitioned scans. High-cardinality GROUP BY benefits from columnar formats; low-cardinality aggregations are less sensitive.

## Cost Model

Assumptions:
- Storage: $0.023/GB/month
- Compute: $5.00 per TB scanned

| Config | Est. Monthly Storage | Est. Cost per Full Scan |
|--------|----------------------|-------------------------|
| csv_none_unpartitioned | $0.0012 | $0.000264 |
| parquet_snappy_unpartitioned | $0.0004 | $0.000082 |
| parquet_snappy_year_month | $0.0003 | $0.000072 |
| parquet_snappy_ratecode_id | $0.0004 | $0.000083 |
| parquet_gzip_unpartitioned | $0.0003 | $0.000055 |
| parquet_zstd_unpartitioned | $0.0002 | $0.000053 |
| parquet_zstd_year_month | $0.0002 | $0.000048 |
| orc_snappy_unpartitioned | $0.0003 | $0.000073 |
| orc_gzip_unpartitioned | $0.0002 | $0.000049 |
| orc_zstd_unpartitioned | $0.0002 | $0.000049 |

## Recommendations

1. **Default choice**: Parquet + Snappy + year/month partitioning for time-series taxi data.
2. **Archive/cold storage**: Parquet + ZSTD for maximum storage savings.
3. **Low-latency analytics**: Ensure partition strategy matches common query filters (e.g., date range).
4. **Avoid** too many small files (e.g., partition by high-cardinality ID without controlling file size).

## Visualizations

See `results/` for:
- `storage_by_config.png` – Storage footprint comparison
- `write_time_by_config.png` – Write performance comparison
- `query_times_by_config.png` – Query execution times by configuration

## Reproducibility

Run the full pipeline:
```
python -m src.main --fresh
python scripts/generate_report.py
```

