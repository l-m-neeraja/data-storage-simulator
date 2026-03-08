"""Benchmarking module - runs experiments and collects metrics."""

import gc
import json
import time
import logging
from pathlib import Path
from typing import Any

import duckdb

from .queries import get_queries_for_partition_strategy
from .data_transformation import (
    transform_and_write,
    get_storage_size_bytes,
)

logger = logging.getLogger(__name__)


def resolve_data_path(target_base: Path, experiment: dict) -> Path:
    """Resolve the path to processed data for an experiment."""
    fmt = experiment.get("format", "parquet")
    comp = experiment.get("compression", "none")
    part = experiment.get("partition_strategy", "unpartitioned")
    size_mb = experiment.get("target_file_size_mb", 0)
    return Path(target_base) / f"{fmt}_{comp}_{part}_{size_mb}mb"


def run_query_duckdb(query_sql: str, data_path: Path, format: str) -> float:
    """Execute query against data using DuckDB. Returns execution time in seconds."""
    data_path = Path(data_path)
    if not data_path.exists():
        raise FileNotFoundError(f"Data path does not exist: {data_path}")

    files = list(data_path.rglob("*.parquet")) or list(data_path.rglob("*.orc")) or list(data_path.rglob("*.csv"))
    if not files:
        raise FileNotFoundError(f"No data files found in {data_path}")

    conn = duckdb.connect(":memory:")
    try:
        pattern = str(data_path / "**" / "*.parquet") if format == "parquet" else str(data_path / "**" / "*.orc")
        if format == "csv":
            pattern = str(data_path / "**" / "*.csv")
        conn.execute(f"CREATE TABLE data AS SELECT * FROM read_parquet('{pattern}')")
    except Exception:
        try:
            pattern = str(data_path / "**" / "*.orc")
            conn.execute(f"CREATE TABLE data AS SELECT * FROM read_parquet('{pattern}')")
        except Exception:
            try:
                pattern = str(data_path / "**" / "*.csv")
                conn.execute(f"CREATE TABLE data AS SELECT * FROM read_csv_auto('{pattern}')")
            except Exception as e:
                conn.close()
                raise e

    # Support ORC - DuckDB reads ORC
    try:
        conn.execute("SELECT 1")
    except Exception:
        pass

    # Actually use glob to find files
    parquet_files = list(data_path.rglob("*.parquet"))
    orc_files = list(data_path.rglob("*.orc"))
    csv_files = list(data_path.rglob("*.csv"))
    conn.execute("DROP TABLE IF EXISTS data")
    if parquet_files:
        paths = [str(f) for f in parquet_files]
        conn.execute(f"CREATE TABLE data AS SELECT * FROM read_parquet({paths})")
    elif orc_files:
        paths = [str(f) for f in orc_files]
        conn.execute(f"CREATE TABLE data AS SELECT * FROM read_csv_auto(?)", [paths])
        try:
            conn.execute("INSTALL orc; LOAD orc;")
            conn.execute(f"CREATE TABLE data AS SELECT * FROM read_orc({paths})")
        except Exception:
            conn.execute(f"CREATE TABLE data AS SELECT * FROM read_parquet({paths})")
    else:
        paths = [str(f) for f in csv_files]
        conn.execute(f"CREATE TABLE data AS SELECT * FROM read_csv_auto({paths})")

    start = time.perf_counter()
    conn.execute(query_sql)
    conn.fetchall()
    elapsed = time.perf_counter() - start
    conn.close()
    return elapsed


def run_query_simple(query_sql: str, data_path: Path, format: str) -> float:
    """Execute query using DuckDB. For ORC, loads via PyArrow (DuckDB ORC ext unavailable on Windows)."""
    import polars as pol

    data_path = Path(data_path)
    parquet_files = list(data_path.rglob("*.parquet"))
    orc_files = list(data_path.rglob("*.orc"))
    csv_files = list(data_path.rglob("*.csv"))
    files = parquet_files or orc_files or csv_files
    if not files:
        raise FileNotFoundError(f"No data files in {data_path}")

    conn = duckdb.connect(":memory:")
    paths = [str(f).replace("\\", "/") for f in files]
    ext = files[0].suffix

    if ext == ".orc":
        # DuckDB ORC extension may be unavailable on Windows; use PyArrow to load
        try:
            import pyarrow.orc as pa_orc
            tables = [pa_orc.read_table(p) for p in paths]
            if len(tables) == 1:
                df = pol.from_arrow(tables[0])
            else:
                import pyarrow as pa
                df = pol.from_arrow(pa.concat_tables(tables))
            conn.register("data", df)
        except Exception:
            try:
                conn.execute("INSTALL orc; LOAD orc;")
                conn.execute("CREATE TABLE data AS SELECT * FROM read_orc(?)", [paths])
            except Exception:
                raise
    elif ext == ".parquet":
        conn.execute("CREATE TABLE data AS SELECT * FROM read_parquet(?)", [paths])
    else:
        conn.execute("CREATE TABLE data AS SELECT * FROM read_csv_auto(?)", [paths])

    start = time.perf_counter()
    conn.execute(query_sql)
    conn.fetchall()
    elapsed = time.perf_counter() - start
    conn.close()
    return elapsed


def run_benchmark(
    source_path: str,
    target_base: Path,
    experiment: dict,
    dataset_name: str,
    warmup_runs: int = 1,
    measured_runs: int = 5,
) -> dict[str, Any]:
    """Run full benchmark for one experiment configuration."""
    target_base = Path(target_base)
    data_path = resolve_data_path(target_base, experiment)
    format = experiment.get("format", "parquet")
    partition_strategy = experiment.get("partition_strategy", "unpartitioned")

    # Transform and write
    write_time = transform_and_write(
        source_path=source_path,
        target_path=data_path,
        format=format,
        compression=experiment.get("compression", "none") if format != "csv" else "none",
        partition_strategy=partition_strategy,
        target_file_size_mb=experiment.get("target_file_size_mb", 0),
        dataset_name=dataset_name,
    )

    storage_bytes = get_storage_size_bytes(data_path)

    # Run queries
    queries = get_queries_for_partition_strategy(partition_strategy)
    query_times = {}
    for q in queries:
        times = []
        for run in range(warmup_runs + measured_runs):
            gc.collect()
            try:
                t = run_query_simple(q["sql"], data_path, format)
                if run >= warmup_runs:
                    times.append(t)
            except Exception as e:
                logger.warning("Query %s failed: %s", q["id"], e)
                break
        if times:
            query_times[q["id"]] = sum(times) / len(times)

    return {
        "dataset": dataset_name,
        "format": format,
        "compression": experiment.get("compression", "none"),
        "partition_strategy": partition_strategy,
        "target_file_size_mb": experiment.get("target_file_size_mb", 0),
        "storage_bytes": storage_bytes,
        "storage_gb": storage_bytes / (1024**3),
        "write_time_sec": write_time,
        "query_times": query_times,
    }
