"""Data transformation - format conversion, compression, partitioning, file sizing."""

import shutil
import time
import logging
from pathlib import Path
from typing import Any

import polars as pol

logger = logging.getLogger(__name__)

# Map config compression names to Polars/DuckDB codec names
COMPRESSION_MAP = {"none": None, "snappy": "snappy", "gzip": "gzip", "zstd": "zstd"}


def get_nyc_taxi_df(source_path: str) -> pol.DataFrame:
    """Load NYC Taxi data from parquet or CSV."""
    path = Path(source_path)
    if path.suffix == ".parquet" or (path.is_dir() and list(path.glob("*.parquet"))):
        files = list(path.glob("*.parquet")) if path.is_dir() else [path]
        return pol.concat([pol.read_parquet(f) for f in files])
    if path.suffix == ".csv" or (path.is_dir() and list(path.glob("*.csv"))):
        files = list(path.glob("*.csv")) if path.is_dir() else [path]
        return pol.concat([pol.read_csv(f, infer_schema_length=10000) for f in files])
    return pol.read_parquet(path) if path.suffix == ".parquet" else pol.read_csv(path, infer_schema_length=10000)


def add_partition_columns(df: pol.DataFrame, strategy: str) -> pol.DataFrame:
    """Add partition columns based on strategy."""
    df = df.clone()
    dt_col = "tpep_pickup_datetime"
    if dt_col not in df.columns:
        dt_col = next((c for c in df.columns if "pickup" in c.lower() or "datetime" in c.lower()), None)
    if not dt_col:
        return df

    if strategy == "year_month":
        if "year" not in df.columns:
            df = df.with_columns(pol.col(dt_col).dt.year().alias("year"))
        if "month" not in df.columns:
            df = df.with_columns(pol.col(dt_col).dt.month().alias("month"))
    elif strategy == "ratecode_id":
        if "RatecodeID" not in df.columns and "ratecodeid" not in [c.lower() for c in df.columns]:
            df = df.with_columns(pol.lit(1).alias("RatecodeID"))
    return df


def estimate_row_count_for_size_mb(df: pol.DataFrame, target_mb: float, format: str = "parquet") -> int:
    """Estimate rows needed per file to achieve target size."""
    if target_mb <= 0:
        return len(df)
    sample_rows = min(100_000, len(df))
    sample = df.head(sample_rows)
    tmp = Path(".tmp_size_estimate")
    tmp.mkdir(exist_ok=True)
    try:
        sample.write_parquet(tmp / "sample.parquet", compression="snappy")
        sample_bytes = (tmp / "sample.parquet").stat().st_size
        if sample_bytes > 0:
            bytes_per_row = sample_bytes / sample_rows
            target_bytes = target_mb * 1024 * 1024
            return max(1, int(target_bytes / bytes_per_row))
    finally:
        if (tmp / "sample.parquet").exists():
            (tmp / "sample.parquet").unlink()
    return 100_000


def write_parquet(
    df: pol.DataFrame,
    out_path: Path,
    partition_cols: list[str],
    compression: str | None,
    target_mb: float,
) -> None:
    """Write Parquet with partitioning and size control."""
    compression = COMPRESSION_MAP.get(compression, compression) if compression else None
    comp = compression or "snappy"
    rows_per_file = estimate_row_count_for_size_mb(df, target_mb) if target_mb > 0 else len(df)
    row_group_size = min(100_000, max(1000, rows_per_file))
    if partition_cols:
        out_path.mkdir(parents=True, exist_ok=True)
        df.write_parquet(
            out_path,
            compression=comp,
            partition_by=partition_cols,
            row_group_size=row_group_size,
        )
    else:
        out_path.mkdir(parents=True, exist_ok=True)
        if rows_per_file < len(df) and target_mb > 0:
            for i, batch in enumerate(df.iter_slices(rows_per_file)):
                batch.write_parquet(
                    out_path / f"part-{i:05d}.parquet",
                    compression=comp,
                    row_group_size=row_group_size,
                )
        else:
            out_file = out_path / "data.parquet"
            df.write_parquet(out_file, compression=comp, row_group_size=row_group_size)


def write_orc(
    df: pol.DataFrame,
    out_path: Path,
    compression: str | None,
    target_mb: float,
) -> None:
    """Write ORC via PyArrow. Requires IANA tzdata on Windows (pip install tzdata)."""
    import os
    import pyarrow as pa
    import pyarrow.orc as orc
    # Set TZDIR for ORC on Windows (pip install tzdata; point to zoneinfo root)
    if os.name == "nt" and "TZDIR" not in os.environ:
        try:
            import tzdata
            os.environ["TZDIR"] = str(Path(tzdata.__file__).parent / "zoneinfo")
        except ImportError:
            pass
    comp_map = {"snappy": "SNAPPY", "gzip": "ZLIB", "zstd": "ZSTD", None: "UNCOMPRESSED"}
    comp = COMPRESSION_MAP.get(compression, compression) if compression else None
    orc_comp = comp_map.get(comp, "SNAPPY") if comp else "SNAPPY"
    out_path = Path(out_path)
    out_path.mkdir(parents=True, exist_ok=True)
    out_file = out_path / "data.orc"
    pa_df = df.to_arrow()
    orc.write_table(pa_df, str(out_file), compression=orc_comp)


def write_csv(df: pol.DataFrame, out_path: Path, target_mb: float) -> None:
    """Write CSV."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.suffix != ".csv" and not str(out_path).endswith(".csv"):
        out_path = out_path / "data.csv"
        out_path.parent.mkdir(parents=True, exist_ok=True)
    df.write_csv(out_path)


def transform_and_write(
    source_path: str,
    target_path: Path,
    format: str,
    compression: str | None,
    partition_strategy: str,
    target_file_size_mb: float,
    dataset_name: str,
) -> float:
    """
    Transform and write data. Returns write time in seconds.
    """
    target_path = Path(target_path)
    if target_path.exists():
        shutil.rmtree(target_path)
    target_path.mkdir(parents=True, exist_ok=True)

    df = get_nyc_taxi_df(source_path)
    df = add_partition_columns(df, partition_strategy)

    partition_cols = []
    if partition_strategy == "year_month":
        partition_cols = ["year", "month"]
    elif partition_strategy == "ratecode_id":
        partition_cols = ["RatecodeID"]

    start = time.perf_counter()
    if format.lower() == "csv":
        write_csv(df, target_path, target_file_size_mb)
    elif format.lower() == "parquet":
        write_parquet(df, target_path, partition_cols, compression, target_file_size_mb)
    elif format.lower() == "orc":
        write_orc(df, target_path, compression, target_file_size_mb)
    else:
        raise ValueError(f"Unknown format: {format}")
    elapsed = time.perf_counter() - start
    logger.info("Wrote %s %s in %.2fs", format, target_path, elapsed)
    return elapsed


def get_storage_size_bytes(path: Path) -> int:
    """Get total size of directory or file in bytes."""
    path = Path(path)
    if path.is_file():
        return path.stat().st_size
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
