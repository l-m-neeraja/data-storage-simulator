#!/usr/bin/env python3
"""Main entry point - orchestrates the full simulation."""

import json
import logging
import sys
from pathlib import Path

import yaml

from .data_ingestion import ensure_data
from .benchmarking import run_benchmark, resolve_data_path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: Path) -> dict:
    """Load YAML configuration."""
    with open(config_path) as f:
        return yaml.safe_load(f)


def run_simulation(config_path: Path = None, fresh: bool = True, data_dir: Path = None):
    """Run the full benchmark simulation."""
    config_path = config_path or Path(__file__).parent.parent / "config.yaml"
    data_dir = data_dir or Path(__file__).parent.parent / "data"
    raw_dir = data_dir / "raw"
    results_dir = Path(__file__).parent.parent / "results"

    config = load_config(config_path)
    datasets_config = config.get("datasets", [])
    experiments = config.get("experiments", [])
    benchmark_config = config.get("benchmark", {})

    warmup = benchmark_config.get("query_warmup_runs", 1)
    measured = benchmark_config.get("query_measured_runs", 5)

    results_dir.mkdir(parents=True, exist_ok=True)

    # Ensure data exists (use sample for reproducibility)
    paths = ensure_data(raw_dir, use_sample=True)

    all_results = []
    nyc_source = paths.get("nyc_taxi") or str(raw_dir / "nyc_taxi.parquet")
    if not Path(nyc_source).exists():
        logger.error("NYC Taxi data not found. Run ensure_data first.")
        sys.exit(1)

    target_base = Path(__file__).parent.parent / "data" / "processed" / "nyc_taxi"
    if fresh and target_base.exists():
        import shutil
        shutil.rmtree(target_base)
    target_base.mkdir(parents=True, exist_ok=True)

    for i, exp in enumerate(experiments):
        logger.info("Running experiment %d/%d: %s", i + 1, len(experiments), exp)
        try:
            result = run_benchmark(
                source_path=nyc_source,
                target_base=target_base,
                experiment=exp,
                dataset_name="nyc_taxi",
                warmup_runs=warmup,
                measured_runs=measured,
            )
            all_results.append(result)
        except Exception as e:
            logger.exception("Experiment failed: %s", e)
            all_results.append({
                "dataset": "nyc_taxi",
                "format": exp.get("format"),
                "compression": exp.get("compression"),
                "partition_strategy": exp.get("partition_strategy"),
                "error": str(e),
            })

    # Flatten for CSV-style output
    flat_results = []
    for r in all_results:
        row = {
            "dataset": r.get("dataset"),
            "format": r.get("format"),
            "compression": r.get("compression", "none"),
            "partition_strategy": r.get("partition_strategy", "unpartitioned"),
            "target_file_size_mb": r.get("target_file_size_mb", 0),
            "storage_bytes": r.get("storage_bytes", 0),
            "storage_gb": r.get("storage_gb", 0),
            "write_time_sec": r.get("write_time_sec", 0),
        }
        if "query_times" in r:
            row.update({f"query_{k}": v for k, v in r["query_times"].items()})
        if "error" in r:
            row["error"] = r["error"]
        flat_results.append(row)

    # Save results
    with open(results_dir / "benchmarks.json", "w") as f:
        json.dump(all_results, f, indent=2)
    import pandas as pd
    df = pd.DataFrame(flat_results)
    df.to_csv(results_dir / "benchmarks.csv", index=False)

    logger.info("Benchmark complete. Results saved to %s", results_dir)
    return all_results


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--fresh", action="store_true", default=True)
    parser.add_argument("--no-fresh", action="store_false", dest="fresh")
    parser.add_argument("--data-dir", type=Path, default=None)
    args = parser.parse_args()
    run_simulation(config_path=args.config, fresh=args.fresh, data_dir=args.data_dir)


if __name__ == "__main__":
    main()
