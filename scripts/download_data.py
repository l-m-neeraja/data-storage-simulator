#!/usr/bin/env python3
"""Download NYC Taxi and optionally Reddit data. Uses sample generator if downloads fail."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.data_ingestion import ensure_data, generate_sample_data, download_nyc_taxi

if __name__ == "__main__":
    raw_dir = Path(__file__).parent.parent / "data" / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    use_sample = "--sample" in sys.argv or "-s" in sys.argv

    if use_sample:
        print("Generating sample data (500K NYC rows, 50K Reddit rows)...")
        generate_sample_data(raw_dir)
        print("Done. Data in", raw_dir)
    else:
        print("Ensuring data (will download or generate sample)...")
        paths = ensure_data(raw_dir, use_sample=True)
        print("Data ready:", paths)
