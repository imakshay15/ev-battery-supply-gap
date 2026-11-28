"""Paths and thresholds. Every path can be overridden with an environment variable."""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(os.environ.get("EVSG_ROOT", Path(__file__).resolve().parents[2]))
RAW_DIR = Path(os.environ.get("EVSG_RAW_DIR", ROOT / "data" / "raw"))
LAKE_DIR = Path(os.environ.get("EVSG_LAKE_DIR", ROOT / "lake"))
BRONZE_DIR = LAKE_DIR / "bronze"
SILVER_DIR = LAKE_DIR / "silver"
GOLD_DIR = LAKE_DIR / "gold"
OUTPUT_DIR = Path(os.environ.get("EVSG_OUTPUT_DIR", ROOT / "output"))
EVENTS_DIR = Path(os.environ.get("EVSG_EVENTS_DIR", ROOT / "data" / "events"))
CONFIG_DIR = ROOT / "config"

# Validation thresholds (explained in docs/METRICS.md)
FX_MAX_REL_DEVIATION = 0.005  # implied Rs/US$ may differ 0.5 percent from the monthly median
FX_MIN_USD_M = 5.0  # smaller rows are too coarse (2-decimal rounding) for the FX check
