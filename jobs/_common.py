"""Shared setup for the numbered job scripts. Each job reads Silver/Gold from disk and can be rerun alone.

  python jobs/01_raw_cleaning.py            (or: spark-submit jobs/01_raw_cleaning.py)
Paths come from EVSG_LAKE_DIR / EVSG_RAW_DIR / EVSG_SYNTHETIC_DIR (see src/evsg/config.py).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from evsg import config  # noqa: E402
from evsg.spark import get_spark  # noqa: E402


def setup(name: str):
    spark = get_spark(f"evsg-{name}")
    silver, gold = config.LAKE_DIR / "silver", config.LAKE_DIR / "gold"
    gold.mkdir(parents=True, exist_ok=True)
    return spark, silver, gold


def policy() -> dict:
    from evsg.pipeline import load_policy
    return load_policy()


def as_of(spark, silver):
    from evsg.analytics.features import resolve_as_of
    return resolve_as_of(spark, silver)


def done(name: str, counts: dict) -> None:
    print(json.dumps({"job": name, "tables": counts}, default=str))
