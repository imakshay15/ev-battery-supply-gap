"""Run the whole data pipeline:  python -m evsg.pipeline all

Stages: bronze -> silver -> validate -> gold. The pipeline stops before gold if any
ERROR check fails, so bad data never reaches the tools or the dashboard.
"""
from __future__ import annotations

import argparse
import sys
import time

from evsg import config
from evsg.ingest.bronze import build_bronze
from evsg.spark import get_spark
from evsg.transform.gold import build_gold
from evsg.transform.silver import build_silver
from evsg.validation.checks import run_checks, summarize, write_report


def run(stage: str = "all", raw_dir=None, lake_dir=None, output_dir=None) -> int:
    raw = raw_dir or config.RAW_DIR
    lake = lake_dir or config.LAKE_DIR
    out = output_dir or config.OUTPUT_DIR
    bronze, silver, gold = lake / "bronze", lake / "silver", lake / "gold"
    t0 = time.time()
    if stage in ("bronze", "all"):
        manifest = build_bronze(raw, bronze)
        print(f"[bronze] {manifest['tables']}")
    spark = get_spark("evsg-pipeline") if stage != "bronze" else None
    if stage in ("silver", "all"):
        print(f"[silver] {build_silver(spark, bronze, silver)}")
    if stage in ("validate", "all", "gold"):
        results = run_checks(spark, silver, raw)
        write_report(results, out)
        summary = summarize(results)
        for r in results:
            print(f"[validate] {'PASS' if r.passed else 'FAIL'} {r.severity:5s} {r.id} {r.name}: {r.actual}")
        print(f"[validate] {summary}")
        if summary["errors"]:
            print("Stopping: ERROR checks failed. Gold tables were not built.", file=sys.stderr)
            return 1
    if stage in ("gold", "all"):
        meta = build_gold(spark, silver, gold)
        print(f"[gold] {meta['tables']}")
    print(f"done in {time.time() - t0:.0f}s")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="EV supply-gap data pipeline")
    parser.add_argument("stage", nargs="?", default="all", choices=["bronze", "silver", "validate", "gold", "all"])
    args = parser.parse_args()
    sys.exit(run(args.stage))


if __name__ == "__main__":
    main()
