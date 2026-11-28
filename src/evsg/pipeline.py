"""Run the whole data pipeline:  python -m evsg.pipeline all

Stages
  bronze     public Excel files -> Bronze Parquet (pandas; Spark cannot read .xlsx)
  silver     job 01: public Silver tables + OEM / live-source Silver tables (PySpark)
  validate   public checks V00-V12 + OEM checks O01-O08. Any ERROR stops here: no Gold at all.
  gold       public Gold tables + jobs 02-08 (product features and gold_product_supply_risk)

Every stage reads its inputs from disk and can be rerun alone. Raw input files are never modified.
Inputs:  --raw-dir data/raw (public files), --synthetic-dir data/synthetic (OEM tables),
         --landing-dir lake/landing (optional mirror of S3 Bronze with API payloads).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import tomllib
from pathlib import Path

from evsg import config
from evsg.ingest.bronze import build_bronze
from evsg.spark import get_spark
from evsg.transform.gold import build_gold
from evsg.transform.silver import build_silver
from evsg.validation.checks import run_checks, summarize, write_report


def load_policy() -> dict:
    with open(config.CONFIG_DIR / "policy.toml", "rb") as fh:
        return tomllib.load(fh)


def build_product_gold(spark, silver: Path, gold: Path) -> dict:
    from evsg.analytics import features as f
    from evsg.analytics.supply_risk import build_supply_risk
    policy = load_policy()
    as_of = f.resolve_as_of(spark, silver)
    horizon = int(policy["product_thresholds"]["horizon_days"])
    counts = {}
    counts.update(f.demand_features(spark, silver, gold, as_of, horizon))                     # job 02
    counts.update(f.inventory_metrics(spark, silver, gold, as_of))                            # job 03
    counts.update(f.supplier_metrics(spark, silver, gold, as_of))                             # job 04
    counts.update(f.trade_dependency(spark, silver, gold))                                    # job 05
    counts.update(f.disruption_features(spark, silver, gold, as_of,                           # job 06
                                        policy["thresholds"]["disruption_scale"]))
    counts.update(f.port_weather_features(spark, silver, gold, as_of))                        # job 07
    counts.update(build_supply_risk(spark, silver, gold, as_of, policy))                      # job 08
    meta_path = gold / "_meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    meta.setdefault("data_as_of", {})["oem_as_of"] = as_of.isoformat()
    meta["product_tables"] = counts
    meta_path.write_text(json.dumps(meta, indent=2, default=str))
    return counts


def run(stage: str = "all", raw_dir=None, lake_dir=None, output_dir=None, synthetic_dir=None, landing_dir=None,
        include_oem: bool = True) -> int:
    raw = Path(raw_dir or config.RAW_DIR)
    lake = Path(lake_dir or config.LAKE_DIR)
    out = Path(output_dir or config.OUTPUT_DIR)
    syn = Path(synthetic_dir or config.SYNTHETIC_DIR)
    landing = Path(landing_dir) if landing_dir else (lake / "landing" if (lake / "landing").exists() else None)
    bronze, silver, gold = lake / "bronze", lake / "silver", lake / "gold"
    t0 = time.time()
    if stage in ("bronze", "all"):
        manifest = build_bronze(raw, bronze)
        print(f"[bronze] {manifest['tables']}")
    spark = get_spark("evsg-pipeline") if stage != "bronze" else None
    if stage in ("silver", "all"):
        print(f"[silver] {build_silver(spark, bronze, silver)}")
        if include_oem:
            from evsg.analytics.oem_silver import build_oem_silver
            print(f"[silver-oem] {build_oem_silver(spark, syn, silver, landing)}")
    if stage in ("validate", "all", "gold"):
        results = run_checks(spark, silver, raw)
        if include_oem:
            from evsg.validation.oem_checks import run_oem_checks
            results += run_oem_checks(spark, silver)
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
        if include_oem:
            print(f"[gold-product] {build_product_gold(spark, silver, gold)}")
    print(f"done in {time.time() - t0:.0f}s")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="EV supply-gap data pipeline")
    parser.add_argument("stage", nargs="?", default="all", choices=["bronze", "silver", "validate", "gold", "all"])
    parser.add_argument("--raw-dir")
    parser.add_argument("--synthetic-dir")
    parser.add_argument("--landing-dir")
    parser.add_argument("--public-only", action="store_true", help="skip OEM / product tables")
    args = parser.parse_args()
    sys.exit(run(args.stage, raw_dir=args.raw_dir, synthetic_dir=args.synthetic_dir, landing_dir=args.landing_dir,
                 include_oem=not args.public_only))


if __name__ == "__main__":
    main()
