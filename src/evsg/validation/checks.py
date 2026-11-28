"""Tie-out checks. These prove the data agrees with itself before anyone uses it.

Each check returns a CheckResult. Severity rules:
  ERROR  the data cannot be trusted. The pipeline stops with a non-zero exit code.
  WARN   the data is usable but has a known gap. It is shown in every report.
  INFO   a fact worth knowing. No action needed.
"""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from evsg import config
from evsg.ingest.bronze import sha256_of


@dataclass
class CheckResult:
    id: str
    name: str
    severity: str  # ERROR | WARN | INFO
    passed: bool
    expected: str
    actual: str
    detail: str = ""

    def as_dict(self) -> dict:
        return asdict(self)


def _ok(id_, name, expected, actual, passed, severity="ERROR", detail="") -> CheckResult:
    return CheckResult(id_, name, severity, bool(passed), str(expected), str(actual), detail)


def check_raw_hashes(raw_dir: Path) -> CheckResult:
    """V00: raw files must match the checksums recorded when the project was built."""
    manifest = Path(raw_dir) / "MANIFEST.sha256"
    if not manifest.exists():
        return _ok("V00", "Raw files match MANIFEST.sha256", "manifest present", "missing", False)
    bad = []
    lines = [ln.split() for ln in manifest.read_text().splitlines() if ln.strip()]
    for digest, rel in lines:
        path = Path(raw_dir) / rel
        if not path.exists() or sha256_of(path) != digest:
            bad.append(rel)
    return _ok("V00", "Raw files match MANIFEST.sha256", f"{len(lines)} files unchanged",
               f"{len(lines) - len(bad)} unchanged", not bad, detail=", ".join(bad))


def run_checks(spark: SparkSession, silver_dir: Path, raw_dir: Path | None = None) -> list[CheckResult]:
    silver_dir = Path(silver_dir)
    rd = lambda n: spark.read.parquet(str(silver_dir / n))  # noqa: E731
    cells, totals = rd("silver_vahan_maker_state"), rd("silver_vahan_maker_totals")
    cat, ts = rd("silver_vahan_category_state"), rd("silver_tradestat_monthly")
    results: list[CheckResult] = []

    if raw_dir is not None:
        results.append(check_raw_hashes(raw_dir))

    # V01 each maker-year: sum of its state cells equals the total printed in the file
    per_maker = cells.groupBy("year", "maker").agg(F.sum("registrations").alias("cell_sum"))
    joined = per_maker.join(totals, ["year", "maker"], "full_outer")
    mism = joined.filter(
        F.col("cell_sum").isNull() | F.col("reported_total").isNull() | (F.col("cell_sum") != F.col("reported_total"))
    )
    n_all, n_bad = joined.count(), mism.count()
    results.append(_ok("V01", "Maker row: sum of state cells equals reported total",
                       f"0 mismatches in {n_all} maker-year rows", f"{n_bad} mismatches", n_bad == 0,
                       detail="; ".join(f"{r['year']} {r['maker']}" for r in mism.limit(5).collect())))

    # V02 each year: sum of totals equals sum of cells
    ty = {r["year"]: r["t"] for r in totals.groupBy("year").agg(F.sum("reported_total").alias("t")).collect()}
    cy = {r["year"]: r["c"] for r in cells.groupBy("year").agg(F.sum("registrations").alias("c")).collect()}
    bad_years = sorted(y for y in set(ty) | set(cy) if ty.get(y) != cy.get(y))
    results.append(_ok("V02", "Yearly total equals sum of cells", f"{len(ty)} years agree",
                       f"{len(ty) - len(bad_years)} agree", not bad_years, detail=str(bad_years)))

    # V03 nothing was rejected into quarantine
    q = sum(spark.read.parquet(str(p)).count() for p in sorted(silver_dir.glob("quarantine_*")))
    results.append(_ok("V03", "No rows in quarantine", "0 rows", f"{q} rows", q == 0))

    # V04 unique keys
    dup_cells = cells.groupBy("year", "maker", "state").count().filter("count > 1").count()
    dup_totals = totals.groupBy("year", "maker").count().filter("count > 1").count()
    results.append(_ok("V04", "Unique keys (year, maker[, state])", "0 duplicates", f"{dup_cells + dup_totals} duplicates",
                       dup_cells + dup_totals == 0))

    # V05 category table agrees with itself (rows and columns)
    body = cat.filter(~F.col("is_total_row") & ~F.col("is_total_col"))
    row_tot = cat.filter(F.col("is_total_col") & ~F.col("is_total_row")).select("category", F.col("registrations").alias("printed"))
    row_sum = body.groupBy("category").agg(F.sum("registrations").alias("computed"))
    bad_rows = row_sum.join(row_tot, "category").filter(F.col("computed") != F.col("printed")).count()
    col_tot = cat.filter(F.col("is_total_row") & ~F.col("is_total_col")).select("state", F.col("registrations").alias("printed"))
    col_sum = body.groupBy("state").agg(F.sum("registrations").alias("computed"))
    bad_cols = col_sum.join(col_tot, "state").filter(F.col("computed") != F.col("printed")).count()
    grand_printed = cat.filter(F.col("is_total_row") & F.col("is_total_col")).first()["registrations"]
    grand_computed = body.agg(F.sum("registrations")).first()[0]
    results.append(_ok("V05", "Category table: rows, columns and grand total agree",
                       "0 bad rows, 0 bad columns, grand total equal",
                       f"{bad_rows} bad rows, {bad_cols} bad columns, grand {grand_computed} vs {grand_printed}",
                       bad_rows == 0 and bad_cols == 0 and grand_printed == grand_computed))

    # V06 two independent sources give the same grand total
    maker_total = totals.agg(F.sum("reported_total")).first()[0]
    results.append(_ok("V06", "Maker files grand total equals category table grand total",
                       grand_printed, maker_total, maker_total == grand_printed))

    # V07 and the same for every state
    by_state = {r["state"]: r["s"] for r in cells.groupBy("state").agg(F.sum("registrations").alias("s")).collect()}
    cat_state = {r["state"]: r["printed"] for r in col_tot.collect()}
    diff = sorted(s for s in set(by_state) | set(cat_state) if by_state.get(s) != cat_state.get(s))
    results.append(_ok("V07", "Per-state totals agree between the two VAHAN sources",
                       f"{len(cat_state)} states agree", f"{len(cat_state) - len(diff)} agree", not diff, detail=str(diff[:5])))

    # TradeStat checks use pandas: the table has under 1,000 rows.
    t = ts.select("country", "commodity", "year", "month", "month_start", "inr_cr", "usd_m",
                  "implied_inr_per_usd", "period_text").toPandas()
    t["month_start"] = pd.to_datetime(t["month_start"])

    # V08 one commodity, no gaps in values, unique keys
    n_dup = int(t.duplicated(["country", "month_start"]).sum())
    one_commodity = t["commodity"].nunique() == 1
    results.append(_ok("V08", "TradeStat: one commodity, unique country-month, no nulls",
                       "1 commodity, 0 duplicates, 0 nulls",
                       f"{t['commodity'].nunique()} commodities, {n_dup} duplicates, {int(t[['inr_cr','usd_m']].isna().sum().sum())} nulls",
                       one_commodity and n_dup == 0 and not t[["inr_cr", "usd_m"]].isna().any().any(),
                       detail=str(t["commodity"].unique().tolist())))

    # V09 the Rs value and the US$ value use the same exchange rate in every country
    big = t[t["usd_m"] >= config.FX_MIN_USD_M].copy()
    big["median_rate"] = big.groupby("month_start")["implied_inr_per_usd"].transform("median")
    big["dev"] = (big["implied_inr_per_usd"] / big["median_rate"] - 1).abs()
    worst = float(big["dev"].max()) if len(big) else 0.0
    results.append(_ok("V09", "Rs and US$ columns use one exchange rate per month",
                       f"max deviation <= {config.FX_MAX_REL_DEVIATION:.1%}",
                       f"max deviation {worst:.3%} over {len(big)} rows", worst <= config.FX_MAX_REL_DEVIATION))

    # V10 completeness: every country should have every month up to the last month seen
    last = t["month_start"].max()
    expected = pd.date_range(t["month_start"].min(), last, freq="MS")
    gaps = {c: [d.strftime("%Y-%m") for d in expected if d not in set(g["month_start"])] for c, g in t.groupby("country")}
    gaps = {c: m for c, m in gaps.items() if m}
    results.append(_ok("V10", "TradeStat: every country has every month", "no missing months",
                       f"{sum(len(v) for v in gaps.values())} missing country-months", not gaps, "WARN",
                       detail=json.dumps(gaps)))

    # V11 the report header promises more months than the file contains
    ends = set()
    for text in t["period_text"].unique():
        m = re.search(r"To\s+([A-Za-z]{3})\s+(\d{4})", text)
        if m:
            ends.add(pd.to_datetime(f"01 {m.group(1)} {m.group(2)}", format="%d %b %Y"))
    header_end = max(ends) if ends else None
    results.append(_ok("V11", "TradeStat: data reaches the end month named in the report header",
                       header_end.strftime("%Y-%m") if header_end is not None else "n/a", last.strftime("%Y-%m"),
                       header_end is None or last >= header_end, "WARN",
                       detail="Latest months are not yet published or were not downloaded. Use like-for-like periods."))

    # V12 names that differ only by suffix words (informational)
    keys = cells.select("year", "maker", "maker_key").distinct().groupBy("year", "maker_key").agg(
        F.countDistinct("maker").alias("n")).filter("n > 1").count()
    results.append(_ok("V12", "Maker names that look like the same company (suffix differences)", "informational",
                       f"{keys} groups across all years", True, "INFO"))
    return results


def summarize(results: list[CheckResult]) -> dict:
    errors = [r for r in results if r.severity == "ERROR" and not r.passed]
    warns = [r for r in results if r.severity == "WARN" and not r.passed]
    return {
        "checks": len(results),
        "passed": sum(r.passed for r in results),
        "errors": len(errors),
        "warnings": len(warns),
        "status": "FAIL" if errors else ("PASS_WITH_WARNINGS" if warns else "PASS"),
    }


def write_report(results: list[CheckResult], out_dir: Path, extra: dict | None = None) -> dict:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = summarize(results)
    payload = {"summary": summary, "checks": [r.as_dict() for r in results], **(extra or {})}
    (out_dir / "validation_report.json").write_text(json.dumps(payload, indent=2))
    lines = ["# Validation report", "", f"Status: **{summary['status']}** "
             f"({summary['passed']}/{summary['checks']} checks passed, {summary['errors']} errors, {summary['warnings']} warnings)", "",
             "| ID | Check | Severity | Result | Expected | Actual |", "|---|---|---|---|---|---|"]
    for r in results:
        lines.append(f"| {r.id} | {r.name} | {r.severity} | {'PASS' if r.passed else 'FAIL'} | {r.expected} | {r.actual} |")
    notes = [f"- **{r.id}**: {r.detail}" for r in results if r.detail and not r.passed]
    if notes:
        lines += ["", "## Details of failed checks", *notes]
    (out_dir / "VALIDATION_REPORT.md").write_text("\n".join(lines) + "\n")
    return payload
