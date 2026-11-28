"""Bronze layer: the raw Excel files, stored as Parquet exactly as received.

Excel is not a big-data format, so pandas reads it here. Nothing is cleaned or
corrected in this step. Each row keeps its source file and Excel row number, so
any number in a later layer can be traced back to a cell.
"""
from __future__ import annotations

import hashlib
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

_MAKER_FILE = re.compile(r"maker_stateCode_(\d{4})_all_records\.xlsx$")
_TS_HEADER = re.compile(
    r"Report Generated on:\s*(\d{2}/\d{2}/\d{4}).*?Country:\s*(.*?)\s+Commodity:\s*(.*?)\s+UNIT:.*?Period:\s*(.*)",
    re.S,
)
EXCEL_FIRST_DATA_ROW = 4  # header sits on Excel row 3 (pandas header=2)


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_vahan_maker(path: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """One VAHAN maker x state file -> (long table of cells, table of reported totals)."""
    match = _MAKER_FILE.search(path.name)
    if not match:
        raise ValueError(f"Unexpected VAHAN maker file name: {path.name}")
    year = int(match.group(1))
    df = pd.read_excel(path, header=2)
    if "Maker" not in df.columns or "Total" not in df.columns:
        raise ValueError(f"{path.name}: expected 'Maker' and 'Total' columns")
    df = df.dropna(subset=["Maker"]).copy()
    df["source_row"] = df.index + EXCEL_FIRST_DATA_ROW
    states = [c for c in df.columns if c not in ("Maker", "Total", "source_row")]

    totals = df[["Maker", "Total", "source_row"]].rename(
        columns={"Maker": "maker", "Total": "reported_total"}
    )
    totals["year"] = year
    totals["source_file"] = path.name

    long = df[["Maker", "source_row", *states]].melt(
        id_vars=["Maker", "source_row"], var_name="state", value_name="registrations"
    )
    long = long.rename(columns={"Maker": "maker"})
    long["registrations"] = pd.to_numeric(long["registrations"], errors="coerce")
    long["year"] = year
    long["source_file"] = path.name
    return (
        long[["year", "maker", "state", "registrations", "source_file", "source_row"]],
        totals[["year", "maker", "reported_total", "source_file", "source_row"]],
    )


def read_vahan_category(path: Path) -> pd.DataFrame:
    """VAHAN vehicle category x state table. Values stay as text (they contain commas)."""
    df = pd.read_excel(path, header=2, dtype=str)
    first = df.columns[0]
    df = df.rename(columns={first: "category"}).dropna(subset=["category"])
    long = df.melt(id_vars=["category"], var_name="state", value_name="value_raw")
    long["source_file"] = path.name
    return long


def read_tradestat(path: Path) -> pd.DataFrame:
    """One TradeStat 'commodity x country, monthly' file -> tidy rows."""
    head = pd.read_excel(path, header=None, nrows=3)
    match = _TS_HEADER.search(str(head.iloc[1, 0]))
    if not match:
        raise ValueError(f"{path.name}: cannot read the report header line")
    generated, country, commodity, period = match.groups()
    df = pd.read_excel(path, header=2)
    df.columns = ["sno", "year", "month_text", "inr_cr", "usd_m"]
    df["source_row"] = df.index + EXCEL_FIRST_DATA_ROW
    df = df[pd.to_numeric(df["year"], errors="coerce").notna()].copy()
    df["year"] = df["year"].astype(int)
    df["inr_cr"] = pd.to_numeric(df["inr_cr"], errors="coerce")
    df["usd_m"] = pd.to_numeric(df["usd_m"], errors="coerce")
    df["country"] = country.strip()
    df["commodity"] = commodity.strip()
    df["report_generated_on"] = datetime.strptime(generated, "%d/%m/%Y").date().isoformat()
    df["period_text"] = " ".join(period.split())
    df["source_file"] = path.name
    return df[
        [
            "country", "commodity", "year", "month_text", "inr_cr", "usd_m",
            "report_generated_on", "period_text", "source_file", "source_row",
        ]
    ]


def _write(df: pd.DataFrame, root: Path, name: str) -> int:
    target = root / name
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    df.to_parquet(target / "part-0.parquet", index=False)
    return len(df)


def build_bronze(raw_dir: Path, bronze_dir: Path) -> dict:
    """Read every raw file and write the four bronze tables plus a manifest."""
    raw_dir, bronze_dir = Path(raw_dir), Path(bronze_dir)
    bronze_dir.mkdir(parents=True, exist_ok=True)

    maker_files = sorted((raw_dir / "vahan").glob("maker_stateCode_*_all_records.xlsx"))
    category_files = sorted((raw_dir / "vahan").glob("vahan_category_state_*.xlsx"))
    trade_files = sorted((raw_dir / "tradestat").glob("tradestat_import_*.xlsx"))
    if not maker_files or not category_files or not trade_files:
        raise FileNotFoundError(f"Raw files missing under {raw_dir}")

    longs, totals = zip(*(read_vahan_maker(p) for p in maker_files))
    counts = {
        "vahan_maker_state_long": _write(pd.concat(longs, ignore_index=True), bronze_dir, "vahan_maker_state_long"),
        "vahan_maker_totals": _write(pd.concat(totals, ignore_index=True), bronze_dir, "vahan_maker_totals"),
        "vahan_category_state": _write(
            pd.concat([read_vahan_category(p) for p in category_files], ignore_index=True),
            bronze_dir, "vahan_category_state",
        ),
        "tradestat_monthly": _write(
            pd.concat([read_tradestat(p) for p in trade_files], ignore_index=True),
            bronze_dir, "tradestat_monthly",
        ),
    }
    manifest = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "tables": counts,
        "files": {p.name: sha256_of(p) for p in [*maker_files, *category_files, *trade_files]},
    }
    (bronze_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
