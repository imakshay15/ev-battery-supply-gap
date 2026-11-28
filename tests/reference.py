"""Independent reference calculations straight from the raw Excel files.

These use only pandas. They share NO code with the pipeline, so when both agree the
result is strong evidence that the pipeline is right.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"


def vahan() -> dict:
    out = {}
    for f in sorted((RAW / "vahan").glob("maker_stateCode_*_all_records.xlsx")):
        year = int(f.name.split("_")[2])
        df = pd.read_excel(f, header=2).dropna(subset=["Maker"])
        states = [c for c in df.columns if c not in ("Maker", "Total")]
        out[year] = {"total": int(df["Total"].sum()), "makers": len(df), "cells": len(df) * len(states),
                     "by_state": df[states].sum().astype(int).to_dict(),
                     "by_maker": df.set_index("Maker")["Total"].astype(int).to_dict()}
    return out


def tradestat() -> pd.DataFrame:
    rows = []
    for f in sorted((RAW / "tradestat").glob("*.xlsx")):
        hdr = str(pd.read_excel(f, header=None).iloc[1, 0])
        country = hdr.split("Country:")[1].split("Commodity:")[0].strip()
        d = pd.read_excel(f, header=2)
        d = d[pd.to_numeric(d.iloc[:, 1], errors="coerce").notna()]
        for _, r in d.iterrows():
            rows.append({"country": country, "year": int(r.iloc[1]), "month": str(r.iloc[2]), "usd_m": float(r.iloc[4])})
    return pd.DataFrame(rows)


def concentration(ts: pd.DataFrame) -> pd.DataFrame:
    cy = ts.groupby(["year", "country"])["usd_m"].sum().reset_index()
    out = []
    for year, g in cy.groupby("year"):
        total = g["usd_m"].sum()
        share = g["usd_m"] / total
        top = g.loc[g["usd_m"].idxmax()]
        out.append({"year": year, "total": total, "top_country": top["country"], "top_share": top["usd_m"] / total,
                    "hhi": float((share ** 2).sum() * 10_000)})
    return pd.DataFrame(out).set_index("year")
