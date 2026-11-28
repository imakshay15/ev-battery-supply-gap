"""The pipeline's numbers must equal an independent calculation from the raw files."""
import math
import shutil

import pandas as pd
import pytest
from openpyxl import load_workbook

import reference as ref
from conftest import ROOT


def test_bronze_row_counts_match_the_raw_files(pipeline_run):
    v = ref.vahan()
    assert len(pd.read_parquet(pipeline_run["bronze"] / "vahan_maker_state_long")) == sum(x["cells"] for x in v.values())
    assert len(pd.read_parquet(pipeline_run["bronze"] / "vahan_maker_totals")) == sum(x["makers"] for x in v.values())
    assert len(pd.read_parquet(pipeline_run["bronze"] / "tradestat_monthly")) == len(ref.tradestat())


def test_yearly_registrations_match_reference(store):
    gold = store.table("gold_registrations_year").set_index("year")
    for year, r in ref.vahan().items():
        assert gold.loc[year, "registrations"] == r["total"]
        assert gold.loc[year, "makers_listed"] == r["makers"]


def test_known_totals(store):
    gold = store.table("gold_registrations_year").set_index("year")
    assert gold["registrations"].sum() == 10_840_647
    assert gold.loc[2025, "registrations"] == 2_465_375
    assert gold.loc[2026, "registrations"] == 3_181_132


def test_state_totals_match_reference(store):
    gold = store.table("gold_registrations_state_year")
    for year, r in ref.vahan().items():
        g = gold[gold["year"] == year].set_index("state")["registrations"]
        assert {k: int(v) for k, v in g.items() if v or k in r["by_state"]} == {k: v for k, v in r["by_state"].items()}


def test_maker_shares_sum_to_one_and_match_reference(store):
    gold = store.table("gold_registrations_maker_year")
    for year, r in ref.vahan().items():
        g = gold[gold["year"] == year]
        assert math.isclose(g["share_of_year"].sum(), 1.0, rel_tol=1e-9)
        assert g.set_index("maker")["registrations"].astype(int).to_dict() == r["by_maker"]


def test_import_concentration_matches_reference(store):
    expected = ref.concentration(ref.tradestat())
    gold = store.table("gold_import_concentration_year").set_index("year")
    assert list(gold.index) == list(expected.index)
    for year in expected.index:
        assert math.isclose(gold.loc[year, "total_usd_m"], expected.loc[year, "total"], rel_tol=1e-9)
        assert gold.loc[year, "top_country"] == expected.loc[year, "top_country"]
        assert math.isclose(gold.loc[year, "top_share"], expected.loc[year, "top_share"], rel_tol=1e-9)
        assert math.isclose(gold.loc[year, "hhi"], expected.loc[year, "hhi"], rel_tol=1e-9)


def test_like_for_like_uses_the_same_months(store):
    gold = store.table("gold_import_like_for_like").set_index("year")
    ts = ref.tradestat()
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep"]
    for year in gold.index:
        want = ts[(ts["year"] == year) & (ts["month"].str[:3].isin(months))]["usd_m"].sum()
        assert math.isclose(gold.loc[year, "usd_m_same_months"], want, rel_tol=1e-9)


def test_validation_has_no_errors_and_only_the_known_warnings(pipeline_run):
    import json
    report = json.loads((pipeline_run["out"] / "validation_report.json").read_text())
    assert report["summary"]["errors"] == 0
    failed = {c["id"] for c in report["checks"] if not c["passed"]}
    assert failed == {"V10", "V11"}  # the two documented data gaps, nothing else


def test_pipeline_stops_when_raw_data_is_tampered(tmp_path):
    """Change one cell in a copy of the raw data. The pipeline must refuse to build gold tables."""
    from evsg import pipeline
    raw = tmp_path / "raw"
    shutil.copytree(ROOT / "data" / "raw", raw)
    target = raw / "vahan" / "maker_stateCode_2025_all_records.xlsx"
    wb = load_workbook(target)
    ws = wb.active
    ws["B4"] = int(ws["B4"].value) + 1  # first maker, first state: one extra registration
    wb.save(target)
    code = pipeline.run("all", raw_dir=raw, lake_dir=tmp_path / "lake", output_dir=tmp_path / "out")
    assert code == 1
    assert not (tmp_path / "lake" / "gold").exists()
    import json
    failed = {c["id"] for c in json.loads((tmp_path / "out" / "validation_report.json").read_text())["checks"] if not c["passed"] and c["severity"] == "ERROR"}
    assert {"V00", "V01", "V02"} <= failed
