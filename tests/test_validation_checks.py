"""Mutation tests: break the data on purpose and prove the right check notices."""
import shutil

import pandas as pd
import pytest

from evsg.validation.checks import run_checks


def _mutated(pipeline_run, tmp_path, table, mutate):
    silver = tmp_path / "silver"
    shutil.copytree(pipeline_run["silver"], silver)
    path = silver / table
    df = pd.read_parquet(path)
    df = mutate(df)
    shutil.rmtree(path)
    path.mkdir()
    df.to_parquet(path / "part-0.parquet", index=False)
    return silver


def _failed(spark, silver):
    return {r.id for r in run_checks(spark, silver) if not r.passed and r.severity == "ERROR"}


def test_clean_data_has_no_error_failures(spark, pipeline_run):
    assert _failed(spark, pipeline_run["silver"]) == set()


def _bump_cell(df):
    df = df.copy()
    df.loc[df.index[0], "registrations"] += 1
    return df


def _dup_row(df):
    return pd.concat([df, df.iloc[[0]]], ignore_index=True)


def _bump_category(df):
    df = df.copy()
    i = df[(~df["is_total_row"]) & (~df["is_total_col"])].index[0]
    df.loc[i, "registrations"] += 5
    return df


def _bump_fx(df):
    df = df.copy()
    i = df[df["usd_m"] >= 50].index[0]
    df.loc[i, "inr_cr"] = df.loc[i, "inr_cr"] * 1.10
    df.loc[i, "implied_inr_per_usd"] = df.loc[i, "inr_cr"] * 10 / df.loc[i, "usd_m"]
    return df


def _drop_state_cells(df):
    return df[df["state"] != "Goa"]


@pytest.mark.parametrize("table,mutate,expected_ids", [
    ("silver_vahan_maker_state", _bump_cell, {"V01", "V02", "V07"}),
    ("silver_vahan_maker_state", _dup_row, {"V04"}),
    ("silver_vahan_maker_state", _drop_state_cells, {"V01", "V02", "V07"}),
    ("silver_vahan_category_state", _bump_category, {"V05"}),
    ("silver_tradestat_monthly", _bump_fx, {"V09"}),
])
def test_check_detects_the_mutation(spark, pipeline_run, tmp_path, table, mutate, expected_ids):
    silver = _mutated(pipeline_run, tmp_path, table, mutate)
    failed = _failed(spark, silver)
    assert expected_ids <= failed, f"expected {expected_ids} to fail, got {failed}"


def test_quarantine_rows_fail_the_build(spark, pipeline_run, tmp_path):
    silver = tmp_path / "silver"
    shutil.copytree(pipeline_run["silver"], silver)
    q = silver / "quarantine_vahan_maker_state"
    shutil.rmtree(q)
    q.mkdir()
    pd.DataFrame({"year": [2025], "maker": ["X"], "state": ["Goa"], "registrations": [-1],
                  "source_file": ["f"], "source_row": [1], "reject_reason": ["negative"]}).to_parquet(q / "part-0.parquet", index=False)
    assert "V03" in _failed(spark, silver)
