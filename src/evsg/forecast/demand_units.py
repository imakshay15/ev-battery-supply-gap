"""Component demand forecast in UNITS (formula FD-1), chosen by a rolling-origin backtest.

This is a different target from the import-VALUE forecast in baseline.py:
  baseline.py      monthly US$ import value of a broad commodity (real TradeStat data)
  this module      daily component units at one plant (synthetic demo history, or an OEM's own data)
A unit forecast needs a daily or weekly demand history per component and plant. Public VAHAN data
is yearly and counts vehicles, so it cannot supply that. In the demo the history is synthetic.

Models (all simple and explainable; a deep model is not justified by ~2 years of daily data):
  trailing_mean_28   every future day = mean of the last 28 days
  seasonal_naive_7   repeat the last 7 days (captures the weekly pattern)
  weekday_mean_8w    each weekday = mean of the same weekday over the last 8 weeks
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from evsg.forecast.baseline import wape


def trailing_mean_28(train: pd.Series, horizon: int) -> np.ndarray:
    if len(train) < 28:
        raise ValueError("need 28 days")
    return np.full(horizon, float(train.iloc[-28:].mean()))


def seasonal_naive_7(train: pd.Series, horizon: int) -> np.ndarray:
    if len(train) < 7:
        raise ValueError("need 7 days")
    last = train.to_numpy(float)[-7:]
    return np.array([last[i % 7] for i in range(horizon)])


def weekday_mean_8w(train: pd.Series, horizon: int) -> np.ndarray:
    if len(train) < 56:
        raise ValueError("need 56 days")
    tail = train.iloc[-56:]
    by_wd = tail.groupby(tail.index.weekday).mean()
    last_wd = int(train.index[-1].weekday())
    return np.array([float(by_wd[(last_wd + k) % 7]) for k in range(1, horizon + 1)])


MODELS = {"trailing_mean_28": trailing_mean_28, "seasonal_naive_7": seasonal_naive_7, "weekday_mean_8w": weekday_mean_8w}


def backtest_daily(series: pd.Series, horizon: int = 30, n_origins: int = 8, step: int = 14) -> pd.DataFrame:
    """Rolling origins ending `horizon` days before the last observation, every `step` days.
    WAPE is computed on the daily values of each fold."""
    rows = []
    n = len(series)
    last_end = n - horizon
    for k in range(n_origins):
        end = last_end - k * step
        if end < 56:
            break
        train, test = series.iloc[:end], series.iloc[end:end + horizon]
        for name, fn in MODELS.items():
            pred = fn(train, horizon)
            rows.append({"origin": train.index[-1], "model": name, "wape": wape(test.to_numpy(float), pred),
                         "total_error_pct": float(pred.sum() / test.sum() - 1) if test.sum() else None})
    return pd.DataFrame(rows)


def forecast_units(series: pd.Series, horizon: int = 30) -> dict:
    """Pick the lowest mean-WAPE model and forecast the next `horizon` days. `series` is a daily
    pd.Series indexed by date with no gaps (missing days must be filled by the caller, or rejected)."""
    if series.index.has_duplicates:
        raise ValueError("duplicate dates in demand series")
    full = pd.date_range(series.index.min(), series.index.max(), freq="D")
    if len(full) != len(series):
        raise ValueError(f"demand series has {len(full) - len(series)} missing days")
    bt = backtest_daily(series, horizon)
    if bt.empty:
        raise ValueError("series too short to backtest (need at least 86 days)")
    table = (bt.groupby("model").agg(folds=("wape", "count"), mean_wape=("wape", "mean"), worst_wape=("wape", "max"),
                                     mean_total_error_pct=("total_error_pct", "mean"))
               .reset_index().sort_values(["mean_wape", "model"]).reset_index(drop=True))
    best = str(table.iloc[0]["model"])
    pred = MODELS[best](series, horizon)
    return {"formula_id": "FD-1", "model": best, "horizon_days": horizon,
            "forecast_units": float(pred.sum()), "daily_rate": float(pred.mean()),
            "last_observed_date": series.index[-1].date().isoformat(),
            "backtest": table.to_dict("records")}
