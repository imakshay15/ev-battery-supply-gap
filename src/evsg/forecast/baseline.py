"""Simple, honest forecasting with a rolling-origin backtest.

Why baselines: the real monthly series here has about 70 points. That is far too
short for a deep network to beat a seasonal baseline. A model is only worth using
if it beats "same month last year" in the backtest, so the backtest decides.
"""
from __future__ import annotations

import warnings
from typing import Callable

import numpy as np
import pandas as pd


def seasonal_naive(train: pd.Series, horizon: int, season: int = 12) -> np.ndarray:
    """Forecast each month with the value from the same month one season ago."""
    if len(train) < season:
        raise ValueError(f"Need at least {season} observations.")
    last = train.to_numpy()[-season:]
    return np.array([last[i % season] for i in range(horizon)], dtype=float)


def seasonal_drift(train: pd.Series, horizon: int, season: int = 12) -> np.ndarray:
    """Seasonal naive, scaled by the latest year-over-year growth (last season / season before)."""
    if len(train) < 2 * season:
        raise ValueError(f"Need at least {2 * season} observations.")
    v = train.to_numpy()
    growth = v[-season:].sum() / v[-2 * season:-season].sum()
    return seasonal_naive(train, horizon, season) * growth


def holt_winters(train: pd.Series, horizon: int, season: int = 12) -> np.ndarray:
    from statsmodels.tsa.holtwinters import ExponentialSmoothing

    if len(train) < 2 * season:
        raise ValueError(f"Need at least {2 * season} observations.")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fit = ExponentialSmoothing(train.to_numpy(), trend="add", damped_trend=True, seasonal="add",
                                   seasonal_periods=season).fit()
    return np.asarray(fit.forecast(horizon), dtype=float)


MODELS: dict[str, Callable[[pd.Series, int], np.ndarray]] = {
    "seasonal_naive": seasonal_naive,
    "seasonal_drift": seasonal_drift,
    "holt_winters": holt_winters,
}


def wape(actual: np.ndarray, forecast: np.ndarray) -> float:
    """Weighted absolute percentage error = sum|error| / sum|actual|."""
    actual, forecast = np.asarray(actual, float), np.asarray(forecast, float)
    denom = np.abs(actual).sum()
    if denom == 0:
        raise ValueError("Actual values sum to zero.")
    return float(np.abs(actual - forecast).sum() / denom)


def backtest(series: pd.Series, horizon: int = 6, min_train: int = 36, step: int = 3,
             models: dict | None = None) -> pd.DataFrame:
    """Rolling-origin backtest: train on the past, forecast the next `horizon` months, slide forward."""
    models = models or MODELS
    rows = []
    n = len(series)
    for end in range(min_train, n - horizon + 1, step):
        train, test = series.iloc[:end], series.iloc[end:end + horizon]
        for name, fn in models.items():
            try:
                pred = fn(train, horizon)
            except ValueError:
                continue
            rows.append({"origin": train.index[-1], "model": name, "wape": wape(test.to_numpy(), pred)})
    return pd.DataFrame(rows)


def summarize_backtest(results: pd.DataFrame) -> pd.DataFrame:
    out = results.groupby("model")["wape"].agg(folds="count", mean_wape="mean", worst_wape="max").reset_index()
    return out.sort_values("mean_wape").reset_index(drop=True)


def forecast_with_best(series: pd.Series, horizon: int = 3, backtest_horizon: int = 6) -> dict:
    """Pick the model with the lowest mean backtest WAPE, then forecast `horizon` months ahead."""
    bt = backtest(series, horizon=backtest_horizon)
    if bt.empty:
        raise ValueError("Series is too short to backtest.")
    table = summarize_backtest(bt)
    best = table.iloc[0]["model"]
    pred = MODELS[best](series, horizon)
    idx = pd.date_range(series.index[-1] + pd.offsets.MonthBegin(1), periods=horizon, freq="MS")
    return {
        "model": best,
        "backtest": table.to_dict("records"),
        "backtest_horizon_months": backtest_horizon,
        "forecast": [{"month": d.strftime("%Y-%m"), "value": float(v)} for d, v in zip(idx, pred)],
        "last_observed_month": series.index[-1].strftime("%Y-%m"),
    }
