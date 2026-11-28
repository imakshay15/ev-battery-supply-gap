import numpy as np
import pandas as pd
import pytest

from evsg.forecast.baseline import (backtest, forecast_with_best, seasonal_drift, seasonal_naive, summarize_backtest, wape)


def monthly(values, start="2020-01-01"):
    return pd.Series(values, index=pd.date_range(start, periods=len(values), freq="MS"), dtype=float)


PATTERN = [10, 12, 14, 18, 22, 25, 24, 20, 16, 14, 12, 11]


def test_wape_known_value():
    assert wape(np.array([100, 100]), np.array([90, 110])) == pytest.approx(0.1)


def test_wape_rejects_all_zero_actuals():
    with pytest.raises(ValueError):
        wape(np.array([0, 0]), np.array([1, 1]))


def test_seasonal_naive_repeats_last_year():
    s = monthly(PATTERN * 3)
    assert list(seasonal_naive(s, 14)) == PATTERN + PATTERN[:2]


def test_seasonal_drift_scales_by_last_year_growth():
    s = monthly([v for v in PATTERN] + [2 * v for v in PATTERN])
    assert list(seasonal_drift(s, 12)) == pytest.approx([4 * v for v in PATTERN])


def test_short_series_is_rejected():
    with pytest.raises(ValueError):
        seasonal_naive(monthly([1, 2, 3]), 3)


def test_backtest_is_perfect_on_a_perfectly_seasonal_series():
    res = backtest(monthly(PATTERN * 5))
    best = summarize_backtest(res).iloc[0]
    assert best["mean_wape"] < 1e-9


def test_backtest_does_not_peek_at_the_future():
    """A level jump in the last months must show up as error, not be hidden by the training window."""
    base = PATTERN * 4 + [v * 3 for v in PATTERN[:6]]
    res = backtest(monthly(base), horizon=6, min_train=36, step=6)
    naive = res[res["model"] == "seasonal_naive"]["wape"].iloc[-1]
    assert naive > 0.5


def test_forecast_with_best_returns_dates_after_the_last_observation():
    s = monthly(PATTERN * 5)
    out = forecast_with_best(s, horizon=3)
    assert out["last_observed_month"] == "2024-12"
    assert [f["month"] for f in out["forecast"]] == ["2025-01", "2025-02", "2025-03"]
    assert len(out["forecast"]) == 3 and out["backtest"]


def test_forecast_requires_enough_history():
    with pytest.raises(ValueError):
        forecast_with_best(monthly(PATTERN * 2), horizon=3)
