import math

import pytest

from evsg.metrics.supply_gap import (DEFAULT_WEIGHTS, InputError, Shipment, SupplyPosition,
                                     calculate_supply_gap, hhi, risk_score)


def pos(**kw):
    base = dict(component="battery_pack", horizon_days=30, forecast_demand_units=20000, on_hand_units=8000,
                reserved_units=0, safety_stock_units=6000, in_transit=(Shipment(5000, 10),),
                supplier_lead_time_days=18, expected_delay_days=0)
    base.update(kw)
    return SupplyPosition(**base)


def test_plan_example_with_safety_stock_is_13000():
    assert calculate_supply_gap(pos())["supply_gap_units"] == 13000  # 20000 + 6000 - 8000 - 5000


def test_plan_example_without_safety_stock_is_7000():
    assert calculate_supply_gap(pos(), include_safety_stock=False)["supply_gap_units"] == 7000


def test_shipment_that_arrives_after_the_horizon_does_not_count():
    r = calculate_supply_gap(pos(expected_delay_days=25))  # 10 + 25 = 35 days > 30
    assert r["supply_gap_units"] == 18000
    assert r["terms"]["arriving_too_late_units"] == 5000


def test_shipment_arriving_exactly_on_the_horizon_counts():
    r = calculate_supply_gap(pos(expected_delay_days=20))  # 10 + 20 = 30
    assert r["terms"]["arriving_in_time_units"] == 5000


def test_surplus_gives_zero_gap_never_negative():
    r = calculate_supply_gap(pos(forecast_demand_units=1000, on_hand_units=9000, safety_stock_units=0))
    assert r["supply_gap_units"] == 0 and r["stockout_flag"] is False


def test_reserved_stock_is_not_usable():
    r = calculate_supply_gap(pos(reserved_units=3000))
    assert r["terms"]["usable_stock_units"] == 5000
    assert r["supply_gap_units"] == 16000


def test_coverage_days_and_reorder_window():
    r = calculate_supply_gap(pos())
    assert math.isclose(r["coverage_days"], 12.0)  # 8000 / (20000 / 30)
    assert r["coverage_shorter_than_reorder_window"] is True  # 12 < 18
    assert calculate_supply_gap(pos(supplier_lead_time_days=10))["coverage_shorter_than_reorder_window"] is False
    assert calculate_supply_gap(pos(supplier_lead_time_days=10, expected_delay_days=5))["reorder_window_days"] == 15


def test_zero_demand_has_no_coverage_figure():
    r = calculate_supply_gap(pos(forecast_demand_units=0, safety_stock_units=0))
    assert r["coverage_days"] is None and r["supply_gap_units"] == 0


@pytest.mark.parametrize("kw", [
    {"horizon_days": 0}, {"forecast_demand_units": -1}, {"on_hand_units": -5}, {"reserved_units": 9000},
    {"expected_delay_days": -1}, {"supplier_lead_time_days": -3}, {"component": ""},
])
def test_invalid_inputs_are_rejected(kw):
    with pytest.raises(InputError):
        pos(**kw)


def test_negative_shipment_is_rejected():
    with pytest.raises(InputError):
        Shipment(-1, 3)


@pytest.mark.parametrize("shares,expected", [([1.0], 10000), ([0.5, 0.5], 5000), ([0.25] * 4, 2500), ([0.6, 0.3, 0.1], 4600)])
def test_hhi_known_values(shares, expected):
    assert math.isclose(hhi(shares), expected)


@pytest.mark.parametrize("shares", [[], [0.5, 0.4], [1.2, -0.2]])
def test_hhi_rejects_bad_shares(shares):
    with pytest.raises(InputError):
        hhi(shares)


def test_risk_score_with_all_inputs():
    # 0.4*0.65 + 0.2*1 + 0.25*0.8 + 0.15*0.5 = 0.26 + 0.2 + 0.2 + 0.075 = 0.735
    r = risk_score(0.65, True, 0.8, 0.5)
    assert math.isclose(r["score"], 0.735)


def test_risk_score_rescales_when_an_input_is_missing():
    # disruption missing: (0.26 + 0.2 + 0.2) / 0.85
    r = risk_score(0.65, True, 0.8, None)
    assert math.isclose(r["score"], 0.66 / 0.85)
    assert r["missing_inputs"] == ["disruption"]


def test_risk_score_with_nothing_known_is_none_not_zero():
    assert risk_score(None, None, None, None)["score"] is None


def test_risk_score_clips_inputs_to_0_1():
    assert math.isclose(risk_score(5.0, False, 2.0, -1.0)["score"], 0.4 + 0.25)


def test_policy_weights_sum_to_one():
    import tomllib
    from conftest import ROOT
    weights = tomllib.loads((ROOT / "config" / "policy.toml").read_text())["risk_weights"]
    assert math.isclose(sum(weights.values()), 1.0)
    assert weights == DEFAULT_WEIGHTS
