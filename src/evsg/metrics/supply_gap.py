"""Supply gap and related metrics. Pure Python: no Spark, no files, easy to test.

Formula SG-1 (see docs/METRICS.md)
    usable_stock     = on_hand - reserved
    arriving_in_time = sum of in-transit units whose (eta_days + expected_delay_days) <= horizon_days
    gap              = max(0, demand + safety_stock_target - usable_stock - arriving_in_time)

With include_safety_stock=False the safety stock term is left out (basic net requirement).
All inputs come from the caller. This module never invents a value.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable


class InputError(ValueError):
    """Raised when an input is missing, negative or impossible."""


@dataclass(frozen=True)
class Shipment:
    units: float
    eta_days: float  # days from today until the shipment arrives, before any delay

    def __post_init__(self):
        if self.units < 0 or self.eta_days < 0:
            raise InputError("Shipment units and eta_days must be zero or positive.")


@dataclass(frozen=True)
class SupplyPosition:
    component: str
    horizon_days: float
    forecast_demand_units: float
    on_hand_units: float
    reserved_units: float = 0.0
    safety_stock_units: float = 0.0
    in_transit: tuple[Shipment, ...] = field(default_factory=tuple)
    supplier_lead_time_days: float | None = None
    expected_delay_days: float = 0.0

    def __post_init__(self):
        if not self.component:
            raise InputError("component is required.")
        if self.horizon_days <= 0:
            raise InputError("horizon_days must be greater than zero.")
        for name in ("forecast_demand_units", "on_hand_units", "reserved_units", "safety_stock_units", "expected_delay_days"):
            if getattr(self, name) < 0:
                raise InputError(f"{name} must be zero or positive.")
        if self.reserved_units > self.on_hand_units:
            raise InputError("reserved_units cannot be larger than on_hand_units.")
        if self.supplier_lead_time_days is not None and self.supplier_lead_time_days < 0:
            raise InputError("supplier_lead_time_days must be zero or positive.")


def shipments_from(items: Iterable[dict]) -> tuple[Shipment, ...]:
    return tuple(Shipment(float(i["units"]), float(i["eta_days"])) for i in items)


def calculate_supply_gap(pos: SupplyPosition, include_safety_stock: bool = True) -> dict:
    usable = pos.on_hand_units - pos.reserved_units
    arriving = sum(s.units for s in pos.in_transit if s.eta_days + pos.expected_delay_days <= pos.horizon_days)
    late = sum(s.units for s in pos.in_transit if s.eta_days + pos.expected_delay_days > pos.horizon_days)
    target = pos.safety_stock_units if include_safety_stock else 0.0
    gap = max(0.0, pos.forecast_demand_units + target - usable - arriving)

    daily = pos.forecast_demand_units / pos.horizon_days
    coverage_days = (usable / daily) if daily > 0 else None
    reorder_window = None
    cannot_wait = None
    if pos.supplier_lead_time_days is not None and coverage_days is not None:
        reorder_window = pos.supplier_lead_time_days + pos.expected_delay_days
        cannot_wait = coverage_days < reorder_window

    return {
        "formula_id": "SG-1",
        "component": pos.component,
        "horizon_days": pos.horizon_days,
        "inputs": {
            "forecast_demand_units": pos.forecast_demand_units,
            "on_hand_units": pos.on_hand_units,
            "reserved_units": pos.reserved_units,
            "safety_stock_units": pos.safety_stock_units,
            "include_safety_stock": include_safety_stock,
            "expected_delay_days": pos.expected_delay_days,
            "supplier_lead_time_days": pos.supplier_lead_time_days,
            "in_transit": [{"units": s.units, "eta_days": s.eta_days} for s in pos.in_transit],
        },
        "terms": {
            "usable_stock_units": usable,
            "arriving_in_time_units": arriving,
            "arriving_too_late_units": late,
            "safety_stock_target_units": target,
        },
        "supply_gap_units": gap,
        "daily_demand_units": daily,
        "coverage_days": coverage_days,
        "reorder_window_days": reorder_window,
        "coverage_shorter_than_reorder_window": cannot_wait,
        "stockout_flag": gap > 0,
    }


# --- concentration -----------------------------------------------------------
def hhi(shares: Iterable[float]) -> float:
    """Herfindahl-Hirschman index on a 0-10,000 scale. Shares must be fractions that sum to 1."""
    values = list(shares)
    if not values:
        raise InputError("shares is empty.")
    if any(v < 0 for v in values):
        raise InputError("shares cannot be negative.")
    total = sum(values)
    if abs(total - 1.0) > 1e-6:
        raise InputError(f"shares must sum to 1 (got {total:.6f}).")
    return sum(v * v for v in values) * 10_000


# --- risk score (heuristic) -----------------------------------------------------
DEFAULT_WEIGHTS = {"gap_ratio": 0.40, "lead_time_breach": 0.20, "import_concentration": 0.25, "disruption": 0.15}


def risk_score(gap_ratio: float, lead_time_breach: bool | None, import_concentration: float | None,
               disruption_score: float | None, weights: dict | None = None) -> dict:
    """Weighted 0-1 score (formula RS-1). It is a transparent heuristic, NOT a probability.

    Missing inputs (None) are left out and the remaining weights are re-scaled, so the
    score never pretends to know something it was not given. The weights are design
    choices, not measured values. Edit config/risk_weights.yaml to change them.
    """
    w = dict(weights or DEFAULT_WEIGHTS)
    parts = {
        "gap_ratio": None if gap_ratio is None else min(1.0, max(0.0, gap_ratio)),
        "lead_time_breach": None if lead_time_breach is None else (1.0 if lead_time_breach else 0.0),
        "import_concentration": None if import_concentration is None else min(1.0, max(0.0, import_concentration)),
        "disruption": None if disruption_score is None else min(1.0, max(0.0, disruption_score)),
    }
    used = {k: v for k, v in parts.items() if v is not None}
    if not used:
        return {"formula_id": "RS-1", "score": None, "used_inputs": [], "missing_inputs": list(parts), "weights": w}
    total_w = sum(w[k] for k in used)
    score = sum(w[k] * v for k, v in used.items()) / total_w
    return {"formula_id": "RS-1", "score": score, "used_inputs": sorted(used),
            "missing_inputs": sorted(set(parts) - set(used)), "weights": w, "components": parts,
            "note": "Heuristic score, not a probability. Weights are design choices."}
