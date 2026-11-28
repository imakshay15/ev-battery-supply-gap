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
    choices, not measured values. Edit [risk_weights] in config/policy.toml to change them.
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


# --- product-level risk (RS-2) and its inputs ---------------------------------------------
DEFAULT_PRODUCT_WEIGHTS = {"gap_ratio": 0.30, "lead_time_breach": 0.15, "import_concentration": 0.20,
                           "disruption": 0.10, "port_delay": 0.15, "weather": 0.10}
WEATHER_SCORE = {"Low": 0.0, "Medium": 0.5, "High": 1.0}

# India Meteorological Department 24-hour rainfall categories (mm): heavy 64.5-115.5,
# very heavy 115.6-204.4, extremely heavy >= 204.5. Used by rule WX-1.
IMD_HEAVY_MM, IMD_VERY_HEAVY_MM = 64.5, 115.6


def weighted_heuristic(parts: dict[str, float | None], weights: dict[str, float], formula_id: str) -> dict:
    """Weighted mean of 0-1 parts. None parts are dropped and the weights re-scaled (never guessed)."""
    clipped = {k: (None if v is None else min(1.0, max(0.0, float(v)))) for k, v in parts.items()}
    used = {k: v for k, v in clipped.items() if v is not None and weights.get(k, 0) > 0}
    missing = sorted(k for k, v in clipped.items() if v is None)
    if not used:
        return {"formula_id": formula_id, "score": None, "used_inputs": [], "missing_inputs": missing,
                "weights": dict(weights), "components": clipped}
    total_w = sum(weights[k] for k in used)
    score = sum(weights[k] * v for k, v in used.items()) / total_w
    contributions = {k: weights[k] * v / total_w for k, v in used.items()}
    return {"formula_id": formula_id, "score": score, "used_inputs": sorted(used), "missing_inputs": missing,
            "weights": dict(weights), "components": clipped, "contributions": contributions,
            "note": "Heuristic score, not a probability. Weights are design choices in config/policy.toml."}


def product_risk_score(gap_ratio, lead_time_breach, import_concentration, disruption_score, port_delay_score,
                       weather_score, weights: dict | None = None) -> dict:
    """RS-2: RS-1 extended with port delay and weather. Same missing-input rule."""
    parts = {"gap_ratio": gap_ratio,
             "lead_time_breach": None if lead_time_breach is None else (1.0 if lead_time_breach else 0.0),
             "import_concentration": import_concentration, "disruption": disruption_score,
             "port_delay": port_delay_score, "weather": weather_score}
    return weighted_heuristic(parts, weights or DEFAULT_PRODUCT_WEIGHTS, "RS-2")


def risk_band(score: float | None, high: float = 0.6, medium: float = 0.35) -> str:
    if score is None:
        return "Unknown"
    return "High" if score >= high else "Medium" if score >= medium else "Low"


def weather_severity(rainfall_mm: float | None, wind_kmh: float | None, flood_alert: int | None = None,
                     cyclone_alert: int | None = None) -> str | None:
    """WX-1: High if a flood or cyclone alert is set or rain >= 115.6 mm (IMD 'very heavy');
    Medium if rain >= 64.5 mm (IMD 'heavy') or wind >= 62 km/h (Beaufort gale); otherwise Low.
    Returns None when neither rain nor wind is known."""
    if flood_alert or cyclone_alert:
        return "High"
    if rainfall_mm is None and wind_kmh is None:
        return None
    if rainfall_mm is not None and rainfall_mm >= IMD_VERY_HEAVY_MM:
        return "High"
    if (rainfall_mm is not None and rainfall_mm >= IMD_HEAVY_MM) or (wind_kmh is not None and wind_kmh >= 62):
        return "Medium"
    return "Low"


def expected_delay_days(port_delay_hours: float | None) -> float:
    """ED-1: whole days of extra delay for a shipment through a port = ceil(latest vessel delay hours / 24).
    No port (domestic road supply) or no port data gives 0 extra days, and the tools say which."""
    import math
    if port_delay_hours is None or port_delay_hours <= 0:
        return 0.0
    return float(math.ceil(port_delay_hours / 24.0))


def port_delay_score(port_delay_hours: float | None, scale_hours: float = 72.0) -> float | None:
    """PD-1: min(1, delay hours / scale). 72 hours (3 days) or more counts as 1.0."""
    if port_delay_hours is None:
        return None
    if scale_hours <= 0:
        raise InputError("scale_hours must be positive.")
    return min(1.0, max(0.0, port_delay_hours) / scale_hours)
