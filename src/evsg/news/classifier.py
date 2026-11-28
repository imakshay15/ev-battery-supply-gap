"""Rule-based disruption event extractor (version 1).

It reads a news sentence and returns: event type, location, severity and duration.
It is deterministic and every rule is visible in this file, so a result can be
explained. It is NOT a machine-learning model. The EventClassifier protocol lets a
trained model (for example a fine-tuned transformer) replace it later.
Severity is a heuristic documented in docs/METRICS.md (rule SV-1).
"""
from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from typing import Protocol

EVENT_RULES: list[tuple[str, list[str]]] = [
    ("Port Congestion", [r"port congestion", r"congestion at .*port", r"vessel delays?", r"berthing delays?"]),
    ("Transport Strike", [r"transport(ers| workers)?.*strike", r"truckers?.*strike", r"strike.*transport", r"strike by (truck|transport)"]),
    ("Factory Closure", [r"factory (closure|shutdown|shut down)", r"plant (closure|shutdown)", r"production halt(ed)?", r"unit shut(s)? down"]),
    ("Road Block", [r"road ?block", r"highway blocked", r"road closed", r"blockade"]),
    ("Flood", [r"\bflood(s|ing|ed)?\b", r"waterlogging"]),
    ("Cyclone", [r"\bcyclone\b", r"\bhurricane\b", r"\btyphoon\b"]),
    ("Government Restriction", [r"import (ban|restriction|curb)", r"export (ban|restriction)", r"government (order|restriction|ban)", r"curfew", r"lockdown"]),
    ("Protest", [r"\bprotests?\b", r"\bagitation\b", r"\bbandh\b"]),
    ("Logistics Disruption", [r"logistics (disruption|delay)", r"supply chain disruption", r"shipment delays?", r"cargo delays?"]),
]

LOCATIONS = [
    "Mumbai", "Pune", "Delhi", "Chennai", "Bengaluru", "Bangalore", "Hyderabad", "Kolkata", "Ahmedabad",
    "Surat", "Jaipur", "Lucknow", "Kochi", "Visakhapatnam", "Nhava Sheva", "JNPT", "Mundra", "Kandla",
    "Tuticorin", "Ennore", "Krishnapatnam", "Gujarat", "Maharashtra", "Karnataka", "Tamil Nadu",
]

_NUMBER_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7,
                 "eight": 8, "nine": 9, "ten": 10, "a": 1}
_HIGH_WORDS = re.compile(r"shutdown|shut down|closure|halt|indefinite|severe|devastat|paraly", re.I)


@dataclass(frozen=True)
class Event:
    event_type: str | None
    location: str | None
    severity: str | None
    duration_days: int | None
    matched_rule: str | None

    def as_dict(self) -> dict:
        return asdict(self)


class EventClassifier(Protocol):
    def classify(self, text: str) -> Event: ...


def _duration_days(text: str) -> int | None:
    m = re.search(r"\b(\d{1,3}|" + "|".join(_NUMBER_WORDS) + r")[- ]?(day|days)\b", text, re.I)
    if not m:
        return None
    raw = m.group(1).lower()
    return int(raw) if raw.isdigit() else _NUMBER_WORDS[raw]


def _severity(text: str, duration: int | None) -> str:
    """SV-1: High if the text names a halt/closure or the event lasts 3+ days; Medium for 2 days; else Low."""
    if _HIGH_WORDS.search(text) or (duration is not None and duration >= 3):
        return "High"
    if duration == 2:
        return "Medium"
    return "Low"


class RuleBasedClassifier:
    def classify(self, text: str) -> Event:
        for event_type, patterns in EVENT_RULES:
            for pattern in patterns:
                if re.search(pattern, text, re.I):
                    duration = _duration_days(text)
                    location = next((loc for loc in LOCATIONS if re.search(rf"\b{re.escape(loc)}\b", text, re.I)), None)
                    return Event(event_type, location, _severity(text, duration), duration, pattern)
        return Event(None, None, None, None, None)


SEVERITY_WEIGHT = {"High": 1.0, "Medium": 0.5, "Low": 0.2}


def disruption_score(events: list[dict], scale: float = 3.0) -> float:
    """DS-1: weighted event count divided by `scale`, capped at 1. A heuristic, not a probability."""
    if scale <= 0:
        raise ValueError("scale must be positive.")
    total = sum(SEVERITY_WEIGHT.get(e.get("severity"), 0.0) for e in events)
    return min(1.0, total / scale)
