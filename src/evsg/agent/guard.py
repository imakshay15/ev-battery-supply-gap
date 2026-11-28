"""Number guard: every number in an answer must come from a tool result.

This turns the rule "do not invent numbers" into a test. It reads the answer text,
finds the numbers, and checks each one against the numbers inside the tool outputs.
A number matches if it equals a tool value after rounding to the digits shown
(a percentage matches a fraction, for example 83.1% matches 0.8314).
"""
from __future__ import annotations

import re
from dataclasses import dataclass

_NUM = re.compile(r"(?<![\w.\-])(\d{1,3}(?:,\d{3})+|\d+)(?:\.(\d+))?(\s*%)?")
_LIST_MARKER = re.compile(r"^\s*\d+[.)]\s+", re.M)


@dataclass
class GuardResult:
    ok: bool
    checked: int
    unsupported: list[str]


def _collect(obj, out: list[float]) -> None:
    if isinstance(obj, bool) or obj is None:
        return
    if isinstance(obj, (int, float)):
        out.append(float(obj))
    elif isinstance(obj, dict):
        for v in obj.values():
            _collect(v, out)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _collect(v, out)
    elif isinstance(obj, str):
        for m in _NUM.finditer(obj):  # numbers quoted inside text fields
            out.append(float(m.group(1).replace(",", "") + ("." + m.group(2) if m.group(2) else "")))


def _matches(shown: float, decimals: int, percent: bool, pool: list[float]) -> bool:
    tol = 0.5 * 10 ** (-decimals) + 1e-9
    for v in pool:
        if abs(v - shown) <= tol:
            return True
        if percent and abs(v * 100 - shown) <= tol:
            return True
    return False


def check_numbers(answer: str, tool_outputs: list, allowed: set[float] | None = None, ignore_years: bool = True) -> GuardResult:
    pool: list[float] = []
    for out in tool_outputs:
        _collect(out, pool)
    allowed = allowed or set()
    text = _LIST_MARKER.sub("", answer)
    bad, checked = [], 0
    for m in _NUM.finditer(text):
        whole, frac, pct = m.group(1), m.group(2), m.group(3)
        value = float(whole.replace(",", "") + ("." + frac if frac else ""))
        if ignore_years and not frac and not pct and "," not in whole and 1900 <= value <= 2100:
            continue
        checked += 1
        if value in allowed or _matches(value, len(frac) if frac else 0, bool(pct), pool):
            continue
        bad.append(m.group(0).strip())
    return GuardResult(ok=not bad, checked=checked, unsupported=bad)
