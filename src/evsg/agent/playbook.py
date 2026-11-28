"""The fixed procedure for the main question, and the plain-language report.

Order of steps (the LLM is not needed to choose them):
  1. get_trade_dependency   real import concentration
  2. get_disruptions        recent events for the location
  3. calculate_supply_gap   gap, coverage, risk score
The report is written from a template, so every number is copied from a tool result.
An optional LLM may rephrase the report, but only if the number guard passes.
"""
from __future__ import annotations

import json
import urllib.request

from evsg.agent.guard import check_numbers
from evsg.mcp_server import tools
from evsg.mcp_server.store import GoldStore


def gather_evidence(store: GoldStore, scenario: dict) -> dict:
    args = {k: v for k, v in scenario.items() if not k.startswith("_")}
    return {
        "trade": tools.get_trade_dependency(store),
        "disruptions": tools.get_disruptions(store, location=scenario.get("location")),
        "gap": tools.calculate_supply_gap(store, **args),
        "quality": tools.get_data_quality(store),
    }


def _n(x: float | None, digits: int = 0) -> str:
    return "n/a" if x is None else f"{x:,.{digits}f}"


def render_report(evidence: dict) -> str:
    g = evidence["gap"]["data"]
    t = evidence["trade"]["data"]
    dis = evidence["disruptions"]
    d = dis["data"]
    terms = g["terms"]
    lines = [
        f"Supply position for {g['component']} over {_n(g['horizon_days'])} days (scenario inputs, not measured data):",
        f"- Forecast demand: {_n(g['inputs']['forecast_demand_units'])} units. Usable stock: {_n(terms['usable_stock_units'])} units.",
        f"- Shipments that arrive in time: {_n(terms['arriving_in_time_units'])} units. Safety stock target: {_n(terms['safety_stock_target_units'])} units.",
        f"- Expected supply gap: {_n(g['supply_gap_units'])} units.",
    ]
    if g["coverage_days"] is not None:
        lines.append(f"- Stock covers {_n(g['coverage_days'], 1)} days of demand.")
    if g["coverage_shorter_than_reorder_window"] is not None:
        lines.append(f"- Reorder window (lead time plus delay): {_n(g['reorder_window_days'])} days. "
                     + ("Coverage is SHORTER than the window." if g["coverage_shorter_than_reorder_window"]
                        else "Coverage is long enough."))
    ic = g.get("import_concentration")
    if ic:
        lines.append(f"- Import concentration ({ic['year']}, real TradeStat data): top origin {ic['top_country']} "
                     f"with {ic['top_share'] * 100:.1f}% of battery import value. HHI {t['hhi']:,.0f}.")
    if dis["provenance"]["data_quality"] == "no_data":
        lines.append("- Disruption signal: no events are loaded, so none can be reported.")
    else:
        lines.append(f"- Disruption signal: {d['event_count']} events, score {d['disruption_score']:.2f}.")
    r = g["risk"]
    if r["score"] is not None:
        lines.append(f"- Risk score (heuristic, not a probability): {r['score']:.2f}, using {', '.join(r['used_inputs'])}.")

    actions = []
    if g["supply_gap_units"] > 0:
        actions.append("Close the shortfall: place or expedite an order, or release stock from another site.")
    if g["coverage_shorter_than_reorder_window"]:
        actions.append("Order now: waiting for a normal reorder will not arrive before stock runs out.")
    if ic and ic["high"]:
        actions.append("Qualify a second source: one country supplies more than the policy threshold.")
    lines.append("")
    lines.append("Suggested actions for a human to review:" if actions else "No action triggered by the current rules.")
    lines += [f"- {a}" for a in actions]
    lines.append("")
    lines.append("Data notes:")
    for c in evidence["gap"]["provenance"]["caveats"] + evidence["trade"]["provenance"]["caveats"][:2]:
        lines.append(f"- {c}")
    return "\n".join(lines)


def ask_ollama(prompt: str, model: str = "llama3.1", host: str = "http://localhost:11434", timeout: int = 120) -> str:
    """Call a local Ollama server. Not used in tests (needs a running model)."""
    body = json.dumps({"model": model, "stream": False, "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request(f"{host}/api/chat", data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - local host only
        return json.loads(resp.read())["message"]["content"]


def answer(store: GoldStore, scenario: dict, llm=None) -> dict:
    """Return the report. If an llm callable is given, use its wording only when the number guard passes."""
    evidence = gather_evidence(store, scenario)
    report = render_report(evidence)
    outputs = [evidence["trade"], evidence["gap"], evidence["disruptions"]]
    if llm is None:
        return {"report": report, "wording": "template", "guard": check_numbers(report, outputs).__dict__, "evidence": evidence}
    prompt = ("Rewrite this report for a procurement manager in simple English. Keep every number and caveat exactly. "
              "Do not add any number.\n\n" + report)
    candidate = llm(prompt)
    verdict = check_numbers(candidate, outputs, allowed=_numbers_in(report))
    if verdict.ok:
        return {"report": candidate, "wording": "llm", "guard": verdict.__dict__, "evidence": evidence}
    return {"report": report, "wording": "template (llm text rejected: unsupported numbers)", "guard": verdict.__dict__,
            "evidence": evidence}


def _numbers_in(text: str) -> set[float]:
    from evsg.agent.guard import _NUM
    out = set()
    for m in _NUM.finditer(text):
        out.add(float(m.group(1).replace(",", "") + ("." + m.group(2) if m.group(2) else "")))
    return out
