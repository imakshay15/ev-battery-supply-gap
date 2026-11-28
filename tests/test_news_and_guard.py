import pytest

from evsg.agent.guard import check_numbers
from evsg.news.classifier import RuleBasedClassifier, disruption_score

C = RuleBasedClassifier()


def test_plan_example_sentence():
    e = C.classify("Transport workers announce three-day strike in Pune")
    assert (e.event_type, e.location, e.duration_days, e.severity) == ("Transport Strike", "Pune", 3, "High")


@pytest.mark.parametrize("text,etype,loc,sev", [
    ("Port congestion at JNPT delays vessels", "Port Congestion", "JNPT", "Low"),
    ("Flooding near Chennai disrupts roads for 2 days", "Flood", "Chennai", "Medium"),
    ("Factory shutdown announced at a Bengaluru plant", "Factory Closure", "Bengaluru", "High"),
    ("Cyclone expected to hit Visakhapatnam coast", "Cyclone", "Visakhapatnam", "Low"),
])
def test_other_events(text, etype, loc, sev):
    e = C.classify(text)
    assert (e.event_type, e.location, e.severity) == (etype, loc, sev)


def test_irrelevant_text_gives_no_event():
    assert C.classify("Company unveils new scooter model with longer range").event_type is None


def test_disruption_score_is_weighted_and_capped():
    assert disruption_score([{"severity": "High"}, {"severity": "Low"}]) == pytest.approx(0.4)
    assert disruption_score([{"severity": "High"}] * 10) == 1.0
    assert disruption_score([]) == 0.0
    with pytest.raises(ValueError):
        disruption_score([], scale=0)


TOOL = {"gap": 13000, "share": 0.8314, "hhi": 6956.6492, "note": "top origin holds 83.1 percent"}


def test_guard_accepts_numbers_from_tools():
    r = check_numbers("The gap is 13,000 units and the top share is 83.1% with HHI 6,957.", [TOOL])
    assert r.ok and r.checked == 3


def test_guard_flags_an_invented_number():
    r = check_numbers("The gap is 14,000 units.", [TOOL])
    assert not r.ok and r.unsupported == ["14,000"]


def test_guard_ignores_years_and_list_markers():
    r = check_numbers("1. In 2026 the gap is 13000.\n2) Done.", [TOOL])
    assert r.ok and r.checked == 1


def test_guard_respects_rounding_digits():
    assert check_numbers("share 83.14%", [TOOL]).ok
    assert not check_numbers("share 83.5%", [TOOL]).ok


def test_guard_allowed_numbers_pass():
    assert check_numbers("Order 7 pallets.", [TOOL], allowed={7.0}).ok


def test_guard_reads_numbers_from_nested_lists():
    assert check_numbers("units 42", [{"rows": [{"units": 42}]}]).ok
