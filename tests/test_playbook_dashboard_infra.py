import json
import re

import pytest

from conftest import ROOT
from evsg.agent.playbook import answer, render_report, gather_evidence

SCENARIO = json.loads((ROOT / "config" / "scenario_example.json").read_text())


def test_report_contains_the_computed_numbers_and_passes_the_guard(store):
    r = answer(store, SCENARIO)
    assert r["wording"] == "template" and r["guard"]["ok"] and r["guard"]["checked"] >= 8
    for needle in ("13,000 units", "12.0 days", "83.1%", "SHORTER", "not a probability", "no events are loaded"):
        assert needle in r["report"]


def test_llm_wording_is_used_only_when_numbers_are_preserved(store):
    good = lambda prompt: prompt.split("\n\n", 1)[1]  # an LLM that returns the report unchanged
    assert answer(store, SCENARIO, llm=good)["wording"] == "llm"


def test_llm_wording_with_an_invented_number_is_rejected(store):
    def bad(prompt):
        return "Shortfall is 9,999 units and everything is fine."
    r = answer(store, SCENARIO, llm=bad)
    assert r["wording"].startswith("template (llm text rejected")
    assert "9,999" in r["guard"]["unsupported"]
    assert "13,000 units" in r["report"]


def test_report_changes_with_inputs(store):
    ok = dict(SCENARIO, on_hand_units=30000, safety_stock_units=0)
    report = render_report(gather_evidence(store, ok))
    assert "Expected supply gap: 0 units" in report and "Close the shortfall" not in report


def test_dashboard_runs_on_every_page_without_errors(monkeypatch, pipeline_run, tmp_path):
    import streamlit as st
    from streamlit.testing.v1 import AppTest
    from evsg import config
    monkeypatch.setattr(config, "GOLD_DIR", pipeline_run["gold"])
    monkeypatch.setattr(config, "OUTPUT_DIR", pipeline_run["out"])
    monkeypatch.setattr(config, "EVENTS_DIR", tmp_path)
    st.cache_resource.clear()
    at = AppTest.from_file(str(ROOT / "src" / "evsg" / "dashboard" / "app.py"), default_timeout=120).run()
    assert not at.exception and not at.error
    assert ("Supply gap (units)", "13,000") in [(m.label, m.value) for m in at.metric]
    for page in ("Product supply risk", "Disruptions, ports and weather", "Market demand", "Import dependency",
                 "Trade data lake", "Data quality"):
        at.sidebar.radio[0].set_value(page).run()
        assert not at.exception, page
        assert not at.error, page
    at.sidebar.radio[0].set_value("Product supply risk").run()
    assert any(m.label == "Risk score RS-2 (heuristic)" for m in at.metric)
    assert any("SYNTHETIC DEMO DATA" in w.value for w in at.warning)        # the synthetic banner is always shown
    at.selectbox[0].set_value("CHG001").run()
    assert not at.exception and ("Supply gap (units)", "no data") in [(m.label, m.value) for m in at.metric]


def test_dashboard_reports_invalid_input_instead_of_crashing(monkeypatch, pipeline_run, tmp_path):
    import streamlit as st
    from streamlit.testing.v1 import AppTest
    from evsg import config
    monkeypatch.setattr(config, "GOLD_DIR", pipeline_run["gold"])
    monkeypatch.setattr(config, "OUTPUT_DIR", pipeline_run["out"])
    monkeypatch.setattr(config, "EVENTS_DIR", tmp_path)
    st.cache_resource.clear()
    at = AppTest.from_file(str(ROOT / "src" / "evsg" / "dashboard" / "app.py"), default_timeout=120).run()
    reserved = next(w for w in at.number_input if w.label.startswith("Reserved"))
    reserved.set_value(9_000_000).run()  # more reserved than on hand
    assert not at.exception and any("Input problem" in e.value for e in at.error)


# ---------------------------------------------------------------- Terraform policy checks
TF = (ROOT / "infra" / "terraform")


def _tf_text():
    return "\n".join(p.read_text() for p in sorted(TF.glob("*.tf")))


def test_terraform_files_parse():
    hcl2 = pytest.importorskip("hcl2")
    for p in TF.glob("*.tf"):
        with open(p) as fh:
            hcl2.load(fh)


def test_terraform_has_no_inbound_open_to_the_world():
    text = _tf_text()
    ingress = text[text.index('dynamic "ingress"'):text.index("egress {")]
    assert "0.0.0.0/0" not in ingress


def test_terraform_no_allow_statement_uses_wildcard_actions():
    text = _tf_text()
    for block in re.findall(r'data "aws_iam_policy_document" "\w+" \{(.*?)\n\}\n', text, re.S):
        for stmt in re.findall(r"statement \{(.*?)\n  \}", block, re.S):
            if 'effect  = "Deny"' in stmt:
                continue
            actions = re.search(r"actions\s*=\s*\[(.*?)\]", stmt, re.S)
            if actions:
                assert not re.search(r'"\*"|:\*"', actions.group(1)), stmt


def test_terraform_bucket_is_locked_down():
    text = _tf_text()
    for needle in ("block_public_acls       = true", "restrict_public_buckets = true", 'status = "Enabled"',
                   "AES256", "aws:SecureTransport", "s3:TlsVersion", 'http_tokens                 = "required"',
                   "encrypted             = true", 'object_ownership = "BucketOwnerEnforced"'):
        assert needle in text, needle


def test_terraform_has_no_embedded_secrets_and_every_variable_is_documented():
    text = _tf_text()
    assert not re.search(r"AKIA[0-9A-Z]{16}", text) and "secret_key" not in text and "password" not in text.lower()
    for var in re.findall(r'variable "(\w+)" \{(.*?)\n\}', (TF / "variables.tf").read_text(), re.S):
        assert "description" in var[1], var[0]


def test_no_secret_files_are_in_the_project():
    """No .env file and no AWS access key id in any text file of the project."""
    text_suffixes = {".py", ".tf", ".md", ".toml", ".json", ".yml", ".yaml", ".txt", ".example", ".sh"}
    offenders = []
    for path in ROOT.rglob("*"):
        if not path.is_file() or any(part in {"lake", "output", ".git", ".pytest_cache", "__pycache__"} for part in path.parts):
            continue
        if path.name == ".env":
            offenders.append(str(path))
        elif path.suffix in text_suffixes and re.search(r"AKIA[0-9A-Z]{16}", path.read_text(errors="ignore")):
            offenders.append(str(path))
    assert offenders == []
