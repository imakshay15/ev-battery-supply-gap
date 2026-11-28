"""The numbers quoted in the README must equal the numbers in the gold tables."""
from conftest import ROOT


def test_readme_key_facts_match_the_gold_tables(store):
    readme = (ROOT / "README.md").read_text()
    reg = store.table("gold_registrations_year").set_index("year")["registrations"]
    conc = store.table("gold_import_concentration_year").set_index("year")
    lfl = store.table("gold_import_like_for_like").set_index("year")
    cat = store.table("gold_category_share").set_index("category")
    facts = [
        f"{int(reg.sum()):,}",
        f"{int(reg[2025]):,}",
        f"{cat.loc['TWO WHEELER(NT)', 'share'] * 100:.1f}%",
        f"US$ {conc.loc[2025, 'total_usd_m']:,.0f} M",
        f"US$ {lfl.loc[2026, 'usd_m_same_months']:,.0f} M",
        f"+{lfl.loc[2026, 'yoy_growth'] * 100:.1f}%",
        f"{conc.loc[2026, 'top_share'] * 100:.1f}%",
        f"HHI {conc.loc[2026, 'hhi']:,.0f}",
    ]
    missing = [f for f in facts if f not in readme]
    assert not missing, f"README is out of date for: {missing}"


def test_plan_pdf_5500_cannot_come_from_sg1_and_the_reconciliation_is_documented():
    from evsg.metrics.supply_gap import Shipment, SupplyPosition, calculate_supply_gap
    results = set()
    for delay in (0, 5):
        for keep_ss in (True, False):
            pos = SupplyPosition("BMS", 30, 20000, 8000, 0, 6000, (Shipment(5000, 10),), 18, delay)
            results.add(calculate_supply_gap(pos, keep_ss)["supply_gap_units"])
    assert results == {13000, 7000} and 5500 not in results
    metrics = (ROOT / "docs" / "METRICS.md").read_text()
    assert "5,500" in metrics and "13,000" in metrics and "illustrative" in metrics


def test_metrics_doc_scenario_table_matches_gold(store):
    risk = store.table("gold_product_supply_risk").set_index("product_id")
    metrics = (ROOT / "docs" / "METRICS.md").read_text()
    for pid in ("BMS001", "MTR001", "CEL001"):
        assert f"{risk.loc[pid, 'supply_gap_units']:,.0f}" in metrics, pid
        assert f"{risk.loc[pid, 'risk_score']:.2f}" in metrics, pid
