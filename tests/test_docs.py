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
