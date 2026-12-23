"""Visual system for the dashboard, after the design brief in docs/DESIGN.md (an Apple-style catalogue language):
near-invisible chrome, white and parchment canvases, one near-black hero tile, a single interactive blue,
system SF Pro type with tight display tracking, no shadows and no decorative gradients.

Streamlit's own theme (colours, fonts, radii) is set in docker-compose.yml through STREAMLIT_THEME_* variables;
this module adds the parts the theme cannot express (hero tile, card surfaces, type scale, chips).
"""
from __future__ import annotations

import html

import streamlit as st

# design tokens
ACTION_BLUE = "#0066cc"
SKY_BLUE = "#2997ff"          # links on dark surfaces only
INK = "#1d1d1f"
MUTED = "#7a7a7a"
PARCHMENT = "#f5f5f7"
HAIRLINE = "#e0e0e0"
TILE = "#272729"
FONT = '-apple-system, BlinkMacSystemFont, "SF Pro Text", "SF Pro Display", "Inter", "Helvetica Neue", Arial, sans-serif'
DISPLAY = '-apple-system, BlinkMacSystemFont, "SF Pro Display", "Inter", "Helvetica Neue", Arial, sans-serif'
# chart palette: the blue first, then quiet neutrals (one accent colour in the whole UI)
CHART = [ACTION_BLUE, "#86868b", "#1d1d1f", "#b9b9be"]

CSS = f"""
<style>
html, body, [class*="css"], .stApp, .stMarkdown, input, textarea, button, select {{
  font-family: {FONT};
  -webkit-font-smoothing: antialiased;
}}
.stApp {{ background: #ffffff; color: {INK}; }}
[data-testid="stHeader"] {{ background: transparent; backdrop-filter: none; }}
.block-container {{ padding-top: 3.5rem; padding-bottom: 5rem; max-width: 1240px; }}

/* type scale */
.stMarkdown p, .stMarkdown li {{ font-size: 17px; line-height: 1.47; letter-spacing: -0.374px; }}
[data-testid="stCaptionContainer"] p {{ font-size: 14px !important; line-height: 1.43; letter-spacing: -0.224px; }}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p {{ font-size: 12px !important; line-height: 1.5; }}
h1, h2, h3, h4 {{ font-family: {DISPLAY}; color: {INK}; font-weight: 600 !important; }}
h2 {{ font-size: 34px !important; letter-spacing: -0.374px; line-height: 1.18 !important; padding-top: 0.5rem; }}
h3 {{ font-size: 24px !important; letter-spacing: -0.2px; line-height: 1.2 !important; }}
[data-testid="stCaptionContainer"], .stCaption {{ color: {MUTED} !important; font-size: 14px; letter-spacing: -0.224px; }}

/* sidebar: parchment, quiet navigation list */
[data-testid="stSidebar"] {{ background: {PARCHMENT}; border-right: none; }}
[data-testid="stSidebar"] [role="radiogroup"] label {{ padding: 6px 10px; border-radius: 9999px; margin: 1px 0; }}
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) {{ background: #ffffff; }}
[data-testid="stSidebar"] [role="radiogroup"] label p {{ font-size: 15px; letter-spacing: -0.24px; }}
[data-testid="stSidebar"] [data-testid="stRadioOption"] > div > div:first-child:not([data-testid]) {{ display: none; }}
[data-testid="stSidebar"] [data-testid="stRadioOption"][data-selected="true"] p {{ font-weight: 600; }}
.evsg-brand {{ font-family: {DISPLAY}; font-size: 21px; font-weight: 600; letter-spacing: 0.231px; color: {INK};
  margin: 0.25rem 0 1rem 0.6rem; }}

/* hero: the one dark tile */
.evsg-hero {{ background: {TILE}; color: #fff; border-radius: 18px; padding: 56px 56px 48px; margin: 0 0 32px; }}
.evsg-hero .kicker {{ font-size: 14px; font-weight: 600; letter-spacing: -0.224px; color: #cccccc; margin-bottom: 12px; }}
.evsg-hero h1 {{ font-family: {DISPLAY}; font-size: 56px; line-height: 1.07; letter-spacing: -0.28px; font-weight: 600;
  color: #fff; margin: 0 0 14px; padding: 0; }}
.evsg-hero .lead {{ font-size: 24px; line-height: 1.33; font-weight: 300; color: #e8e8ed; max-width: 860px; margin: 0; }}
.evsg-chips {{ margin-top: 28px; display: flex; flex-wrap: wrap; gap: 8px; }}
.evsg-chip {{ display: inline-block; font-size: 14px; letter-spacing: -0.224px; padding: 7px 14px; border-radius: 9999px;
  background: rgba(210,210,215,0.16); color: #f5f5f7; }}
.evsg-chip b {{ font-weight: 600; }}
.evsg-chip.light {{ background: {PARCHMENT}; color: {INK}; }}
.evsg-chip.blue {{ background: {ACTION_BLUE}; color: #fff; }}

/* section header */
.evsg-section {{ margin: 40px 0 16px; }}
.evsg-section .eyebrow {{ font-size: 14px; font-weight: 600; color: {MUTED}; letter-spacing: -0.224px; margin-bottom: 6px; }}
.evsg-section h2 {{ font-family: {DISPLAY}; font-size: 40px !important; line-height: 1.1 !important; letter-spacing: -0.28px;
  margin: 0; padding: 0; }}
.evsg-section .tagline {{ font-size: 21px; line-height: 1.38; color: #424245; margin-top: 10px; max-width: 900px; }}

/* cards: metrics and bordered containers (white on hairline, no shadow) */
[data-testid="stMetric"] {{ background: #ffffff; border: 1px solid {HAIRLINE}; border-radius: 18px; padding: 20px 24px; }}
[data-testid="stMetricLabel"] p {{ font-size: 14px !important; color: {MUTED}; letter-spacing: -0.224px; }}
[data-testid="stMetricValue"] {{ font-family: {DISPLAY}; font-size: 40px !important; font-weight: 600; letter-spacing: -0.28px;
  color: {INK}; }}
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > [data-testid="stVerticalBlock"]) {{ border-radius: 18px; }}
[data-testid="stExpander"] details {{ border-radius: 18px; border-color: {HAIRLINE}; }}
[data-testid="stDataFrame"], [data-testid="stTable"] {{ border-radius: 12px; overflow: hidden; }}

/* notices: quiet parchment panels; the label in the text carries the meaning */
[data-testid="stAlertContainer"] {{ border-radius: 18px; border: none; background: {PARCHMENT} !important; padding: 16px 22px; }}
[data-testid="stAlertContentWarning"], [data-testid="stAlertContentInfo"], [data-testid="stAlertContentSuccess"] {{ color: {INK}; }}
[data-testid="stAlertContentWarning"] p::first-line {{ font-weight: 400; }}
[data-testid="stAlertContentError"] {{ color: #b3261e; }}

/* buttons: the blue pill */
.stButton > button, .stDownloadButton > button {{ border-radius: 9999px; padding: 8px 22px; font-size: 17px; }}
.stButton > button:active {{ transform: scale(0.95); }}
a, a:visited {{ color: {ACTION_BLUE}; text-decoration: none; }}

/* report text (monospace block) as a parchment card */
[data-testid="stText"] {{ background: {PARCHMENT}; border-radius: 18px; padding: 24px 28px; font-size: 14px; width: 100%; }}

#MainMenu, footer, [data-testid="stDecoration"] {{ visibility: hidden; }}
.evsg-hero [data-testid="stHeaderActionElements"], .evsg-section [data-testid="stHeaderActionElements"],
.evsg-hero h1 a, .evsg-section h2 a {{ display: none !important; }}
.evsg-hero h1 > div, .evsg-section h2 > div {{ display: inline; }}
</style>
"""


def apply() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def brand(name: str) -> None:
    st.sidebar.markdown(f'<div class="evsg-brand">{html.escape(name)}</div>', unsafe_allow_html=True)


def _chips(chips: list[tuple[str, str] | tuple[str, str, str]]) -> str:
    out = []
    for c in chips:
        label, value, kind = (c + ("",))[:3] if len(c) == 2 else c
        out.append(f'<span class="evsg-chip {kind}">{html.escape(label)} <b>{html.escape(str(value))}</b></span>')
    return f'<div class="evsg-chips">{"".join(out)}</div>' if out else ""


def hero(kicker: str, title: str, lead: str, chips: list | None = None) -> None:
    st.markdown(f'<div class="evsg-hero"><div class="kicker">{html.escape(kicker)}</div><h1>{html.escape(title)}</h1>'
                f'<p class="lead">{html.escape(lead)}</p>{_chips(chips or [])}</div>', unsafe_allow_html=True)


def section(title: str, tagline: str = "", eyebrow: str = "") -> None:
    st.markdown(f'<div class="evsg-section">{f"<div class=eyebrow>{html.escape(eyebrow)}</div>" if eyebrow else ""}'
                f'<h2>{html.escape(title)}</h2>{f"<div class=tagline>{html.escape(tagline)}</div>" if tagline else ""}</div>',
                unsafe_allow_html=True)


def chips(items: list) -> None:
    st.markdown(_chips([(a, b, "light") for a, b in items]), unsafe_allow_html=True)
