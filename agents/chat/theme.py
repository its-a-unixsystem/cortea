"""Design tokens for the Audit Clue UI. The ONLY place allowed to hold colours and icon names.

Mirrors .streamlit/config.toml; see DESIGN.md. tests/test_design.py checks that no
other UI file uses a hex colour or an icon that is not registered here.
"""
from __future__ import annotations

import streamlit as st

LIGHT = {
    "canvas": "#F6F5F1", "surface": "#FFFFFF", "sunken": "#EEEDE7", "border": "#DEDCD3",
    "text": "#1B1C1A", "muted": "#5E5D57",
    "accent": "#0B6B63", "accent_soft": "#E2F0EE",
    "proven": "#B3261E", "proven_soft": "#FBEAE8",
    "suspected": "#A14A06", "suspected_soft": "#FCEFDF",
    "clean": "#17703B", "clean_soft": "#E6F3EA",
}
DARK = {
    "canvas": "#121413", "surface": "#1B1E1C", "sunken": "#242826", "border": "#2F3431",
    "text": "#ECEBE6", "muted": "#A6A59E",
    "accent": "#4DBDB1", "accent_soft": "#173330",
    "proven": "#F2837A", "proven_soft": "#3A1F1D",
    "suspected": "#F2A65A", "suspected_soft": "#3A2A18",
    "clean": "#5CC98A", "clean_soft": "#1B3124",
}

FONT_UI = "IBM Plex Sans"
FONT_DATA = "IBM Plex Mono"

# Material Symbols Rounded names. Use icon("key"), never a raw ":material/...:" string.
ICONS = {
    "app": "manage_search",
    "agent": "smart_toy",
    "user": "person",
    "upload": "upload_file",
    "table": "table_chart",
    "document": "description",
    "database": "database",
    "sql": "code",
    "step": "arrow_right",
    "ok": "check_circle",
    "warning": "warning",
    "error": "error",
    "metered": "toll",
    "proven": "gavel",
    "suspected": "help",
    "clean": "verified",
    "evidence": "receipt_long",
    "log": "history",
    "settings": "tune",
    "new_chat": "add_comment",
    "chat": "chat_bubble",
    "voice": "volume_up",
    "mic": "mic",
    "stop": "stop_circle",
    "cancel": "close",
    "play": "play_arrow",
    "pause": "pause",
}

# Streamlit colour names, remapped to our status meanings in config.toml.
STATUS_COLOR = {
    "proven": "red", "error": "red",
    "suspected": "orange", "metered": "orange", "warning": "orange",
    "clean": "green", "ok": "green",
    "info": "blue", "neutral": "gray",
}


def icon(key: str) -> str:
    """Streamlit icon string for a registered key, e.g. icon('table') -> ':material/table_chart:'."""
    return f":material/{ICONS[key]}:"


_CSS = f"""
<style>
/* Typography rules from DESIGN.md that Streamlit's theme cannot express. No colours here:
   colours come from the theme so light and dark mode stay correct. */
[data-testid="stMetricValue"], [data-testid="stDataFrame"], .ct-num {{
  font-variant-numeric: tabular-nums;
}}
.ct-mono, [data-testid="stMetricValue"] {{
  font-family: "{FONT_DATA}", ui-monospace, monospace;
}}
.ct-caption {{ font-size: 0.8125rem; opacity: 0.85; }}
h1, h2, h3 {{ text-wrap: balance; }}
p, li {{ text-wrap: pretty; }}
/* Chat messages line up with the composer: no avatars, no side padding. The user's
   own messages get a soft bubble tinted from the text colour (works in both modes). */
[data-testid="stChatMessageAvatarCustom"] {{ display: none; }}
[data-testid="stChatMessage"] {{
  padding-left: 0; padding-right: 0; gap: 0; background: transparent;
  border: 1px solid transparent;
}}
[data-testid="stChatMessage"]:has(.ct-user) {{
  padding: 10px 14px; background: color-mix(in srgb, currentColor 7%, transparent);
}}
.ct-user, [data-testid="stElementContainer"]:has(.ct-user) {{ display: none; }}
/* Chat column: wider than Streamlit's 736px "centered" default, little empty padding. */
[data-testid="stMainBlockContainer"], [data-testid="stBottomBlockContainer"] {{
  max-width: 1080px; padding-left: 24px; padding-right: 24px;
}}
[data-testid="stMainBlockContainer"] {{ padding-top: 32px; padding-bottom: 16px; overflow-x: clip; }}
/* Long code lines (commands, IDs) wrap instead of widening the page. */
[data-testid="stChatMessage"] pre, [data-testid="stChatMessage"] code {{
  white-space: pre-wrap !important; overflow-wrap: anywhere;
}}
[data-testid="stBottomBlockContainer"] {{ padding-top: 8px; padding-bottom: 20px; }}
/* Composer: grows to ~5 lines, then scrolls inside; long words wrap instead of
   stretching the box. */
[data-testid="stChatInputTextArea"] {{
  max-height: 132px; overflow-y: auto; overflow-wrap: anywhere; word-break: break-word;
}}
/* Composer stays ONE row even when the text wraps: + | text | (mic) | send.
   For long text Streamlit switches to an "expanded" (column) or "stacked" (wrapping,
   text full width) layout; both are undone here. */
[data-testid="stChatInput"] div:has(> div > [data-testid="stChatInputTextArea"]) {{
  flex-direction: row !important; flex-wrap: nowrap !important; align-items: flex-end !important;
  gap: 8px;
}}
[data-testid="stChatInput"] div:has(> div [data-testid="stChatInputSubmitButton"]):has(div [data-testid="stChatInputFileUploadButton"]):not(:has([data-testid="stChatInputTextArea"])) {{
  display: contents;
}}
[data-testid="stChatInput"] div:has(> [data-testid="stChatInputFileUploadButton"]) {{
  order: -1; align-self: flex-end; margin-bottom: 5.5px;  /* centred on the mic and send */
}}
[data-testid="stChatInput"] div:has(> div > [data-testid="stChatInputTextArea"]) > div:has(> [data-testid="stChatInputTextArea"]) {{
  flex: 1 1 0 !important; order: 0 !important; width: auto !important; min-width: 0;
}}
[data-testid="stChatInput"] div:has(> [data-testid="stChatInputSubmitButton"]) {{
  order: 2;
}}
/* Mic (or Stop while an answer is prepared), placed in the row by voice_ui.mic.
   Colours are copied from the Streamlit theme into --ct-* by the component. */
#ct-mic {{
  order: 1; align-self: flex-end; flex: 0 0 auto; width: 30px; height: 30px; padding: 0;
  display: inline-flex; align-items: center; justify-content: center; border: 0;
  border-radius: 6px; background: transparent; color: var(--ct-muted, currentColor); cursor: pointer;
}}
#ct-mic:hover {{ color: var(--ct-accent, currentColor); }}
#ct-mic.live {{ color: var(--ct-red, currentColor); }}
#ct-mic.stop {{ color: var(--ct-text, currentColor); background: color-mix(in srgb, currentColor 12%, transparent); }}
#ct-mic:disabled {{ opacity: 0.45; cursor: default; }}
#ct-mic .ct-mic-icon {{ font-family: "Material Symbols Rounded"; font-size: 20px; line-height: 1; }}
/* Read-along: the word being heard is tinted with the accent, heard words go muted.
   --ct-accent / --ct-muted are copied from the Streamlit theme by voice_ui.read_along. */
::highlight(ct-read-now) {{
  background-color: color-mix(in srgb, var(--ct-accent, currentColor) 28%, transparent);
}}
::highlight(ct-read-done) {{ color: var(--ct-muted, inherit); }}
/* The mic dock directly under the composer anchors the mic icon into the bar. */
/* Sidebar: product name at the very top, on the same row as the collapse arrow. */
[data-testid="stSidebarHeader"] {{
  position: absolute; top: 0; right: 0; left: auto; width: auto; height: auto;
  padding: 8px 12px; z-index: 2;  /* arrow centred on the product-name line */
}}
[data-testid="stLogoSpacer"] {{ display: none; }}
[data-testid="stSidebarUserContent"] {{ padding-top: 12px; }}
[data-testid="stSidebarUserContent"] h4 {{ padding-top: 0; margin-top: 0; }}
[data-testid="stSidebarUserContent"] hr {{ margin: 4px 0 8px 0; }}
/* Sidebar chat list: left-aligned, one line, like a chat app. */
[data-testid="stSidebar"] [data-testid="stBaseButton-tertiary"],
[data-testid="stSidebar"] [data-testid="stBaseButton-secondary"] {{ justify-content: flex-start; }}
[data-testid="stSidebar"] [data-testid="stBaseButton-tertiary"] p,
[data-testid="stSidebar"] [data-testid="stBaseButton-secondary"] p {{
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis; text-align: left;
}}
</style>
"""


def apply() -> None:
    """Inject the small CSS layer. Call once at the top of every page."""
    st.markdown(_CSS, unsafe_allow_html=True)
