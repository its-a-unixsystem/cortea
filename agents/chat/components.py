"""Shared UI building blocks. Pages compose these instead of styling things themselves,
so colours, fonts and icons stay identical everywhere (see DESIGN.md)."""
from __future__ import annotations

import html
from typing import Callable

import pandas as pd
import streamlit as st

from theme import STATUS_COLOR, icon


def page_header(title: str, subtitle: str = "") -> None:
    st.markdown(f"### {icon('app')} {title}")
    if subtitle:
        st.caption(subtitle)


def status_badge(kind: str, label: str) -> None:
    """A status chip: colour + icon + label, never colour alone."""
    icon_key = kind if kind in ("proven", "suspected", "clean", "metered", "ok", "warning", "error") else "step"
    st.badge(label, icon=icon(icon_key), color=STATUS_COLOR.get(kind, "gray"))


def mono(text: str) -> str:
    """HTML for an ID, amount or path in the data font (escape user content)."""
    return f'<span class="ct-mono">{html.escape(str(text))}</span>'


def metric_row(items: list[tuple[str, str | int]]) -> None:
    cols = st.columns(len(items))
    for col, (label, value) in zip(cols, items):
        col.metric(label, value)


def empty_state(title: str, text: str, action_label: str | None = None,
                on_action: Callable[[], None] | None = None, key: str = "empty") -> None:
    """Empty state with exactly one clear next action."""
    with st.container(border=True):
        st.markdown(f"**{title}**")
        st.caption(text)
        if action_label and on_action:
            st.button(action_label, on_click=on_action, type="primary", key=key)


def error_box(message: str) -> None:
    st.error(message, icon=icon("error"))


def sql_block(sql: str) -> None:
    with st.expander("Query", icon=icon("sql")):
        st.code(sql, language="sql")


def result_table(df: pd.DataFrame, caption: str = "") -> None:
    st.dataframe(df, hide_index=True, width="stretch")
    if caption:
        st.caption(caption)


def tool_step(container, name: str, detail: str) -> None:
    """One line in the agent's live activity log."""
    container.markdown(f"{icon('step')} `{name}` {detail}")


def confirm_dialog(title: str, body: str, cost_units: int, on_confirm: Callable[[], None]) -> None:
    """Confirmation for metered or irreversible actions. States the cost before acting."""

    @st.dialog(title)
    def _dialog():
        st.markdown(body)
        if cost_units:
            status_badge("metered", f"Costs {cost_units} metered unit{'s' if cost_units != 1 else ''}")
        left, right = st.columns(2)
        if left.button("Cancel", width="stretch"):
            st.rerun()
        if right.button("Confirm", type="primary", width="stretch", icon=icon("ok")):
            on_confirm()
            st.rerun()

    _dialog()
