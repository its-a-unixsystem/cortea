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


def agent_step(step, show_preview: bool = False) -> None:
    """One step of the agent's work: what it did, the exact query or engine command,
    how many rows came back and how long it took. Running steps show an arrow."""
    mark = icon("step") if step.ok is None else icon("ok") if step.ok else icon("error")
    meta = []
    if step.rows is not None:
        meta.append(f"{step.rows:,} row{'s' if step.rows != 1 else ''}")
    if step.ok is not None:
        meta.append(f"{step.seconds:.1f} s")
    st.markdown(f"{mark} **{step.label}**" + (f" · {' · '.join(meta)}" if meta else ""))
    if step.detail:
        st.code(step.detail, language="sql" if step.tool == "run_sql" else "bash", wrap_lines=True)
    if step.error:
        st.caption(f"{icon('warning')} {step.error}")
    if show_preview and step.preview is not None and not step.preview.empty:
        st.dataframe(step.preview, hide_index=True, width="stretch")


def confirm_dialog(title: str, body: str, cost_units: int, on_confirm: Callable[[], None],
                   warning: str = "", details: str = "") -> None:
    """Confirmation for metered or irreversible actions. States the cost (and any warning)
    before acting, and shows a spinner while the action runs so it is clicked only once."""

    @st.dialog(title)
    def _dialog():
        st.markdown(body)
        if details:
            with st.expander("Exact command"):
                st.code(details, language="bash", wrap_lines=True)
        if cost_units:
            status_badge("metered", f"Costs {cost_units} metered unit{'s' if cost_units != 1 else ''}")
        elif title == "Request PBC documents":
            status_badge("ok", "Free: already cached, no new metered units")
        if warning:
            st.warning(warning, icon=icon("warning"))
        left, right = st.columns(2)
        if left.button("Cancel", width="stretch"):
            st.rerun()
        if right.button("Confirm", type="primary", width="stretch", icon=icon("ok")):
            with st.spinner("Working… this can take a few seconds"):
                on_confirm()
            st.rerun()

    _dialog()
