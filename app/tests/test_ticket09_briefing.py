"""Offline unit tests for the live Gemini briefing adapter."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from cortea.adapters.briefing import BriefingError, LiveLlmBriefingAdapter
from cortea.models import ConfidenceTier, Dossier, DossierState

DOSSIER = Dossier(
    slug="victor",
    dataset="practice",
    state=DossierState.READY_TO_ACCUSE,
    actor_name="Victor Culprit",
    employee_id="p-00004",
    confidence_tier=ConfidenceTier.TIER_1_PROVEN,
    entry_numbers=("GJ-2025-0000002",),
    document_ids=("doc-victor-reg",),
    exonerated_actors=(("p-00003", "Preparer Trap keyed the invoice"),),
)


def _adapter(reply: str, seen: list[dict[str, Any]], status: int = 200) -> LiveLlmBriefingAdapter:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append({
            "path": request.url.path,
            "key": request.headers.get("x-goog-api-key"),
            "body": json.loads(request.content),
        })
        if status != 200:
            return httpx.Response(status, text="bad key secret-gemini-key")
        return httpx.Response(200, json={"candidates": [{"content": {"parts": [{"text": reply}]}}]})

    return LiveLlmBriefingAdapter(
        api_key="secret-gemini-key", model="gemini-2.5-flash", transport=httpx.MockTransport(handler),
    )


def test_live_briefing_sends_grounded_prompt_and_returns_plain_text() -> None:
    seen: list[dict[str, Any]] = []
    reply = "Victor Culprit owns the supplier paid in GJ-2025-0000002,\n per doc-victor-reg."
    draft = _adapter(reply, seen).draft_reasoning(DOSSIER, ["PBC Document doc-victor-reg: owner Victor"])

    assert draft == "Victor Culprit owns the supplier paid in GJ-2025-0000002, per doc-victor-reg."
    assert seen[0]["path"] == "/v1beta/models/gemini-2.5-flash:generateContent"
    assert seen[0]["key"] == "secret-gemini-key"
    prompt = seen[0]["body"]["contents"][0]["parts"][0]["text"]
    assert "Cited Journal Entries: GJ-2025-0000002" in prompt
    assert "PBC Document doc-victor-reg: owner Victor" in prompt


def test_live_briefing_rejects_uncited_entries_and_redacts_key() -> None:
    with pytest.raises(ValueError, match="GJ-2025-0009999"):
        _adapter("Victor also booked GJ-2025-0009999 to hide it.", []).draft_reasoning(DOSSIER)

    with pytest.raises(BriefingError, match="HTTP 400") as exc_info:
        _adapter("", [], status=400).draft_reasoning(DOSSIER)
    assert "secret-gemini-key" not in str(exc_info.value)
