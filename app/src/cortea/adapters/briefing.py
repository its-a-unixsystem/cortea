"""Narrative briefing adapter seam: live Gemini drafting and a deterministic stub."""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

import httpx

from cortea.models import Dossier

MIN_REASONING_CHARS = 50
MAX_REASONING_CHARS = 4000

_GEMINI_INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1/interactions"
_GEMINI_API_REVISION = "2026-05-20"
DEFAULT_GEMINI_MODEL = "gemini-4-hydrogen"
_GEMINI_MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
_GEMINI_RETRY_STATUSES = frozenset({429, 500, 503})
_GEMINI_ATTEMPTS = 3
_ENTRY_NUMBER_RE = re.compile(r"\bGJ-\d{4}-\d{7}\b")
_WHITESPACE_RE = re.compile(r"\s+")
_BRIEFING_INSTRUCTIONS = (
    "You draft the reasoning text of a forensic audit Accusation that judges will read. "
    "Use only the Case Dossier facts and evidence excerpts you are given; never invent names, "
    "amounts, dates, Journal Entry numbers or document IDs, and cite only the Journal Entries "
    "listed on the Case Dossier. Explain how the cited PBC Documents and Company Records tie the "
    "accused person to those Journal Entries, and why each exonerated person is not responsible. "
    "Write plain prose only: no Markdown, HTML, headings or bullet lists; 80 to 400 words."
)


class BriefingError(RuntimeError):
    """Raised when the live briefing model cannot produce a usable draft."""


def _fit_reasoning_limit(text: str) -> str:
    if len(text) <= MAX_REASONING_CHARS:
        return text
    suffix = " [citations summarized to fit 4000-character limit]."
    cutoff = MAX_REASONING_CHARS - len(suffix)
    trimmed = text[:cutoff].rsplit(" ", 1)[0].rstrip(" ,;:")
    return f"{trimmed}{suffix}"


@runtime_checkable
class LlmBriefingAdapter(Protocol):
    """External seam for drafting plain-text dossier reasoning from local evidence."""

    def draft_reasoning(self, dossier: Dossier, evidence: Sequence[str] = ()) -> str:
        """Draft a plain-text reasoning summary strictly from local dossier evidence."""
        ...


class LiveLlmBriefingAdapter:
    """Gemini-backed briefing adapter grounded in local Case Dossier evidence excerpts."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = DEFAULT_GEMINI_MODEL,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 60.0,
    ) -> None:
        if not _GEMINI_MODEL_RE.fullmatch(model):
            raise ValueError(f"Invalid Gemini model name {model!r}.")
        self._api_key = api_key
        self._model = model
        self._transport = transport
        self._timeout = timeout

    def _redact(self, message: str) -> str:
        return message.replace(self._api_key, "***REDACTED***")

    def _create_interaction(self, body: Mapping[str, Any]) -> Mapping[str, Any]:
        headers = {"x-goog-api-key": self._api_key, "Api-Revision": _GEMINI_API_REVISION}
        for attempt in range(_GEMINI_ATTEMPTS):
            try:
                with httpx.Client(transport=self._transport, timeout=self._timeout) as client:
                    response = client.post(_GEMINI_INTERACTIONS_URL, json=body, headers=headers)
            except httpx.HTTPError as exc:
                raise BriefingError(f"Gemini request failed: {self._redact(str(exc))}") from None
            if response.status_code in _GEMINI_RETRY_STATUSES and attempt + 1 < _GEMINI_ATTEMPTS:
                time.sleep(2**attempt)
                continue
            if response.is_error:
                detail = self._redact(response.text).strip()[:300]
                raise BriefingError(f"Gemini request failed: HTTP {response.status_code} ({detail})")
            try:
                data = response.json()
            except ValueError:
                raise BriefingError("Gemini returned a non-JSON response.") from None
            if not isinstance(data, Mapping):
                raise BriefingError("Gemini returned an unexpected JSON payload.")
            return data
        raise AssertionError("unreachable")

    def draft_reasoning(self, dossier: Dossier, evidence: Sequence[str] = ()) -> str:
        facts = [
            f"Accused: {dossier.actor_name} (ID: {dossier.employee_id})",
            f"Confidence tier: {dossier.confidence_tier.value}",
            f"Cited Journal Entries: {', '.join(dossier.entry_numbers) or 'none'}",
            f"Cited PBC Documents: {', '.join(dossier.document_ids) or 'none'}",
            f"Corroborating Company Records: {', '.join(dossier.record_paths) or 'none'}",
            "Exonerated staff: " + (
                "; ".join(f"{aid} ({reason})" for aid, reason in dossier.exonerated_actors)
                or "none"
            ),
            "",
            "Evidence excerpts:",
            *(evidence or ["(none)"]),
        ]
        interaction = self._create_interaction({
            "model": self._model,
            "system_instruction": _BRIEFING_INSTRUCTIONS,
            "input": "\n".join(facts),
            "store": False,
        })

        status = interaction.get("status")
        if status != "completed":
            errors = "; ".join(
                str(err.get("message", "")) for err in interaction.get("errors") or ()
                if isinstance(err, Mapping)
            )
            raise BriefingError(f"Gemini interaction ended with status {status!r} ({errors}).")
        # Same as the SDK's output_text: the text of the trailing model_output steps.
        texts: list[str] = []
        for step in reversed(interaction.get("steps") or []):
            if not isinstance(step, Mapping) or step.get("type") != "model_output":
                break
            texts[:0] = [
                str(part.get("text", "")) for part in step.get("content") or ()
                if isinstance(part, Mapping) and part.get("type") == "text"
            ]
        text = _WHITESPACE_RE.sub(" ", "".join(texts)).strip()
        if not text:
            raise BriefingError("Gemini returned an empty draft.")

        uncited = sorted(set(_ENTRY_NUMBER_RE.findall(text)) - set(dossier.entry_numbers))
        if uncited:
            raise ValueError(
                "Drafted reasoning cites Journal Entries not on the Case Dossier: "
                f"{', '.join(uncited)}."
            )
        return _fit_reasoning_limit(text)


class StubLlmBriefingAdapter:
    """Deterministic stub briefing adapter grounded strictly in local Case Dossier citations."""

    def draft_reasoning(self, dossier: Dossier, evidence: Sequence[str] = ()) -> str:
        gate1 = "passed" if dossier.gate_active_proof else "not yet satisfied"
        gate2 = "passed" if dossier.gate_exoneration_checked else "not yet satisfied"

        parts: list[str] = [
            (
                f"Case Dossier {dossier.slug} ({dossier.dataset}) identifies "
                f"{dossier.actor_name} (ID: {dossier.employee_id}) at confidence tier "
                f"{dossier.confidence_tier.value} in state {dossier.state.value}."
            ),
            (
                f"Three-gate verification status: active culpability proof gate {gate1}; "
                f"exoneration review gate {gate2}."
            ),
        ]

        if dossier.entry_numbers:
            entries_str = ", ".join(dossier.entry_numbers)
            parts.append(
                f"Cited Journal Entries ({len(dossier.entry_numbers)}): {entries_str}."
            )
        else:
            parts.append("No Journal Entries have been cited on this Case Dossier yet.")

        if dossier.document_ids:
            docs_str = ", ".join(dossier.document_ids)
            parts.append(
                f"Granted PBC Documents ({len(dossier.document_ids)}): {docs_str}."
            )
        else:
            parts.append("No granted PBC Documents have been linked to this Case Dossier yet.")

        if dossier.record_paths:
            records_str = ", ".join(dossier.record_paths)
            parts.append(
                f"Corroborating Company Records ({len(dossier.record_paths)}): {records_str}."
            )

        if dossier.exonerated_actors:
            exon_items = "; ".join(
                f"{actor_id} ({reason})" for actor_id, reason in dossier.exonerated_actors
            )
            parts.append(
                f"Exonerated adjacent staff ({len(dossier.exonerated_actors)}): {exon_items}."
            )

        text = _fit_reasoning_limit(" ".join(parts).strip())

        if len(text) < MIN_REASONING_CHARS:
            text = (
                f"{text} Summary generated strictly from local Case Dossier citations."
            ).strip()

        return text
