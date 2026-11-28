"""Optional narrative briefing adapter seam and deterministic stub implementation."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from cortea.models import Dossier

MIN_REASONING_CHARS = 50
MAX_REASONING_CHARS = 4000


@runtime_checkable
class LlmBriefingAdapter(Protocol):
    """External seam for drafting plain-text dossier reasoning from local evidence."""

    def draft_reasoning(self, dossier: Dossier) -> str:
        """Draft a plain-text reasoning summary strictly from local dossier evidence."""
        ...


class LiveLlmBriefingAdapter:
    """Production LLM briefing adapter skeleton."""

    def draft_reasoning(self, dossier: Dossier) -> str:
        raise NotImplementedError("LiveLlmBriefingAdapter.draft_reasoning is not implemented yet.")


class StubLlmBriefingAdapter:
    """Deterministic stub briefing adapter grounded strictly in local Case Dossier citations."""

    def draft_reasoning(self, dossier: Dossier) -> str:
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

        text = " ".join(parts).strip()
        if len(text) > MAX_REASONING_CHARS:
            # Keep deterministic plain-text summary strictly within the 4000-character limit.
            suffix = " [citations summarized to fit 4000-character limit]."
            cutoff = MAX_REASONING_CHARS - len(suffix)
            trimmed = text[:cutoff].rsplit(" ", 1)[0].rstrip(" ,;:")
            text = f"{trimmed}{suffix}"

        if len(text) < MIN_REASONING_CHARS:
            text = (
                f"{text} Summary generated strictly from local Case Dossier citations."
            ).strip()

        return text
