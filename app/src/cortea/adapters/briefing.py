"""Optional narrative briefing adapter seam and skeletons."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from cortea.models import Dossier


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
    """Deterministic stub briefing adapter skeleton for tests and offline runs."""

    def draft_reasoning(self, dossier: Dossier) -> str:
        raise NotImplementedError("StubLlmBriefingAdapter.draft_reasoning is not implemented yet.")
