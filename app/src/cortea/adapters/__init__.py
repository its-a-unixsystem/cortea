"""External adapter seams for the Audit Clue Investigation CLI."""

from __future__ import annotations

from cortea.adapters.briefing import (
    LiveLlmBriefingAdapter,
    LlmBriefingAdapter,
    StubLlmBriefingAdapter,
)
from cortea.adapters.gateway import (
    AuditClueGateway,
    FakeAuditClueAdapter,
    HttpAuditClueAdapter,
)

__all__ = [
    "AuditClueGateway",
    "FakeAuditClueAdapter",
    "HttpAuditClueAdapter",
    "LiveLlmBriefingAdapter",
    "LlmBriefingAdapter",
    "StubLlmBriefingAdapter",
]
