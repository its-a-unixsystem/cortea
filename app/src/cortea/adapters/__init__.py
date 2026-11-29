"""External adapter seams for the Audit Clue Investigation CLI."""

from __future__ import annotations

from cortea.adapters.briefing import (
    BriefingError,
    LiveLlmBriefingAdapter,
    LlmBriefingAdapter,
    StubLlmBriefingAdapter,
)
from cortea.adapters.gateway import (
    AuditClueGateway,
    CassetteAuditClueGateway,
    FakeAuditClueAdapter,
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
    PbcTooBroadError,
)
from cortea.adapters.ocr import (
    FakeOcrAdapter,
    GeminiHydrogenOcrAdapter,
    NoopOcrAdapter,
    OcrAdapter,
    OcrError,
    OcrResult,
    detect_pdf_ocr_pages,
    slice_pdf_pages,
)

__all__ = [
    "AuditClueGateway",
    "BriefingError",
    "CassetteAuditClueGateway",
    "FakeAuditClueAdapter",
    "FakeOcrAdapter",
    "GatewayError",
    "GatewayRetryableError",
    "GeminiHydrogenOcrAdapter",
    "HttpAuditClueAdapter",
    "LiveLlmBriefingAdapter",
    "LlmBriefingAdapter",
    "NoopOcrAdapter",
    "OcrAdapter",
    "OcrError",
    "OcrResult",
    "PbcTooBroadError",
    "StubLlmBriefingAdapter",
    "detect_pdf_ocr_pages",
    "slice_pdf_pages",
]
