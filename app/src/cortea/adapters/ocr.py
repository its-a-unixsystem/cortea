"""Multimodal OCR adapter seam, PDF page detection, and Gemini Hydrogen adapter."""

from __future__ import annotations

import base64
import io
import json
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

import httpx
import pypdf

_GEMINI_INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1/interactions"
_GEMINI_API_REVISION = "2026-05-20"
DEFAULT_OCR_MODEL = "gemini-4-hydrogen"
_GEMINI_MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
_GEMINI_RETRY_STATUSES = frozenset({429, 500, 503})
_GEMINI_ATTEMPTS = 3

_OCR_PROMPT = (
    "Transcribe all visual content in this document or image thoroughly. "
    "Extract all visible text into raw_text. Extract key-value pairs (dates, totals, references, names, invoice numbers) "
    "into kv. Extract structured tabular data with headers and rows into tables. "
    "Extract handwritten notes, stamps, signatures, or visual anomalies into visual_notes."
)

_OCR_SCHEMA = {
    "type": "object",
    "properties": {
        "raw_text": {"type": "string"},
        "kv": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "key": {"type": "string"},
                    "value": {"type": "string"},
                },
                "required": ["key", "value"],
            },
        },
        "tables": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "headers": {"type": "array", "items": {"type": "string"}},
                    "rows": {
                        "type": "array",
                        "items": {"type": "array", "items": {"type": "string"}},
                    },
                },
                "required": ["headers", "rows"],
            },
        },
        "visual_notes": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["raw_text", "kv", "tables", "visual_notes"],
}


class OcrError(RuntimeError):
    """Raised when an OCR extraction operation fails."""


@dataclass(frozen=True, slots=True)
class OcrResult:
    """Structured outcome of multimodal visual text and table extraction."""

    raw_text: str = ""
    kv: dict[str, Any] = field(default_factory=dict)
    tables: list[Any] = field(default_factory=list)
    visual_notes: tuple[str, ...] = ()


@runtime_checkable
class OcrAdapter(Protocol):
    """External seam for visual extraction from scanned or hybrid documents."""

    is_enabled: bool

    def extract_visual(self, content: bytes, *, filename: str, mime_type: str) -> OcrResult:
        """Extract text, key-value metadata, tables, and visual notes from bytes."""
        ...


def detect_pdf_ocr_pages(
    reader: pypdf.PdfReader,
    page_texts: Sequence[str],
    *,
    min_text_chars: int = 80,
    min_image_dim: int = 100,
) -> list[int]:
    """Identify page indices needing multimodal OCR extraction in under 1ms per page.

    Flags a page if either:
    (a) stripped text length is less than `min_text_chars` (scanned or image-only page), OR
    (b) page resources contain a raster `/Image` XObject with width and height >= `min_image_dim`
        (hybrid document containing an embedded scanned receipt, stamp, or voucher).
    Pure-vector documents without raster image XObjects return `[]`.
    """
    flagged: list[int] = []
    for i, page in enumerate(reader.pages):
        text = page_texts[i] if i < len(page_texts) else ""
        compact_text = re.sub(r"\s+", "", text)
        if len(compact_text) < min_text_chars:
            flagged.append(i)
            continue

        has_qualifying_image = False
        try:
            resources = page.get("/Resources")
            if hasattr(resources, "get_object"):
                resources = resources.get_object()
            if isinstance(resources, Mapping):
                xobjects = resources.get("/XObject")
                if hasattr(xobjects, "get_object"):
                    xobjects = xobjects.get_object()
                if isinstance(xobjects, Mapping):
                    for obj_ref in xobjects.values():
                        obj = obj_ref.get_object() if hasattr(obj_ref, "get_object") else obj_ref
                        if isinstance(obj, Mapping):
                            subtype = str(obj.get("/Subtype", ""))
                            if subtype == "/Image":
                                try:
                                    w = int(obj.get("/Width", 0))
                                    h = int(obj.get("/Height", 0))
                                    if w >= min_image_dim and h >= min_image_dim:
                                        has_qualifying_image = True
                                        break
                                except (TypeError, ValueError):
                                    pass
        except (pypdf.errors.PdfError, KeyError, TypeError, ValueError, AttributeError):
            pass

        if has_qualifying_image:
            flagged.append(i)
    return flagged


def slice_pdf_pages(pdf_bytes: bytes, page_indices: Sequence[int]) -> bytes:
    """Extract a subset of pages from a PDF document into a new PDF byte buffer."""
    reader = pypdf.PdfReader(io.BytesIO(pdf_bytes))
    writer = pypdf.PdfWriter()
    for idx in page_indices:
        if 0 <= idx < len(reader.pages):
            writer.add_page(reader.pages[idx])
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


class GeminiHydrogenOcrAdapter:
    """Production OCR adapter calling the Gemini Interactions API with gemini-4-hydrogen."""

    is_enabled: bool = True

    def __init__(
        self,
        *,
        api_key: str,
        model: str = DEFAULT_OCR_MODEL,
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
        return message.replace(self._api_key, "***REDACTED***") if self._api_key else message

    def extract_visual(self, content: bytes, *, filename: str, mime_type: str) -> OcrResult:
        """Call Gemini Interactions API with document/image content and parse structured output."""
        encoded_data = base64.b64encode(content).decode("ascii")
        input_type = "document" if mime_type == "application/pdf" else "image"

        body = {
            "model": self._model,
            "input": [
                {
                    "type": "user_input",
                    "content": [
                        {"type": "text", "text": _OCR_PROMPT},
                        {"type": input_type, "data": encoded_data, "mime_type": mime_type},
                    ],
                }
            ],
            "response_format": {
                "type": "text",
                "mime_type": "application/json",
                "schema": _OCR_SCHEMA,
            },
            "store": False,
        }

        headers = {"x-goog-api-key": self._api_key, "Api-Revision": _GEMINI_API_REVISION}
        data: Mapping[str, Any] | None = None

        for attempt in range(_GEMINI_ATTEMPTS):
            try:
                with httpx.Client(transport=self._transport, timeout=self._timeout) as client:
                    response = client.post(_GEMINI_INTERACTIONS_URL, json=body, headers=headers)
            except httpx.HTTPError as exc:
                raise OcrError(f"Gemini OCR request failed: {self._redact(str(exc))}") from None

            if response.status_code in _GEMINI_RETRY_STATUSES and attempt + 1 < _GEMINI_ATTEMPTS:
                time.sleep(2**attempt)
                continue

            if response.is_error:
                detail = self._redact(response.text).strip()[:300]
                raise OcrError(f"Gemini OCR request failed: HTTP {response.status_code} ({detail})")

            try:
                data = response.json()
            except ValueError:
                raise OcrError("Gemini OCR returned a non-JSON response.") from None
            if not isinstance(data, Mapping):
                raise OcrError("Gemini OCR returned an unexpected JSON payload.")
            break

        if data is None:
            raise OcrError("Gemini OCR failed to obtain a response.")

        status = data.get("status")
        if status not in (None, "completed"):
            errors = "; ".join(
                str(err.get("message", "")) for err in data.get("errors") or ()
                if isinstance(err, Mapping)
            )
            raise OcrError(f"Gemini OCR interaction ended with status {status!r} ({errors}).")

        # Extract text from output_text or trailing model_output steps
        text = str(data.get("output_text") or "")
        if not text:
            texts: list[str] = []
            for step in reversed(data.get("steps") or []):
                if not isinstance(step, Mapping) or step.get("type") != "model_output":
                    break
                texts[:0] = [
                    str(part.get("text", "")) for part in step.get("content") or ()
                    if isinstance(part, Mapping) and part.get("type") == "text"
                ]
            text = "".join(texts).strip()

        if not text:
            # Check for alternative direct content field
            out = data.get("output")
            if isinstance(out, Mapping):
                text = str(out.get("text") or "")

        if not text:
            raise OcrError("Gemini OCR returned an empty payload.")

        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise OcrError(f"Failed to parse Gemini OCR JSON: {exc}") from None

        if not isinstance(parsed, Mapping):
            raise OcrError(f"Expected object from Gemini OCR, got {type(parsed).__name__}")

        raw_text = str(parsed.get("raw_text") or "")

        # kv parsing: list[{"key": ..., "value": ...}] or dict
        kv_raw = parsed.get("kv")
        kv_dict: dict[str, Any] = {}
        if isinstance(kv_raw, list):
            for item in kv_raw:
                if isinstance(item, Mapping) and "key" in item and "value" in item:
                    kv_dict[str(item["key"])] = str(item["value"])
        elif isinstance(kv_raw, Mapping):
            kv_dict = {str(k): v for k, v in kv_raw.items()}

        # tables parsing: list[{"headers": [...], "rows": [[...]]}]
        tables_raw = parsed.get("tables")
        tables_list: list[dict[str, Any]] = []
        if isinstance(tables_raw, list):
            for tbl in tables_raw:
                if isinstance(tbl, Mapping):
                    headers = [str(h) for h in tbl.get("headers") or []]
                    rows_raw = tbl.get("rows") or []
                    rows: list[dict[str, str]] = []
                    if isinstance(rows_raw, list):
                        for row in rows_raw:
                            if isinstance(row, list):
                                rows.append(dict(zip(headers, [str(c) for c in row])))
                            elif isinstance(row, Mapping):
                                rows.append({str(k): str(v) for k, v in row.items()})
                    tables_list.append({"headers": headers, "rows": rows})

        visual_notes_raw = parsed.get("visual_notes")
        visual_notes: tuple[str, ...] = ()
        if isinstance(visual_notes_raw, (list, tuple)):
            visual_notes = tuple(str(n) for n in visual_notes_raw if str(n).strip())

        return OcrResult(
            raw_text=raw_text,
            kv=kv_dict,
            tables=tables_list,
            visual_notes=visual_notes,
        )


class NoopOcrAdapter:
    """Default no-op OCR adapter that extracts nothing."""

    is_enabled: bool = False

    def extract_visual(self, content: bytes, *, filename: str, mime_type: str) -> OcrResult:
        return OcrResult()


class FakeOcrAdapter:
    """Deterministic test double for offline testing."""

    is_enabled: bool = True

    def __init__(
        self,
        handler: Mapping[str, OcrResult] | Callable[[str, str, bytes], OcrResult] | None = None,
    ) -> None:
        self.handler = handler
        self.calls: list[dict[str, Any]] = []

    def extract_visual(self, content: bytes, *, filename: str, mime_type: str) -> OcrResult:
        self.calls.append({"filename": filename, "mime_type": mime_type, "content": content})
        if callable(self.handler):
            return self.handler(filename, mime_type, content)
        if isinstance(self.handler, Mapping):
            if filename in self.handler:
                return self.handler[filename]
            if mime_type in self.handler:
                return self.handler[mime_type]
        return OcrResult()
