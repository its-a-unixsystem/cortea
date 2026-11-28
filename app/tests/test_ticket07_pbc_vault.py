"""Offline unit tests for PBC HTTP protocol handling and document extractors."""

from __future__ import annotations

import hashlib
import json
import zlib

import httpx
import pytest

from cortea.adapters import (
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
    PbcTooBroadError,
)
from cortea.pbc import extract_document_content
from helpers import build_minimal_png


def test_http_adapter_pbc_download_usage_protocol_and_secret_redaction() -> None:
    seen: list[httpx.Request] = []
    doc_payload = b"PDF-CONTENT-BYTES"
    doc_sha = hashlib.sha256(doc_payload).hexdigest()
    secret = "super-secret-bearer-token-07"

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/api/practice/pbc":
            entries = json.loads(request.content.decode("utf-8"))["transaction_ids"]
            if entries == ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"]:
                return httpx.Response(422, json={"code": "CLARIFICATION_REQUIRED", "reason": "too_broad"})
            if entries == ["GJ-RATE-LIMIT"]:
                return httpx.Response(429, headers={"Retry-After": "1.5"}, text="slow down")
            if entries == ["GJ-UNAVAIL"]:
                return httpx.Response(503, headers={"Retry-After": "2"}, text="busy")
            if entries == ["GJ-SECRET-LEAK"]:
                return httpx.Response(500, text="x" * 290 + secret)
            return httpx.Response(
                200, json={"entries": [{"entry_number": e, "status": "no_evidence", "documents": []} for e in entries]}
            )
        if request.url.path == "/api/practice/documents/doc-100":
            return httpx.Response(
                200, content=doc_payload, headers={"X-Content-SHA256": doc_sha, "Content-Type": "application/pdf"}
            )
        if request.url.path == "/api/practice/documents/doc-err":
            return httpx.Response(403, text=f"Forbidden for {secret}")
        if request.url.path == "/api/practice/usage":
            return httpx.Response(200, json={"metered_units": 12})
        if request.url.path == "/api/broken/usage":
            return httpx.Response(401, text=f"Bad token {secret}")
        return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test", bearer_token=secret, transport=httpx.MockTransport(handler)
    )

    with pytest.raises(ValueError, match="1 and 3"):
        adapter.request_pbc("practice", ["E1", "E2", "E3", "E4"], idempotency_key="k1")

    assert adapter.request_pbc("practice", ["GJ-1"], idempotency_key="idem-abc")["entries"][0]["entry_number"] == "GJ-1"
    assert seen[-1].headers["Authorization"] == f"Bearer {secret}"
    assert seen[-1].headers["Idempotency-Key"] == "idem-abc"

    with pytest.raises(PbcTooBroadError):
        adapter.request_pbc("practice", ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"], idempotency_key="idem-tb")

    with pytest.raises(GatewayRetryableError) as exc_429:
        adapter.request_pbc("practice", ["GJ-RATE-LIMIT"], idempotency_key="idem-429")
    assert exc_429.value.status_code == 429 and exc_429.value.retry_after == pytest.approx(1.5)

    with pytest.raises(GatewayRetryableError) as exc_503:
        adapter.request_pbc("practice", ["GJ-UNAVAIL"], idempotency_key="idem-503")
    assert exc_503.value.status_code == 503 and exc_503.value.retry_after == pytest.approx(2.0)

    with pytest.raises(GatewayError) as exc_500:
        adapter.request_pbc("practice", ["GJ-SECRET-LEAK"], idempotency_key="idem-500")
    assert secret not in str(exc_500.value) and "super-secr" not in str(exc_500.value)

    raw, headers = adapter.download_document("practice", "doc-100")
    assert raw == doc_payload and (headers.get("x-content-sha256") or headers.get("X-Content-SHA256")) == doc_sha
    with pytest.raises(ValueError, match="document_id"):
        adapter.download_document("practice", "../secret")
    with pytest.raises(GatewayError) as exc_doc:
        adapter.download_document("practice", "doc-err")
    assert secret not in str(exc_doc.value)

    assert adapter.get_usage("practice")["metered_units"] == 12
    with pytest.raises(GatewayError) as exc_usage:
        adapter.get_usage("broken")
    assert secret not in str(exc_usage.value)


def test_pbc_csv_multiline_and_png_bounded_decompression_extractors() -> None:
    csv_ext = extract_document_content(
        b'Item,Description\nWidget,"First paragraph\n\nSecond paragraph"\n',
        filename="items.csv",
        content_type="text/csv",
    )
    assert csv_ext.tables[0]["headers"] == ["Item", "Description"]
    assert csv_ext.tables[0]["rows"] == [{"Item": "Widget", "Description": "First paragraph\n\nSecond paragraph"}]
    assert "Item" not in csv_ext.kv

    huge = zlib.compress(b"A" * (512 * 1024))  # exceeds 256 KiB per-chunk limit
    small = zlib.compress(b"valid-note")
    png_bytes = build_minimal_png(
        1,
        1,
        {"Title": "Receipt"},
        extra_chunks=[
            (b"zTXt", b"BombZ\x00\x00" + huge),
            (b"iTXt", b"BombI\x00\x01\x00\x00\x00" + huge),
            (b"zTXt", b"SmallZ\x00\x00" + small),
        ],
    )
    png_ext = extract_document_content(png_bytes, filename="bomb.png", content_type="image/png")
    assert "BombZ" not in png_ext.kv and "BombI" not in png_ext.kv
    assert png_ext.kv["SmallZ"] == "valid-note" and png_ext.kv["Title"] == "Receipt"
