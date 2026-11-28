"""Stage 4 guarded PBC vault, protocol orchestration, SHA-256 verification, and text extraction."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import struct
import tempfile
import threading
import time
import zlib
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pypdf
from bs4 import BeautifulSoup

from cortea import db
from cortea.adapters.gateway import (
    AuditClueGateway,
    GatewayError,
    GatewayRetryableError,
    PbcTooBroadError,
)
from cortea.models import PbcDocumentRef, PbcRequestResult, UsageSummary

MAX_PBC_BATCH_SIZE = 3
MAX_PBC_CONCURRENCY = 4
MAX_PBC_REQUESTS_PER_MINUTE = 60
DEFAULT_MAX_RETRIES = 5
DEFAULT_BASE_BACKOFF_SECONDS = 0.5
MAX_RETRY_DELAY_SECONDS = 60.0

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_KV_LINE_RE = re.compile(r"^([A-Za-z][A-Za-z0-9 _/#()-]{1,48}):\s+(.+)$")

_PBC_DDL = """
CREATE TABLE IF NOT EXISTS pbc_entry_cache (
    entry_number TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    document_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    idempotency_key TEXT,
    response_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pbc_documents (
    document_id TEXT PRIMARY KEY,
    entry_number TEXT NOT NULL,
    filename TEXT NOT NULL,
    content_type TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL,
    local_path TEXT NOT NULL,
    kv_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    tables_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_text TEXT NOT NULL DEFAULT '',
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector(
            'english',
            coalesce(document_id, '') || ' ' ||
            coalesce(entry_number, '') || ' ' ||
            coalesce(filename, '') || ' ' ||
            coalesce(raw_text, '')
        )
    ) STORED,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pbc_docs_entry ON pbc_documents (entry_number);
CREATE INDEX IF NOT EXISTS idx_pbc_docs_search_tsv ON pbc_documents USING GIN (search_tsv);
"""


class SlidingWindowRateLimiter:
    """Thread-safe sliding-window rate limiter enforcing <= N requests per window."""

    def __init__(
        self,
        *,
        max_requests: int = MAX_PBC_REQUESTS_PER_MINUTE,
        window_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_requests < 1:
            raise ValueError("max_requests must be >= 1")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._clock = clock
        self._sleep = sleep_fn
        self._timestamps: deque[float] = deque()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        """Block until a request slot is available within the sliding window."""
        while True:
            with self._lock:
                now = self._clock()
                cutoff = now - self._window_seconds
                while self._timestamps and self._timestamps[0] <= cutoff:
                    self._timestamps.popleft()
                if len(self._timestamps) < self._max_requests:
                    self._timestamps.append(now)
                    return
                wait_seconds = max(0.0, (self._timestamps[0] + self._window_seconds) - now)
            if wait_seconds > 0:
                self._sleep(wait_seconds)


@dataclass(frozen=True, slots=True)
class _ParsedDocMeta:
    document_id: str
    entry_number: str
    filename: str
    content_type: str


@dataclass(frozen=True, slots=True)
class _ParsedEntryOutcome:
    entry_number: str
    status: str
    documents: tuple[_ParsedDocMeta, ...]
    raw_payload: dict[str, Any]
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class ExtractedDocumentContent:
    kv: dict[str, Any]
    tables: list[dict[str, Any]]
    raw_text: str


def ensure_pbc_tables(conn: psycopg.Connection[Any]) -> None:
    """Create `pbc_entry_cache` and `pbc_documents` tables and GIN indexes if absent."""
    conn.execute(_PBC_DDL)


def compute_idempotency_key(dataset: str, entry_numbers: Sequence[str]) -> str:
    """Compute a deterministic Idempotency-Key for a dataset + batch of Journal Entries."""
    canonical = f"{dataset}:pbc:{','.join(sorted(entry_numbers))}"
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"cortea-{digest}"


def _sanitize_component(value: str, fallback: str) -> str:
    base = Path(value).name.strip()
    cleaned = _SAFE_FILENAME_RE.sub("_", base).strip("._")
    return cleaned or fallback


def _build_vault_file_path(vault_dir: Path, dataset: str, document_id: str, filename: str) -> Path:
    target_dir = vault_dir / dataset
    safe_doc_id = _sanitize_component(document_id, "doc")
    safe_filename = _sanitize_component(filename, f"{safe_doc_id}.bin")
    if safe_filename.startswith(f"{safe_doc_id}_") or safe_filename == safe_doc_id:
        dest_name = safe_filename
    else:
        dest_name = f"{safe_doc_id}_{safe_filename}"
    dest = (target_dir / dest_name).resolve()
    resolved_dir = target_dir.resolve()
    if not dest.is_relative_to(resolved_dir):
        raise ValueError(f"Unsafe vault destination path for document {document_id!r}")
    return target_dir / dest_name


def _write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".pbc_tmp_", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def _lookup_header_ci(headers: Mapping[str, str], name: str) -> str | None:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return None


def _normalize_and_validate_entry_inputs(entry_numbers: Sequence[str]) -> list[str]:
    """Strip, deduplicate (preserving order), and locally reject empty inputs or JEL-* Line IDs."""
    deduped: list[str] = []
    seen: set[str] = set()
    invalid_line_ids: list[str] = []

    for raw in entry_numbers:
        cleaned = raw.strip()
        if not cleaned:
            continue
        if cleaned.upper().startswith("JEL-"):
            invalid_line_ids.append(cleaned)
            continue
        if cleaned not in seen:
            seen.add(cleaned)
            deduped.append(cleaned)

    if invalid_line_ids:
        bad_str = ", ".join(invalid_line_ids)
        raise ValueError(
            f"Journal Line IDs ({bad_str}) cannot be requested for PBC Documents. "
            "Pass Journal Entry numbers (e.g., GJ-...) instead of JEL-... Line IDs."
        )

    if not deduped:
        raise ValueError("At least one Journal Entry number is required for a PBC request.")

    return deduped


def _parse_doc_meta(raw_doc: Mapping[str, Any], default_entry: str) -> _ParsedDocMeta:
    doc_id = str(raw_doc.get("document_id") or raw_doc.get("id") or "").strip()
    if not doc_id:
        raise GatewayError(f"Malformed PBC document metadata missing document_id: {raw_doc!r}")
    entry_no = str(raw_doc.get("entry_number") or default_entry).strip()
    filename = str(raw_doc.get("filename") or raw_doc.get("name") or f"{doc_id}.bin").strip()
    content_type = str(
        raw_doc.get("content_type") or raw_doc.get("mime_type") or ""
    ).strip()
    return _ParsedDocMeta(
        document_id=doc_id,
        entry_number=entry_no,
        filename=filename,
        content_type=content_type,
    )


def _parse_pbc_batch_response(
    batch: Sequence[str],
    payload: Mapping[str, Any],
    *,
    idempotency_key: str,
) -> list[_ParsedEntryOutcome]:
    """Normalize server PBC JSON payloads (per-entry or flat-documents) into per-entry outcomes."""
    outcomes: dict[str, _ParsedEntryOutcome] = {}

    entries_field = payload.get("entries")
    if entries_field is None:
        entries_field = payload.get("results")

    if isinstance(entries_field, list):
        for item in entries_field:
            if not isinstance(item, Mapping):
                continue
            entry_no = str(item.get("entry_number") or "").strip()
            if not entry_no:
                continue
            raw_docs = item.get("documents") or []
            parsed_docs = tuple(
                _parse_doc_meta(d, entry_no)
                for d in raw_docs
                if isinstance(d, Mapping)
            )
            raw_status = str(item.get("status") or "").strip().lower()
            if not raw_status:
                raw_status = "granted" if parsed_docs else "no_evidence"
            outcomes[entry_no] = _ParsedEntryOutcome(
                entry_number=entry_no,
                status=raw_status,
                documents=parsed_docs,
                raw_payload=dict(item),
                idempotency_key=idempotency_key,
            )
    elif isinstance(entries_field, Mapping):
        for entry_no, item in entries_field.items():
            entry_str = str(entry_no).strip()
            if isinstance(item, Mapping):
                raw_docs = item.get("documents") or []
                parsed_docs = tuple(
                    _parse_doc_meta(d, entry_str)
                    for d in raw_docs
                    if isinstance(d, Mapping)
                )
                raw_status = str(item.get("status") or "").strip().lower()
                if not raw_status:
                    raw_status = "granted" if parsed_docs else "no_evidence"
                outcomes[entry_str] = _ParsedEntryOutcome(
                    entry_number=entry_str,
                    status=raw_status,
                    documents=parsed_docs,
                    raw_payload=dict(item),
                    idempotency_key=idempotency_key,
                )
    else:
        docs_by_entry: dict[str, list[_ParsedDocMeta]] = {e: [] for e in batch}
        raw_docs = payload.get("documents") or []
        if isinstance(raw_docs, list):
            for raw_doc in raw_docs:
                if not isinstance(raw_doc, Mapping):
                    continue
                default_e = batch[0] if len(batch) == 1 else ""
                doc = _parse_doc_meta(raw_doc, default_e)
                if doc.entry_number:
                    docs_by_entry.setdefault(doc.entry_number, []).append(doc)
        unavailable_set = {str(e) for e in (payload.get("unavailable") or [])}
        no_evidence_set = {str(e) for e in (payload.get("no_evidence") or [])}
        for entry_no in batch:
            docs = tuple(docs_by_entry.get(entry_no, ()))
            if docs:
                status = "granted"
            elif entry_no in unavailable_set:
                status = "unavailable"
            elif entry_no in no_evidence_set:
                status = "no_evidence"
            else:
                status = "no_evidence"
            outcomes[entry_no] = _ParsedEntryOutcome(
                entry_number=entry_no,
                status=status,
                documents=docs,
                raw_payload={"entry_number": entry_no, "status": status},
                idempotency_key=idempotency_key,
            )

    ordered: list[_ParsedEntryOutcome] = []
    for entry_no in batch:
        if entry_no in outcomes:
            ordered.append(outcomes[entry_no])
        else:
            ordered.append(
                _ParsedEntryOutcome(
                    entry_number=entry_no,
                    status="no_evidence",
                    documents=(),
                    raw_payload={"entry_number": entry_no, "status": "no_evidence"},
                    idempotency_key=idempotency_key,
                )
            )
    return ordered


def _call_with_retry[T](
    fn: Callable[[], T],
    *,
    rate_limiter: SlidingWindowRateLimiter,
    semaphore: threading.Semaphore,
    max_retries: int = DEFAULT_MAX_RETRIES,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> T:
    """Invoke a gateway operation enforcing rate limit, concurrency cap, and Retry-After retries."""
    attempt = 0
    while True:
        rate_limiter.acquire()
        with semaphore:
            try:
                return fn()
            except GatewayRetryableError as exc:
                if attempt >= max_retries:
                    raise
                delay = (
                    exc.retry_after
                    if exc.retry_after is not None
                    else DEFAULT_BASE_BACKOFF_SECONDS * (2**attempt)
                )
                delay = min(max(0.0, delay), MAX_RETRY_DELAY_SECONDS)
                attempt += 1
        if delay > 0:
            sleep_fn(delay)


def _resolve_batch_with_bisection(
    *,
    gateway: AuditClueGateway,
    dataset: str,
    batch: Sequence[str],
    rate_limiter: SlidingWindowRateLimiter,
    semaphore: threading.Semaphore,
    max_retries: int = DEFAULT_MAX_RETRIES,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[_ParsedEntryOutcome]:
    """Fetch a <=3-entry PBC batch, replaying Idempotency-Key on 429/503 and bisecting on 422."""
    entries = list(batch)
    idem_key = compute_idempotency_key(dataset, entries)
    try:
        payload = _call_with_retry(
            lambda: gateway.request_pbc(dataset, entries, idempotency_key=idem_key),
            rate_limiter=rate_limiter,
            semaphore=semaphore,
            max_retries=max_retries,
            sleep_fn=sleep_fn,
        )
        return _parse_pbc_batch_response(entries, payload, idempotency_key=idem_key)
    except PbcTooBroadError:
        if len(entries) <= 1:
            raise
        mid = len(entries) // 2
        left = _resolve_batch_with_bisection(
            gateway=gateway,
            dataset=dataset,
            batch=entries[:mid],
            rate_limiter=rate_limiter,
            semaphore=semaphore,
            max_retries=max_retries,
            sleep_fn=sleep_fn,
        )
        right = _resolve_batch_with_bisection(
            gateway=gateway,
            dataset=dataset,
            batch=entries[mid:],
            rate_limiter=rate_limiter,
            semaphore=semaphore,
            max_retries=max_retries,
            sleep_fn=sleep_fn,
        )
        return left + right


def _clean_pg_text(text: str) -> str:
    """Strip NUL bytes rejected by PostgreSQL TEXT columns and normalize newlines."""
    return text.replace("\x00", "").replace("\r\n", "\n").replace("\r", "\n").strip()


def _extract_kv_from_lines(text: str) -> dict[str, Any]:
    kv: dict[str, Any] = {}
    for line in text.splitlines():
        m = _KV_LINE_RE.match(line.strip())
        if m:
            kv[m.group(1).strip()] = m.group(2).strip()
    return kv


def _extract_pdf(content: bytes) -> ExtractedDocumentContent:
    reader = pypdf.PdfReader(io.BytesIO(content))
    pages = [_clean_pg_text(page.extract_text() or "") for page in reader.pages]
    raw_text = "\n\n".join(p for p in pages if p)
    kv: dict[str, Any] = {"page_count": len(reader.pages)}
    if reader.metadata:
        for meta_key, meta_val in reader.metadata.items():
            clean_key = str(meta_key).lstrip("/").strip()
            clean_val = _clean_pg_text(str(meta_val))
            if clean_key and clean_val:
                kv[clean_key] = clean_val
    kv.update(_extract_kv_from_lines(raw_text))
    return ExtractedDocumentContent(kv=kv, tables=[], raw_text=raw_text)


def _extract_html(content: bytes) -> ExtractedDocumentContent:
    html_text = _clean_pg_text(content.decode("utf-8", errors="replace"))
    soup = BeautifulSoup(html_text, "html.parser")
    for tag in soup.find_all(["style", "script", "svg"]):
        tag.decompose()

    kv: dict[str, Any] = {}
    title_el = soup.find("h1") or soup.select_one(".subject") or soup.find("title")
    if title_el:
        title_str = _clean_pg_text(title_el.get_text(" ", strip=True))
        if title_str:
            kv["title"] = title_str

    for item in soup.select(".metabar > div"):
        lb = item.select_one(".lb")
        vl = item.select_one(".vl")
        if lb and vl:
            k = _clean_pg_text(lb.get_text(" ", strip=True))
            v = _clean_pg_text(vl.get_text(" ", strip=True))
            if k:
                kv[k] = v

    date_el = soup.select_one(".date")
    if date_el:
        d_str = _clean_pg_text(date_el.get_text(" ", strip=True))
        if d_str:
            kv["Document date"] = d_str

    for kv_table in soup.select("table.kv"):
        for tr in kv_table.find_all("tr"):
            th = tr.find("th")
            td = tr.find("td")
            if th and td:
                k = _clean_pg_text(th.get_text(" ", strip=True))
                v = _clean_pg_text(td.get_text(" ", strip=True))
                if k:
                    kv[k] = v

    for dl in soup.find_all("dl"):
        dts = dl.find_all("dt")
        dds = dl.find_all("dd")
        for dt, dd in zip(dts, dds):
            k = _clean_pg_text(dt.get_text(" ", strip=True))
            v = _clean_pg_text(dd.get_text(" ", strip=True))
            if k:
                kv[k] = v

    signatories: list[dict[str, str]] = []
    for sig in soup.select(".signoff .sig"):
        name_el = sig.select_one(".sig-name")
        role_el = sig.select_one(".sig-role")
        sig_entry: dict[str, str] = {}
        if name_el:
            sig_entry["name"] = _clean_pg_text(name_el.get_text(" ", strip=True))
        if role_el:
            sig_entry["role"] = _clean_pg_text(role_el.get_text(" ", strip=True))
        if sig_entry:
            signatories.append(sig_entry)
    if signatories:
        kv["signatories"] = signatories

    tables: list[dict[str, Any]] = []
    for table in soup.find_all("table"):
        classes = set(table.get("class") or [])
        if "kv" in classes or "pfrow" in classes:
            continue
        thead = table.find("thead")
        headers: list[str] = []
        body_rows: list[Any] = []
        if thead:
            headers = [_clean_pg_text(th.get_text(" ", strip=True)) for th in thead.find_all("th")]
            tbody = table.find("tbody") or table
            body_rows = [
                tr for tr in tbody.find_all("tr") if tr.find_parent("thead") is None
            ]
        else:
            all_trs = table.find_all("tr")
            if all_trs and all_trs[0].find_all("th"):
                headers = [
                    _clean_pg_text(th.get_text(" ", strip=True))
                    for th in all_trs[0].find_all("th")
                ]
                body_rows = all_trs[1:]
        if not headers:
            continue
        parsed_rows: list[dict[str, str]] = []
        for tr in body_rows:
            cells = [_clean_pg_text(td.get_text(" ", strip=True)) for td in tr.find_all(["td", "th"])]
            if not any(cells):
                continue
            row_dict = {
                headers[i]: (cells[i] if i < len(cells) else "")
                for i in range(len(headers))
            }
            parsed_rows.append(row_dict)
        tables.append({"headers": headers, "rows": parsed_rows})

    raw_lines = [
        _clean_pg_text(line)
        for line in soup.get_text("\n").splitlines()
        if line.strip()
    ]
    raw_text = "\n".join(raw_lines)
    return ExtractedDocumentContent(kv=kv, tables=tables, raw_text=raw_text)


def _extract_csv(content: bytes) -> ExtractedDocumentContent:
    try:
        decoded = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        decoded = content.decode("latin-1", errors="replace")
    cleaned = _clean_pg_text(decoded)
    lines = cleaned.split("\n") if cleaned else []

    kv: dict[str, Any] = {}
    blank_idx: int | None = None
    for idx, line in enumerate(lines):
        if line.strip() == "":
            blank_idx = idx
            break

    data_lines = lines
    if blank_idx is not None and 0 < blank_idx < len(lines) - 1:
        preamble_rows = list(csv.reader(lines[:blank_idx]))
        # Treat as metadata preamble when every non-empty row has <= 2 columns
        if preamble_rows and all(1 <= len(r) <= 2 for r in preamble_rows if any(c.strip() for c in r)):
            for prow in preamble_rows:
                if len(prow) >= 2 and prow[0].strip():
                    kv[prow[0].strip()] = prow[1].strip()
            data_lines = [ln for ln in lines[blank_idx + 1 :] if ln.strip()]

    reader = csv.reader(data_lines)
    parsed_all = [row for row in reader if any(cell.strip() for cell in row)]
    tables: list[dict[str, Any]] = []
    text_parts: list[str] = [f"{k}: {v}" for k, v in kv.items()]

    if parsed_all:
        headers = [h.strip() for h in parsed_all[0]]
        rows: list[dict[str, str]] = []
        for row in parsed_all[1:]:
            row_dict = {
                headers[i]: (row[i].strip() if i < len(row) else "")
                for i in range(len(headers))
            }
            rows.append(row_dict)
            text_parts.append(" | ".join(f"{k}={v}" for k, v in row_dict.items() if v))
        kv["columns"] = headers
        kv["row_count"] = len(rows)
        tables.append({"headers": headers, "rows": rows})

    return ExtractedDocumentContent(kv=kv, tables=tables, raw_text="\n".join(text_parts))


def _parse_png_metadata(content: bytes) -> dict[str, Any]:
    meta: dict[str, Any] = {"format": "PNG"}
    pos = 8  # skip 8-byte PNG signature
    total = len(content)
    while pos + 8 <= total:
        length, chunk_type = struct.unpack(">I4s", content[pos : pos + 8])
        pos += 8
        if pos + length + 4 > total:
            break
        chunk_data = content[pos : pos + length]
        pos += length + 4  # data + CRC
        if chunk_type == b"IHDR" and len(chunk_data) >= 10:
            width, height, bit_depth, color_type = struct.unpack(">IIBB", chunk_data[:10])
            meta["width"] = width
            meta["height"] = height
            meta["bit_depth"] = bit_depth
            meta["color_type"] = color_type
        elif chunk_type == b"tEXt" and b"\x00" in chunk_data:
            raw_k, raw_v = chunk_data.split(b"\x00", 1)
            k = _clean_pg_text(raw_k.decode("latin-1", errors="replace"))
            v = _clean_pg_text(raw_v.decode("latin-1", errors="replace"))
            if k and v:
                meta[k] = v
        elif chunk_type == b"zTXt" and b"\x00" in chunk_data:
            raw_k, rest = chunk_data.split(b"\x00", 1)
            if len(rest) >= 2 and rest[0] == 0:
                try:
                    raw_v = zlib.decompress(rest[1:])
                    k = _clean_pg_text(raw_k.decode("latin-1", errors="replace"))
                    v = _clean_pg_text(raw_v.decode("latin-1", errors="replace"))
                    if k and v:
                        meta[k] = v
                except zlib.error:
                    pass
        elif chunk_type == b"iTXt" and b"\x00" in chunk_data:
            parts = chunk_data.split(b"\x00", 1)
            k = _clean_pg_text(parts[0].decode("utf-8", errors="replace"))
            rest = parts[1]
            if len(rest) >= 2:
                comp_flag = rest[0]
                after_flags = rest[2:]
                sub = after_flags.split(b"\x00", 2)
                if len(sub) == 3:
                    text_bytes = sub[2]
                    if comp_flag == 1:
                        try:
                            text_bytes = zlib.decompress(text_bytes)
                        except zlib.error:
                            text_bytes = b""
                    v = _clean_pg_text(text_bytes.decode("utf-8", errors="replace"))
                    if k and v:
                        meta[k] = v
        elif chunk_type == b"IEND":
            break
    return meta


def _parse_jpeg_metadata(content: bytes) -> dict[str, Any]:
    meta: dict[str, Any] = {"format": "JPEG"}
    pos = 2  # skip 0xFFD8
    total = len(content)
    comments: list[str] = []
    while pos + 4 <= total:
        if content[pos] != 0xFF:
            break
        while pos < total and content[pos] == 0xFF:
            pos += 1
        if pos >= total:
            break
        marker = content[pos]
        pos += 1
        if marker in {0xD8, 0xD9, 0x01} or (0xD0 <= marker <= 0xD7):
            continue
        if pos + 2 > total:
            break
        seg_len = struct.unpack(">H", content[pos : pos + 2])[0]
        if seg_len < 2 or pos + seg_len > total:
            break
        seg_data = content[pos + 2 : pos + seg_len]
        pos += seg_len
        if marker in {0xC0, 0xC1, 0xC2, 0xC3} and len(seg_data) >= 5:
            height, width = struct.unpack(">HH", seg_data[1:5])
            meta["width"] = width
            meta["height"] = height
        elif marker == 0xFE:
            c = _clean_pg_text(seg_data.decode("utf-8", errors="replace"))
            if c:
                comments.append(c)
        elif marker == 0xE1:
            printable = re.findall(rb"[ -~]{5,}", seg_data)
            if printable:
                meta["exif_strings"] = [
                    _clean_pg_text(s.decode("ascii", errors="ignore")) for s in printable[:20]
                ]
    if comments:
        meta["comment"] = " ".join(comments)
    return meta


def _extract_image(
    content: bytes,
    *,
    filename: str,
    content_type: str,
) -> ExtractedDocumentContent:
    kv: dict[str, Any] = {
        "filename": filename,
        "content_type": content_type,
        "byte_size": len(content),
    }
    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        kv.update(_parse_png_metadata(content))
    elif content.startswith(b"\xff\xd8"):
        kv.update(_parse_jpeg_metadata(content))
    elif content.startswith((b"GIF87a", b"GIF89a")) and len(content) >= 10:
        w, h = struct.unpack("<HH", content[6:10])
        kv.update({"format": "GIF", "width": w, "height": h})
    elif content.startswith(b"BM") and len(content) >= 26:
        w, h = struct.unpack("<ii", content[18:26])
        kv.update({"format": "BMP", "width": abs(w), "height": abs(h)})
    elif content.startswith(b"RIFF") and content[8:12] == b"WEBP":
        kv["format"] = "WEBP"
    else:
        kv["format"] = Path(filename).suffix.lstrip(".").upper() or "IMAGE"

    text_parts: list[str] = [f"Image: {filename}", f"Format: {kv.get('format', 'IMAGE')}"]
    if "width" in kv and "height" in kv:
        text_parts.append(f"Dimensions: {kv['width']}x{kv['height']}")
    skip_keys = {"filename", "content_type", "byte_size", "format", "width", "height", "bit_depth", "color_type"}
    for k, v in kv.items():
        if k in skip_keys:
            continue
        if isinstance(v, list):
            text_parts.append(f"{k}: {' '.join(str(x) for x in v)}")
        else:
            text_parts.append(f"{k}: {v}")
    return ExtractedDocumentContent(kv=kv, tables=[], raw_text=_clean_pg_text("\n".join(text_parts)))


def extract_document_content(
    content: bytes,
    *,
    filename: str,
    content_type: str = "",
) -> ExtractedDocumentContent:
    """Extract searchable text, key-value metadata, and structured tables from a PBC Document."""
    ext = Path(filename).suffix.lower()
    ct = content_type.lower().split(";", 1)[0].strip()

    if ct == "application/pdf" or ext == ".pdf" or content.startswith(b"%PDF-"):
        return _extract_pdf(content)
    if ct in {"text/html", "application/xhtml+xml"} or ext in {".html", ".htm"}:
        return _extract_html(content)
    if ct in {"text/csv", "application/csv"} or ext == ".csv":
        return _extract_csv(content)
    if (
        ct.startswith("image/")
        or ext in {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp", ".tif", ".tiff"}
        or content.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8", b"GIF87a", b"GIF89a"))
    ):
        return _extract_image(content, filename=filename, content_type=content_type)

    text = _clean_pg_text(content.decode("utf-8", errors="replace"))
    kv = _extract_kv_from_lines(text)
    if ct == "application/json" or ext == ".json":
        try:
            parsed_json = json.loads(text)
            if isinstance(parsed_json, dict):
                kv.update({str(k): v for k, v in parsed_json.items()})
        except json.JSONDecodeError:
            pass
    return ExtractedDocumentContent(kv=kv, tables=[], raw_text=text)


def _load_cached_documents_for_entries(
    conn: psycopg.Connection[Any],
    cached_entries: Sequence[str],
    tables: set[str],
) -> list[PbcDocumentRef]:
    """Return cached PbcDocumentRef records associated with already-cached entries."""
    if not cached_entries or "pbc_entry_cache" not in tables or "pbc_documents" not in tables:
        return []

    cache_rows = conn.execute(
        """
        SELECT entry_number, document_ids
        FROM pbc_entry_cache
        WHERE entry_number = ANY(%s)
        """,
        (list(cached_entries),),
    ).fetchall()

    entry_to_doc_ids: dict[str, list[str]] = {}
    all_doc_ids: set[str] = set()
    for entry_no, doc_ids in cache_rows:
        ids_list = [str(d) for d in (doc_ids or [])]
        entry_to_doc_ids[str(entry_no)] = ids_list
        all_doc_ids.update(ids_list)

    if not all_doc_ids:
        return []

    doc_rows = conn.execute(
        """
        SELECT document_id, entry_number, filename, sha256, local_path
        FROM pbc_documents
        WHERE document_id = ANY(%s)
        """,
        (list(all_doc_ids),),
    ).fetchall()
    docs_by_id = {
        str(r[0]): (str(r[1]), str(r[2]), str(r[3]), str(r[4]))
        for r in doc_rows
    }

    refs: list[PbcDocumentRef] = []
    seen_pairs: set[tuple[str, str]] = set()
    for entry_no in cached_entries:
        for doc_id in entry_to_doc_ids.get(entry_no, []):
            if (doc_id, entry_no) in seen_pairs or doc_id not in docs_by_id:
                continue
            seen_pairs.add((doc_id, entry_no))
            _, filename, sha256, local_path_str = docs_by_id[doc_id]
            refs.append(
                PbcDocumentRef(
                    document_id=doc_id,
                    entry_number=entry_no,
                    filename=filename,
                    sha256=sha256,
                    local_path=Path(local_path_str) if local_path_str else None,
                )
            )
    return refs


def _load_existing_docs_map(
    conn: psycopg.Connection[Any],
    doc_ids: Sequence[str],
) -> dict[str, tuple[str, str, str]]:
    if not doc_ids:
        return {}
    rows = conn.execute(
        """
        SELECT document_id, filename, sha256, local_path
        FROM pbc_documents
        WHERE document_id = ANY(%s)
        """,
        (list(doc_ids),),
    ).fetchall()
    return {str(r[0]): (str(r[1]), str(r[2]), str(r[3])) for r in rows}


def _verify_and_store_document(
    *,
    gateway: AuditClueGateway,
    dataset: str,
    doc: _ParsedDocMeta,
    vault_dir: Path,
    rate_limiter: SlidingWindowRateLimiter,
    semaphore: threading.Semaphore,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[str, str, Path, ExtractedDocumentContent]:
    content, headers = _call_with_retry(
        lambda: gateway.download_document(dataset, doc.document_id),
        rate_limiter=rate_limiter,
        semaphore=semaphore,
        sleep_fn=sleep_fn,
    )
    expected_sha = _lookup_header_ci(headers, "X-Content-SHA256")
    if not expected_sha or not expected_sha.strip():
        raise GatewayError(
            f"Missing X-Content-SHA256 header when downloading PBC document {doc.document_id!r}."
        )
    actual_sha = hashlib.sha256(content).hexdigest().lower()
    if actual_sha != expected_sha.strip().lower():
        raise GatewayError(
            f"X-Content-SHA256 mismatch for PBC document {doc.document_id!r}: "
            f"expected {expected_sha.strip().lower()}, got {actual_sha}."
        )

    resolved_content_type = (
        doc.content_type
        or (_lookup_header_ci(headers, "Content-Type") or "").split(";", 1)[0].strip()
    )
    extracted = extract_document_content(
        content,
        filename=doc.filename,
        content_type=resolved_content_type,
    )
    local_path = _build_vault_file_path(vault_dir, dataset, doc.document_id, doc.filename)
    _write_bytes_atomic(local_path, content)
    return resolved_content_type, actual_sha, local_path, extracted


def _persist_batch_outcomes(
    conn: psycopg.Connection[Any],
    *,
    schema_name: str,
    outcomes: Sequence[_ParsedEntryOutcome],
    gateway: AuditClueGateway,
    vault_dir: Path,
    rate_limiter: SlidingWindowRateLimiter,
    semaphore: threading.Semaphore,
    seen_ref_pairs: set[tuple[str, str]],
    sleep_fn: Callable[[float], None],
) -> list[PbcDocumentRef]:
    """Download uncached granted docs, verify SHA-256, extract text, and persist to PostgreSQL."""
    batch_doc_ids = list(
        dict.fromkeys(doc.document_id for out in outcomes for doc in out.documents)
    )
    existing_docs = _load_existing_docs_map(conn, batch_doc_ids)
    refs: list[PbcDocumentRef] = []

    for out in outcomes:
        for doc in out.documents:
            existing = existing_docs.get(doc.document_id)
            if existing is not None and existing[2] and Path(existing[2]).is_file():
                filename, sha256_hex, local_path_str = existing
                local_path = Path(local_path_str)
            else:
                content_type, sha256_hex, local_path, extracted = _verify_and_store_document(
                    gateway=gateway,
                    dataset=schema_name,
                    doc=doc,
                    vault_dir=vault_dir,
                    rate_limiter=rate_limiter,
                    semaphore=semaphore,
                    sleep_fn=sleep_fn,
                )
                filename = doc.filename
                conn.execute(
                    """
                    INSERT INTO pbc_documents (
                        document_id, entry_number, filename, content_type,
                        sha256, local_path, kv_json, tables_json, raw_text
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)
                    ON CONFLICT (document_id) DO UPDATE SET
                        filename = EXCLUDED.filename,
                        content_type = EXCLUDED.content_type,
                        sha256 = EXCLUDED.sha256,
                        local_path = EXCLUDED.local_path,
                        kv_json = EXCLUDED.kv_json,
                        tables_json = EXCLUDED.tables_json,
                        raw_text = EXCLUDED.raw_text
                    """,
                    (
                        doc.document_id,
                        out.entry_number,
                        filename,
                        content_type,
                        sha256_hex,
                        str(local_path),
                        json.dumps(extracted.kv),
                        json.dumps(extracted.tables),
                        extracted.raw_text,
                    ),
                )
                existing_docs[doc.document_id] = (filename, sha256_hex, str(local_path))

            pair = (doc.document_id, out.entry_number)
            if pair not in seen_ref_pairs:
                seen_ref_pairs.add(pair)
                refs.append(
                    PbcDocumentRef(
                        document_id=doc.document_id,
                        entry_number=out.entry_number,
                        filename=filename,
                        sha256=sha256_hex,
                        local_path=local_path,
                    )
                )

        doc_id_list = [d.document_id for d in out.documents]
        conn.execute(
            """
            INSERT INTO pbc_entry_cache (
                entry_number, status, document_ids, idempotency_key, response_json
            )
            VALUES (%s, %s, %s::jsonb, %s, %s::jsonb)
            ON CONFLICT (entry_number) DO NOTHING
            """,
            (
                out.entry_number,
                out.status,
                json.dumps(doc_id_list),
                out.idempotency_key,
                json.dumps(out.raw_payload),
            ),
        )
    conn.commit()
    return refs


def execute_pbc_request(
    conn: psycopg.Connection[Any],
    *,
    schema_name: str,
    entry_numbers: Sequence[str],
    dry_run: bool,
    gateway: AuditClueGateway | None,
    vault_dir: Path,
    max_concurrency: int = MAX_PBC_CONCURRENCY,
    rate_limiter: SlidingWindowRateLimiter | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> PbcRequestResult:
    """Validate inputs locally, partition cached vs uncached entries, and preview or fetch PBC."""
    normalized = _normalize_and_validate_entry_inputs(entry_numbers)

    if not db.schema_exists(conn, schema_name):
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    tables = db.existing_tables(conn, schema_name)
    if "journal_entries" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet (missing journal_entries table). "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )

    db.set_search_path(conn, schema_name)

    existing_rows = conn.execute(
        "SELECT entry_number FROM journal_entries WHERE entry_number = ANY(%s)",
        (normalized,),
    ).fetchall()
    known_entries = {str(r[0]) for r in existing_rows}
    unknown_entries = [e for e in normalized if e not in known_entries]
    if unknown_entries:
        missing_str = ", ".join(unknown_entries)
        raise ValueError(
            f"Unknown Journal Entry numbers not present in dataset {schema_name!r}: {missing_str}"
        )

    cached_set: set[str] = set()
    if "pbc_entry_cache" in tables:
        cached_rows = conn.execute(
            "SELECT entry_number FROM pbc_entry_cache WHERE entry_number = ANY(%s)",
            (normalized,),
        ).fetchall()
        cached_set = {str(r[0]) for r in cached_rows}

    cached_entries = [e for e in normalized if e in cached_set]
    uncached_entries = [e for e in normalized if e not in cached_set]
    cached_docs = _load_cached_documents_for_entries(conn, cached_entries, tables)

    if dry_run or not uncached_entries:
        return PbcRequestResult(
            dataset=schema_name,
            dry_run=dry_run,
            requested_entries=tuple(uncached_entries),
            cached_entries=tuple(cached_entries),
            net_new_units=len(uncached_entries),
            documents=tuple(cached_docs),
        )

    if gateway is None:
        raise RuntimeError("AuditClueGateway is required for live PBC requests.")

    ensure_pbc_tables(conn)
    conn.commit()

    batches = [
        uncached_entries[i : i + MAX_PBC_BATCH_SIZE]
        for i in range(0, len(uncached_entries), MAX_PBC_BATCH_SIZE)
    ]

    effective_concurrency = max(1, min(max_concurrency, MAX_PBC_CONCURRENCY))
    semaphore = threading.Semaphore(effective_concurrency)
    limiter = rate_limiter or SlidingWindowRateLimiter(
        max_requests=MAX_PBC_REQUESTS_PER_MINUTE,
        window_seconds=60.0,
        sleep_fn=sleep_fn,
    )

    newly_fetched_refs: list[PbcDocumentRef] = []
    seen_ref_pairs: set[tuple[str, str]] = {(d.document_id, d.entry_number) for d in cached_docs}
    outcomes_by_batch_idx: dict[int, list[_ParsedEntryOutcome]] = {}

    if len(batches) == 1:
        outcomes = _resolve_batch_with_bisection(
            gateway=gateway,
            dataset=schema_name,
            batch=batches[0],
            rate_limiter=limiter,
            semaphore=semaphore,
            sleep_fn=sleep_fn,
        )
        outcomes_by_batch_idx[0] = outcomes
        newly_fetched_refs.extend(
            _persist_batch_outcomes(
                conn,
                schema_name=schema_name,
                outcomes=outcomes,
                gateway=gateway,
                vault_dir=vault_dir,
                rate_limiter=limiter,
                semaphore=semaphore,
                seen_ref_pairs=seen_ref_pairs,
                sleep_fn=sleep_fn,
            )
        )
    else:
        workers = min(effective_concurrency, len(batches))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_to_idx = {
                executor.submit(
                    _resolve_batch_with_bisection,
                    gateway=gateway,
                    dataset=schema_name,
                    batch=batch,
                    rate_limiter=limiter,
                    semaphore=semaphore,
                    sleep_fn=sleep_fn,
                ): idx
                for idx, batch in enumerate(batches)
            }
            first_error: Exception | None = None
            for future in as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    outcomes = future.result()
                except (GatewayError, ValueError, KeyError, RuntimeError, OSError) as exc:
                    if first_error is None:
                        first_error = exc
                    continue
                outcomes_by_batch_idx[idx] = outcomes
                # Persist each succeeded batch immediately on main thread so units are never lost
                newly_fetched_refs.extend(
                    _persist_batch_outcomes(
                        conn,
                        schema_name=schema_name,
                        outcomes=outcomes,
                        gateway=gateway,
                        vault_dir=vault_dir,
                        rate_limiter=limiter,
                        semaphore=semaphore,
                        seen_ref_pairs=seen_ref_pairs,
                        sleep_fn=sleep_fn,
                    )
                )
            if first_error is not None:
                raise first_error

    # Keep deterministic document ordering by input entry order
    entry_order = {entry: pos for pos, entry in enumerate(normalized)}
    all_docs = sorted(
        cached_docs + newly_fetched_refs,
        key=lambda d: (entry_order.get(d.entry_number, len(normalized)), d.document_id),
    )

    return PbcRequestResult(
        dataset=schema_name,
        dry_run=False,
        requested_entries=tuple(uncached_entries),
        cached_entries=tuple(cached_entries),
        net_new_units=len(uncached_entries),
        documents=tuple(all_docs),
    )


def get_usage_summary(
    conn: psycopg.Connection[Any],
    *,
    schema_name: str,
    gateway: AuditClueGateway,
) -> UsageSummary:
    """Combine live gateway Metered Unit counters with local PostgreSQL PBC vault cache counts."""
    remote = gateway.get_usage(schema_name)

    raw_used = remote.get("units_used")
    if raw_used is None:
        raw_used = remote.get("metered_units")
    if raw_used is None:
        raw_used = remote.get("used", 0)
    units_used = int(raw_used)

    raw_limit = remote.get("units_limit")
    if raw_limit is None:
        raw_limit = remote.get("limit")
    if raw_limit is None:
        raw_limit = remote.get("metered_units_limit")
    units_limit = int(raw_limit) if raw_limit is not None else None

    cached_entries_count = 0
    cached_documents_count = 0
    if db.schema_exists(conn, schema_name):
        tables = db.existing_tables(conn, schema_name)
        if "pbc_entry_cache" in tables:
            cached_entries_count = db.table_row_count(conn, schema_name, "pbc_entry_cache")
        if "pbc_documents" in tables:
            cached_documents_count = db.table_row_count(conn, schema_name, "pbc_documents")

    return UsageSummary(
        dataset=schema_name,
        units_used=units_used,
        units_limit=units_limit,
        cached_entries_count=cached_entries_count,
        cached_documents_count=cached_documents_count,
    )
