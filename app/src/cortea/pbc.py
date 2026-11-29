"""Stage 4 guarded PBC vault, protocol orchestration, SHA-256 verification, and text extraction."""

from __future__ import annotations

import concurrent.futures
import csv
import hashlib
import io
import json
import os
import re
import struct
import tempfile
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pypdf
from bs4 import BeautifulSoup

from cortea import attribution, db
from cortea.adapters.gateway import (
    AuditClueGateway,
    GatewayError,
    PbcTooBroadError,
)
from cortea.adapters.ocr import (
    OcrAdapter,
    OcrError,
    detect_pdf_ocr_pages,
    slice_pdf_pages,
)
from cortea.config import AppConfig
from cortea.models import PbcDocumentRef, PbcRequestResult, UsageSummary
from cortea.pbc_protocol import PbcProtocol

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_KV_LINE_RE = re.compile(r"^([A-Za-z][A-Za-z0-9 _/#()-]{1,48}):\s+(.+)$")
_PNG_MAX_CHUNK_TEXT_BYTES = 256 * 1024
_PNG_MAX_TOTAL_TEXT_BYTES = 1024 * 1024

_PBC_DDL = """
CREATE TABLE IF NOT EXISTS pbc_entry_cache (
    entry_number TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    document_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    idempotency_key TEXT,
    response_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pbc_pending_batches (
    idempotency_key TEXT PRIMARY KEY,
    entry_numbers TEXT[] NOT NULL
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


@dataclass(frozen=True, slots=True)
class _ParsedDocMeta:
    document_id: str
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
    """Create dataset-local vault and pending-request tables if absent."""
    conn.execute(_PBC_DDL)


def compute_idempotency_key(dataset: str, entry_numbers: Sequence[str]) -> str:
    """Hash the exact ordered payload; the same key must never identify different bodies."""
    canonical = json.dumps([dataset, list(entry_numbers)], separators=(",", ":"))
    return f"cortea-{hashlib.sha256(canonical.encode()).hexdigest()}"


def _sanitize_component(value: str, fallback: str) -> str:
    base = Path(value).name.strip()
    cleaned = _SAFE_FILENAME_RE.sub("_", base).strip("._")
    return cleaned or fallback


def _build_vault_file_path(vault_dir: Path, dataset: str, document_id: str, filename: str) -> Path:
    target_dir = vault_dir.resolve() / dataset
    id_digest = hashlib.sha256(document_id.encode()).hexdigest()
    safe_filename = _sanitize_component(filename, "document.bin")[:160]
    return target_dir / f"{id_digest}_{safe_filename}"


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


def _parse_doc_meta(raw_doc: Mapping[str, Any]) -> _ParsedDocMeta:
    doc_id = raw_doc.get("document_id")
    if not isinstance(doc_id, str) or not doc_id.strip():
        raise GatewayError("Malformed PBC document metadata: missing document_id.")
    filename = str(raw_doc.get("filename") or f"{doc_id}.bin")
    return _ParsedDocMeta(doc_id, filename, str(raw_doc.get("content_type") or ""))


def _parse_pbc_batch_response(
    batch: Sequence[str],
    payload: Mapping[str, Any],
    *,
    idempotency_key: str,
) -> list[_ParsedEntryOutcome]:
    """Validate explicit per-entry results or the API's flat, singleton response."""
    if payload.get("status") == "ready":
        scope = payload.get("resolved_scope")
        if (
            len(batch) != 1
            or not isinstance(scope, Mapping)
            or scope.get("transaction_ids") != list(batch)
            or not isinstance(payload.get("documents"), list)
            or not isinstance(payload.get("unavailable"), list)
        ):
            raise GatewayError("Invalid PBC response: document scope does not match the request.")
        items = [{
            "entry_number": batch[0],
            "status": (
                "granted" if payload["documents"]
                else "unavailable" if payload["unavailable"] else "no_evidence"
            ),
            "documents": payload["documents"],
            "unavailable": payload["unavailable"],
        }]
    else:
        items = payload.get("entries")
    if not isinstance(items, list):
        raise GatewayError("Invalid PBC response: missing entry outcomes.")

    outcomes: dict[str, _ParsedEntryOutcome] = {}
    for item in items:
        if not isinstance(item, Mapping):
            raise GatewayError("Invalid PBC response: malformed entry outcome.")
        entry = item.get("entry_number")
        status = item.get("status")
        documents = item.get("documents")
        if (
            not isinstance(entry, str) or entry not in batch or entry in outcomes
            or status not in ("granted", "no_evidence", "unavailable")
            or not isinstance(documents, list)
            or (status == "granted" and not documents)
            or not all(isinstance(doc, Mapping) for doc in documents)
        ):
            raise GatewayError("Invalid PBC response: malformed entry outcome.")
        outcomes[entry] = _ParsedEntryOutcome(
            entry, status, tuple(_parse_doc_meta(doc) for doc in documents),
            dict(item), idempotency_key,
        )

    if len(outcomes) != len(batch):
        raise GatewayError("Invalid PBC response: missing entry outcomes.")
    return [outcomes[entry] for entry in batch]


def _reserve_batch(
    conn: psycopg.Connection[Any], dataset: str, batch: list[str],
) -> str:
    key = compute_idempotency_key(dataset, batch)
    conn.execute(
        "INSERT INTO pbc_pending_batches (idempotency_key, entry_numbers) VALUES (%s, %s)",
        (key, batch),
    )
    return key


def _fulfill_batch(
    conn: psycopg.Connection[Any], *, dataset: str, gateway: AuditClueGateway,
    protocol: PbcProtocol, key: str, batch: list[str],
) -> None:
    """Resolve a durable request, independently of whether its binaries can be read yet."""
    try:
        payload = protocol.call(lambda: gateway.request_pbc(dataset, batch, idempotency_key=key))
    except PbcTooBroadError:
        # This rejection was free. Commit the replacement reservations before sending either half.
        conn.execute("DELETE FROM pbc_pending_batches WHERE idempotency_key = %s", (key,))
        if len(batch) == 1:
            conn.commit()
            raise
        middle = len(batch) // 2
        left, right = batch[:middle], batch[middle:]
        left_key = _reserve_batch(conn, dataset, left)
        right_key = _reserve_batch(conn, dataset, right)
        conn.commit()
        for sub_key, sub_batch in ((left_key, left), (right_key, right)):
            _fulfill_batch(
                conn, dataset=dataset, gateway=gateway, protocol=protocol,
                key=sub_key, batch=sub_batch,
            )
        return
    except GatewayError as exc:
        if exc.status_code in (400, 401, 403, 404, 413, 422):
            # Definitively rejected, not an uncertain request that needs exact replay.
            conn.execute("DELETE FROM pbc_pending_batches WHERE idempotency_key = %s", (key,))
            conn.commit()
        raise

    for outcome in _parse_pbc_batch_response(batch, payload, idempotency_key=key):
        conn.execute(
            """
            INSERT INTO pbc_entry_cache (
                entry_number, status, document_ids, idempotency_key, response_json
            )
            VALUES (%s, %s, %s::jsonb, %s, %s::jsonb)
            """,
            (
                outcome.entry_number, outcome.status,
                json.dumps([doc.document_id for doc in outcome.documents]),
                outcome.idempotency_key, json.dumps(outcome.raw_payload),
            ),
        )
    conn.execute("DELETE FROM pbc_pending_batches WHERE idempotency_key = %s", (key,))
    conn.commit()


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


def _extract_pdf(
    content: bytes,
    *,
    filename: str = "document.pdf",
    ocr: OcrAdapter | None = None,
) -> ExtractedDocumentContent:
    reader = pypdf.PdfReader(io.BytesIO(content))
    page_texts = [_clean_pg_text(page.extract_text(extraction_mode="layout") or "")
                  for page in reader.pages]
    raw_text = "\n\n".join(text for text in page_texts if text)
    kv: dict[str, Any] = {"page_count": len(page_texts)}
    if reader.metadata:
        for meta_key, meta_val in reader.metadata.items():
            clean_key = str(meta_key).lstrip("/").strip()
            clean_val = _clean_pg_text(str(meta_val))
            if clean_key and clean_val:
                kv[clean_key] = clean_val
    kv.update(_extract_kv_from_lines(raw_text))
    tables: list[dict[str, Any]] = []
    for page_no, text in enumerate(page_texts, start=1):
        # Layout mode preserves horizontal gaps. Only consecutive, same-width rows
        # with a distinct header count as a table; isolated headings do not.
        block: list[list[str]] = []
        for line in [*text.splitlines(), ""]:
            cells = re.split(r" {2,}", line.strip())
            if block and (len(cells) != len(block[0]) or len(cells) < 2):
                headers, *rows = block
                if rows and len(set(headers)) == len(headers):
                    tables.append({
                        "page": page_no, "headers": headers,
                        "rows": [dict(zip(headers, row, strict=True)) for row in rows],
                    })
                block.clear()
            if len(cells) >= 2:
                block.append(cells)

    if ocr is not None and ocr.is_enabled:
        flagged = detect_pdf_ocr_pages(reader, page_texts)
        if flagged:
            slice_bytes = (
                slice_pdf_pages(content, flagged)
                if len(reader.pages) > 5 and len(flagged) < len(reader.pages)
                else content
            )
            try:
                ocr_res = ocr.extract_visual(slice_bytes, filename=filename, mime_type="application/pdf")
            except OcrError:
                ocr_res = None
            if ocr_res is not None:
                for k, v in ocr_res.kv.items():
                    kv.setdefault(k, v)
                if ocr_res.raw_text and ocr_res.raw_text not in raw_text:
                    raw_text = (raw_text + "\n\n" + ocr_res.raw_text).strip() if raw_text else ocr_res.raw_text
                if ocr_res.visual_notes:
                    notes_str = "\n".join(ocr_res.visual_notes)
                    raw_text = (raw_text + "\n\n" + notes_str).strip() if raw_text else notes_str
                if ocr_res.tables:
                    for tbl in ocr_res.tables:
                        if isinstance(tbl, dict) and "headers" in tbl and "rows" in tbl:
                            tables.append(tbl)
                        elif isinstance(tbl, list) and tbl and isinstance(tbl[0], dict):
                            h = sorted({k for r in tbl for k in r})
                            tables.append({"headers": h, "rows": tbl})

    return ExtractedDocumentContent(kv=kv, tables=tables, raw_text=raw_text)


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

    for lb in soup.select(".lb"):
        k = _clean_pg_text(lb.get_text(" ", strip=True))
        if not k or k in kv:
            continue
        sib = lb.find_next_sibling()
        if sib is not None and "lb" not in (sib.get("class") or ()):
            v = _clean_pg_text(sib.get_text(" ", strip=True))
            if v and len(v) <= 300:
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
    all_records = list(csv.reader(io.StringIO(cleaned, newline=""))) if cleaned else []
    while all_records and not any(cell.strip() for cell in all_records[-1]):
        all_records.pop()

    kv: dict[str, Any] = {}
    blank_idx: int | None = None
    for idx, record in enumerate(all_records):
        if not any(cell.strip() for cell in record):
            blank_idx = idx
            break

    data_records = all_records
    if blank_idx is not None and 0 < blank_idx < len(all_records) - 1:
        preamble_rows = [r for r in all_records[:blank_idx] if any(c.strip() for c in r)]
        # Treat as metadata preamble when every non-empty row has <= 2 columns
        if preamble_rows and all(1 <= len(r) <= 2 for r in preamble_rows):
            for prow in preamble_rows:
                if len(prow) >= 2 and prow[0].strip():
                    kv[prow[0].strip()] = prow[1].strip()
            data_records = all_records[blank_idx + 1 :]

    parsed_all = [row for row in data_records if any(cell.strip() for cell in row)]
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


def _bounded_zlib_decompress(data: bytes, *, max_bytes: int) -> bytes | None:
    """Decompress a zlib stream without exceeding max_bytes; return None on overflow or error."""
    if max_bytes <= 0:
        return None
    decompressor = zlib.decompressobj()
    try:
        out = decompressor.decompress(data, max_bytes + 1)
        if len(out) > max_bytes or decompressor.unconsumed_tail:
            return None
        tail = decompressor.flush(max_bytes + 1 - len(out))
        combined = out + tail
        if len(combined) > max_bytes or not decompressor.eof:
            return None
        return combined
    except zlib.error:
        return None


def _parse_png_metadata(content: bytes) -> dict[str, Any]:
    meta: dict[str, Any] = {"format": "PNG"}
    pos = 8  # skip 8-byte PNG signature
    total = len(content)
    remaining_text_budget = _PNG_MAX_TOTAL_TEXT_BYTES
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
            if len(raw_v) <= min(_PNG_MAX_CHUNK_TEXT_BYTES, remaining_text_budget):
                remaining_text_budget -= len(raw_v)
                k = _clean_pg_text(raw_k.decode("latin-1", errors="replace"))
                v = _clean_pg_text(raw_v.decode("latin-1", errors="replace"))
                if k and v:
                    meta[k] = v
        elif chunk_type == b"zTXt" and b"\x00" in chunk_data:
            raw_k, rest = chunk_data.split(b"\x00", 1)
            if len(rest) >= 2 and rest[0] == 0:
                chunk_limit = min(_PNG_MAX_CHUNK_TEXT_BYTES, remaining_text_budget)
                raw_v = _bounded_zlib_decompress(rest[1:], max_bytes=chunk_limit)
                if raw_v is not None:
                    remaining_text_budget -= len(raw_v)
                    k = _clean_pg_text(raw_k.decode("latin-1", errors="replace"))
                    v = _clean_pg_text(raw_v.decode("latin-1", errors="replace"))
                    if k and v:
                        meta[k] = v
        elif chunk_type == b"iTXt" and b"\x00" in chunk_data:
            parts = chunk_data.split(b"\x00", 1)
            k = _clean_pg_text(parts[0].decode("utf-8", errors="replace"))
            rest = parts[1]
            if len(rest) >= 2:
                comp_flag = rest[0]
                after_flags = rest[2:]
                sub = after_flags.split(b"\x00", 2)
                if len(sub) == 3:
                    text_bytes: bytes | None = sub[2]
                    chunk_limit = min(_PNG_MAX_CHUNK_TEXT_BYTES, remaining_text_budget)
                    if comp_flag == 1:
                        text_bytes = _bounded_zlib_decompress(sub[2], max_bytes=chunk_limit)
                    elif len(sub[2]) > chunk_limit:
                        text_bytes = None
                    if text_bytes is not None:
                        remaining_text_budget -= len(text_bytes)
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
    ocr: OcrAdapter | None = None,
) -> ExtractedDocumentContent:
    """Extract searchable text, key-value metadata, and structured tables from a PBC Document."""
    ext = Path(filename).suffix.lower()
    ct = content_type.lower().split(";", 1)[0].strip()

    if ct == "application/pdf" or ext == ".pdf" or content.startswith(b"%PDF-"):
        return _extract_pdf(content, filename=filename, ocr=ocr)
    if ct in {"text/html", "application/xhtml+xml"} or ext in {".html", ".htm"}:
        return _extract_html(content)
    if ct in {"text/csv", "application/csv"} or ext == ".csv":
        return _extract_csv(content)
    if (
        ct.startswith("image/")
        or ext in {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp", ".tif", ".tiff"}
        or content.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8", b"GIF87a", b"GIF89a"))
    ):
        base = _extract_image(content, filename=filename, content_type=content_type)
        if ocr is not None and ocr.is_enabled:
            resolved_mime = (
                ct
                if ct.startswith("image/")
                else "image/jpeg"
                if ext in {".jpg", ".jpeg"}
                else "image/webp"
                if ext == ".webp"
                else "image/gif"
                if ext == ".gif"
                else "image/bmp"
                if ext == ".bmp"
                else "image/tiff"
                if ext in {".tif", ".tiff"}
                else "image/png"
            )
            try:
                ocr_res = ocr.extract_visual(content, filename=filename, mime_type=resolved_mime)
            except OcrError:
                return base
            kv = dict(base.kv)
            for k, v in ocr_res.kv.items():
                kv.setdefault(k, v)
            parts = [base.raw_text] if base.raw_text else []
            if ocr_res.raw_text:
                parts.append(ocr_res.raw_text)
            if ocr_res.visual_notes:
                parts.extend(ocr_res.visual_notes)
            raw_text = _clean_pg_text("\n\n".join(parts))
            tables = list(base.tables)
            if ocr_res.tables:
                for tbl in ocr_res.tables:
                    if isinstance(tbl, dict) and "headers" in tbl and "rows" in tbl:
                        tables.append(tbl)
                    elif isinstance(tbl, list) and tbl and isinstance(tbl[0], dict):
                        h = sorted({k for r in tbl for k in r})
                        tables.append({"headers": h, "rows": tbl})
            return ExtractedDocumentContent(kv=kv, tables=tables, raw_text=raw_text)
        return base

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
        SELECT document_id, filename, sha256, local_path
        FROM pbc_documents
        WHERE document_id = ANY(%s)
        """,
        (list(all_doc_ids),),
    ).fetchall()
    docs_by_id = {doc_id: (filename, sha256, path) for doc_id, filename, sha256, path in doc_rows}

    refs: list[PbcDocumentRef] = []
    seen_pairs: set[tuple[str, str]] = set()
    for entry_no in cached_entries:
        for doc_id in entry_to_doc_ids.get(entry_no, []):
            if (doc_id, entry_no) in seen_pairs or doc_id not in docs_by_id:
                continue
            seen_pairs.add((doc_id, entry_no))
            filename, sha256, local_path_str = docs_by_id[doc_id]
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


def _cached_document_records(
    conn: psycopg.Connection[Any], doc_ids: list[str],
) -> dict[str, tuple[Path, str]]:
    if not doc_ids:
        return {}
    return {
        doc_id: (Path(path), sha256)
        for doc_id, path, sha256 in conn.execute(
            "SELECT document_id, local_path, sha256 FROM pbc_documents WHERE document_id = ANY(%s)",
            (doc_ids,),
        )
    }


def _load_verified_document(
    *,
    gateway: AuditClueGateway,
    dataset: str,
    doc: _ParsedDocMeta,
    path: Path,
    receipt: Path,
    protocol: PbcProtocol,
) -> tuple[bytes, str, str]:
    # A receipt is written only after the bytes pass the server's checksum.
    # Keep it until extraction commits so parser failures never repeat a download.
    if receipt.is_file() and path.is_file():
        known_sha, _, content_type = receipt.read_text(encoding="utf-8").partition("\n")
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() == known_sha:
            return content, known_sha, content_type

    content, headers = protocol.call(lambda: gateway.download_document(dataset, doc.document_id))
    expected_sha = _lookup_header_ci(headers, "X-Content-SHA256")
    if not expected_sha or not expected_sha.strip():
        raise GatewayError(
            f"Missing X-Content-SHA256 header when downloading PBC document {doc.document_id!r}."
        )
    sha256 = hashlib.sha256(content).hexdigest()
    if sha256 != expected_sha.strip().lower():
        raise GatewayError(f"X-Content-SHA256 mismatch for PBC document {doc.document_id!r}.")

    content_type = (
        doc.content_type
        or (_lookup_header_ci(headers, "Content-Type") or "").split(";", 1)[0].strip()
    )
    _write_bytes_atomic(receipt, f"{sha256}\n{content_type}".encode())
    _write_bytes_atomic(path, content)
    return content, sha256, content_type


def _materialize_documents(
    conn: psycopg.Connection[Any], *, dataset: str, entries: list[str],
    gateway: AuditClueGateway, protocol: PbcProtocol, vault_dir: Path,
    ocr: OcrAdapter | None = None,
) -> list[str]:
    outcomes = conn.execute(
        "SELECT entry_number, response_json FROM pbc_entry_cache WHERE entry_number = ANY(%s)",
        (entries,),
    ).fetchall()
    docs: dict[str, tuple[str, _ParsedDocMeta]] = {}
    for entry, outcome in outcomes:
        for raw_doc in outcome.get("documents", []):
            doc = _parse_doc_meta(raw_doc)
            docs.setdefault(doc.document_id, (entry, doc))
    existing = _cached_document_records(conn, list(docs))

    to_fetch: list[tuple[str, str, _ParsedDocMeta]] = []
    for doc_id, (entry, doc) in docs.items():
        if doc_id in existing:
            cached_path, stored_sha = existing[doc_id]
            if (
                cached_path.is_file()
                and hashlib.sha256(cached_path.read_bytes()).hexdigest() == stored_sha
            ):
                continue
        to_fetch.append((doc_id, entry, doc))

    if not to_fetch:
        return []

    def _load_and_extract(
        item: tuple[str, str, _ParsedDocMeta],
    ) -> tuple[str, str, _ParsedDocMeta, Path, Path, str, str, ExtractedDocumentContent | None, Exception | None]:
        doc_id, entry, doc = item
        path = _build_vault_file_path(vault_dir, dataset, doc_id, doc.filename)
        receipt = path.with_name(f".{path.name}.sha256")
        content, sha256, content_type = _load_verified_document(
            gateway=gateway, dataset=dataset, doc=doc, path=path, receipt=receipt, protocol=protocol,
        )
        try:
            extracted = extract_document_content(
                content, filename=doc.filename, content_type=content_type, ocr=ocr,
            )
            return (doc_id, entry, doc, path, receipt, sha256, content_type, extracted, None)
        except pypdf.errors.PyPdfError as exc:
            return (doc_id, entry, doc, path, receipt, sha256, content_type, None, exc)

    workers = min(4, len(to_fetch))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(_load_and_extract, to_fetch))

    materialized_ids: list[str] = []
    failed_pdf_docs: list[str] = []
    for doc_id, entry, doc, path, receipt, sha256, content_type, extracted, exc in results:
        if exc is not None:
            failed_pdf_docs.append(doc_id)
            continue
        assert extracted is not None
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
                doc_id, entry, doc.filename, content_type, sha256, str(path),
                json.dumps(extracted.kv), json.dumps(extracted.tables), extracted.raw_text,
            ),
        )
        receipt.unlink(missing_ok=True)
        materialized_ids.append(doc_id)
    conn.commit()

    if failed_pdf_docs:
        if len(failed_pdf_docs) == 1:
            raise GatewayError(f"Could not read PBC document {failed_pdf_docs[0]!r} as PDF.")
        bad_list = ", ".join(repr(d) for d in failed_pdf_docs)
        raise GatewayError(f"Could not read PBC documents {bad_list} as PDF.")
    return materialized_ids


def _usage_counters(remote: Mapping[str, Any]) -> tuple[int, int | None]:
    used = next((remote[k] for k in ("metered_units", "units_used", "used") if k in remote), None)
    limit = next(
        (remote[k] for k in ("units_limit", "metered_units_limit", "limit") if k in remote),
        None,
    )
    if type(used) is not int or used < 0 or (limit is not None and (
        type(limit) is not int or limit < 0
    )):
        raise GatewayError("Invalid Audit Clue usage response: expected Metered Unit counters.")
    return used, limit


def quota_protocol(conn: psycopg.Connection[Any], config: AppConfig) -> PbcProtocol:
    # Limit all CLI commands sharing this account, without storing its bearer credential.
    scope = json.dumps([config.base_url.rstrip("/"), config.bearer_token])
    return PbcProtocol(conn, hashlib.sha256(scope.encode()).hexdigest())


def execute_pbc_request(
    conn: psycopg.Connection[Any],
    *,
    schema_name: str,
    entry_numbers: Sequence[str],
    dry_run: bool,
    gateway: AuditClueGateway | None,
    vault_dir: Path,
    config: AppConfig,
    ocr: OcrAdapter | None = None,
) -> PbcRequestResult:
    """Validate inputs locally, partition cached vs uncached entries, and preview or fetch PBC."""
    normalized = _normalize_and_validate_entry_inputs(entry_numbers)
    if not dry_run:
        db.lock_pbc(conn)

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
    if dry_run:
        return PbcRequestResult(
            dataset=schema_name,
            dry_run=True,
            requested_entries=tuple(uncached_entries),
            cached_entries=tuple(cached_entries),
            net_new_units=len(uncached_entries),
            documents=tuple(_load_cached_documents_for_entries(conn, cached_entries, tables)),
        )

    assert gateway is not None
    protocol = quota_protocol(conn, config)
    net_new_units = 0
    if uncached_entries:
        ensure_pbc_tables(conn)
        conn.commit()
        # Settle overlapping uncertain POSTs with their exact original bodies before regrouping.
        pending_batches = conn.execute(
            """
            SELECT idempotency_key, entry_numbers FROM pbc_pending_batches
            WHERE entry_numbers && %s ORDER BY idempotency_key
            """,
            (uncached_entries,),
        ).fetchall()
        resumed: set[str] = set()
        used_after_resumed: int | None = None
        limit_after_resumed: int | None = None
        if pending_batches:
            used_before, _ = _usage_counters(
                protocol.call(lambda: gateway.get_usage(schema_name))
            )
            for key, batch in pending_batches:
                _fulfill_batch(
                    conn, dataset=schema_name, gateway=gateway, protocol=protocol,
                    key=key, batch=batch,
                )
                resumed.update(batch)
            used_after_resumed, limit_after_resumed = _usage_counters(
                protocol.call(lambda: gateway.get_usage(schema_name))
            )
            net_new_units += max(0, used_after_resumed - used_before)

        new_entries = [entry for entry in uncached_entries if entry not in resumed]
        if new_entries:
            if used_after_resumed is not None:
                used, limit = used_after_resumed, limit_after_resumed
            else:
                used, limit = _usage_counters(
                    protocol.call(lambda: gateway.get_usage(schema_name))
                )
            pending_row = conn.execute(
                "SELECT COALESCE(SUM(cardinality(entry_numbers)), 0) FROM pbc_pending_batches"
            ).fetchone()
            pending_reserved_units = int(pending_row[0]) if pending_row is not None else 0
            if limit is not None and used + pending_reserved_units + len(new_entries) > limit:
                available = max(0, limit - used - pending_reserved_units)
                suffix = (
                    f" ({pending_reserved_units} reserved by unresolved pending batches)"
                    if pending_reserved_units > 0
                    else ""
                )
                raise GatewayError(
                    f"PBC requires {len(new_entries)} Metered Units, "
                    f"but only {available} remain{suffix}."
                )
            batch_size = max(1, min(3, gateway.pbc_batch_size))
            for i in range(0, len(new_entries), batch_size):
                batch = new_entries[i:i + batch_size]
                key = _reserve_batch(conn, schema_name, batch)
                conn.commit()
                _fulfill_batch(
                    conn, dataset=schema_name, gateway=gateway, protocol=protocol,
                    key=key, batch=batch,
                )
            net_new_units += len(new_entries)
        tables.update(("pbc_entry_cache", "pbc_documents"))

    if not dry_run:
        conn.commit()
        try:
            conn.execute("SELECT pg_advisory_unlock(1733285921, 7007)")
        except psycopg.Error:
            pass

    materialized_ids = _materialize_documents(
        conn, dataset=schema_name, entries=normalized, gateway=gateway,
        protocol=protocol, vault_dir=vault_dir, ocr=ocr,
    )
    all_docs = _load_cached_documents_for_entries(conn, normalized, tables)
    sync_doc_ids = materialized_ids
    if not sync_doc_ids and all_docs and "pbc_document_actors" not in tables:
        sync_doc_ids = [d.document_id for d in all_docs]
    if sync_doc_ids:
        attribution.sync_pbc_attribution(conn, schema_name, document_ids=sync_doc_ids)
        conn.commit()
    order = {entry: i for i, entry in enumerate(normalized)}
    all_docs.sort(key=lambda doc: (order[doc.entry_number], doc.document_id))

    return PbcRequestResult(
        dataset=schema_name,
        dry_run=False,
        requested_entries=tuple(uncached_entries),
        cached_entries=tuple(cached_entries),
        net_new_units=net_new_units,
        documents=tuple(all_docs),
    )


def get_usage_summary(
    conn: psycopg.Connection[Any],
    *,
    schema_name: str,
    gateway: AuditClueGateway,
    config: AppConfig,
) -> UsageSummary:
    """Combine live gateway Metered Unit counters with local PostgreSQL PBC vault cache counts."""
    db.lock_pbc(conn)
    units_used, units_limit = _usage_counters(
        quota_protocol(conn, config).call(lambda: gateway.get_usage(schema_name)),
    )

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
