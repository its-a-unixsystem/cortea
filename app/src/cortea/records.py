"""Stage 1 schema-adaptive Company Records ingestion, document extraction, and master normalization."""

from __future__ import annotations

import csv
import hashlib
import json
import mimetypes
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pypdf
from bs4 import BeautifulSoup
from psycopg import sql

from cortea import db, ledger
from cortea.adapters.ocr import OcrAdapter, detect_pdf_ocr_pages, slice_pdf_pages

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_WHITESPACE_RE = re.compile(r"\s+")
_PDF_KV_COLON_RE = re.compile(r"^([A-Za-z][A-Za-z0-9 /_-]{1,39}):\s+(.+)$")
_BARE_PERSON_ID_RE = re.compile(r"^p-\d+$", re.IGNORECASE)
_PAREN_PERSON_REF_RE = re.compile(r"^(.*?)\s*\((p-\d+)\)\s*$", re.IGNORECASE)
_PAREN_PARTY_REF_RE = re.compile(r"^(.*?)\s*\(([^()]+)\)\s*$")
# pypdf layout mode separates columns by 2+ spaces; a single space stays inside a cell.
_UNMAPPED_ROLE_TITLE = "Unmapped operational staff"
_LAYOUT_CELL_RE = re.compile(r"\S+(?: \S+)*")
_LAYOUT_HEADER_CELL_RE = re.compile(r"[A-Z]{2,}(?: [A-Z&/]+)*")
_LAYOUT_MAX_ROW_GAP = 2
_LAYOUT_CONTINUATION_INDENT = 4

_TB_FOOTER_PREFIXES = (
    "total debits",
    "total credits",
    "net of closing balances",
    "net closing balance",
)

_RECORD_META_DDL = """
CREATE TABLE IF NOT EXISTS record_meta (
    table_name TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    source_path TEXT NOT NULL,
    title TEXT,
    subject_ids TEXT,
    preamble_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS company_documents (
    doc_path TEXT PRIMARY KEY,
    doc_kind TEXT NOT NULL,
    subject_ids TEXT,
    title TEXT NOT NULL,
    kv_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    tables_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_text TEXT,
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(title, '') || ' ' || coalesce(raw_text, ''))
    ) STORED
);
"""

_CANONICAL_MASTER_DDL = """
CREATE TABLE IF NOT EXISTS accounts (
    account_code TEXT PRIMARY KEY,
    account_name TEXT NOT NULL,
    ledger_label TEXT NOT NULL UNIQUE,
    archetype TEXT NOT NULL DEFAULT 'OPEX',
    normal_side TEXT
);

CREATE TABLE IF NOT EXISTS authority_limits (
    role_code TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    approval_limit_cents BIGINT,
    is_unlimited BOOLEAN NOT NULL DEFAULT FALSE,
    scope TEXT
);

CREATE TABLE IF NOT EXISTS access_rights (
    role_code TEXT NOT NULL,
    title TEXT NOT NULL,
    right_name TEXT NOT NULL,
    PRIMARY KEY (role_code, right_name)
);

CREATE TABLE IF NOT EXISTS staff (
    person_id TEXT PRIMARY KEY,
    employee_no TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    norm_name TEXT NOT NULL,
    title TEXT NOT NULL,
    role_code TEXT NOT NULL REFERENCES authority_limits(role_code),
    department TEXT,
    site TEXT,
    manager_raw TEXT,
    manager_person_id TEXT
);

CREATE TABLE IF NOT EXISTS suppliers (
    supplier_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    norm_name TEXT NOT NULL,
    category TEXT,
    city TEXT
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    norm_name TEXT NOT NULL,
    city TEXT
);

CREATE TABLE IF NOT EXISTS delegations (
    delegation_id SERIAL PRIMARY KEY,
    from_person_id TEXT,
    from_name TEXT NOT NULL,
    to_person_id TEXT,
    to_name TEXT NOT NULL,
    valid_from DATE,
    valid_to DATE,
    scope TEXT
);

CREATE TABLE IF NOT EXISTS disclosures (
    disclosure_id SERIAL PRIMARY KEY,
    filed_on DATE,
    person_id TEXT,
    employee_name TEXT NOT NULL,
    supplier_name TEXT,
    supplier_id TEXT,
    nature TEXT
);

CREATE TABLE IF NOT EXISTS trial_balance_lines (
    period TEXT NOT NULL,
    account_code TEXT NOT NULL,
    account_label TEXT NOT NULL,
    opening_cents BIGINT NOT NULL,
    debits_cents BIGINT NOT NULL,
    credits_cents BIGINT NOT NULL,
    closing_cents BIGINT NOT NULL,
    source_file TEXT NOT NULL,
    PRIMARY KEY (period, account_code)
);

CREATE TABLE IF NOT EXISTS opening_items (
    id SERIAL PRIMARY KEY,
    item_type TEXT NOT NULL,
    party_name TEXT NOT NULL,
    party_id TEXT,
    document_number TEXT NOT NULL,
    document_date DATE,
    amount_cents BIGINT NOT NULL,
    settled_by_entry TEXT
);
"""

_COMPANY_DOCS_INDEXES = (
    (
        "idx_company_documents_tsv",
        "CREATE INDEX idx_company_documents_tsv ON company_documents USING GIN (search_tsv)",
    ),
    (
        "idx_company_documents_kind",
        "CREATE INDEX idx_company_documents_kind ON company_documents (doc_kind)",
    ),
    (
        "idx_staff_norm_name",
        "CREATE INDEX idx_staff_norm_name ON staff (norm_name)",
    ),
    (
        "idx_suppliers_norm_name",
        "CREATE INDEX idx_suppliers_norm_name ON suppliers (norm_name)",
    ),
    (
        "idx_customers_norm_name",
        "CREATE INDEX idx_customers_norm_name ON customers (norm_name)",
    ),
)


@dataclass(frozen=True, slots=True)
class RecordsIngestSummary:
    """Counts and table names produced by Company Records Stage 1 ingestion."""

    records_loaded: int = 0
    dynamic_tables_created: tuple[str, ...] = ()
    company_documents_loaded: int = 0


def _sanitize_ident(raw: str, *, fallback: str = "col", max_len: int = 60) -> str:
    """Convert arbitrary text into a safe lowercase snake_case PostgreSQL identifier."""
    cleaned = _NON_ALNUM_RE.sub("_", raw.lower()).strip("_")
    if not cleaned:
        cleaned = fallback
    if cleaned[0].isdigit():
        cleaned = f"{fallback}_{cleaned}"
    if len(cleaned) > max_len:
        digest = hashlib.sha1(raw.encode()).hexdigest()[:6]
        cleaned = f"{cleaned[: max_len - 7].rstrip('_')}_{digest}"
    return cleaned


def _make_dynamic_table_name(kind: str, rel_path: str, used: set[str]) -> str:
    """Generate a unique PostgreSQL identifier `rec_<kind>_<slug>` (<= 63 chars)."""
    kind_part = _NON_ALNUM_RE.sub("_", kind.lower()).strip("_") or "record"
    stem_part = _NON_ALNUM_RE.sub("_", Path(rel_path).stem.lower()).strip("_") or "data"
    base = f"rec_{kind_part}_{stem_part}"
    if len(base) > 63:
        digest = hashlib.sha1(f"{kind}:{rel_path}".encode()).hexdigest()[:6]
        base = f"{base[:56].rstrip('_')}_{digest}"

    candidate = base
    suffix = 2
    while candidate in used:
        tag = f"_{suffix}"
        candidate = f"{base[: 63 - len(tag)].rstrip('_')}{tag}"
        suffix += 1
    used.add(candidate)
    return candidate


def _sanitize_columns(headers: list[str]) -> list[str]:
    """Sanitize CSV headers into unique snake_case PostgreSQL column identifiers."""
    used: set[str] = set()
    cols: list[str] = []
    for idx, raw in enumerate(headers, start=1):
        base = _sanitize_ident(raw, fallback=f"col_{idx}", max_len=58)
        candidate = base
        suffix = 2
        while candidate in used:
            candidate = f"{base}_{suffix}"
            suffix += 1
        used.add(candidate)
        cols.append(candidate)
    return cols


def _is_trial_balance_footer(row: list[str], headers: list[str]) -> bool:
    """Return True if a Trial Balance CSV row is a summary footer row (including Net of closing balances)."""
    if not row:
        return True
    first = row[0].strip().lower()
    if not first:
        return True
    if first == "total" or first.startswith("total ") or any(
        first.startswith(prefix) for prefix in _TB_FOOTER_PREFIXES
    ):
        return True
    # Summary rows in trial balances have fewer columns than the 5-column header
    # (missing Debits/Credits/Closing balance).
    if len(headers) >= 4:
        trailing = [c.strip() for c in row[2 : len(headers)]]
        if not any(trailing):
            return True
    return False


def _is_trial_balance_csv(kind: str, headers: list[str]) -> bool:
    if kind.strip().lower() == "trial_balance":
        return True
    lower_headers = {h.strip().lower() for h in headers}
    return {"account", "opening balance", "debits", "credits", "closing balance"}.issubset(
        lower_headers
    )


def read_record_csv(
    path: Path,
    *,
    kind: str = "",
) -> tuple[dict[str, Any], list[str], list[list[str]]]:
    """Parse a Company Records CSV supporting both multi-line preambles and header-on-line-1 files.

    Handles UTF-8 BOM, CRLF/LF endings, quoted multiline fields containing blank lines,
    duplicate preamble keys, and Trial Balance summary footers.
    """
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        all_records = list(csv.reader(fh))
    while all_records and not any(cell.strip() for cell in all_records[-1]):
        all_records.pop()
    if not all_records:
        return {}, [], []

    # Detect preamble separated by an internal blank logical record (never inside quoted fields).
    first_blank: int | None = None
    for idx, record in enumerate(all_records):
        if not any(cell.strip() for cell in record):
            first_blank = idx
            break

    preamble: dict[str, Any] = {}
    data_start = 0
    if first_blank is not None and first_blank > 0:
        next_nonblank = first_blank + 1
        while next_nonblank < len(all_records) and not any(
            cell.strip() for cell in all_records[next_nonblank]
        ):
            next_nonblank += 1
        if next_nonblank < len(all_records):
            raw_meta: dict[str, list[str]] = {}
            for parsed in all_records[:first_blank]:
                if not parsed:
                    continue
                key = parsed[0].strip()
                if not key:
                    continue
                vals = [c.strip() for c in parsed[1:] if c.strip()]
                bucket = raw_meta.setdefault(key, [])
                for val in vals:
                    if val not in bucket:
                        bucket.append(val)
            for key, vals in raw_meta.items():
                if not vals:
                    preamble[key] = ""
                elif len(vals) == 1:
                    preamble[key] = vals[0]
                else:
                    preamble[key] = vals
            data_start = next_nonblank

    body_records = all_records[data_start:]
    if not body_records:
        return preamble, [], []
    headers = [h.strip() for h in body_records[0]]

    is_tb = _is_trial_balance_csv(kind, headers)
    data_rows: list[list[str]] = []
    for row in body_records[1:]:
        if not any(cell.strip() for cell in row):
            continue
        if is_tb and _is_trial_balance_footer(row, headers):
            continue
        data_rows.append(row)

    return preamble, headers, data_rows


def _read_index_csv(index_path: Path) -> list[dict[str, str]]:
    """Read `records/index.csv` tolerating BOM, CRLF endings, and column name variations."""
    with index_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        entries: list[dict[str, str]] = []
        for raw in reader:
            norm = {(k or "").strip().lower(): (v or "").strip() for k, v in raw.items()}
            rel_path = norm.get("path", "")
            if not rel_path:
                continue
            entries.append(
                {
                    "path": rel_path,
                    "kind": norm.get("kind", "") or Path(rel_path).parent.name or "record",
                    "subject_ids": norm.get("subject ids", "") or norm.get("subject_ids", ""),
                    "title": norm.get("title", ""),
                }
            )
        return entries


def extract_html_document(path: Path, *, fallback_title: str = "") -> dict[str, Any]:
    """Extract title, key-value metadata, structured tables, and clean raw text from an HTML record."""
    soup = BeautifulSoup(path.read_text(encoding="utf-8", errors="replace"), "html.parser")
    for tag in soup(["style", "svg", "script"]):
        tag.decompose()

    kv: dict[str, Any] = {}
    for div in soup.select(".metabar > div"):
        lb = div.select_one(".lb")
        vl = div.select_one(".vl")
        if lb and vl:
            key = lb.get_text(" ", strip=True)
            val = vl.get_text(" ", strip=True)
            if key:
                kv.setdefault(key, val)

    for tr in soup.select("table.kv tr"):
        th = tr.find("th")
        td = tr.find("td")
        if th and td:
            key = th.get_text(" ", strip=True)
            val = td.get_text(" ", strip=True)
            if not key:
                continue
            if key not in kv:
                kv[key] = val
            else:
                sec_parent = tr.find_parent("section", class_="sec")
                sec_h3 = sec_parent.find("h3") if sec_parent else None
                if sec_h3:
                    scoped_key = f"{sec_h3.get_text(' ', strip=True)}: {key}"
                    kv.setdefault(scoped_key, val)

    date_el = soup.select_one(".date")
    if date_el:
        date_val = date_el.get_text(" ", strip=True)
        if date_val:
            kv.setdefault("Document date", date_val)

    sections: dict[str, str] = {}
    for sec in soup.select(".sec"):
        h3 = sec.find("h3")
        if h3:
            p_texts = [p.get_text(" ", strip=True) for p in sec.find_all("p")]
            p_texts = [t for t in p_texts if t]
            if p_texts:
                sections[h3.get_text(" ", strip=True)] = " ".join(p_texts)
    if sections:
        kv.setdefault("sections", sections)

    signatories: list[dict[str, str]] = []
    for sig in soup.select(".signoff .sig"):
        sname = sig.select_one(".sig-name")
        srole = sig.select_one(".sig-role")
        if sname:
            entry: dict[str, str] = {"name": sname.get_text(" ", strip=True)}
            if srole and srole.get_text(" ", strip=True):
                entry["role"] = srole.get_text(" ", strip=True)
            signatories.append(entry)
    if signatories:
        kv.setdefault("Signatories", signatories)

    tables: list[list[dict[str, str]]] = []
    seen_tables: set[int] = set()
    for tbl in soup.find_all("table"):
        if id(tbl) in seen_tables:
            continue
        classes = set(tbl.get("class") or [])
        if classes & {"kv", "pfrow", "totals"}:
            continue
        is_lines = "lines" in classes
        thead = tbl.find("thead")
        if not is_lines and thead is None:
            continue
        seen_tables.add(id(tbl))

        headers = [th.get_text(" ", strip=True) for th in (thead.find_all("th") if thead else tbl.select("thead th"))]
        if not headers:
            first_tr = tbl.find("tr")
            if first_tr:
                headers = [cell.get_text(" ", strip=True) for cell in first_tr.find_all("th")]
        if not headers:
            continue

        tbody = tbl.find("tbody")
        tr_list = tbody.find_all("tr") if tbody else tbl.find_all("tr")[1:]
        t_rows: list[dict[str, str]] = []
        for tr in tr_list:
            cells = [td.get_text(" ", strip=True) for td in tr.find_all(["td", "th"])]
            if not cells:
                continue
            if len(cells) < len(headers):
                cells.extend([""] * (len(headers) - len(cells)))
            t_rows.append(dict(zip(headers, cells[: len(headers)])))
        if t_rows:
            tables.append(t_rows)

    title_el = soup.find("h1") or soup.select_one(".subject") or soup.find("title")
    title = title_el.get_text(" ", strip=True) if title_el else ""
    if not title:
        title = fallback_title or path.stem

    raw_text = _WHITESPACE_RE.sub(" ", soup.get_text(" ", strip=True)).strip()
    return {
        "title": title,
        "kv": kv,
        "tables": tables,
        "raw_text": raw_text,
    }


def _layout_cells(line: str) -> list[tuple[int, int, str]]:
    return [(m.start(), m.end(), m.group()) for m in _LAYOUT_CELL_RE.finditer(line)]


def _assign_layout_cells(
    cells: list[tuple[int, int, str]], columns: list[tuple[int, int]],
) -> list[str]:
    """Map row cells onto header columns, keeping their order (empty or wrapped cells)."""
    n, m = len(cells), len(columns)
    if n == m:
        # Layout positions drift for right-aligned numbers; equal counts are positional.
        return [text for _, _, text in cells]
    strict = n < m
    centers = [(start + end) / 2 for start, end, _ in cells]
    col_centers = [(start + end) / 2 for start, end in columns]
    inf = float("inf")
    cost = [[inf] * m for _ in range(n)]
    back = [[-1] * m for _ in range(n)]
    for j in range(m):
        cost[0][j] = abs(centers[0] - col_centers[j])
    for i in range(1, n):
        best, best_k = inf, -1
        for j in range(m):
            k = j - 1 if strict else j
            if k >= 0 and cost[i - 1][k] < best:
                best, best_k = cost[i - 1][k], k
            if best_k >= 0:
                cost[i][j] = best + abs(centers[i] - col_centers[j])
                back[i][j] = best_k
    j = min(range(m), key=lambda col: cost[n - 1][col])
    placed: list[int] = []
    for i in range(n - 1, -1, -1):
        placed.append(j)
        j = back[i][j]
    values = [""] * m
    for col, (_, _, text) in zip(reversed(placed), cells, strict=True):
        values[col] = f"{values[col]} {text}".strip()
    return values


def extract_layout_tables(page_texts: list[str]) -> list[list[dict[str, str]]]:
    """Parse ALL-CAPS-headed tables from pypdf layout-mode page text.

    Rows may be separated by up to two blank lines, wrapped cells continue on directly
    following indented lines, and a table whose header repeats at the top of the next
    page continues there.
    """
    tables: list[tuple[tuple[str, ...], list[dict[str, str]]]] = []
    for text in page_texts:
        headers: tuple[str, ...] = ()
        columns: list[tuple[int, int]] = []
        rows: list[dict[str, str]] | None = None
        row_columns: list[tuple[int, int]] = []
        gap = 0
        prev_was_row = False
        first_header_on_page = True
        for line in text.splitlines():
            cells = _layout_cells(line)
            if not cells:
                gap += 1
                continue
            if len(cells) >= 2 and all(
                _LAYOUT_HEADER_CELL_RE.fullmatch(cell) for _, _, cell in cells
            ):
                headers = tuple(cell.capitalize() for _, _, cell in cells)
                columns = [(start, end) for start, end, _ in cells]
                if first_header_on_page and tables and tables[-1][0] == headers:
                    rows = tables[-1][1]
                else:
                    rows = []
                    tables.append((headers, rows))
                first_header_on_page = False
                prev_was_row = False
            elif rows is not None:
                if (
                    prev_was_row
                    and gap == 0
                    and cells[0][0] > columns[0][0] + _LAYOUT_CONTINUATION_INDENT
                ):
                    # Data rows share the continuation line's font; header positions drift.
                    values = _assign_layout_cells(cells, row_columns)
                    last = rows[-1]
                    for header, value in zip(headers, values, strict=True):
                        if value:
                            last[header] = f"{last[header]} {value}".strip()
                elif len(cells) >= 2 and gap <= _LAYOUT_MAX_ROW_GAP:
                    rows.append(dict(zip(headers, _assign_layout_cells(cells, columns), strict=True)))
                    row_columns = (
                        [(start, end) for start, end, _ in cells]
                        if len(cells) == len(columns)
                        else columns
                    )
                    prev_was_row = True
                else:
                    rows = None
                    prev_was_row = False
            gap = 0
    return [rows for _, rows in tables if rows]


def _normalize_tables_for_records(tables: Sequence[Any]) -> list[list[dict[str, str]]]:
    norm: list[list[dict[str, str]]] = []
    for tbl in tables:
        if isinstance(tbl, dict) and "rows" in tbl:
            rows = tbl["rows"]
            if isinstance(rows, list):
                if rows and isinstance(rows[0], dict):
                    norm.append([{str(k): str(v) for k, v in r.items()} for r in rows if isinstance(r, dict)])
                elif rows and isinstance(rows[0], list):
                    headers = [str(h) for h in tbl.get("headers", [])]
                    norm.append([dict(zip(headers, [str(c) for c in r])) for r in rows if isinstance(r, list)])
        elif isinstance(tbl, list):
            if tbl and isinstance(tbl[0], dict):
                norm.append([{str(k): str(v) for k, v in r.items()} for r in tbl if isinstance(r, dict)])
            elif tbl and isinstance(tbl[0], list):
                norm.append(tbl)
    return norm


def extract_pdf_document(
    path: Path,
    *,
    fallback_title: str = "",
    ocr: OcrAdapter | None = None,
) -> dict[str, Any]:
    """Extract raw text, best-effort key-value metadata and tables from a PDF Company Record."""
    reader = pypdf.PdfReader(str(path))
    pages_text = [(pg.extract_text() or "").strip() for pg in reader.pages]
    raw_text = "\n".join(p for p in pages_text if p).strip()

    kv: dict[str, Any] = {"page_count": len(reader.pages)}
    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        m = _PDF_KV_COLON_RE.match(line)
        if m:
            kv.setdefault(m.group(1).strip(), m.group(2).strip())
            idx += 1
            continue
        # Detect uppercase metadata label followed by value on next line (e.g., POLICY / POL-DOA)
        if (
            line.isupper()
            and 2 <= len(line) <= 24
            and line.replace(" ", "").isalpha()
            and idx + 1 < len(lines)
            and not lines[idx + 1].isupper()
        ):
            kv.setdefault(line.title(), lines[idx + 1])
            idx += 2
            continue
        idx += 1

    title = fallback_title.strip() if fallback_title else ""
    if not title and reader.metadata and getattr(reader.metadata, "title", None):
        title = str(reader.metadata.title).strip()
    if not title:
        title = lines[0] if lines else path.stem

    layout_pages = [pg.extract_text(extraction_mode="layout") or "" for pg in reader.pages]
    tables = extract_layout_tables(layout_pages)

    if ocr is not None and ocr.is_enabled:
        flagged = detect_pdf_ocr_pages(reader, pages_text)
        if flagged:
            content = path.read_bytes()
            slice_bytes = (
                slice_pdf_pages(content, flagged)
                if len(reader.pages) > 5 and len(flagged) < len(reader.pages)
                else content
            )
            ocr_res = ocr.extract_visual(slice_bytes, filename=path.name, mime_type="application/pdf")
            for k, v in ocr_res.kv.items():
                kv.setdefault(k, v)
            if ocr_res.raw_text:
                raw_text = (raw_text + "\n\n" + ocr_res.raw_text).strip() if raw_text else ocr_res.raw_text
            if ocr_res.visual_notes:
                raw_text = (raw_text + "\n\n" + "\n".join(ocr_res.visual_notes)).strip()
            if ocr_res.tables:
                tables.extend(_normalize_tables_for_records(ocr_res.tables))

    return {
        "title": title,
        "kv": kv,
        "tables": tables,
        "raw_text": raw_text,
    }


def extract_other_document(
    path: Path,
    *,
    fallback_title: str = "",
    ocr: OcrAdapter | None = None,
) -> dict[str, Any]:
    """Index any other Company Record type (text, JSON, XML, images, binaries) for discovery."""
    from cortea.pbc import extract_document_content

    content = path.read_bytes()
    content_type = mimetypes.guess_type(path.name)[0] or ""
    if b"\x00" in content[:8192] and not content_type.startswith("image/"):
        content_type = content_type or "application/octet-stream"
        kv: dict[str, Any] = {
            "filename": path.name,
            "content_type": content_type,
            "byte_size": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
        }
        raw_text = f"File: {path.name}\nContent type: {content_type}"
        tables: list[list[dict[str, str]]] = []
    else:
        extracted = extract_document_content(
            content, filename=path.name, content_type=content_type, ocr=ocr,
        )
        kv, raw_text = extracted.kv, extracted.raw_text
        tables = _normalize_tables_for_records(extracted.tables)

    title = fallback_title.strip() or next(
        (ln.strip() for ln in raw_text.splitlines() if ln.strip()), path.stem,
    )
    return {"title": title, "kv": kv, "tables": tables, "raw_text": raw_text}


@dataclass(frozen=True, slots=True)
class _ParsedCsvRecord:
    rel_path: str
    kind: str
    subject_ids: str
    preamble: dict[str, Any]
    headers: list[str]
    rows: list[dict[str, str]]


class _StaffResolver:
    """Resolve Actor references across Person ID, Employee no, Name, and `Name (p-xxxxx)` formats."""

    def __init__(self, staff_rows: list[dict[str, str]]) -> None:
        self.pid_to_name: dict[str, str] = {}
        self.pid_lower_to_pid: dict[str, str] = {}
        self.emp_no_to_pid: dict[str, str] = {}
        self.name_to_pid: dict[str, str] = {}
        self.norm_name_to_pid: dict[str, str] = {}

        for row in staff_rows:
            pid = _get_field(row, "Person ID", "person_id").strip()
            emp_no = _get_field(row, "Employee no", "employee_no").strip()
            name = _get_field(row, "Name", "name").strip()
            if not pid:
                continue
            self.pid_to_name[pid] = name
            self.pid_lower_to_pid[pid.lower()] = pid
            if emp_no:
                self.emp_no_to_pid[emp_no] = pid
            if name:
                self.name_to_pid[name.lower()] = pid
                norm = ledger.norm_entity_name(name)
                if norm:
                    self.norm_name_to_pid[norm] = pid

    def _canonical_pid(self, pid: str) -> str:
        return self.pid_lower_to_pid.get(pid.lower(), pid)

    def resolve(self, raw: str | None) -> tuple[str | None, str]:
        """Return `(person_id, display_name)` from any supported Actor identifier format."""
        if not raw:
            return None, ""
        s = raw.strip()
        if not s or s == "-":
            return None, ""

        # 1. Bare person ID: e.g. p-00019
        if _BARE_PERSON_ID_RE.match(s):
            canonical = self._canonical_pid(s)
            if canonical in self.pid_to_name:
                return canonical, self.pid_to_name[canonical]
            return s, ""

        # 2. `Name (p-xxxxx)` format
        m = _PAREN_PERSON_REF_RE.match(s)
        if m:
            name_part = m.group(1).strip()
            pid_part = self._canonical_pid(m.group(2).strip())
            resolved_name = name_part or self.pid_to_name.get(pid_part, "")
            return pid_part, resolved_name

        # 3. Employee number lookup
        if s in self.emp_no_to_pid:
            pid = self.emp_no_to_pid[s]
            return pid, self.pid_to_name.get(pid, s)

        # 4. Exact case-insensitive Name lookup
        if s.lower() in self.name_to_pid:
            pid = self.name_to_pid[s.lower()]
            return pid, self.pid_to_name.get(pid, s)

        # 5. Normalized Name lookup
        norm = ledger.norm_entity_name(s)
        if norm and norm in self.norm_name_to_pid:
            pid = self.norm_name_to_pid[norm]
            return pid, self.pid_to_name.get(pid, s)

        return None, s


def _get_field(row: dict[str, str], *candidates: str) -> str:
    """Case-insensitive field lookup across candidate column names."""
    for name in candidates:
        if name in row:
            return row[name]
    lower_map = {k.lower(): v for k, v in row.items()}
    for name in candidates:
        val = lower_map.get(name.lower())
        if val is not None:
            return val
    return ""


def _headers_set(rec: _ParsedCsvRecord) -> set[str]:
    return {h.strip().lower() for h in rec.headers}


def _load_role_title_overrides(conn: psycopg.Connection[Any], schema_name: str) -> dict[str, str]:
    """Read optional `role_title_overrides` from `rule_config` if that table already exists."""
    if "rule_config" not in db.existing_tables(conn, schema_name):
        return {}
    row = conn.execute(
        "SELECT value_json FROM rule_config WHERE key = 'role_title_overrides'"
    ).fetchone()
    if row and isinstance(row[0], dict):
        return {str(k).strip().lower(): str(v).strip() for k, v in row[0].items() if k and v}
    return {}


def sync_staff_role_codes(conn: psycopg.Connection[Any], schema_name: str) -> None:
    """Re-resolve `staff.role_code` in place after `role_title_overrides` change.

    Mirrors ingest: a valid title override wins, then the first authority matrix role with
    that title, then the unmapped-staff fallback role.
    """
    if not {"staff", "authority_limits"} <= db.existing_tables(conn, schema_name):
        return
    overrides = _load_role_title_overrides(conn, schema_name)
    conn.execute(
        """
        WITH overrides AS (
            SELECT o.title_l, o.role_code
            FROM unnest(%(titles)s::text[], %(roles)s::text[]) AS o(title_l, role_code)
            JOIN authority_limits a ON a.role_code = o.role_code
        ), title_roles AS (
            SELECT DISTINCT ON (lower(title)) lower(title) AS title_l, role_code
            FROM authority_limits
            WHERE title <> '' AND title <> %(unmapped)s
            ORDER BY lower(title), ctid
        ), fallback AS (
            SELECT role_code FROM authority_limits WHERE title = %(unmapped)s LIMIT 1
        )
        UPDATE staff AS s
        SET role_code = COALESCE(
            (SELECT role_code FROM overrides WHERE title_l = lower(s.title)),
            (SELECT role_code FROM title_roles WHERE title_l = lower(s.title)),
            (SELECT role_code FROM fallback),
            s.role_code
        )
        """,
        {
            "titles": list(overrides),
            "roles": list(overrides.values()),
            "unmapped": _UNMAPPED_ROLE_TITLE,
        },
    )


def _populate_canonical_masters(
    conn: psycopg.Connection[Any],
    schema_name: str,
    cur: psycopg.Cursor[Any],
    parsed_csvs: list[_ParsedCsvRecord],
) -> None:
    """Populate the 10 canonical master tables via COPY whenever matching CSVs are present."""
    # Sort so dedicated kinds (e.g. authority_matrix, access_rights) precede generic `company` copies.
    ordered_csvs = sorted(parsed_csvs, key=lambda r: (1 if r.kind.lower() == "company" else 0, r.rel_path))

    # 1. Accounts (chart_of_accounts)
    coa_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "chart_of_accounts"
        or (
            {"account", "name"}.issubset(_headers_set(r))
            and "opening balance" not in _headers_set(r)
        )
    ]
    accounts_by_code: dict[str, tuple[str, str, str]] = {}
    tb_label_to_code: dict[str, str] = {}
    for rec in coa_records:
        for row in rec.rows:
            code = _get_field(row, "Account", "account_code").strip()
            name = _get_field(row, "Name", "account_name").strip()
            if not code or code in accounts_by_code:
                continue
            ledger_label = f"Source account {code} {name}".strip()
            accounts_by_code[code] = (code, name, ledger_label)
            tb_label_to_code[f"{code} {name}".strip().lower()] = code
    if accounts_by_code:
        db.stream_copy_rows(
            cur,
            "accounts",
            ("account_code", "account_name", "ledger_label"),
            accounts_by_code.values(),
        )

    # 2. Authority limits (deduplicated across authority_matrix/all.csv & company/authority-matrix.csv)
    auth_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "authority_matrix"
        or {"role", "title", "approval limit"}.issubset(_headers_set(r))
    ]
    auth_by_role: dict[str, tuple[str, str, int | None, bool, str]] = {}
    title_to_role: dict[str, str] = {}
    for rec in auth_records:
        for row in rec.rows:
            role = _get_field(row, "Role", "role_code").strip()
            title = _get_field(row, "Title", "title").strip()
            lim_raw = _get_field(row, "Approval limit", "approval_limit").strip()
            scope = _get_field(row, "Scope", "scope").strip()
            if not role or role in auth_by_role:
                continue
            is_unlim = lim_raw.lower() == "unlimited"
            lim_cents = None if is_unlim else ledger.to_cents(lim_raw)
            auth_by_role[role] = (role, title, lim_cents, is_unlim, scope)
            if title:
                title_to_role.setdefault(title.lower(), role)

    # Collect staff and rights before choosing an unoccupied fallback role code.
    staff_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() in {"staff", "staff_directory"}
        or {"person id", "employee no", "name", "title"}.issubset(_headers_set(r))
    ]

    # 3. Access rights (deduplicated across access_rights/all.csv & company/access-rights.csv)
    ar_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "access_rights"
        or {"role", "title", "right"}.issubset(_headers_set(r))
    ]
    seen_rights: set[tuple[str, str]] = set()
    ar_tuples: list[tuple[str, str, str]] = []
    for rec in ar_records:
        for row in rec.rows:
            role = _get_field(row, "Role", "role_code").strip()
            title = _get_field(row, "Title", "title").strip()
            right = _get_field(row, "Right", "right_name").strip()
            if not role or not right or (role, right) in seen_rights:
                continue
            seen_rights.add((role, right))
            ar_tuples.append((role, title, right))

    default_base_role = "staff"
    if staff_records:
        occupied_roles = {role.lower() for role in auth_by_role}
        occupied_roles.update(role.lower() for role, _, _ in ar_tuples)
        suffix = 2
        while default_base_role in occupied_roles:
            default_base_role = f"staff_{suffix}"
            suffix += 1
        auth_by_role[default_base_role] = (
            default_base_role, _UNMAPPED_ROLE_TITLE, 0, False, "none",
        )

    if auth_by_role:
        db.stream_copy_rows(
            cur,
            "authority_limits",
            ("role_code", "title", "approval_limit_cents", "is_unlimited", "scope"),
            auth_by_role.values(),
        )
    if ar_tuples:
        db.stream_copy_rows(cur, "access_rights", ("role_code", "title", "right_name"), ar_tuples)

    # 4. Staff directory (resolves Manager across bare p-xxxxx, Name (p-xxxxx), Employee no, Name)
    all_staff_rows: list[dict[str, str]] = []
    seen_pids: set[str] = set()
    for rec in staff_records:
        for row in rec.rows:
            pid = _get_field(row, "Person ID", "person_id").strip()
            if pid and pid not in seen_pids:
                seen_pids.add(pid)
                all_staff_rows.append(row)

    resolver = _StaffResolver(all_staff_rows)
    valid_pids = set(resolver.pid_to_name.keys())
    role_overrides = _load_role_title_overrides(conn, schema_name)

    if all_staff_rows:
        staff_tuples: list[tuple[Any, ...]] = []
        for row in all_staff_rows:
            pid = _get_field(row, "Person ID", "person_id").strip()
            emp_no = _get_field(row, "Employee no", "employee_no").strip()
            name = _get_field(row, "Name", "name").strip()
            title_s = _get_field(row, "Title", "title").strip()
            dept = _get_field(row, "Department", "department").strip()
            site = _get_field(row, "Site", "site").strip()
            mgr_raw_s = _get_field(row, "Manager", "manager").strip()
            mgr_raw = None if not mgr_raw_s or mgr_raw_s == "-" else mgr_raw_s
            mgr_pid, _ = resolver.resolve(mgr_raw)
            if mgr_pid is not None and mgr_pid not in valid_pids:
                mgr_pid = None

            override_role = role_overrides.get(title_s.lower())
            if override_role and override_role in auth_by_role:
                role_code = override_role
            else:
                role_code = title_to_role.get(title_s.lower(), default_base_role)

            staff_tuples.append(
                (
                    pid,
                    emp_no,
                    name,
                    ledger.norm_entity_name(name),
                    title_s,
                    role_code,
                    dept,
                    site,
                    mgr_raw,
                    mgr_pid,
                )
            )
        db.stream_copy_rows(
            cur,
            "staff",
            (
                "person_id",
                "employee_no",
                "name",
                "norm_name",
                "title",
                "role_code",
                "department",
                "site",
                "manager_raw",
                "manager_person_id",
            ),
            staff_tuples,
        )

    # 5. Suppliers
    sup_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() in {"suppliers", "supplier_list"}
        or {"supplier id", "name"}.issubset(_headers_set(r))
    ]
    sup_by_id: dict[str, tuple[str, str, str, str, str]] = {}
    norm_to_sup: dict[str, str] = {}
    for rec in sup_records:
        for row in rec.rows:
            sid = _get_field(row, "Supplier ID", "supplier_id").strip()
            name = _get_field(row, "Name", "name").strip()
            if not sid or sid in sup_by_id:
                continue
            nn = ledger.norm_entity_name(name)
            norm_to_sup[nn] = sid
            sup_by_id[sid] = (
                sid,
                name,
                nn,
                _get_field(row, "Category", "category").strip(),
                _get_field(row, "City", "city").strip(),
            )
    if sup_by_id:
        db.stream_copy_rows(
            cur,
            "suppliers",
            ("supplier_id", "name", "norm_name", "category", "city"),
            sup_by_id.values(),
        )

    # 6. Customers
    cust_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() in {"customers", "customer_list"}
        or {"customer id", "name"}.issubset(_headers_set(r))
    ]
    cust_by_id: dict[str, tuple[str, str, str, str]] = {}
    norm_to_cust: dict[str, str] = {}
    for rec in cust_records:
        for row in rec.rows:
            cid = _get_field(row, "Customer ID", "customer_id").strip()
            name = _get_field(row, "Name", "name").strip()
            if not cid or cid in cust_by_id:
                continue
            nn = ledger.norm_entity_name(name)
            norm_to_cust[nn] = cid
            cust_by_id[cid] = (cid, name, nn, _get_field(row, "City", "city").strip())
    if cust_by_id:
        db.stream_copy_rows(
            cur,
            "customers",
            ("customer_id", "name", "norm_name", "city"),
            cust_by_id.values(),
        )

    # 7. Delegations
    del_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "delegations"
        or {"from", "to", "valid from", "valid to", "scope"}.issubset(_headers_set(r))
    ]
    del_tuples: list[tuple[Any, ...]] = []
    for rec in del_records:
        for row in rec.rows:
            from_pid, from_name = resolver.resolve(_get_field(row, "From", "from"))
            to_pid, to_name = resolver.resolve(_get_field(row, "To", "to"))
            vf = ledger.parse_posting_date(_get_field(row, "Valid from", "valid_from"))
            vt = ledger.parse_posting_date(_get_field(row, "Valid to", "valid_to"))
            scope = _get_field(row, "Scope", "scope").strip()
            del_tuples.append(
                (
                    from_pid,
                    from_name or (from_pid or ""),
                    to_pid,
                    to_name or (to_pid or ""),
                    vf.isoformat() if vf else None,
                    vt.isoformat() if vt else None,
                    scope,
                )
            )
    if del_tuples:
        db.stream_copy_rows(
            cur,
            "delegations",
            ("from_person_id", "from_name", "to_person_id", "to_name", "valid_from", "valid_to", "scope"),
            del_tuples,
        )

    # 8. Disclosures
    disc_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "disclosures"
        or {"filed on", "employee", "nature"}.issubset(_headers_set(r))
    ]
    disc_tuples: list[tuple[Any, ...]] = []
    for rec in disc_records:
        for row in rec.rows:
            filed_dt = ledger.parse_posting_date(_get_field(row, "Filed on", "filed_on"))
            pid, emp_name = resolver.resolve(_get_field(row, "Employee", "employee"))
            sup_name_s = _get_field(row, "Supplier", "supplier").strip()
            sup_id_s = _get_field(row, "Supplier ID", "supplier_id").strip()
            nature = _get_field(row, "Nature", "nature").strip()
            disc_tuples.append(
                (
                    filed_dt.isoformat() if filed_dt else None,
                    pid,
                    emp_name or (pid or ""),
                    None if not sup_name_s or sup_name_s == "-" else sup_name_s,
                    None if not sup_id_s or sup_id_s == "-" else sup_id_s,
                    nature,
                )
            )
    if disc_tuples:
        db.stream_copy_rows(
            cur,
            "disclosures",
            ("filed_on", "person_id", "employee_name", "supplier_name", "supplier_id", "nature"),
            disc_tuples,
        )

    # 9. Opening items
    oi_records = [
        r
        for r in ordered_csvs
        if r.kind.lower() == "opening_items"
        or {"type", "party", "document", "amount"}.issubset(_headers_set(r))
    ]
    oi_tuples: list[tuple[Any, ...]] = []
    for rec in oi_records:
        for row in rec.rows:
            item_type = _get_field(row, "Type", "item_type").strip()
            party_raw = _get_field(row, "Party", "party").strip()
            m_party = _PAREN_PARTY_REF_RE.match(party_raw)
            if m_party:
                party_name = m_party.group(1).strip()
                party_id: str | None = m_party.group(2).strip()
            else:
                party_name = party_raw
                nn = ledger.norm_entity_name(party_name)
                party_id = (
                    norm_to_cust.get(nn)
                    if item_type.lower() == "receivable"
                    else norm_to_sup.get(nn)
                )
            doc_no = _get_field(row, "Document", "document_number").strip()
            doc_dt = ledger.parse_posting_date(_get_field(row, "Document date", "document_date"))
            amt_cents = ledger.to_cents(_get_field(row, "Amount", "amount"))
            settled_s = _get_field(row, "Settled by", "settled_by").strip()
            settled = None if not settled_s or settled_s == "-" else settled_s
            oi_tuples.append(
                (
                    item_type,
                    party_name,
                    party_id,
                    doc_no,
                    doc_dt.isoformat() if doc_dt else None,
                    amt_cents,
                    settled,
                )
            )
    if oi_tuples:
        db.stream_copy_rows(
            cur,
            "opening_items",
            (
                "item_type",
                "party_name",
                "party_id",
                "document_number",
                "document_date",
                "amount_cents",
                "settled_by_entry",
            ),
            oi_tuples,
        )

    # 10. Trial balance lines (exact BIGINT cents, footer rows already excluded)
    tb_records = [
        r for r in ordered_csvs if _is_trial_balance_csv(r.kind, r.headers)
    ]
    tb_by_key: dict[tuple[str, str], tuple[Any, ...]] = {}
    for rec in tb_records:
        raw_period = rec.preamble.get("Period")
        if isinstance(raw_period, list) and raw_period:
            period = str(raw_period[0]).strip()
        elif isinstance(raw_period, str) and raw_period.strip():
            period = raw_period.strip()
        elif rec.subject_ids:
            period = rec.subject_ids.split("|", 1)[0].strip()
        else:
            period = Path(rec.rel_path).stem

        for row in rec.rows:
            acct_lbl = _get_field(row, "Account", "account").strip()
            if not acct_lbl:
                continue
            code = tb_label_to_code.get(acct_lbl.lower()) or ledger.extract_account_code(acct_lbl)
            key = (period, code)
            if key in tb_by_key:
                continue
            tb_by_key[key] = (
                period,
                code,
                acct_lbl,
                ledger.to_cents(_get_field(row, "Opening balance", "opening_balance")),
                ledger.to_cents(_get_field(row, "Debits", "debits")),
                ledger.to_cents(_get_field(row, "Credits", "credits")),
                ledger.to_cents(_get_field(row, "Closing balance", "closing_balance")),
                rec.rel_path,
            )
    if tb_by_key:
        db.stream_copy_rows(
            cur,
            "trial_balance_lines",
            (
                "period",
                "account_code",
                "account_label",
                "opening_cents",
                "debits_cents",
                "credits_cents",
                "closing_cents",
                "source_file",
            ),
            tb_by_key.values(),
        )


VALID_ARCHETYPES: frozenset[str] = frozenset(
    {
        "CASH",
        "AR",
        "AP",
        "REVENUE",
        "COGS",
        "INVENTORY",
        "FIXED_ASSET",
        "ACCUM_DEPR",
        "DEBT",
        "EQUITY",
        "TAX_PAYABLE",
        "PAYROLL",
        "OPEX",
    }
)


def normalize_archetype_overrides(value: object) -> dict[str, str]:
    """Keep valid account archetype overrides keyed by trimmed account code."""
    if not isinstance(value, dict):
        return {}
    overrides: dict[str, str] = {}
    for key, archetype in value.items():
        if not isinstance(key, str) or not isinstance(archetype, str):
            continue
        code = key.strip()
        normalized = archetype.strip().upper()
        if code and normalized in VALID_ARCHETYPES:
            overrides[code] = normalized
    return overrides


def _load_archetype_overrides(conn: psycopg.Connection[Any], schema_name: str) -> dict[str, str]:
    """Read optional `account_archetype_overrides` from `rule_config` if that table exists."""
    if "rule_config" not in db.existing_tables(conn, schema_name):
        return {}
    row = conn.execute(
        "SELECT value_json FROM rule_config WHERE key = 'account_archetype_overrides'"
    ).fetchone()
    return normalize_archetype_overrides(row[0]) if row else {}


def _classify_single_account(
    account_code: str,
    account_name: str,
    *,
    normal_side: str | None,
    src_debits: dict[str, int],
    src_credits: dict[str, int],
    max_sales_credit: int,
) -> str:
    """Classify one account into one of the 13 semantic archetypes using name, normal balance, and Source cues."""
    code_l = account_code.lower().strip()
    name_l = account_name.lower().strip()
    text = f"{code_l} {name_l}"

    # 1. Accumulated depreciation / amortization (must precede FIXED_ASSET and DEPR EXPENSE)
    if (
        ("accum" in text and ("depr" in text or "amort" in text))
        or "accumulated depreciation" in text
        or "accumulated amortization" in text
    ):
        return "ACCUM_DEPR"

    # 2. Cash & bank accounts (exclude bank fees/charges and bank loans/notes)
    if (
        any(tok in text for tok in ("cash", "checking", "petty cash", "bank account", "bank "))
        or name_l == "bank"
    ) and not any(
        ex in text
        for ex in (
            "bank fee",
            "bank charge",
            "bank loan",
            "bank note",
            "bank debt",
            "bank interest",
            "overdraft",
        )
    ):
        return "CASH"

    # 3. Accounts Receivable
    if any(
        tok in text
        for tok in ("receivable", "trade debtor", "debtors", "accounts rec")
    ) and not any(ex in text for ex in ("payable", "bad debt")):
        return "AR"

    # 4. Accounts Payable (trade creditors / supplier payables)
    if (
        any(
            tok in text
            for tok in (
                "accounts payable",
                "trade payable",
                "trade creditor",
                "creditors",
                "vendor payable",
                "supplier payable",
            )
        )
        or code_l == "ap"
        or code_l.startswith("ap ")
    ):
        return "AP"

    # 5. Tax payables & payroll withholdings (credit-normal / payable / VAT / GST)
    if any(
        tok in text
        for tok in (
            "sales tax",
            "tax payable",
            "vat",
            "gst",
            "withholding",
            "tax liability",
            "income tax payable",
            "payroll tax payable",
        )
    ) and not (
        normal_side == "DEBIT"
        and any(ex in text for ex in ("property tax", "employer payroll tax", "tax expense"))
    ):
        return "TAX_PAYABLE"

    # 6. Cost of Goods Sold / direct fulfillment costs
    if any(
        tok in text
        for tok in (
            "cost of goods",
            "cost of sales",
            "cost of revenue",
            "cogs",
            "direct cost",
            "direct manufacturing",
            "direct fulfillment",
        )
    ):
        return "COGS"

    # 7. Inventory (balance-sheet stock; exclude variance/shrinkage/adj and equity stock)
    if any(
        tok in text
        for tok in (
            "inventory",
            "merchandise",
            "raw material",
            "work in progress",
            "finished goods",
            "stock on hand",
        )
    ) and not any(
        ex in text
        for ex in (
            "variance",
            "shrinkage",
            "adj",
            "adjustment",
            "write-off",
            "write off",
            "common stock",
            "capital stock",
            "preferred stock",
            "treasury stock",
        )
    ):
        return "INVENTORY"

    # 8. Fixed Assets (PP&E, land, buildings, machinery)
    if any(
        tok in text
        for tok in (
            "land",
            "building",
            "property and equipment",
            "property, plant",
            "fixed asset",
            "machinery",
            "equipment",
            "vehicles",
            "leasehold improvement",
            "capital asset",
        )
    ) and not any(
        ex in text
        for ex in ("accum", "depr", "rent", "repair", "property tax", "maintenance", "expense")
    ):
        return "FIXED_ASSET"

    # 9. Debt / borrowings (exclude interest expense/income and accrued interest)
    if any(
        tok in text
        for tok in (
            "loan",
            "credit facility",
            "revolving credit",
            "term loan",
            "line of credit",
            "note payable",
            "notes payable",
            "bank note",
            "mortgage",
            "bond payable",
            "debenture",
            "borrowing",
            "debt",
        )
    ) and not any(ex in text for ex in ("interest expense", "interest income", "bad debt", "debtor")):
        return "DEBT"

    # 10. Equity (share capital, retained earnings, paid-in capital, dividends)
    if any(
        tok in text
        for tok in (
            "retained earnings",
            "retained surplus",
            "share capital",
            "common stock",
            "preferred stock",
            "capital stock",
            "paid-in capital",
            "paid in capital",
            "share premium",
            "additional paid",
            "equity",
            "owner capital",
            "stockholders",
            "shareholders",
            "treasury stock",
            "dividend",
        )
    ):
        return "EQUITY"

    # 11. Revenue (including credit-normal Interest income vs debit-normal Interest expense)
    if any(
        tok in text
        for tok in (
            "revenue",
            "sales",
            "turnover",
            "subscription income",
            "service income",
            "interest income",
            "other income",
            "fee income",
        )
    ) and not any(
        ex in text
        for ex in ("cost of sales", "sales tax", "sales commission", "sales expense", "interest expense")
    ):
        return "REVENUE"

    if "interest" in name_l and "accrued" not in text and "payable" not in text:
        if "expense" in text or normal_side == "DEBIT":
            return "OPEX"
        if normal_side == "CREDIT":
            return "REVENUE"

    # 12. Payroll expenses (wages, salaries, employer payroll tax, staff compensation)
    if any(
        tok in text
        for tok in (
            "wage",
            "salar",
            "payroll",
            "staff compensation",
            "employee benefit",
            "bonus expense",
            "compensation expense",
        )
    ) and not any(ex in text for ex in ("bank", "withholding", "payable")):
        return "PAYROLL"

    # 13. Ledger Source co-occurrence + normal-side inference for cryptic / unfamiliar titles
    total_deb = sum(src_debits.values())
    total_cred = sum(src_credits.values())
    src_deb_l = {k.lower(): v for k, v in src_debits.items()}
    src_cred_l = {k.lower(): v for k, v in src_credits.items()}

    if normal_side == "DEBIT":
        # Cash / clearing account: debited on Cash Receipts and/or credited on Cash Disbursements
        if (src_deb_l.get("cash receipts", 0) > 0 and src_cred_l.get("cash disbursements", 0) > 0) or (
            total_cred > 0 and src_cred_l.get("cash disbursements", 0) >= 0.5 * total_cred
        ):
            return "CASH"
        # AR: debited on Sales and credited on Cash Receipts
        if src_deb_l.get("sales", 0) > 0 and (
            src_cred_l.get("cash receipts", 0) > 0
            or (total_deb > 0 and src_deb_l["sales"] >= 0.5 * total_deb)
        ):
            return "AR"
        # COGS: predominantly debited on Inventory with no Inventory credits
        if total_deb > 0 and src_deb_l.get("inventory", 0) >= 0.5 * total_deb and src_cred_l.get("inventory", 0) == 0:
            return "COGS"
        # Inventory: debited on AP and credited on Inventory
        if src_deb_l.get("accounts payable", 0) > 0 and src_cred_l.get("inventory", 0) > 0:
            return "INVENTORY"
        # Payroll: predominantly debited on Payroll
        if total_deb > 0 and src_deb_l.get("payroll", 0) >= 0.5 * total_deb:
            return "PAYROLL"
    elif normal_side == "CREDIT":
        # AP: credited on Accounts Payable and/or debited on Cash Disbursements
        if src_cred_l.get("accounts payable", 0) > 0 and (
            src_deb_l.get("cash disbursements", 0) > 0
            or (total_cred > 0 and src_cred_l["accounts payable"] >= 0.5 * total_cred)
        ):
            return "AP"
        # Sales credit legs: dominant leg -> REVENUE, secondary smaller leg -> TAX_PAYABLE
        sales_cred = src_cred_l.get("sales", 0)
        if total_cred > 0 and sales_cred >= 0.5 * total_cred:
            if max_sales_credit > 0 and sales_cred < 0.35 * max_sales_credit:
                return "TAX_PAYABLE"
            return "REVENUE"

    return "OPEX"


def classify_account_archetypes(conn: psycopg.Connection[Any], schema_name: str) -> dict[str, str]:
    """Classify all rows in `accounts` into semantic archetypes using names, normal balances, and Source cues."""
    tables = db.existing_tables(conn, schema_name)
    if "accounts" not in tables:
        return {}

    acct_rows = conn.execute("SELECT account_code, account_name FROM accounts").fetchall()
    if not acct_rows:
        return {}

    overrides = _load_archetype_overrides(conn, schema_name)

    net_by_acct: dict[str, int] = {}
    src_debits: dict[str, dict[str, int]] = {}
    src_credits: dict[str, dict[str, int]] = {}
    max_sales_credit = 0

    if "journal_lines" in tables:
        jl_stats = conn.execute(
            """
            SELECT account_code, COALESCE(source, ''),
                   COALESCE(SUM(debit_cents), 0),
                   COALESCE(SUM(credit_cents), 0)
            FROM journal_lines
            GROUP BY account_code, COALESCE(source, '')
            """
        ).fetchall()
        for code, src, deb, cred in jl_stats:
            code_s = str(code)
            src_s = str(src)
            deb_i = int(deb)
            cred_i = int(cred)
            net_by_acct[code_s] = net_by_acct.get(code_s, 0) + (deb_i - cred_i)
            if deb_i > 0:
                src_debits.setdefault(code_s, {})[src_s] = deb_i
            if cred_i > 0:
                src_credits.setdefault(code_s, {})[src_s] = cred_i
                if src_s.lower() == "sales" and cred_i > max_sales_credit:
                    max_sales_credit = cred_i

    updates: list[tuple[str, str | None, str]] = []
    classified: dict[str, str] = {}
    for code, name in acct_rows:
        code_s = str(code)
        name_s = str(name)
        net_val = net_by_acct.get(code_s, 0)
        normal_side: str | None = (
            "DEBIT" if net_val > 0 else ("CREDIT" if net_val < 0 else None)
        )
        if code_s in overrides:
            archetype = overrides[code_s]
        else:
            archetype = _classify_single_account(
                code_s,
                name_s,
                normal_side=normal_side,
                src_debits=src_debits.get(code_s, {}),
                src_credits=src_credits.get(code_s, {}),
                max_sales_credit=max_sales_credit,
            )
        classified[code_s] = archetype
        updates.append((archetype, normal_side, code_s))

    with conn.cursor() as cur:
        if updates:
            cur.execute(
                """
                UPDATE accounts AS a
                SET archetype = v.archetype,
                    normal_side = v.normal_side
                FROM (
                    SELECT * FROM UNNEST(%s::text[], %s::text[], %s::text[])
                    AS t(archetype, normal_side, account_code)
                ) AS v
                WHERE a.account_code = v.account_code
                """,
                (
                    [u[0] for u in updates],
                    [u[1] for u in updates],
                    [u[2] for u in updates],
                ),
            )

    return classified


def _is_canonical_master_csv(kind: str, headers: list[str]) -> bool:
    """Return True if a CSV record matches any of the 10 canonical master tables."""
    kind_l = kind.strip().lower()
    hdrs = {h.strip().lower() for h in headers}
    return (
        kind_l == "chart_of_accounts"
        or ({"account", "name"}.issubset(hdrs) and "opening balance" not in hdrs)
        or kind_l == "authority_matrix"
        or {"role", "title", "approval limit"}.issubset(hdrs)
        or kind_l == "access_rights"
        or {"role", "title", "right"}.issubset(hdrs)
        or kind_l in {"staff", "staff_directory"}
        or {"person id", "employee no", "name", "title"}.issubset(hdrs)
        or kind_l in {"suppliers", "supplier_list"}
        or {"supplier id", "name"}.issubset(hdrs)
        or kind_l in {"customers", "customer_list"}
        or {"customer id", "name"}.issubset(hdrs)
        or kind_l == "delegations"
        or {"from", "to", "valid from", "valid to", "scope"}.issubset(hdrs)
        or kind_l == "disclosures"
        or {"filed on", "employee", "nature"}.issubset(hdrs)
        or kind_l == "opening_items"
        or {"type", "party", "document", "amount"}.issubset(hdrs)
        or _is_trial_balance_csv(kind, headers)
    )


def _drop_existing_dynamic_tables(conn: psycopg.Connection[Any], schema_name: str) -> None:
    """Drop stale `rec_*` tables inside the active dataset schema in a single statement."""
    stale = sorted(t for t in db.existing_tables(conn, schema_name) if t.startswith("rec_"))
    if not stale:
        return
    tables_sql = sql.SQL(", ").join(sql.Identifier(schema_name, t) for t in stale)
    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(tables_sql))


def ingest_records(
    conn: psycopg.Connection[Any],
    schema_name: str,
    records_dir: Path,
    *,
    ocr: OcrAdapter | None = None,
) -> RecordsIngestSummary:
    """Ingest all Company Records referenced by `records/index.csv` into the active dataset schema."""
    index_path = records_dir / "index.csv"
    if not index_path.is_file():
        return RecordsIngestSummary()

    resolved_root = records_dir.resolve()
    index_entries = _read_index_csv(index_path)

    _drop_existing_dynamic_tables(conn, schema_name)
    with conn.cursor() as cur:
        cur.execute(_RECORD_META_DDL + "\n" + _CANONICAL_MASTER_DDL)
        drop_idx_sql = sql.SQL("; ").join(
            sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(schema_name, idx_name))
            for idx_name, _ in _COMPANY_DOCS_INDEXES
        )
        cur.execute(drop_idx_sql)
        cur.execute(
            """
            TRUNCATE TABLE
                record_meta,
                company_documents,
                accounts,
                staff,
                authority_limits,
                access_rights,
                suppliers,
                customers,
                delegations,
                disclosures,
                trial_balance_lines,
                opening_items
            RESTART IDENTITY CASCADE
            """
        )

        used_tables: set[str] = set()
        created_tables: list[str] = []
        records_loaded = 0
        meta_rows: list[tuple[Any, ...]] = []
        doc_rows: list[tuple[Any, ...]] = []
        seen_doc_paths: set[str] = set()
        parsed_csvs: list[_ParsedCsvRecord] = []

        for entry in index_entries:
            rel_path = entry["path"]
            kind = entry["kind"]
            subject_ids = entry["subject_ids"]
            title = entry["title"]
            file_path = (records_dir / rel_path).resolve()
            if not file_path.is_relative_to(resolved_root):
                raise ValueError(
                    f"Unsafe Company Record path in index.csv escapes records directory: {rel_path!r}"
                )
            if not file_path.is_file():
                raise FileNotFoundError(f"Company Record listed in index.csv not found: {file_path}")

            suffix = file_path.suffix.lower()
            if suffix == ".csv":
                preamble, headers, data_rows = read_record_csv(file_path, kind=kind)
                if not headers:
                    continue
                table_name = _make_dynamic_table_name(kind, rel_path, used_tables)
                col_names = _sanitize_columns(headers)
                col_defs = sql.SQL(", ").join(
                    sql.SQL("{} TEXT").format(sql.Identifier(c)) for c in col_names
                )
                cur.execute(
                    sql.SQL("CREATE TABLE {} ({})").format(
                        sql.Identifier(schema_name, table_name), col_defs
                    )
                )

                col_count = len(col_names)
                keep_dicts = _is_canonical_master_csv(kind, headers)
                dict_rows: list[dict[str, str]] = []
                row_count = 0

                def _iter_dynamic_rows(
                    _data_rows: list[list[str]] = data_rows,
                    _col_count: int = col_count,
                    _headers: list[str] = headers,
                    _keep_dicts: bool = keep_dicts,
                    _dict_rows: list[dict[str, str]] = dict_rows,
                ) -> Any:
                    for raw_row in _data_rows:
                        padded = list(raw_row[:_col_count])
                        if len(padded) < _col_count:
                            padded.extend([""] * (_col_count - len(padded)))
                        stripped = [cell.strip() for cell in padded]
                        if _keep_dicts:
                            _dict_rows.append(dict(zip(_headers, stripped)))
                        yield [c if c != "" else None for c in stripped]

                if data_rows:
                    row_count = db.stream_copy_rows(cur, table_name, col_names, _iter_dynamic_rows())

                created_tables.append(table_name)
                records_loaded += 1
                meta_rows.append(
                    (
                        table_name,
                        kind,
                        rel_path,
                        title or None,
                        subject_ids or None,
                        json.dumps(preamble),
                        row_count,
                    )
                )
                if keep_dicts:
                    parsed_csvs.append(
                        _ParsedCsvRecord(
                            rel_path=rel_path,
                            kind=kind,
                            subject_ids=subject_ids,
                            preamble=preamble,
                            headers=headers,
                            rows=dict_rows,
                        )
                    )
            else:
                if rel_path in seen_doc_paths:
                    continue
                seen_doc_paths.add(rel_path)
                if suffix in {".html", ".htm"}:
                    extracted = extract_html_document(file_path, fallback_title=title)
                elif suffix == ".pdf":
                    extracted = extract_pdf_document(file_path, fallback_title=title, ocr=ocr)
                else:
                    extracted = extract_other_document(file_path, fallback_title=title, ocr=ocr)
                doc_rows.append(
                    (
                        rel_path,
                        kind,
                        subject_ids,
                        extracted["title"],
                        json.dumps(extracted["kv"]),
                        json.dumps(extracted["tables"]),
                        extracted["raw_text"],
                    )
                )
                records_loaded += 1

        if meta_rows:
            db.stream_copy_rows(
                cur,
                "record_meta",
                (
                    "table_name",
                    "kind",
                    "source_path",
                    "title",
                    "subject_ids",
                    "preamble_json",
                    "row_count",
                ),
                meta_rows,
            )

        company_docs_loaded = 0
        if doc_rows:
            company_docs_loaded = db.stream_copy_rows(
                cur,
                "company_documents",
                (
                    "doc_path",
                    "doc_kind",
                    "subject_ids",
                    "title",
                    "kv_json",
                    "tables_json",
                    "raw_text",
                ),
                doc_rows,
            )

        _populate_canonical_masters(conn, schema_name, cur, parsed_csvs)

        cur.execute(";\n".join(create_sql for _, create_sql in _COMPANY_DOCS_INDEXES))

    return RecordsIngestSummary(
        records_loaded=records_loaded,
        dynamic_tables_created=tuple(sorted(created_tables)),
        company_documents_loaded=company_docs_loaded,
    )
