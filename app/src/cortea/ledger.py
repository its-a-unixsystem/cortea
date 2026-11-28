"""Stage 1 General Ledger streaming COPY ingestion and structural sanity verification."""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Iterator, Mapping
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from cortea import db
from cortea.models import SanityCheckItem, SanityReport

EXPECTED_LEDGER_COLUMNS: tuple[str, ...] = (
    "Entry number",
    "Line",
    "Line ID",
    "Parent line ID",
    "Posting date",
    "Source",
    "Document number",
    "Memo",
    "Account",
    "Debit",
    "Credit",
    "Preparer",
    "Approver",
    "Status",
    "Company",
    "Company code",
    "Preparer ID",
    "Approver ID",
)

WIRE_DESC_SEPARATORS: tuple[str, ...] = (
    " settlement of account",
    " settlement instalment",
    " monthly retainer",
    " membership dues",
    " per agreement",
    " retainer",
    " advisory",
    " premium ",
    " payroll withholdings",
    " sales tax",
    " property tax",
    " interest ",
    " repayment",
    " fee ",
    " rent",
    " dividend",
    " purchase ",
    " closing ",
)

_ACCOUNT_CODE_PREFIX_RE = re.compile(r"^([A-Z0-9][A-Z0-9 _-]*?\d+)\s+")
_MEMO_PREFIX_RE = re.compile(
    r"^(Void duplicate entry - |Correction of keying error - |Refund - )"
)
_MEMO_PARTY_PREFIX_RE = re.compile(r"^(AP pymt - |Cust rcpt - |Credit note - |Deposit - )")
_EMP_NO_RE = re.compile(r"\bemployee\s+(\d+)\b", re.IGNORECASE)
_SR_NO_RE = re.compile(r"\bSR\s+(\d+)\b")
_NORM_PUNCT_RE = re.compile(r"[.,'\"()\-/]")
_NORM_LEGAL_RE = re.compile(
    r"\b(inc|llc|ltd|corp|co|company|incorporated|limited|corporation)\b"
)
_WHITESPACE_RE = re.compile(r"\s+")

_LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS ledger_ingest_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    source_path TEXT NOT NULL,
    header_column_count INTEGER NOT NULL,
    header_columns_json JSONB NOT NULL,
    total_csv_rows INTEGER NOT NULL,
    malformed_row_count INTEGER NOT NULL,
    invalid_date_count INTEGER NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS journal_lines (
    csv_row_num INTEGER PRIMARY KEY,
    entry_number TEXT NOT NULL,
    line_num INTEGER NOT NULL,
    line_id TEXT NOT NULL UNIQUE,
    parent_line_id TEXT NOT NULL,
    posting_date DATE,
    posting_date_raw TEXT,
    period TEXT,
    fiscal_year INTEGER,
    source TEXT,
    document_number TEXT,
    memo TEXT,
    account_full TEXT,
    account_code TEXT,
    debit_cents BIGINT NOT NULL,
    credit_cents BIGINT NOT NULL,
    preparer_name TEXT,
    approver_name TEXT,
    status TEXT,
    company TEXT,
    company_code TEXT,
    preparer_id TEXT,
    approver_id TEXT
);

CREATE TABLE IF NOT EXISTS journal_entries (
    entry_number TEXT PRIMARY KEY,
    posting_date DATE,
    period TEXT,
    fiscal_year INTEGER,
    source TEXT,
    document_number TEXT,
    memo TEXT,
    line_count INTEGER NOT NULL,
    total_debit_cents BIGINT NOT NULL,
    total_credit_cents BIGINT NOT NULL,
    preparer_name TEXT,
    preparer_id TEXT,
    approver_name TEXT,
    approver_id TEXT,
    debit_accounts TEXT[] NOT NULL,
    credit_accounts TEXT[] NOT NULL,
    extracted_party TEXT,
    extracted_party_norm TEXT,
    matched_supplier_id TEXT,
    matched_customer_id TEXT,
    extracted_emp_no TEXT,
    extracted_sr_no TEXT
);
"""

_POST_LOAD_INDEXES = (
    ("idx_jl_entry", "CREATE INDEX idx_jl_entry ON journal_lines (entry_number)"),
    ("idx_jl_acct_period", "CREATE INDEX idx_jl_acct_period ON journal_lines (account_code, period)"),
    ("idx_je_source", "CREATE INDEX idx_je_source ON journal_entries (source)"),
    ("idx_je_prep", "CREATE INDEX idx_je_prep ON journal_entries (preparer_id)"),
    ("idx_je_app", "CREATE INDEX idx_je_app ON journal_entries (approver_id)"),
    ("idx_je_date", "CREATE INDEX idx_je_date ON journal_entries (posting_date)"),
    ("idx_je_party_norm", "CREATE INDEX idx_je_party_norm ON journal_entries (extracted_party_norm)"),
)


def to_cents(val: str | None) -> int:
    """Convert a decimal currency string into exact integer cents using Decimal."""
    if val is None:
        return 0
    cleaned = val.strip().replace(",", "").replace("$", "").replace("USD", "").strip()
    if not cleaned or cleaned == "-":
        return 0
    try:
        return int((Decimal(cleaned) * 100).to_integral_value())
    except InvalidOperation as exc:
        raise ValueError(f"Invalid currency amount in ledger: {val!r}") from exc


def parse_posting_date(val: str | None) -> date | None:
    """Parse ledger posting dates supporting MM/DD/YYYY and ISO YYYY-MM-DD."""
    if not val:
        return None
    s = val.strip()
    if not s:
        return None
    # Fast path for common formats in large ledgers
    if len(s) == 10:
        if s[2] == "/" and s[5] == "/":
            try:
                return date(int(s[6:10]), int(s[0:2]), int(s[3:5]))
            except ValueError:
                return None
        if s[4] == "-" and s[7] == "-":
            try:
                return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))
            except ValueError:
                return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%B %d, %Y", "%d %B %Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def extract_account_code(
    account_full: str,
    label_to_code: Mapping[str, str] | None = None,
) -> str:
    """Resolve a ledger account label to its canonical account code."""
    if label_to_code and account_full in label_to_code:
        return label_to_code[account_full]
    stripped = account_full.removeprefix("Source account ").strip()
    match = _ACCOUNT_CODE_PREFIX_RE.match(stripped)
    if match:
        return match.group(1).strip()
    return stripped


def norm_entity_name(name: str | None) -> str:
    """Normalize an external counterparty name for cross-matching."""
    if not name:
        return ""
    s = name.lower().strip()
    s = _NORM_PUNCT_RE.sub(" ", s)
    s = _NORM_LEGAL_RE.sub(" ", s)
    return _WHITESPACE_RE.sub(" ", s).strip()


def extract_memo_entities(source: str, memo: str) -> tuple[str | None, str | None, str | None]:
    """Extract generic (counterparty_name, employee_no, sales_rep_no) tokens from memo text."""
    _ = source
    emp_match = _EMP_NO_RE.search(memo)
    emp_no = emp_match.group(1) if emp_match else None

    sr_match = _SR_NO_RE.search(memo)
    sr_no = sr_match.group(1) if sr_match else None

    party: str | None = None
    m_clean = _MEMO_PREFIX_RE.sub("", memo)
    if " duplicate pymt inv " in m_clean:
        party = _MEMO_PARTY_PREFIX_RE.sub(
            "", m_clean.split(" duplicate pymt inv ", 1)[0].strip()
        ).strip()
    elif m_clean.startswith("Deposit - "):
        party = m_clean.removeprefix("Deposit - ").split(" inv ", 1)[0].strip()
    elif " inv " in m_clean:
        party = _MEMO_PARTY_PREFIX_RE.sub("", m_clean.split(" inv ", 1)[0].strip()).strip()
    elif m_clean.startswith("AP pymt - "):
        party = m_clean.removeprefix("AP pymt - ").split(" inv ", 1)[0].strip()
    elif m_clean.startswith("Cust rcpt - "):
        party = m_clean.removeprefix("Cust rcpt - ").split(" inv ", 1)[0].strip()
    elif " credit note " in m_clean:
        party = m_clean.split(" credit note ", 1)[0].strip()
    elif m_clean.startswith("Wire payment - "):
        rest = m_clean.removeprefix("Wire payment - ")
        for sep in WIRE_DESC_SEPARATORS:
            if sep in rest:
                party = rest.split(sep, 1)[0].strip()
                break
        if party is None:
            party = rest.strip()

    return (party or None), emp_no, sr_no


def _load_optional_master_lookups(
    conn: psycopg.Connection[Any],
    schema_name: str,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Load optional accounts/suppliers/customers lookups if already populated in the schema."""
    tables = db.existing_tables(conn, schema_name)
    label_to_code: dict[str, str] = {}
    norm_to_sup: dict[str, str] = {}
    norm_to_cust: dict[str, str] = {}

    if "accounts" in tables:
        for label, code in conn.execute(
            "SELECT ledger_label, account_code FROM accounts"
        ).fetchall():
            if label and code:
                label_to_code[str(label)] = str(code)
    if "suppliers" in tables:
        for norm_name, sup_id in conn.execute(
            "SELECT norm_name, supplier_id FROM suppliers"
        ).fetchall():
            if norm_name and sup_id:
                norm_to_sup[str(norm_name)] = str(sup_id)
    if "customers" in tables:
        for norm_name, cust_id in conn.execute(
            "SELECT norm_name, customer_id FROM customers"
        ).fetchall():
            if norm_name and cust_id:
                norm_to_cust[str(norm_name)] = str(cust_id)

    return label_to_code, norm_to_sup, norm_to_cust


def ingest_ledger(
    conn: psycopg.Connection[Any],
    schema_name: str,
    ledger_path: Path,
) -> tuple[int, int]:
    """Stream General Ledger CSV via COPY into PostgreSQL and build SQL-aggregated journal_entries."""
    if not ledger_path.is_file():
        raise FileNotFoundError(f"Ledger CSV not found: {ledger_path}")

    label_to_code, norm_to_sup, norm_to_cust = _load_optional_master_lookups(conn, schema_name)

    with conn.cursor() as cur:
        cur.execute(_LEDGER_DDL)
        # Lock ledger_ingest_meta before journal_lines to match run_ledger_sanity's lock order.
        cur.execute(
            "LOCK TABLE ledger_ingest_meta, journal_lines, journal_entries IN ACCESS EXCLUSIVE MODE"
        )
        for idx_name, _ in _POST_LOAD_INDEXES:
            cur.execute(
                sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(schema_name, idx_name))
            )
        cur.execute("TRUNCATE TABLE ledger_ingest_meta, journal_lines, journal_entries")

        entry_meta: dict[
            str, tuple[str | None, str | None, str | None, str | None, str | None, str | None]
        ] = {}
        stats = {
            "header_column_count": 0,
            "header_columns": [],
            "total_csv_rows": 0,
            "malformed_row_count": 0,
            "invalid_date_count": 0,
        }

        with ledger_path.open("r", encoding="utf-8-sig", newline="") as lf:
            reader = csv.reader(lf)
            header = next(reader, None)
            if not header:
                raise ValueError(f"Ledger CSV is empty: {ledger_path}")
            stats["header_column_count"] = len(header)
            stats["header_columns"] = list(header)

            expected_lower = {c.lower() for c in EXPECTED_LEDGER_COLUMNS}
            col_index: dict[str, int] = {}
            duplicate_cols: list[str] = []
            for idx, col_name in enumerate(header):
                norm_col = col_name.strip().lower()
                if norm_col in col_index:
                    if norm_col in expected_lower:
                        duplicate_cols.append(col_name.strip())
                else:
                    col_index[norm_col] = idx
            if duplicate_cols:
                raise ValueError(
                    f"Duplicate required ledger CSV columns in {ledger_path}: {duplicate_cols}"
                )
            missing_cols = [c for c in EXPECTED_LEDGER_COLUMNS if c.lower() not in col_index]
            if missing_cols:
                raise ValueError(
                    f"Ledger CSV header missing required columns ({len(header)} columns found): "
                    f"{missing_cols}"
                )
            col_positions = tuple(col_index[c.lower()] for c in EXPECTED_LEDGER_COLUMNS)

            def _iter_rows() -> Iterator[tuple[Any, ...]]:
                expected_width = len(header)
                for row_idx, raw_row in enumerate(reader, start=2):
                    stats["total_csv_rows"] += 1
                    if len(raw_row) != expected_width or len(raw_row) != len(EXPECTED_LEDGER_COLUMNS):
                        stats["malformed_row_count"] += 1

                    row_len = len(raw_row)
                    (
                        en,
                        line_s,
                        line_id,
                        parent_id,
                        pdate_s,
                        src,
                        doc_num,
                        memo,
                        acct_full,
                        deb_s,
                        cred_s,
                        prep,
                        app,
                        status,
                        comp,
                        comp_code,
                        prep_id,
                        app_id,
                    ) = (raw_row[pos] if pos < row_len else "" for pos in col_positions)

                    parsed_dt = parse_posting_date(pdate_s)
                    if parsed_dt is None:
                        stats["invalid_date_count"] += 1
                        iso_date: str | None = None
                        period: str | None = None
                        fy: int | None = None
                    else:
                        iso_date = parsed_dt.isoformat()
                        period = f"{parsed_dt.year:04d}-{parsed_dt.month:02d}"
                        fy = parsed_dt.year

                    acode = extract_account_code(acct_full, label_to_code)
                    d_cents = to_cents(deb_s) if deb_s else 0
                    c_cents = to_cents(cred_s) if cred_s else 0

                    if en not in entry_meta:
                        party, emp_no, sr_no = extract_memo_entities(src, memo)
                        p_norm = norm_entity_name(party) if party else None
                        sup_id = norm_to_sup.get(p_norm) if p_norm else None
                        cust_id = norm_to_cust.get(p_norm) if p_norm else None
                        entry_meta[en] = (party, p_norm, sup_id, cust_id, emp_no, sr_no)

                    yield (
                        row_idx,
                        en,
                        int(line_s),
                        line_id,
                        parent_id,
                        iso_date,
                        pdate_s,
                        period,
                        fy,
                        src,
                        doc_num or None,
                        memo,
                        acct_full,
                        acode,
                        d_cents,
                        c_cents,
                        prep,
                        app or None,
                        status,
                        comp,
                        comp_code,
                        prep_id or None,
                        app_id or None,
                    )

            lines_loaded = db.stream_copy_rows(
                cur,
                "journal_lines",
                (
                    "csv_row_num",
                    "entry_number",
                    "line_num",
                    "line_id",
                    "parent_line_id",
                    "posting_date",
                    "posting_date_raw",
                    "period",
                    "fiscal_year",
                    "source",
                    "document_number",
                    "memo",
                    "account_full",
                    "account_code",
                    "debit_cents",
                    "credit_cents",
                    "preparer_name",
                    "approver_name",
                    "status",
                    "company",
                    "company_code",
                    "preparer_id",
                    "approver_id",
                ),
                _iter_rows(),
            )

        cur.execute(
            """
            CREATE TEMP TABLE tmp_entry_entities (
                entry_number TEXT PRIMARY KEY,
                extracted_party TEXT,
                extracted_party_norm TEXT,
                matched_supplier_id TEXT,
                matched_customer_id TEXT,
                extracted_emp_no TEXT,
                extracted_sr_no TEXT
            ) ON COMMIT DROP
            """
        )
        db.stream_copy_rows(
            cur,
            "tmp_entry_entities",
            (
                "entry_number",
                "extracted_party",
                "extracted_party_norm",
                "matched_supplier_id",
                "matched_customer_id",
                "extracted_emp_no",
                "extracted_sr_no",
            ),
            ((en, *vals) for en, vals in entry_meta.items()),
        )

        cur.execute(
            """
            INSERT INTO journal_entries (
                entry_number, posting_date, period, fiscal_year, source,
                document_number, memo, line_count, total_debit_cents, total_credit_cents,
                preparer_name, preparer_id, approver_name, approver_id,
                debit_accounts, credit_accounts,
                extracted_party, extracted_party_norm, matched_supplier_id,
                matched_customer_id, extracted_emp_no, extracted_sr_no
            )
            SELECT
                jl.entry_number,
                MIN(jl.posting_date),
                MIN(jl.period),
                MIN(jl.fiscal_year),
                MIN(jl.source),
                MIN(jl.document_number),
                MIN(jl.memo),
                COUNT(*),
                SUM(jl.debit_cents),
                SUM(jl.credit_cents),
                MIN(jl.preparer_name),
                MIN(jl.preparer_id),
                MIN(jl.approver_name),
                MIN(jl.approver_id),
                COALESCE(
                    ARRAY_AGG(DISTINCT jl.account_code) FILTER (WHERE jl.debit_cents > 0),
                    ARRAY[]::TEXT[]
                ),
                COALESCE(
                    ARRAY_AGG(DISTINCT jl.account_code) FILTER (WHERE jl.credit_cents > 0),
                    ARRAY[]::TEXT[]
                ),
                te.extracted_party,
                te.extracted_party_norm,
                te.matched_supplier_id,
                te.matched_customer_id,
                te.extracted_emp_no,
                te.extracted_sr_no
            FROM journal_lines jl
            LEFT JOIN tmp_entry_entities te USING (entry_number)
            GROUP BY
                jl.entry_number,
                te.extracted_party,
                te.extracted_party_norm,
                te.matched_supplier_id,
                te.matched_customer_id,
                te.extracted_emp_no,
                te.extracted_sr_no
            """
        )

        cur.execute(
            """
            INSERT INTO ledger_ingest_meta (
                id, source_path, header_column_count, header_columns_json,
                total_csv_rows, malformed_row_count, invalid_date_count
            ) VALUES (1, %s, %s, %s::jsonb, %s, %s, %s)
            """,
            (
                str(ledger_path),
                stats["header_column_count"],
                json.dumps(stats["header_columns"]),
                stats["total_csv_rows"],
                stats["malformed_row_count"],
                stats["invalid_date_count"],
            ),
        )

        # Build secondary indexes post-load for maximum COPY throughput
        for _, create_sql in _POST_LOAD_INDEXES:
            cur.execute(create_sql)

        entries_row = cur.execute("SELECT COUNT(*) FROM journal_entries").fetchone()
        entries_loaded = int(entries_row[0]) if entries_row is not None else 0

    return entries_loaded, lines_loaded


def _seq_num_sql(column: str) -> str:
    """Return a consistent SQL expression parsing trailing numeric suffixes without BIGINT overflow."""
    return (
        f"CASE WHEN SUBSTRING({column} FROM '([0-9]+)$') IS NOT NULL "
        f"AND LENGTH(SUBSTRING({column} FROM '([0-9]+)$')) <= 1000 "
        f"THEN SUBSTRING({column} FROM '([0-9]+)$')::NUMERIC END"
    )


def run_ledger_sanity(conn: psycopg.Connection[Any], dataset: str) -> SanityReport:
    """Execute structural, double-entry, sequence, tax-rate, opening, and cutoff sanity checks."""
    checks: list[SanityCheckItem] = []

    with conn.cursor() as cur:
        # 1. 18-column shape
        meta_row = cur.execute(
            """
            SELECT header_column_count, total_csv_rows, malformed_row_count, invalid_date_count
            FROM ledger_ingest_meta
            WHERE id = 1
            """
        ).fetchone()
        if meta_row is not None:
            hdr_cols, total_rows, malformed_rows, ingest_invalid_dates = (
                int(meta_row[0]),
                int(meta_row[1]),
                int(meta_row[2]),
                int(meta_row[3]),
            )
        else:
            hdr_cols, total_rows, malformed_rows, ingest_invalid_dates = 18, 0, 0, 0

        col_ok = hdr_cols == len(EXPECTED_LEDGER_COLUMNS) and malformed_rows == 0
        checks.append(
            SanityCheckItem(
                code="COLUMN_SHAPE",
                passed=col_ok,
                summary=(
                    f"Header has {hdr_cols}/{len(EXPECTED_LEDGER_COLUMNS)} columns; "
                    f"{malformed_rows} malformed rows out of {total_rows}."
                ),
                details={
                    "expected_columns": len(EXPECTED_LEDGER_COLUMNS),
                    "header_column_count": hdr_cols,
                    "malformed_row_count": malformed_rows,
                    "total_csv_rows": total_rows,
                },
            )
        )

        # 2. Valid posting dates
        null_dates_row = cur.execute(
            "SELECT COUNT(*) FROM journal_lines WHERE posting_date IS NULL"
        ).fetchone()
        null_dates = int(null_dates_row[0]) if null_dates_row is not None else 0
        dates_ok = ingest_invalid_dates == 0 and null_dates == 0
        checks.append(
            SanityCheckItem(
                code="VALID_DATES",
                passed=dates_ok,
                summary=(
                    "All posting dates parsed cleanly."
                    if dates_ok
                    else f"Detected {max(ingest_invalid_dates, null_dates)} invalid or missing posting dates."
                ),
                details={
                    "invalid_date_count": ingest_invalid_dates,
                    "null_posting_date_rows": null_dates,
                },
            )
        )

        # 3. Exact per-entry and global double-entry balance (BIGINT cents)
        unbal_row = cur.execute(
            """
            WITH matched AS (
                SELECT entry_number
                FROM journal_entries
                WHERE total_debit_cents <> total_credit_cents
            )
            SELECT
                (SELECT COUNT(*) FROM matched),
                ARRAY(SELECT entry_number FROM matched ORDER BY entry_number LIMIT 10)
            """
        ).fetchone()
        unbalanced_entries = int(unbal_row[0]) if unbal_row is not None else 0
        sample_unbalanced = list(unbal_row[1]) if unbal_row and unbal_row[1] else []

        glob_row = cur.execute(
            "SELECT COALESCE(SUM(debit_cents), 0), COALESCE(SUM(credit_cents), 0) FROM journal_lines"
        ).fetchone()
        global_debit = int(glob_row[0]) if glob_row is not None else 0
        global_credit = int(glob_row[1]) if glob_row is not None else 0
        bal_ok = unbalanced_entries == 0 and global_debit == global_credit
        checks.append(
            SanityCheckItem(
                code="DOUBLE_ENTRY_BALANCE",
                passed=bal_ok,
                summary=(
                    f"All entries balanced; global debits = credits = {global_debit} cents."
                    if bal_ok
                    else (
                        f"{unbalanced_entries} unbalanced entries; global variance = "
                        f"{global_debit - global_credit} cents."
                    )
                ),
                details={
                    "unbalanced_entries_count": unbalanced_entries,
                    "sample_unbalanced_entries": sample_unbalanced,
                    "global_debit_cents": global_debit,
                    "global_credit_cents": global_credit,
                    "global_variance_cents": global_debit - global_credit,
                },
            )
        )

        # 4. Gapless Entry number numeric suffix sequence
        entry_seq_expr = _seq_num_sql("entry_number")
        es_row = cur.execute(
            f"""
            WITH parsed AS (
                SELECT
                    entry_number,
                    {entry_seq_expr} AS seq_num
                FROM journal_entries
            )
            SELECT
                COUNT(*),
                COUNT(DISTINCT seq_num),
                MIN(seq_num),
                MAX(seq_num),
                COUNT(*) FILTER (WHERE seq_num IS NULL)
            FROM parsed
            """
        ).fetchone()
        e_total, e_distinct, e_min, e_max, e_non_num = (
            int(es_row[0]),
            int(es_row[1]),
            int(es_row[2]) if es_row[2] is not None else None,
            int(es_row[3]) if es_row[3] is not None else None,
            int(es_row[4]),
        )
        e_gaps = (e_max - e_min + 1 - e_distinct) if (e_min is not None and e_max is not None) else 0
        e_seq_ok = e_non_num == 0 and e_distinct == e_total and e_gaps == 0
        checks.append(
            SanityCheckItem(
                code="ENTRY_ID_SEQUENCE",
                passed=e_seq_ok,
                summary=(
                    f"Entry number sequence gapless ({e_min}..{e_max}, {e_distinct} entries)."
                    if e_seq_ok
                    else f"Entry number sequence has {e_gaps} gap(s) and {e_non_num} non-numeric ID(s)."
                ),
                details={
                    "count": e_total,
                    "distinct_ids": e_distinct,
                    "min_id": e_min,
                    "max_id": e_max,
                    "gap_count": e_gaps,
                    "non_numeric_count": e_non_num,
                },
            )
        )

        # 5. Gapless Line ID numeric suffix sequence (supports non-1 start, e.g. 321 in practice)
        line_seq_expr = _seq_num_sql("line_id")
        ls_row = cur.execute(
            f"""
            WITH parsed AS (
                SELECT
                    line_id,
                    {line_seq_expr} AS seq_num
                FROM journal_lines
            )
            SELECT
                COUNT(*),
                COUNT(DISTINCT seq_num),
                MIN(seq_num),
                MAX(seq_num),
                COUNT(*) FILTER (WHERE seq_num IS NULL)
            FROM parsed
            """
        ).fetchone()
        l_total, l_distinct, l_min, l_max, l_non_num = (
            int(ls_row[0]),
            int(ls_row[1]),
            int(ls_row[2]) if ls_row[2] is not None else None,
            int(ls_row[3]) if ls_row[3] is not None else None,
            int(ls_row[4]),
        )
        l_gaps = (l_max - l_min + 1 - l_distinct) if (l_min is not None and l_max is not None) else 0
        l_seq_ok = l_non_num == 0 and l_distinct == l_total and l_gaps == 0
        checks.append(
            SanityCheckItem(
                code="LINE_ID_SEQUENCE",
                passed=l_seq_ok,
                summary=(
                    f"Line ID sequence gapless ({l_min}..{l_max}, {l_distinct} lines)."
                    if l_seq_ok
                    else f"Line ID sequence has {l_gaps} gap(s) and {l_non_num} non-numeric ID(s)."
                ),
                details={
                    "count": l_total,
                    "distinct_ids": l_distinct,
                    "min_id": l_min,
                    "max_id": l_max,
                    "gap_count": l_gaps,
                    "non_numeric_count": l_non_num,
                },
            )
        )

        # 6. Date ordering monotonicity across entry number sequence
        ord_row = cur.execute(
            f"""
            WITH ordered AS (
                SELECT
                    entry_number,
                    posting_date,
                    LAG(posting_date) OVER (
                        ORDER BY {entry_seq_expr}, entry_number
                    ) AS prev_date
                FROM journal_entries
                WHERE posting_date IS NOT NULL
            ),
            inverted AS (
                SELECT entry_number
                FROM ordered
                WHERE prev_date IS NOT NULL AND posting_date < prev_date
            )
            SELECT
                (SELECT COUNT(*) FROM inverted),
                ARRAY(SELECT entry_number FROM inverted ORDER BY entry_number LIMIT 10)
            """
        ).fetchone()
        inversions = int(ord_row[0]) if ord_row is not None else 0
        inv_sample = list(ord_row[1]) if ord_row and ord_row[1] else []
        checks.append(
            SanityCheckItem(
                code="DATE_ORDERING",
                passed=(inversions == 0),
                summary=(
                    "Posting dates are monotonically non-decreasing by entry sequence."
                    if inversions == 0
                    else f"Detected {inversions} posting-date inversion(s) across entry sequence."
                ),
                details={
                    "inversions_count": inversions,
                    "sample_inverted_entries": inv_sample,
                },
            )
        )

        # 7. Weekend manual entries
        wk_row = cur.execute(
            """
            WITH matched AS (
                SELECT entry_number
                FROM journal_entries
                WHERE posting_date IS NOT NULL
                  AND COALESCE(preparer_name, '') <> 'SYSTEM'
                  AND EXTRACT(ISODOW FROM posting_date) IN (6, 7)
            )
            SELECT
                (SELECT COUNT(*) FROM matched),
                ARRAY(SELECT entry_number FROM matched ORDER BY entry_number LIMIT 10)
            """
        ).fetchone()
        wk_count = int(wk_row[0]) if wk_row is not None else 0
        wk_sample = list(wk_row[1]) if wk_row and wk_row[1] else []
        checks.append(
            SanityCheckItem(
                code="WEEKEND_MANUAL_ENTRIES",
                passed=(wk_count == 0),
                summary=(
                    "No weekend manual postings detected."
                    if wk_count == 0
                    else f"Detected {wk_count} manual journal entry(ies) posted on a weekend."
                ),
                details={
                    "weekend_manual_count": wk_count,
                    "sample_entries": wk_sample,
                },
            )
        )

        # 8. Sales tax-rate stability
        tax_row = cur.execute(
            """
            WITH sales_legs AS (
                SELECT
                    entry_number,
                    SUM(credit_cents - debit_cents) FILTER (
                        WHERE LOWER(COALESCE(account_full, '')) LIKE '%tax%'
                           OR LOWER(COALESCE(account_code, '')) LIKE '%tax%'
                    ) AS tax_cents,
                    SUM(credit_cents - debit_cents) FILTER (
                        WHERE (
                            LOWER(COALESCE(account_full, '')) LIKE '%revenue%'
                            OR LOWER(COALESCE(account_full, '')) LIKE '%sales%'
                        )
                        AND LOWER(COALESCE(account_full, '')) NOT LIKE '%tax%'
                        AND LOWER(COALESCE(account_code, '')) NOT LIKE '%tax%'
                    ) AS rev_cents
                FROM journal_lines
                WHERE source = 'Sales'
                GROUP BY entry_number
            ),
            rates AS (
                SELECT
                    entry_number,
                    ABS(tax_cents)::DOUBLE PRECISION / ABS(rev_cents)::DOUBLE PRECISION AS implied_rate
                FROM sales_legs
                WHERE COALESCE(tax_cents, 0) <> 0 AND COALESCE(rev_cents, 0) <> 0
            ),
            med AS (
                SELECT
                    COUNT(*) AS sampled,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY implied_rate) AS median_rate,
                    MIN(implied_rate) AS min_rate,
                    MAX(implied_rate) AS max_rate
                FROM rates
            ),
            outliers AS (
                SELECT r.entry_number
                FROM rates r
                CROSS JOIN med m
                WHERE ABS(r.implied_rate - m.median_rate) > 0.005
            )
            SELECT
                m.sampled,
                m.median_rate,
                m.min_rate,
                m.max_rate,
                (SELECT COUNT(*) FROM outliers) AS outlier_count,
                ARRAY(SELECT entry_number FROM outliers ORDER BY entry_number LIMIT 10) AS sample_outliers
            FROM med m
            """
        ).fetchone()
        if tax_row is not None and int(tax_row[0]) > 0:
            tax_sampled = int(tax_row[0])
            median_rate = round(float(tax_row[1]), 6)
            min_rate = round(float(tax_row[2]), 6)
            max_rate = round(float(tax_row[3]), 6)
            tax_outliers = int(tax_row[4])
            tax_sample = list(tax_row[5]) if tax_row[5] else []
            tax_ok = tax_outliers == 0
            tax_summary = (
                f"Sales tax rate stable at median {median_rate:.4%} across {tax_sampled} entries."
                if tax_ok
                else f"Detected {tax_outliers} sales tax-rate outlier(s) vs median {median_rate:.4%}."
            )
        else:
            tax_sampled = 0
            median_rate = None
            min_rate = None
            max_rate = None
            tax_outliers = 0
            tax_sample = []
            tax_ok = True
            tax_summary = "No taxable Sales entries found."
        checks.append(
            SanityCheckItem(
                code="TAX_RATE_STABILITY",
                passed=tax_ok,
                summary=tax_summary,
                details={
                    "sampled_entries": tax_sampled,
                    "median_rate": median_rate,
                    "min_rate": min_rate,
                    "max_rate": max_rate,
                    "outlier_count": tax_outliers,
                    "sample_outliers": tax_sample,
                },
            )
        )

        # 9. Repeated opening-balance entries or repeated account lines within same fiscal year
        ob_entries_rows = cur.execute(
            """
            SELECT fiscal_year, COUNT(*), ARRAY_AGG(entry_number ORDER BY entry_number)
            FROM journal_entries
            WHERE LOWER(COALESCE(memo, '')) LIKE '%opening balance%'
            GROUP BY fiscal_year
            ORDER BY fiscal_year
            """
        ).fetchall()
        ob_entry_total = sum(int(r[1]) for r in ob_entries_rows)
        dup_ob_years = [
            {"fiscal_year": r[0], "count": int(r[1]), "entries": list(r[2])}
            for r in ob_entries_rows
            if int(r[1]) > 1
        ]
        ob_dup_lines_rows = cur.execute(
            """
            SELECT fiscal_year, account_code, COUNT(*)
            FROM journal_lines
            WHERE LOWER(COALESCE(memo, '')) LIKE '%opening balance%'
            GROUP BY fiscal_year, account_code
            HAVING COUNT(*) > 1
            ORDER BY fiscal_year, account_code
            """
        ).fetchall()
        dup_ob_acct_lines = len(ob_dup_lines_rows)
        repeated_accounts = [
            {"fiscal_year": r[0], "account_code": str(r[1]), "line_count": int(r[2])}
            for r in ob_dup_lines_rows
        ]
        ob_ok = len(dup_ob_years) == 0 and dup_ob_acct_lines == 0
        checks.append(
            SanityCheckItem(
                code="OPENING_BALANCE_REPEATS",
                passed=ob_ok,
                summary=(
                    f"No repeated opening-balance entries or account lines ({ob_entry_total} opening entry(ies))."
                    if ob_ok
                    else (
                        f"Detected repeated opening balances: {len(dup_ob_years)} fiscal year(s) "
                        f"with multiple opening entries, {dup_ob_acct_lines} repeated account line(s)."
                    )
                ),
                details={
                    "opening_entries_count": ob_entry_total,
                    "duplicate_opening_years": dup_ob_years,
                    "duplicate_opening_account_lines": dup_ob_acct_lines,
                    "repeated_accounts": repeated_accounts,
                },
            )
        )

        # 10. Multi-year / unclosed P&L cutoff behavior
        fy_rows = cur.execute(
            """
            SELECT fiscal_year, COUNT(*)
            FROM journal_lines
            WHERE fiscal_year IS NOT NULL
            GROUP BY fiscal_year
            ORDER BY fiscal_year
            """
        ).fetchall()
        fiscal_years = [int(r[0]) for r in fy_rows]
        lines_by_year = {str(int(r[0])): int(r[1]) for r in fy_rows}
        multi_year = len(fiscal_years) > 1

        close_row = cur.execute(
            """
            WITH matched AS (
                SELECT entry_number
                FROM journal_entries
                WHERE source = 'General'
                  AND (
                      LOWER(COALESCE(memo, '')) LIKE '%year-end close%'
                      OR LOWER(COALESCE(memo, '')) LIKE '%year end close%'
                      OR LOWER(COALESCE(memo, '')) LIKE '%close income%'
                      OR LOWER(COALESCE(memo, '')) LIKE '%closing entry%'
                      OR LOWER(COALESCE(memo, '')) LIKE '%close p&l%'
                      OR LOWER(COALESCE(memo, '')) LIKE '%retained earnings close%'
                  )
                  AND LOWER(COALESCE(memo, '')) NOT LIKE '%opening balance%'
            )
            SELECT
                (SELECT COUNT(*) FROM matched),
                ARRAY(SELECT entry_number FROM matched ORDER BY entry_number LIMIT 10)
            """
        ).fetchone()
        closing_entries_count = int(close_row[0]) if close_row is not None else 0
        closing_sample = list(close_row[1]) if close_row and close_row[1] else []
        pnl_closed = closing_entries_count > 0
        if not multi_year:
            cutoff_mode = "single_year"
        elif pnl_closed:
            cutoff_mode = "closed_year_end"
        else:
            cutoff_mode = "unclosed_carryforward"

        checks.append(
            SanityCheckItem(
                code="MULTI_YEAR_PL_CUTOFF",
                passed=True,
                summary=(
                    f"Multi-year ledger ({fiscal_years}) with cutoff mode '{cutoff_mode}' "
                    f"(closing entries: {closing_entries_count})."
                    if multi_year
                    else f"Single fiscal year ledger ({fiscal_years})."
                ),
                details={
                    "multi_year": multi_year,
                    "fiscal_years": fiscal_years,
                    "lines_by_year": lines_by_year,
                    "closing_entries_count": closing_entries_count,
                    "sample_closing_entries": closing_sample,
                    "pnl_closed": pnl_closed,
                    "cutoff_mode": cutoff_mode,
                },
            )
        )

    return SanityReport(
        dataset=dataset,
        passed=all(c.passed for c in checks),
        checks=tuple(checks),
    )
