"""Integration tests for Ticket 03: Discovery Agent schema, document search & read-only SQL surface."""

from __future__ import annotations

import csv
import json
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from cortea.adapters import FakeAuditClueAdapter
from cortea.cli import main
from cortea.config import AppConfig, load_config
from cortea.engine import InvestigationEngine

WORKTREE_ENV = Path(__file__).resolve().parents[2] / ".env"
MAIN_REPO_ENV = Path("/Users/thomas/src/cortea/.env")

LEDGER_HEADER = [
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
]


def _resolve_env_path() -> Path:
    return WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV


def _load_pg_base_config() -> AppConfig:
    env_path = _resolve_env_path()
    cfg = load_config(env_path if env_path.is_file() else None)
    if not (cfg.database_url or cfg.pghost or cfg.pgdatabase):
        pytest.skip("No PostgreSQL credentials configured in .env")
    return cfg


def _raw_pg_connect(cfg: AppConfig) -> psycopg.Connection[tuple[object, ...]]:
    if cfg.database_url:
        return psycopg.connect(cfg.database_url)
    kwargs: dict[str, object] = {}
    if cfg.pghost is not None:
        kwargs["host"] = cfg.pghost
    if cfg.pgport is not None:
        kwargs["port"] = cfg.pgport
    if cfg.pguser is not None:
        kwargs["user"] = cfg.pguser
    if cfg.pgpassword is not None:
        kwargs["password"] = cfg.pgpassword
    if cfg.pgdatabase is not None:
        kwargs["dbname"] = cfg.pgdatabase
    return psycopg.connect(**kwargs)


@pytest.fixture
def ephemeral_pg_config(tmp_path: Path) -> Iterator[AppConfig]:
    base = _load_pg_base_config()
    schema = f"test_{uuid.uuid4().hex[:12]}"
    cfg = AppConfig(
        dataset=schema,
        database_url=base.database_url,
        pghost=base.pghost,
        pgport=base.pgport,
        pguser=base.pguser,
        pgpassword=base.pgpassword,
        pgdatabase=base.pgdatabase,
        bearer_token="test-secret-token-t03",
        base_url=base.base_url,
        vault_dir=tmp_path / "documents",
        ledger_path=tmp_path / schema / "ledger.csv",
        records_dir=tmp_path / schema / "records",
    )
    try:
        yield cfg
    finally:
        with _raw_pg_connect(base) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
            conn.commit()


def _write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode("utf-8"))


def _write_ledger(path: Path, rows: list[list[str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(LEDGER_HEADER)
        writer.writerows(rows)
    return path


def _sample_ledger_rows() -> list[list[str]]:
    return [
        [
            "GJ-2025-0000001", "1", "JEL-00000001", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances carried forward",
            "Source account 1010 Operating Cash", "50000.00", "",
            "SYSTEM", "Alice Chief", "posted", "Helios Labs", "HL01", "", "p-00001",
        ],
        [
            "GJ-2025-0000001", "2", "JEL-00000002", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances carried forward",
            "Source account 3100 Retained Earnings", "", "50000.00",
            "SYSTEM", "Alice Chief", "posted", "Helios Labs", "HL01", "", "p-00001",
        ],
        [
            "GJ-2025-0000002", "1", "JEL-00000003", "JEL-00000003", "01/15/2025",
            "Accounts Payable", "INV-9001", "Northwind Supplies inv INV-9001",
            "Source account 5100 Office Expense", "1250.50", "",
            "Bob Clerk", "Alice Chief", "posted", "Helios Labs", "HL01", "p-00002", "p-00001",
        ],
        [
            "GJ-2025-0000002", "2", "JEL-00000004", "JEL-00000003", "01/15/2025",
            "Accounts Payable", "INV-9001", "Northwind Supplies inv INV-9001",
            "Source account 2000 Accounts Payable", "", "1250.50",
            "Bob Clerk", "Alice Chief", "posted", "Helios Labs", "HL01", "p-00002", "p-00001",
        ],
        [
            "GJ-2025-0000003", "1", "JEL-00000005", "JEL-00000005", "01/20/2025",
            "Cash Disbursements", "PAY-100", "DROP TABLE; INSERT test literal memo",
            "Source account 2000 Accounts Payable", "1250.50", "",
            "Bob Clerk", "Alice Chief", "posted", "Helios Labs", "HL01", "p-00002", "p-00001",
        ],
        [
            "GJ-2025-0000003", "2", "JEL-00000006", "JEL-00000005", "01/20/2025",
            "Cash Disbursements", "PAY-100", "DROP TABLE; INSERT test literal memo",
            "Source account 1010 Operating Cash", "", "1250.50",
            "Bob Clerk", "Alice Chief", "posted", "Helios Labs", "HL01", "p-00002", "p-00001",
        ],
    ]


def _build_minimal_pdf_bytes(lines: list[str]) -> bytes:
    """Create a valid self-contained single-page PDF containing the given text lines."""
    def _escape(s: str) -> str:
        return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

    commands = ["BT", "/F1 12 Tf", "72 720 Td", "16 TL"]
    for idx, line in enumerate(lines):
        if idx == 0:
            commands.append(f"({_escape(line)}) Tj")
        else:
            commands.append(f"T* ({_escape(line)}) Tj")
    commands.append("ET")
    stream = "\n".join(commands).encode("latin-1")

    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n"
        ),
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
        (
            f"5 0 obj\n<< /Length {len(stream)} >>\nstream\n".encode("ascii")
            + stream
            + b"\nendstream\nendobj\n"
        ),
    ]

    buf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(buf))
        buf.extend(obj)
    xref_pos = len(buf)
    buf.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    buf.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        buf.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    buf.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("ascii")
    )
    return bytes(buf)


def _seed_sample_dataset(cfg: AppConfig) -> InvestigationEngine:
    assert cfg.ledger_path is not None
    assert cfg.records_dir is not None
    _write_ledger(cfg.ledger_path, _sample_ledger_rows())

    rdir = cfg.records_dir
    _write_text(
        rdir / "index.csv",
        (
            "path,kind,subject ids,title\r\n"
            "custom_rebates/2025-Q1.csv,custom_rebates,2025-Q1,Dealer rebate schedule\r\n"
            "chart_of_accounts/all.csv,chart_of_accounts,all,Chart of accounts\r\n"
            "policy/POL-EXP.html,policy,POL-EXP|EXPENSE,Expense reimbursement policy\r\n"
            "board_resolution/BR-2025-01.pdf,board_resolution,BR-2025-01,Board treasury mandate\r\n"
            "meeting_minutes/2025-03-audit.html,meeting_minutes,AUDIT-2025-Q1,Audit committee minutes\r\n"
        ),
    )
    _write_text(
        rdir / "custom_rebates/2025-Q1.csv",
        (
            "Record,Dealer rebate schedule\r\n"
            "Program,Platinum 2025\r\n"
            "Quarter,2025-Q1\r\n"
            "\r\n"
            "Dealer Code,Rebate Amount,Journal entry\r\n"
            "DLR-01,100.00,GJ-2025-0000002\r\n"
            "DLR-02,200.00,GJ-2025-0000002\r\n"
            "DLR-03,300.00,GJ-2025-0000002\r\n"
            "DLR-04,400.00,GJ-2025-0000002\r\n"
            "DLR-05,500.00,GJ-2025-0000002\r\n"
            "DLR-06,600.00,GJ-2025-0000002\r\n"
        ),
    )
    _write_text(
        rdir / "chart_of_accounts/all.csv",
        (
            "Record,Chart of accounts\r\n"
            "\r\n"
            "Account,Name\r\n"
            "1010,Operating Cash\r\n"
            "2000,Accounts Payable\r\n"
            "3100,Retained Earnings\r\n"
            "5100,Office Expense\r\n"
        ),
    )
    _write_text(
        rdir / "policy/POL-EXP.html",
        """<!doctype html>
<html>
<head><title>Expense Reimbursement Policy</title></head>
<body>
  <div class="date">2025-01-01</div>
  <div class="subject">Expense reimbursement policy</div>
  <div class="metabar">
    <div><div class="lb">Policy code</div><div class="vl">POL-EXP</div></div>
    <div><div class="lb">Effective</div><div class="vl">2025-01-01</div></div>
  </div>
  <table class="kv">
    <tr><th>Owner</th><td>VP Finance</td></tr>
    <tr><th>Receipt threshold</th><td>75.00 USD</td></tr>
  </table>
  <section class="sec">
    <h3>Receipts and Dual Approval</h3>
    <p>All travel and meal claims above 75 USD require itemized merchant receipts and secondary manager approval.</p>
    <p>Split expense claims across consecutive days to avoid dual signoff are strictly prohibited.</p>
  </section>
  <table class="lines">
    <thead><tr><th>Tier</th><th>Max USD</th><th>Approver</th></tr></thead>
    <tbody>
      <tr><td>Standard</td><td>500.00</td><td>Line Manager</td></tr>
      <tr><td>Executive</td><td>5000.00</td><td>VP Finance</td></tr>
    </tbody>
  </table>
</body>
</html>""",
    )
    pdf_path = rdir / "board_resolution/BR-2025-01.pdf"
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    pdf_path.write_bytes(
        _build_minimal_pdf_bytes(
            [
                "Board Resolution BR-2025-01",
                "Resolution Date: 2025-02-10",
                "Authority: Outbound international wire transfers above 50000 USD require dual CFO and Treasurer authorization.",
                "Payment Runs: Supplier payment runs are restricted to Wednesdays and Fridays.",
            ]
        )
    )
    _write_text(
        rdir / "meeting_minutes/2025-03-audit.html",
        """<!doctype html>
<html>
<head><title>Audit Committee Minutes Q1 2025</title></head>
<body>
  <h1>Audit Committee Minutes Q1 2025</h1>
  <section class="sec">
    <h3>Inventory Variance Review</h3>
    <p>The committee noted unexplained warehouse shrinkage at Depot West and requested quarterly physical stock counts.</p>
  </section>
</body>
</html>""",
    )

    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest()
    return engine


def test_list_schema_discovers_core_and_dynamic_tables_and_table_detail(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Un-ingested dataset fails cleanly
    uningested = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    with pytest.raises(ValueError, match="not been ingested"):
        uningested.list_schema()

    engine = _seed_sample_dataset(ephemeral_pg_config)

    tables = engine.list_schema()
    by_name = {t.table_name: t for t in tables}

    assert "journal_lines" in by_name
    assert "journal_entries" in by_name
    assert "rec_custom_rebates_2025_q1" in by_name
    assert "rec_chart_of_accounts_all" in by_name

    jl = by_name["journal_lines"]
    assert jl.kind == "core"
    assert jl.row_count == 6
    assert jl.source_path is None
    assert jl.sample_rows == ()
    jl_col_names = [col for col, _ in jl.columns]
    assert "entry_number" in jl_col_names
    assert "debit_cents" in jl_col_names

    rebates = by_name["rec_custom_rebates_2025_q1"]
    assert rebates.kind == "custom_rebates"
    assert rebates.row_count == 6
    assert rebates.source_path == "custom_rebates/2025-Q1.csv"
    assert rebates.sample_rows == ()
    assert [col for col, _ in rebates.columns] == ["dealer_code", "rebate_amount", "journal_entry"]

    # Detail view with --table returns preamble + bounded sample_rows (<= 5)
    detail_list = engine.list_schema(table_name="rec_custom_rebates_2025_q1")
    assert len(detail_list) == 1
    detail = detail_list[0]
    assert detail.table_name == "rec_custom_rebates_2025_q1"
    assert detail.kind == "custom_rebates"
    assert detail.row_count == 6
    assert detail.source_path == "custom_rebates/2025-Q1.csv"
    assert detail.preamble["Program"] == "Platinum 2025"
    assert detail.preamble["Quarter"] == "2025-Q1"
    assert len(detail.sample_rows) == 5
    assert detail.sample_rows[0]["dealer_code"] == "DLR-01"

    # Unknown table rejected cleanly
    with pytest.raises(ValueError, match="no_such_table"):
        engine.list_schema(table_name="no_such_table")

    # CLI seam: both list and --table with trailing --json
    env_path = _resolve_env_path()
    rc = main(["--dataset", ephemeral_pg_config.dataset, "--env-file", str(env_path), "schema", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["command"] == "schema"
    cli_tables = {item["table_name"]: item for item in payload["data"]}
    assert cli_tables["rec_custom_rebates_2025_q1"]["row_count"] == 6

    rc2 = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "schema",
            "--table",
            "journal_entries",
            "--json",
        ]
    )
    assert rc2 == 0
    payload2 = json.loads(capsys.readouterr().out)
    assert payload2["ok"] is True
    assert len(payload2["data"]) == 1
    assert payload2["data"][0]["table_name"] == "journal_entries"
    assert len(payload2["data"][0]["sample_rows"]) == 3
    # Dates in sample_rows must be JSON-serialized cleanly
    assert payload2["data"][0]["sample_rows"][0]["posting_date"] == "2025-01-01"


def test_docs_list_and_show_html_and_pdf_company_records(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine = _seed_sample_dataset(ephemeral_pg_config)

    all_docs = engine.list_company_docs()
    assert len(all_docs) == 3
    by_path = {d.doc_path: d for d in all_docs}
    assert set(by_path.keys()) == {
        "policy/POL-EXP.html",
        "board_resolution/BR-2025-01.pdf",
        "meeting_minutes/2025-03-audit.html",
    }
    assert by_path["policy/POL-EXP.html"].subject_ids == ("POL-EXP", "EXPENSE")
    assert by_path["board_resolution/BR-2025-01.pdf"].doc_kind == "board_resolution"

    # Kind filtering
    policies = engine.list_company_docs(kind="policy")
    assert [d.doc_path for d in policies] == ["policy/POL-EXP.html"]

    # Show HTML detail with kv, tables, raw_text, subject_ids
    html_detail = engine.get_company_doc("policy/POL-EXP.html")
    assert html_detail.doc_kind == "policy"
    assert html_detail.subject_ids == ("POL-EXP", "EXPENSE")
    assert html_detail.kv["Policy code"] == "POL-EXP"
    assert html_detail.kv["Receipt threshold"] == "75.00 USD"
    assert len(html_detail.tables) == 1
    assert html_detail.tables[0][0]["Tier"] == "Standard"
    assert html_detail.tables[0][1]["Approver"] == "VP Finance"
    assert "itemized merchant receipts" in html_detail.raw_text

    # Show PDF detail with extracted raw_text and kv
    pdf_detail = engine.get_company_doc("board_resolution/BR-2025-01.pdf")
    assert pdf_detail.doc_kind == "board_resolution"
    assert pdf_detail.subject_ids == ("BR-2025-01",)
    assert "Wednesdays and Fridays" in pdf_detail.raw_text
    assert pdf_detail.kv.get("Resolution Date") == "2025-02-10"

    # Unknown document rejected cleanly
    with pytest.raises(ValueError, match="missing/doc.html"):
        engine.get_company_doc("missing/doc.html")

    # CLI seam: docs list & docs show
    env_path = _resolve_env_path()
    rc = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "docs",
            "list",
            "--kind",
            "board_resolution",
            "--json",
        ]
    )
    assert rc == 0
    list_payload = json.loads(capsys.readouterr().out)
    assert list_payload["ok"] is True
    assert list_payload["command"] == "docs.list"
    assert len(list_payload["data"]) == 1
    assert list_payload["data"][0]["doc_path"] == "board_resolution/BR-2025-01.pdf"

    rc2 = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "docs",
            "show",
            "policy/POL-EXP.html",
            "--json",
        ]
    )
    assert rc2 == 0
    show_payload = json.loads(capsys.readouterr().out)
    assert show_payload["ok"] is True
    assert show_payload["command"] == "docs.show"
    assert show_payload["data"]["kv"]["Owner"] == "VP Finance"
    assert len(show_payload["data"]["tables"]) == 1


def test_docs_search_full_text_ranking_snippets_and_limits(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine = _seed_sample_dataset(ephemeral_pg_config)

    # Search HTML policy with stemming ("receipt" matches "receipts")
    html_hits = engine.search_company_docs("merchant receipt")
    assert len(html_hits) == 1
    assert html_hits[0].doc_path == "policy/POL-EXP.html"
    assert html_hits[0].doc_kind == "policy"
    assert html_hits[0].subject_ids == ("POL-EXP", "EXPENSE")
    assert "receipt" in html_hits[0].snippet.lower()

    # Search PDF resolution
    pdf_hits = engine.search_company_docs("Wednesdays Fridays payment runs")
    assert len(pdf_hits) == 1
    assert pdf_hits[0].doc_path == "board_resolution/BR-2025-01.pdf"
    assert "wednesday" in pdf_hits[0].snippet.lower()

    # Websearch OR query hitting multiple documents, capped by limit=1
    or_hits_all = engine.search_company_docs("shrinkage OR receipt")
    assert len(or_hits_all) == 2
    or_hits_limited = engine.search_company_docs("shrinkage OR receipt", limit=1)
    assert len(or_hits_limited) == 1

    # No-match returns empty list
    assert engine.search_company_docs("nonexistentquantumtokenxyz") == []

    # Invalid inputs rejected cleanly
    with pytest.raises(ValueError, match="query"):
        engine.search_company_docs("   ")
    with pytest.raises(ValueError, match="limit"):
        engine.search_company_docs("receipt", limit=0)

    # CLI seam: docs search with --limit and --json
    env_path = _resolve_env_path()
    rc = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "docs",
            "search",
            "warehouse shrinkage",
            "--limit",
            "5",
            "--json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["command"] == "docs.search"
    assert len(payload["data"]) == 1
    assert payload["data"][0]["doc_path"] == "meeting_minutes/2025-03-audit.html"
    assert "shrinkage" in payload["data"][0]["snippet"].lower()


def test_readonly_query_select_with_truncation_literals_and_cli(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine = _seed_sample_dataset(ephemeral_pg_config)

    # 1. Analytical WITH CTE joining journal_entries and dynamic rec_* table, with trailing semicolon
    res = engine.run_readonly_query(
        """
        -- Aggregate rebates per entry
        WITH rebate_totals AS (
            SELECT journal_entry, COUNT(*) AS dealer_cnt
            FROM rec_custom_rebates_2025_q1
            GROUP BY journal_entry
        )
        SELECT
            je.entry_number,
            je.posting_date,
            SUM(je.total_debit_cents) AS total_cents,
            rt.dealer_cnt
        FROM journal_entries je
        JOIN rebate_totals rt ON rt.journal_entry = je.entry_number
        GROUP BY je.entry_number, je.posting_date, rt.dealer_cnt
        ORDER BY je.entry_number;
        """
    )
    assert res.dataset == ephemeral_pg_config.dataset
    assert res.columns == ("entry_number", "posting_date", "total_cents", "dealer_cnt")
    assert res.row_count == 1
    assert res.truncated is False
    assert res.rows[0] == {
        "entry_number": "GJ-2025-0000002",
        "posting_date": "2025-01-15",
        "total_cents": 125050,
        "dealer_cnt": 6,
    }

    # 2. Exact boundary truncation checks (6 rows in rec_custom_rebates_2025_q1)
    r_trunc = engine.run_readonly_query(
        "SELECT dealer_code FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code",
        limit=2,
    )
    assert r_trunc.row_count == 2
    assert len(r_trunc.rows) == 2
    assert r_trunc.truncated is True
    assert [r["dealer_code"] for r in r_trunc.rows] == ["DLR-01", "DLR-02"]

    r_exact = engine.run_readonly_query(
        "SELECT dealer_code FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code",
        limit=6,
    )
    assert r_exact.row_count == 6
    assert r_exact.truncated is False

    # 3. Leading block comment and string literal containing SQL keywords + semicolon
    r_lit = engine.run_readonly_query(
        "/* safe analytical lookup */ "
        "SELECT entry_number, memo FROM journal_entries "
        "WHERE memo = 'DROP TABLE; INSERT test literal memo'"
    )
    assert r_lit.row_count == 1
    assert r_lit.rows[0]["entry_number"] == "GJ-2025-0000003"

    # 4. CLI seam with --limit and --json
    env_path = _resolve_env_path()
    rc = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "query",
            "SELECT entry_number, posting_date FROM journal_entries ORDER BY entry_number",
            "--limit",
            "2",
            "--json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["command"] == "query"
    assert payload["data"]["row_count"] == 2
    assert payload["data"]["truncated"] is True
    assert payload["data"]["rows"][0]["entry_number"] == "GJ-2025-0000001"


_MUTATING_SQL_CASES = (
    "INSERT INTO rec_custom_rebates_2025_q1 VALUES ('X', '1', 'GJ-1')",
    "UPDATE rec_custom_rebates_2025_q1 SET dealer_code = 'HACKED'",
    "DELETE FROM rec_custom_rebates_2025_q1",
    "DROP TABLE rec_custom_rebates_2025_q1",
    "ALTER TABLE rec_custom_rebates_2025_q1 ADD COLUMN evil TEXT",
    "TRUNCATE rec_custom_rebates_2025_q1",
    "CREATE TABLE evil (id INT)",
    "COPY rec_custom_rebates_2025_q1 TO STDOUT",
    "GRANT ALL ON rec_custom_rebates_2025_q1 TO PUBLIC",
    "REVOKE ALL ON rec_custom_rebates_2025_q1 FROM PUBLIC",
    "SET statement_timeout = 0",
    "DO $$ BEGIN PERFORM 1; END $$",
    "CALL some_proc()",
    "SELECT * INTO evil_copy FROM rec_custom_rebates_2025_q1",
    "SELECT 1; DROP TABLE rec_custom_rebates_2025_q1",
    "SELECT 1; SELECT 2",
    "SELECT 1;;",
    "SELECT 1 -- ok\n; DELETE FROM journal_entries",
    "WITH wiped AS (DELETE FROM rec_custom_rebates_2025_q1 RETURNING *) SELECT * FROM wiped",
    "WITH u AS (UPDATE rec_custom_rebates_2025_q1 SET dealer_code = 'Z' RETURNING *) SELECT * FROM u",
    "WITH ins AS (INSERT INTO rec_custom_rebates_2025_q1 VALUES ('Z', '0', 'GJ-1') RETURNING *) SELECT * FROM ins",
    "/* SELECT 1 */ DROP TABLE rec_custom_rebates_2025_q1",
    "/* outer /* SELECT 1 */ still comment */ DELETE FROM journal_entries",
    "   ",
    "-- only a comment",
    "/* only a block comment */",
    "SELECT 'unterminated string",
    "/* unterminated block comment SELECT 1",
)


def test_readonly_query_rejects_mutating_and_injection_sql_and_preserves_db(
    ephemeral_pg_config: AppConfig,
) -> None:
    engine = _seed_sample_dataset(ephemeral_pg_config)
    for mutating_sql in _MUTATING_SQL_CASES:
        with pytest.raises(ValueError):
            engine.run_readonly_query(mutating_sql)

    # Confirm database state is completely untouched
    check = engine.run_readonly_query(
        "SELECT (SELECT COUNT(*) FROM rec_custom_rebates_2025_q1) AS rebates, "
        "(SELECT COUNT(*) FROM journal_entries) AS entries"
    )
    assert check.rows[0] == {"rebates": 6, "entries": 3}


def test_readonly_query_enforces_pg_readonly_transaction_timeout_and_cli_error(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine = _seed_sample_dataset(ephemeral_pg_config)

    # Verify PostgreSQL session settings inside the query transaction
    tx_settings = engine.run_readonly_query(
        "SELECT current_setting('transaction_read_only') AS ro, "
        "current_setting('statement_timeout') AS st"
    )
    assert tx_settings.rows[0]["ro"] == "on"
    assert tx_settings.rows[0]["st"] != "0"

    # PostgreSQL itself refuses to turn off read-only mode inside the transaction
    with pytest.raises((ValueError, psycopg.Error)):
        engine.run_readonly_query("SELECT set_config('transaction_read_only', 'off', true)")

    # Verify CLI returns non-zero exit code + structured JSON error envelope on mutating SQL
    env_path = _resolve_env_path()
    rc = main(
        [
            "--dataset",
            ephemeral_pg_config.dataset,
            "--env-file",
            str(env_path),
            "query",
            "DROP TABLE journal_entries",
            "--json",
        ]
    )
    assert rc == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    err_payload = json.loads(captured.err)
    assert err_payload["ok"] is False
    assert err_payload["dataset"] == ephemeral_pg_config.dataset
    assert err_payload["error"]["type"] == "ValueError"
    assert "DROP" in err_payload["error"]["message"]


def test_discovery_handles_ledger_only_schema_array_types_and_invalid_limits(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _sample_ledger_rows())

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine.ingest()

    # Schema still works without record_meta; array columns render cleanly as text[]
    je_info = engine.list_schema(table_name="journal_entries")[0]
    col_types = dict(je_info.columns)
    assert col_types["debit_accounts"] == "text[]"
    assert col_types["total_debit_cents"] == "bigint"
    assert isinstance(je_info.sample_rows[0]["debit_accounts"], list)

    # Docs commands degrade gracefully when no company_documents table exists
    assert engine.list_company_docs() == []
    assert engine.search_company_docs("policy") == []
    with pytest.raises(ValueError, match="not found"):
        engine.get_company_doc("policy/POL-EXP.html")

    # Duplicate output column names and invalid limit handling on query
    dup_res = engine.run_readonly_query("SELECT 1 AS val, 2 AS val")
    assert dup_res.columns == ("val", "val_2")
    assert dup_res.rows == ({"val": 1, "val_2": 2},)

    with pytest.raises(ValueError, match="limit"):
        engine.run_readonly_query("SELECT 1", limit=0)





