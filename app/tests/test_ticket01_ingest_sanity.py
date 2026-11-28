"""Integration tests for Ticket 01: PostgreSQL schema foundation, ledger COPY ingest, status & sanity."""

from __future__ import annotations

import csv
import io
import json
import urllib.parse
import uuid
import zipfile
from collections.abc import Iterator
from pathlib import Path

import httpx
import psycopg
import pytest
from psycopg import sql

from cortea.adapters import FakeAuditClueAdapter, HttpAuditClueAdapter
from cortea.cli import main
from cortea.config import AppConfig, load_config
from cortea.engine import InvestigationEngine

WORKTREE_ENV = Path(__file__).resolve().parents[2] / ".env"
MAIN_REPO_ENV = Path("/Users/thomas/src/cortea/.env")


def _load_pg_base_config() -> AppConfig:
    env_path = WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV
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
        bearer_token="test-secret-token-xyz",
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


def test_status_returns_schema_absent_without_error(ephemeral_pg_config: AppConfig) -> None:
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    status = engine.get_status()
    assert status.dataset == ephemeral_pg_config.dataset
    assert status.schema_exists is False
    assert status.journal_entries_count == 0
    assert status.journal_lines_count == 0


def test_status_works_with_database_url_connection(ephemeral_pg_config: AppConfig) -> None:
    if not ephemeral_pg_config.pghost:
        pytest.skip("PGHOST not set to build DATABASE_URL")
    port = ephemeral_pg_config.pgport or 5432
    user = ephemeral_pg_config.pguser or "postgres"
    pw = urllib.parse.quote(ephemeral_pg_config.pgpassword or "", safe="")
    db = ephemeral_pg_config.pgdatabase or "postgres"
    db_url = f"postgresql://{urllib.parse.quote(user, safe='')}:{pw}@{ephemeral_pg_config.pghost}:{port}/{db}"
    url_cfg = AppConfig(
        dataset=ephemeral_pg_config.dataset,
        database_url=db_url,
    )
    engine = InvestigationEngine(url_cfg, gateway=FakeAuditClueAdapter())
    status = engine.get_status()
    assert status.dataset == ephemeral_pg_config.dataset
    assert status.schema_exists is False


def test_invalid_dataset_name_rejected_before_sql(ephemeral_pg_config: AppConfig) -> None:
    bad_cfg = AppConfig(
        dataset="practice; DROP SCHEMA public;",
        database_url=ephemeral_pg_config.database_url,
        pghost=ephemeral_pg_config.pghost,
        pgport=ephemeral_pg_config.pgport,
        pguser=ephemeral_pg_config.pguser,
        pgpassword=ephemeral_pg_config.pgpassword,
        pgdatabase=ephemeral_pg_config.pgdatabase,
    )
    engine = InvestigationEngine(bad_cfg, gateway=FakeAuditClueAdapter())
    with pytest.raises(ValueError, match="dataset"):
        engine.get_status()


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


def _write_ledger(path: Path, rows: list[list[str]], *, header: list[str] | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(header if header is not None else LEDGER_HEADER)
        writer.writerows(rows)
    return path


def _clean_synthetic_rows() -> list[list[str]]:
    """Clean 4-entry, 9-line synthetic ledger with opening balance, sale+tax, AP, and expense."""
    return [
        # Entry 1: Opening balances (starting Line ID at 321, matching practice non-1 start)
        [
            "GJ-2025-0000001", "1", "JEL-00000321", "JEL-00000321", "01/01/2025",
            "General", "Not applicable - internal journal",
            "Opening balances carried forward from prior-year close",
            "Source account CASH 001 Cash", "100000.05", "",
            "SYSTEM", "Mateo Y. Thornley", "posted", "SynthCo Inc.", "SC10", "", "p-00262",
        ],
        [
            "GJ-2025-0000001", "2", "JEL-00000322", "JEL-00000321", "01/01/2025",
            "General", "Not applicable - internal journal",
            "Opening balances carried forward from prior-year close",
            "Source account CAPITAL 001 Retained earnings", "", "100000.05",
            "SYSTEM", "Mateo Y. Thornley", "posted", "SynthCo Inc.", "SC10", "", "p-00262",
        ],
        # Entry 2: Sales with 6.5% sales tax and SR token
        [
            "GJ-2025-0000002", "1", "JEL-00000323", "JEL-00000323", "01/02/2025",
            "Sales", "INV-1001",
            "Acme Mining Consortium Inc inv INV-1001 SR 541303",
            "Source account AR 001 Accounts receivable", "1065.00", "",
            "SYSTEM", "", "posted", "SynthCo Inc.", "SC10", "", "",
        ],
        [
            "GJ-2025-0000002", "2", "JEL-00000324", "JEL-00000323", "01/02/2025",
            "Sales", "INV-1001",
            "Acme Mining Consortium Inc inv INV-1001 SR 541303",
            "Source account REVENUE 001 Product revenue", "", "1000.00",
            "SYSTEM", "", "posted", "SynthCo Inc.", "SC10", "", "",
        ],
        [
            "GJ-2025-0000002", "3", "JEL-00000325", "JEL-00000323", "01/02/2025",
            "Sales", "INV-1001",
            "Acme Mining Consortium Inc inv INV-1001 SR 541303",
            "Source account SALES TAX 001 Sales tax payable", "", "65.00",
            "SYSTEM", "", "posted", "SynthCo Inc.", "SC10", "", "",
        ],
        # Entry 3: Expense claim with employee number token (exact cents .33)
        [
            "GJ-2025-0000003", "1", "JEL-00000326", "JEL-00000326", "01/03/2025",
            "Expense Claims", "EC-5196",
            "Expense claim EC-5196 employee 770089",
            "Source account OPEX 001 Travel expense", "123.33", "",
            "Fatima D. Oakby", "Emil K. Merwood", "posted", "SynthCo Inc.", "SC10",
            "p-00340", "p-00339",
        ],
        [
            "GJ-2025-0000003", "2", "JEL-00000327", "JEL-00000326", "01/03/2025",
            "Expense Claims", "EC-5196",
            "Expense claim EC-5196 employee 770089",
            "Source account CASH 001 Cash", "", "123.33",
            "Fatima D. Oakby", "Emil K. Merwood", "posted", "SynthCo Inc.", "SC10",
            "p-00340", "p-00339",
        ],
        # Entry 4: Wire payment in 2026 (tests ISO date parsing + multi-year + wire party extraction)
        [
            "GJ-2026-0000004", "1", "JEL-00000328", "JEL-00000328", "2026-01-05",
            "General", "WIRE-9001",
            "Wire payment - Fenridge Advisory Ltd monthly retainer",
            "Source account OPEX 002 Consulting fees", "5000.00", "",
            "Mei P. Hartson", "Morgan T. Fairbrook", "posted", "SynthCo Inc.", "SC10",
            "p-00169", "p-00156",
        ],
        [
            "GJ-2026-0000004", "2", "JEL-00000329", "JEL-00000328", "2026-01-05",
            "General", "WIRE-9001",
            "Wire payment - Fenridge Advisory Ltd monthly retainer",
            "Source account CASH 001 Cash", "", "5000.00",
            "Mei P. Hartson", "Morgan T. Fairbrook", "posted", "SynthCo Inc.", "SC10",
            "p-00169", "p-00156",
        ],
    ]


def test_ingest_streams_exact_cents_aggregates_entries_and_updates_status(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())

    report = engine.ingest()
    assert report.dataset == ephemeral_pg_config.dataset
    assert report.journal_entries_loaded == 4
    assert report.journal_lines_loaded == 9

    status = engine.get_status()
    assert status.schema_exists is True
    assert status.journal_entries_count == 4
    assert status.journal_lines_count == 9

    # Verify exact BIGINT cents, SQL aggregation, memo extraction, and post-load indexes
    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        e2 = conn.execute(
            """
            SELECT total_debit_cents, total_credit_cents, line_count,
                   debit_accounts, credit_accounts,
                   extracted_party, extracted_party_norm, extracted_sr_no, period
            FROM journal_entries WHERE entry_number = 'GJ-2025-0000002'
            """
        ).fetchone()
        assert e2 is not None
        assert e2[0] == 106500
        assert e2[1] == 106500
        assert e2[2] == 3
        assert e2[3] == ["AR 001"]
        assert set(e2[4]) == {"REVENUE 001", "SALES TAX 001"}
        assert e2[5] == "Acme Mining Consortium Inc"
        assert e2[6] == "acme mining consortium"
        assert e2[7] == "541303"
        assert e2[8] == "2025-01"

        e3 = conn.execute(
            """
            SELECT total_debit_cents, extracted_emp_no, preparer_id, approver_id
            FROM journal_entries WHERE entry_number = 'GJ-2025-0000003'
            """
        ).fetchone()
        assert e3 == (12333, "770089", "p-00340", "p-00339")

        e4 = conn.execute(
            """
            SELECT extracted_party, extracted_party_norm, fiscal_year
            FROM journal_entries WHERE entry_number = 'GJ-2026-0000004'
            """
        ).fetchone()
        assert e4 == ("Fenridge Advisory Ltd", "fenridge advisory", 2026)

        idx_names = {
            r[0]
            for r in conn.execute(
                "SELECT indexname FROM pg_indexes WHERE schemaname = %s",
                (ephemeral_pg_config.dataset,),
            ).fetchall()
        }
        assert "idx_jl_entry" in idx_names
        assert "idx_jl_acct_period" in idx_names
        assert "idx_je_source" in idx_names
        assert "idx_je_date" in idx_names


def test_ingest_reset_isolates_and_recreates_only_target_schema(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    engine_a = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine_a.ingest()

    # Create a sibling ephemeral schema to prove --reset never touches other schemas
    sibling_schema = f"test_{uuid.uuid4().hex[:12]}"
    sibling_cfg = AppConfig(
        dataset=sibling_schema,
        database_url=ephemeral_pg_config.database_url,
        pghost=ephemeral_pg_config.pghost,
        pgport=ephemeral_pg_config.pgport,
        pguser=ephemeral_pg_config.pguser,
        pgpassword=ephemeral_pg_config.pgpassword,
        pgdatabase=ephemeral_pg_config.pgdatabase,
        ledger_path=tmp_path / sibling_schema / "ledger.csv",
        records_dir=tmp_path / sibling_schema / "records",
    )
    try:
        assert sibling_cfg.ledger_path is not None
        _write_ledger(sibling_cfg.ledger_path, _clean_synthetic_rows()[:2])
        engine_b = InvestigationEngine(sibling_cfg, gateway=FakeAuditClueAdapter())
        engine_b.ingest()

        # Add an extra table inside schema A, then run ingest(reset_schema=True) on A
        with _raw_pg_connect(ephemeral_pg_config) as conn:
            conn.execute(
                sql.SQL("CREATE TABLE {}.temp_marker (id INT)").format(
                    sql.Identifier(ephemeral_pg_config.dataset)
                )
            )
            conn.commit()

        # Re-ingest A with reset_schema=True using fewer rows
        _write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows()[:2])
        report = engine_a.ingest(reset_schema=True)
        assert report.journal_entries_loaded == 1
        assert report.journal_lines_loaded == 2

        # Marker table in A should be gone, while sibling schema B is completely untouched
        with _raw_pg_connect(ephemeral_pg_config) as conn:
            marker_exists = conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = 'temp_marker'",
                (ephemeral_pg_config.dataset,),
            ).fetchone()
            assert marker_exists is None

        status_b = engine_b.get_status()
        assert status_b.schema_exists is True
        assert status_b.journal_entries_count == 1
        assert status_b.journal_lines_count == 2
    finally:
        with _raw_pg_connect(ephemeral_pg_config) as conn:
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(sibling_schema))
            )
            conn.commit()


def _build_ledger_bytes(rows: list[list[str]]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(LEDGER_HEADER)
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _build_records_zip(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def test_ingest_from_remote_downloads_ledger_and_records_via_fake_gateway(
    ephemeral_pg_config: AppConfig,
) -> None:
    dataset = ephemeral_pg_config.dataset
    records_zip = _build_records_zip(
        {
            "records/index.csv": b"path,kind,subject ids,title\npolicy/POL-01.html,policy,,Expense Policy\n",
            "records/policy/POL-01.html": b"<html><h1>Expense Policy</h1></html>",
        }
    )
    fake_gw = FakeAuditClueAdapter(
        dataset_archives={
            (dataset, "ledger.csv"): _build_ledger_bytes(_clean_synthetic_rows()),
            (dataset, "records.zip"): records_zip,
        }
    )
    engine = InvestigationEngine(ephemeral_pg_config, gateway=fake_gw)
    report = engine.ingest(from_remote=True)

    assert report.journal_entries_loaded == 4
    assert report.journal_lines_loaded == 9
    assert (dataset, "ledger.csv") in fake_gw.downloaded_archives
    assert (dataset, "records.zip") in fake_gw.downloaded_archives
    assert ephemeral_pg_config.ledger_path is not None and ephemeral_pg_config.ledger_path.is_file()
    assert ephemeral_pg_config.records_dir is not None
    assert (ephemeral_pg_config.records_dir / "index.csv").is_file()
    assert (ephemeral_pg_config.records_dir / "policy" / "POL-01.html").is_file()


def test_http_adapter_downloads_dataset_artifact_with_auth_and_validates_artifact() -> None:
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        if request.url.path == "/api/practice/ledger.csv":
            return httpx.Response(200, content=b"Entry number,Line\nGJ-1,1\n")
        return httpx.Response(404, text="not found")

    transport = httpx.MockTransport(handler)
    adapter = HttpAuditClueAdapter(
        base_url="https://example.test",
        bearer_token="top-secret-bearer-token",
        transport=transport,
    )

    data = adapter.download_dataset_archive("practice", "ledger.csv")
    assert data == b"Entry number,Line\nGJ-1,1\n"
    assert len(seen_requests) == 1
    assert seen_requests[0].headers["Authorization"] == "Bearer top-secret-bearer-token"

    with pytest.raises(ValueError, match="artifact"):
        adapter.download_dataset_archive("practice", "../etc/passwd")

    with pytest.raises(RuntimeError) as exc_info:
        adapter.download_dataset_archive("practice", "records.zip")
    assert "top-secret-bearer-token" not in str(exc_info.value)


def test_sanity_passes_on_clean_multi_year_ledger_and_reports_unclosed_cutoff(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())

    ingest_report = engine.ingest()
    assert ingest_report.sanity_passed is True

    sanity = engine.run_sanity()
    assert sanity.dataset == ephemeral_pg_config.dataset
    assert sanity.passed is True

    by_code = {c.code: c for c in sanity.checks}
    expected_codes = {
        "COLUMN_SHAPE",
        "VALID_DATES",
        "DOUBLE_ENTRY_BALANCE",
        "ENTRY_ID_SEQUENCE",
        "LINE_ID_SEQUENCE",
        "DATE_ORDERING",
        "WEEKEND_MANUAL_ENTRIES",
        "TAX_RATE_STABILITY",
        "OPENING_BALANCE_REPEATS",
        "MULTI_YEAR_PL_CUTOFF",
    }
    assert expected_codes.issubset(by_code.keys())
    for code in expected_codes:
        assert by_code[code].passed is True, f"Expected {code} to pass: {by_code[code]}"

    assert by_code["LINE_ID_SEQUENCE"].details["min_id"] == 321
    assert by_code["LINE_ID_SEQUENCE"].details["max_id"] == 329
    cutoff = by_code["MULTI_YEAR_PL_CUTOFF"].details
    assert cutoff["multi_year"] is True
    assert cutoff["fiscal_years"] == [2025, 2026]
    assert cutoff["pnl_closed"] is False
    assert cutoff["cutoff_mode"] == "unclosed_carryforward"


def test_sanity_catches_structural_balance_sequence_date_tax_and_opening_defects(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    # Build a synthetic ledger containing every detectable defect
    rows = [
        # Entry 1: Opening balance
        [
            "GJ-2025-0000001", "1", "JEL-00000100", "JEL-00000100", "01/01/2025",
            "General", "OB-1", "Opening balances carried forward from prior-year close",
            "Source account CASH 001 Cash", "1000.00", "",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000001", "2", "JEL-00000101", "JEL-00000100", "01/01/2025",
            "General", "OB-1", "Opening balances carried forward from prior-year close",
            "Source account CAPITAL 001 Retained earnings", "", "1000.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        # Entry 2: Repeated opening balance in same year (OPENING_BALANCE_REPEATS)
        [
            "GJ-2025-0000002", "1", "JEL-00000102", "JEL-00000102", "01/02/2025",
            "General", "OB-2", "Opening balances carried forward from prior-year close",
            "Source account CASH 001 Cash", "500.00", "",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000002", "2", "JEL-00000103", "JEL-00000102", "01/02/2025",
            "General", "OB-2", "Opening balances carried forward from prior-year close",
            "Source account CAPITAL 001 Retained earnings", "", "500.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        # Entry 3 & 4: Normal 6.5% sales to establish baseline median tax rate
        [
            "GJ-2025-0000003", "1", "JEL-00000104", "JEL-00000104", "01/06/2025",
            "Sales", "INV-1", "Alpha Co inv INV-1",
            "Source account AR 001 Accounts receivable", "1065.00", "",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000003", "2", "JEL-00000105", "JEL-00000104", "01/06/2025",
            "Sales", "INV-1", "Alpha Co inv INV-1",
            "Source account REVENUE 001 Product revenue", "", "1000.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000003", "3", "JEL-00000106", "JEL-00000104", "01/06/2025",
            "Sales", "INV-1", "Alpha Co inv INV-1",
            "Source account SALES TAX 001 Sales tax payable", "", "65.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000004", "1", "JEL-00000107", "JEL-00000107", "01/07/2025",
            "Sales", "INV-2", "Beta Co inv INV-2",
            "Source account AR 001 Accounts receivable", "2130.00", "",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000004", "2", "JEL-00000108", "JEL-00000107", "01/07/2025",
            "Sales", "INV-2", "Beta Co inv INV-2",
            "Source account REVENUE 001 Product revenue", "", "2000.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        [
            "GJ-2025-0000004", "3", "JEL-00000109", "JEL-00000107", "01/07/2025",
            "Sales", "INV-2", "Beta Co inv INV-2",
            "Source account SALES TAX 001 Sales tax payable", "", "130.00",
            "SYSTEM", "", "posted", "DefectCo", "DC1", "", "",
        ],
        # Entry 6 (gap: skips 5 -> ENTRY_ID_SEQUENCE; skips JEL-110 -> LINE_ID_SEQUENCE)
        # Posted on Saturday 01/04/2025 (before 01/07 -> DATE_ORDERING; manual on Sat -> WEEKEND_MANUAL_ENTRIES)
        # Tax rate 20% instead of 6.5% -> TAX_RATE_STABILITY
        [
            "GJ-2025-0000006", "1", "JEL-00000111", "JEL-00000111", "01/04/2025",
            "Sales", "INV-3", "Gamma Co inv INV-3",
            "Source account AR 001 Accounts receivable", "1200.00", "",
            "Jane Clerk", "", "posted", "DefectCo", "DC1", "p-00010", "",
        ],
        [
            "GJ-2025-0000006", "2", "JEL-00000112", "JEL-00000111", "01/04/2025",
            "Sales", "INV-3", "Gamma Co inv INV-3",
            "Source account REVENUE 001 Product revenue", "", "1000.00",
            "Jane Clerk", "", "posted", "DefectCo", "DC1", "p-00010", "",
        ],
        [
            "GJ-2025-0000006", "3", "JEL-00000113", "JEL-00000111", "01/04/2025",
            "Sales", "INV-3", "Gamma Co inv INV-3",
            "Source account SALES TAX 001 Sales tax payable", "", "200.00",
            "Jane Clerk", "", "posted", "DefectCo", "DC1", "p-00010", "",
        ],
        # Entry 7: Unbalanced (100.00 vs 99.00), invalid date, and only 17 columns (missing last col)
        [
            "GJ-2025-0000007", "1", "JEL-00000114", "JEL-00000114", "not-a-date",
            "General", "DOC-7", "Broken manual entry",
            "Source account OPEX 001 Misc", "100.00", "",
            "Jane Clerk", "", "posted", "DefectCo", "DC1", "p-00010",
        ],
        [
            "GJ-2025-0000007", "2", "JEL-00000115", "JEL-00000114", "01/08/2025",
            "General", "DOC-7", "Broken manual entry",
            "Source account CASH 001 Cash", "", "99.00",
            "Jane Clerk", "", "posted", "DefectCo", "DC1", "p-00010", "",
        ],
    ]
    _write_ledger(ephemeral_pg_config.ledger_path, rows)
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())

    ingest_report = engine.ingest()
    assert ingest_report.sanity_passed is False

    sanity = engine.run_sanity()
    assert sanity.passed is False
    by_code = {c.code: c for c in sanity.checks}

    for failed_code in (
        "COLUMN_SHAPE",
        "VALID_DATES",
        "DOUBLE_ENTRY_BALANCE",
        "ENTRY_ID_SEQUENCE",
        "LINE_ID_SEQUENCE",
        "DATE_ORDERING",
        "WEEKEND_MANUAL_ENTRIES",
        "TAX_RATE_STABILITY",
        "OPENING_BALANCE_REPEATS",
    ):
        assert by_code[failed_code].passed is False, f"Expected {failed_code} to fail"


def test_sanity_raises_value_error_when_dataset_not_ingested(
    ephemeral_pg_config: AppConfig,
) -> None:
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    with pytest.raises(ValueError, match="not been ingested"):
        engine.run_sanity()


def _write_pg_env_file(path: Path, cfg: AppConfig) -> Path:
    lines: list[str] = []
    if cfg.database_url:
        lines.append(f"DATABASE_URL={cfg.database_url}")
    if cfg.pghost:
        lines.append(f"PGHOST={cfg.pghost}")
    if cfg.pgport is not None:
        lines.append(f"PGPORT={cfg.pgport}")
    if cfg.pguser:
        lines.append(f"PGUSER={cfg.pguser}")
    if cfg.pgpassword:
        lines.append(f"PGPASSWORD={cfg.pgpassword}")
    if cfg.pgdatabase:
        lines.append(f"PGDATABASE={cfg.pgdatabase}")
    if cfg.bearer_token:
        lines.append(f"BEARER_TOKEN={cfg.bearer_token}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_cli_end_to_end_status_ingest_top_level_ingest_and_sanity_json(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    schema = ephemeral_pg_config.dataset
    env_file = _write_pg_env_file(tmp_path / "pg.env", ephemeral_pg_config)

    # Clear ambient PG* env vars so --env-file drives connection deterministically
    for key in ("DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "DATASET"):
        monkeypatch.delenv(key, raising=False)

    # 1. status before ingest
    rc = main(["--env-file", str(env_file), "--dataset", schema, "--json", "status"])
    assert rc == 0
    status_before = json.loads(capsys.readouterr().out)
    assert status_before["ok"] is True
    assert status_before["command"] == "status"
    assert status_before["data"]["schema_exists"] is False

    # 2. subcommand ingest --ledger
    assert ephemeral_pg_config.ledger_path is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    rc = main(
        [
            "--env-file",
            str(env_file),
            "--dataset",
            schema,
            "--json",
            "ingest",
            "--ledger",
            str(ephemeral_pg_config.ledger_path),
        ]
    )
    assert rc == 0
    ingest_out = json.loads(capsys.readouterr().out)
    assert ingest_out["ok"] is True
    assert ingest_out["command"] == "ingest"
    assert ingest_out["data"]["journal_entries_loaded"] == 4
    assert ingest_out["data"]["journal_lines_loaded"] == 9
    assert ingest_out["data"]["sanity_passed"] is True

    # 3. top-level --ingest --reset using cwd data/<schema>/ledger.csv
    cwd_ledger = tmp_path / "data" / schema / "ledger.csv"
    _write_ledger(cwd_ledger, _clean_synthetic_rows())
    monkeypatch.chdir(tmp_path)
    rc = main(["--env-file", str(env_file), "--dataset", schema, "--json", "--ingest", "--reset"])
    assert rc == 0
    top_ingest_out = json.loads(capsys.readouterr().out)
    assert top_ingest_out["ok"] is True
    assert top_ingest_out["command"] == "ingest"
    assert top_ingest_out["data"]["journal_entries_loaded"] == 4

    # 4. sanity --json
    rc = main(["--env-file", str(env_file), "--dataset", schema, "--json", "sanity"])
    assert rc == 0
    sanity_out = json.loads(capsys.readouterr().out)
    assert sanity_out["ok"] is True
    assert sanity_out["command"] == "sanity"
    assert sanity_out["data"]["passed"] is True
    assert len(sanity_out["data"]["checks"]) >= 10


def test_cli_json_error_envelope_redacts_secrets_on_db_and_missing_file_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for key in (
        "DATABASE_URL",
        "PGHOST",
        "PGPORT",
        "PGUSER",
        "PGPASSWORD",
        "PGDATABASE",
        "BEARER_TOKEN",
        "CORTEA_TOKEN",
    ):
        monkeypatch.delenv(key, raising=False)

    bad_env = tmp_path / "bad.env"
    bad_env.write_text(
        "DATABASE_URL=postgresql://baduser:super-secret-pg-pass@127.0.0.1:1/nodb\n"
        "PGPASSWORD=another-pg-secret\n"
        "BEARER_TOKEN=secret-bearer-token-999\n",
        encoding="utf-8",
    )

    rc = main(["--env-file", str(bad_env), "--dataset", "test_bad_conn", "--json", "status"])
    assert rc == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    err_payload = json.loads(captured.err)
    assert err_payload["ok"] is False
    assert err_payload["dataset"] == "test_bad_conn"
    assert err_payload["error"]["type"]
    assert "super-secret-pg-pass" not in captured.err
    assert "another-pg-secret" not in captured.err
    assert "secret-bearer-token-999" not in captured.err

    # Also verify AppConfig.redact_secrets masks password component extracted from DATABASE_URL
    cfg = AppConfig(database_url="postgresql://user:embedded-url-pw@db.host:5432/app")
    assert "embedded-url-pw" not in cfg.redact_secrets("auth failed for embedded-url-pw on host")

    # Missing ledger file produces clean JSON error envelope with exit code 1
    rc_missing = main(
        [
            "--env-file",
            str(bad_env),
            "--dataset",
            "test_missing",
            "--json",
            "ingest",
            "--ledger",
            str(tmp_path / "does_not_exist.csv"),
        ]
    )
    assert rc_missing == 1
    missing_payload = json.loads(capsys.readouterr().err)
    assert missing_payload["ok"] is False
    assert missing_payload["error"]["type"] in {"FileNotFoundError", "OperationalError"}
