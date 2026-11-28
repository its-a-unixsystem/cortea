"""Integration tests for Ticket 01: PostgreSQL schema foundation, ledger COPY ingest, status & sanity."""

from __future__ import annotations

import secrets
import urllib.parse
import uuid
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from psycopg import sql

from cortea import db
from cortea import ledger as cortea_ledger
from cortea.adapters import FakeAuditClueAdapter, GatewayError, HttpAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import IngestReport
from helpers import (
    LEDGER_HEADER,
    LedgerBuilder,
    cli_json,
    ephemeral_schema_ctx,
    ledger_bytes,
    make_entry,
    records_zip,
    write_ledger,
    write_pg_env_file,
)


def _clean_synthetic_rows() -> list[list[str]]:
    """Clean 4-entry, 9-line multi-year ledger starting at JEL-00000321."""
    b = LedgerBuilder(start_line_id=321, company=("SynthCo Inc.", "SC10"))
    b.add(
        1,
        [("CASH 001 Cash", "100000.05", ""), ("CAPITAL 001 Retained earnings", "", "100000.05")],
        date="01/01/2025",
        doc="Not applicable - internal journal",
        memo="Opening balances carried forward from prior-year close",
        approver=("Mateo Y. Thornley", "p-00262"),
    )
    b.add(
        2,
        [
            ("AR 001 Accounts receivable", "1065.00", ""),
            ("REVENUE 001 Product revenue", "", "1000.00"),
            ("SALES TAX 001 Sales tax payable", "", "65.00"),
        ],
        date="01/02/2025",
        source="Sales",
        doc="INV-1001",
        memo="Acme Mining Consortium Inc inv INV-1001 SR 541303",
    )
    b.add(
        3,
        [("OPEX 001 Travel expense", "123.33", ""), ("CASH 001 Cash", "", "123.33")],
        date="01/03/2025",
        source="Expense Claims",
        doc="EC-5196",
        memo="Expense claim EC-5196 employee 770089",
        preparer=("Fatima D. Oakby", "p-00340"),
        approver=("Emil K. Merwood", "p-00339"),
    )
    b.add(
        "GJ-2026-0000004",
        [("OPEX 002 Consulting fees", "5000.00", ""), ("CASH 001 Cash", "", "5000.00")],
        date="2026-01-05",
        source="General",
        doc="WIRE-9001",
        memo="Wire payment - Fenridge Advisory Ltd monthly retainer",
        preparer=("Mei P. Hartson", "p-00169"),
        approver=("Morgan T. Fairbrook", "p-00156"),
    )
    return b.rows


@pytest.fixture(scope="module")
def clean_ledger_engine(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[InvestigationEngine, IngestReport]]:
    root = tmp_path_factory.mktemp("ticket01_clean")
    with ephemeral_schema_ctx(pg_base_config, root) as cfg:
        assert cfg.ledger_path is not None
        write_ledger(cfg.ledger_path, _clean_synthetic_rows())
        eng = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
        report = eng.ingest()
        yield eng, report


def test_status_absent_database_url_un_ingested_sanity_and_invalid_dataset_names(
    pg_base_config: AppConfig,
) -> None:
    absent_schema = f"test_absent_{uuid.uuid4().hex[:10]}"
    cfg = AppConfig(
        dataset=absent_schema,
        database_url=pg_base_config.database_url,
        pghost=pg_base_config.pghost,
        pgport=pg_base_config.pgport,
        pguser=pg_base_config.pguser,
        pgpassword=pg_base_config.pgpassword,
        pgdatabase=pg_base_config.pgdatabase,
    )
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    status = engine.get_status()
    assert status.dataset == absent_schema
    assert status.schema_exists is False
    assert status.journal_entries_count == 0
    assert status.journal_lines_count == 0

    with pytest.raises(ValueError, match="not been ingested"):
        engine.run_sanity()

    if cfg.pghost:
        port = cfg.pgport or 5432
        user = urllib.parse.quote(cfg.pguser or "postgres", safe="")
        pw = urllib.parse.quote(cfg.pgpassword or "", safe="")
        dbname = cfg.pgdatabase or "postgres"
        url_cfg = AppConfig(
            dataset=absent_schema,
            database_url=f"postgresql://{user}:{pw}@{cfg.pghost}:{port}/{dbname}",
        )
        assert InvestigationEngine(url_cfg, gateway=FakeAuditClueAdapter()).get_status().schema_exists is False

    for invalid_name in ("practice; DROP SCHEMA public;", "pg_audit", "PG_internal"):
        bad_cfg = AppConfig(dataset=invalid_name, database_url=cfg.database_url, pghost=cfg.pghost)
        with pytest.raises(ValueError, match="dataset"):
            InvestigationEngine(bad_cfg, gateway=FakeAuditClueAdapter()).get_status()


def test_ingest_exact_cents_aggregation_status_and_clean_sanity(
    clean_ledger_engine: tuple[InvestigationEngine, IngestReport],
) -> None:
    engine, report = clean_ledger_engine
    cfg = engine.config
    assert report.dataset == cfg.dataset
    assert report.journal_entries_loaded == 4
    assert report.journal_lines_loaded == 9
    assert report.sanity_passed is True

    status = engine.get_status()
    assert status.schema_exists is True
    assert status.journal_entries_count == 4
    assert status.journal_lines_count == 9

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        e2 = conn.execute(
            """
            SELECT total_debit_cents, total_credit_cents, line_count,
                   debit_accounts, credit_accounts,
                   extracted_party, extracted_party_norm, extracted_sr_no, period
            FROM journal_entries WHERE entry_number = 'GJ-2025-0000002'
            """
        ).fetchone()
        assert e2 is not None
        assert e2[:4] == (106500, 106500, 3, ["AR 001"])
        assert set(e2[4]) == {"REVENUE 001", "SALES TAX 001"}
        assert e2[5:] == ("Acme Mining Consortium Inc", "acme mining consortium", "541303", "2025-01")

        assert conn.execute(
            "SELECT total_debit_cents, extracted_emp_no, preparer_id, approver_id "
            "FROM journal_entries WHERE entry_number = 'GJ-2025-0000003'"
        ).fetchone() == (12333, "770089", "p-00340", "p-00339")

        assert conn.execute(
            "SELECT extracted_party, extracted_party_norm, fiscal_year "
            "FROM journal_entries WHERE entry_number = 'GJ-2026-0000004'"
        ).fetchone() == ("Fenridge Advisory Ltd", "fenridge advisory", 2026)

        idx_names = {
            r[0]
            for r in conn.execute(
                "SELECT indexname FROM pg_indexes WHERE schemaname = %s",
                (cfg.dataset,),
            ).fetchall()
        }
        assert {"idx_jl_entry", "idx_jl_acct_period", "idx_je_source", "idx_je_date"} <= idx_names

    sanity = engine.run_sanity()
    assert sanity.dataset == cfg.dataset
    assert sanity.passed is True
    by_code = {c.code: c for c in sanity.checks}
    expected_codes = {
        "COLUMN_SHAPE", "VALID_DATES", "DOUBLE_ENTRY_BALANCE", "ENTRY_ID_SEQUENCE",
        "LINE_ID_SEQUENCE", "DATE_ORDERING", "WEEKEND_MANUAL_ENTRIES",
        "TAX_RATE_STABILITY", "OPENING_BALANCE_REPEATS", "MULTI_YEAR_PL_CUTOFF",
    }
    assert expected_codes <= by_code.keys()
    assert all(by_code[code].passed for code in expected_codes)
    assert by_code["LINE_ID_SEQUENCE"].details["min_id"] == 321
    assert by_code["LINE_ID_SEQUENCE"].details["max_id"] == 329
    cutoff = by_code["MULTI_YEAR_PL_CUTOFF"].details
    assert (cutoff["multi_year"], cutoff["fiscal_years"], cutoff["pnl_closed"], cutoff["cutoff_mode"]) == (
        True, [2025, 2026], False, "unclosed_carryforward",
    )


def test_ingest_reset_isolates_and_recreates_only_target_schema(
    ephemeral_pg_config: AppConfig,
    clean_ledger_engine: tuple[InvestigationEngine, IngestReport],
) -> None:
    sibling_engine, _ = clean_ledger_engine
    assert ephemeral_pg_config.ledger_path is not None
    write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    engine_a = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine_a.ingest()

    with db.connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("CREATE TABLE {}.temp_marker (id INT)").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        conn.commit()

    write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows()[:2])
    report = engine_a.ingest(reset_schema=True)
    assert (report.journal_entries_loaded, report.journal_lines_loaded) == (1, 2)

    with db.connect(ephemeral_pg_config) as conn:
        marker = conn.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = %s AND table_name = 'temp_marker'",
            (ephemeral_pg_config.dataset,),
        ).fetchone()
        assert marker is None

    sibling_status = sibling_engine.get_status()
    assert (sibling_status.schema_exists, sibling_status.journal_entries_count, sibling_status.journal_lines_count) == (
        True, 4, 9,
    )


def test_ingest_from_remote_downloads_archives_and_preserves_disk_on_failure(
    ephemeral_pg_config: AppConfig,
) -> None:
    dataset = ephemeral_pg_config.dataset
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None
    raw_ledger = ledger_bytes(_clean_synthetic_rows())

    # Seed existing valid files to verify failed remote refreshes leave them untouched.
    old_ledger = b"OLD_LEDGER_CONTENT"
    ephemeral_pg_config.ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ephemeral_pg_config.ledger_path.write_bytes(old_ledger)
    ephemeral_pg_config.records_dir.mkdir(parents=True, exist_ok=True)
    old_index = ephemeral_pg_config.records_dir / "index.csv"
    old_index.write_text("path,kind,subject ids,title\n", encoding="utf-8")

    # 1. Missing records.zip fails cleanly without overwriting local files
    gw_missing = FakeAuditClueAdapter(dataset_archives={(dataset, "ledger.csv"): raw_ledger})
    with pytest.raises(FileNotFoundError):
        InvestigationEngine(ephemeral_pg_config, gateway=gw_missing).ingest(from_remote=True)
    assert ephemeral_pg_config.ledger_path.read_bytes() == old_ledger
    assert old_index.read_text(encoding="utf-8") == "path,kind,subject ids,title\n"

    # 2. Zip path traversal fails cleanly without overwriting local files
    bad_zip = records_zip({
        "records/index.csv": b"path,kind,subject ids,title\nnew.html,policy,,New\n",
        "records/../../escape.txt": b"boom",
    })
    gw_bad = FakeAuditClueAdapter(
        dataset_archives={(dataset, "ledger.csv"): raw_ledger, (dataset, "records.zip"): bad_zip}
    )
    with pytest.raises(ValueError, match="Unsafe path"):
        InvestigationEngine(ephemeral_pg_config, gateway=gw_bad).ingest(from_remote=True)
    assert ephemeral_pg_config.ledger_path.read_bytes() == old_ledger
    assert old_index.read_text(encoding="utf-8") == "path,kind,subject ids,title\n"

    # 3. Valid remote download ingests ledger + extracts records.zip
    good_zip = records_zip({
        "records/index.csv": b"path,kind,subject ids,title\npolicy/POL-01.html,policy,,Expense Policy\n",
        "records/policy/POL-01.html": b"<html><h1>Expense Policy</h1></html>",
    })
    gw_ok = FakeAuditClueAdapter(
        dataset_archives={(dataset, "ledger.csv"): raw_ledger, (dataset, "records.zip"): good_zip}
    )
    report = InvestigationEngine(ephemeral_pg_config, gateway=gw_ok).ingest(from_remote=True)
    assert (report.journal_entries_loaded, report.journal_lines_loaded) == (4, 9)
    assert {(dataset, "ledger.csv"), (dataset, "records.zip")} <= set(gw_ok.downloaded_archives)
    assert (ephemeral_pg_config.records_dir / "policy" / "POL-01.html").is_file()


def test_sanity_catches_structural_balance_sequence_date_tax_and_opening_defects(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    b = LedgerBuilder(start_line_id=100, company=("DefectCo", "DC1"))
    ob_memo = "Opening balances carried forward from prior-year close"
    # Entries 1 & 2: repeated opening balance in same year
    b.add(1, [("CASH 001 Cash", "1000.00", ""), ("CAPITAL 001 Retained earnings", "", "1000.00")],
          date="01/01/2025", doc="OB-1", memo=ob_memo)
    b.add(2, [("CASH 001 Cash", "500.00", ""), ("CAPITAL 001 Retained earnings", "", "500.00")],
          date="01/02/2025", doc="OB-2", memo=ob_memo)
    # Entries 3 & 4: baseline 6.5% sales tax
    b.add(3, [("AR 001 Accounts receivable", "1065.00", ""), ("REVENUE 001 Product revenue", "", "1000.00"),
              ("SALES TAX 001 Sales tax payable", "", "65.00")],
          date="01/06/2025", source="Sales", doc="INV-1", memo="Alpha Co inv INV-1")
    b.add(4, [("AR 001 Accounts receivable", "2130.00", ""), ("REVENUE 001 Product revenue", "", "2000.00"),
              ("SALES TAX 001 Sales tax payable", "", "130.00")],
          date="01/07/2025", source="Sales", doc="INV-2", memo="Beta Co inv INV-2")
    # Entry 6: gaps in entry (5) & line (110), Sat 01/04 before 01/07 (order + weekend manual), 20% tax
    b.add(6, [("AR 001 Accounts receivable", "1200.00", ""), ("REVENUE 001 Product revenue", "", "1000.00"),
              ("SALES TAX 001 Sales tax payable", "", "200.00")],
          date="01/04/2025", source="Sales", doc="INV-3", memo="Gamma Co inv INV-3",
          preparer=("Jane Clerk", "p-00010"), line_id=111)
    # Entry 7: unbalanced (100 vs 99), invalid date, and 17 columns on line 1
    e7 = make_entry(
        7,
        [("OPEX 001 Misc", "100.00", ""), ("CASH 001 Cash", "", "99.00")],
        line_seq=114, date="01/08/2025", doc="DOC-7", memo="Broken manual entry",
        preparer=("Jane Clerk", "p-00010"), company=("DefectCo", "DC1"),
    )
    e7[0][4] = "not-a-date"
    e7[0].pop()
    b.rows.extend(e7)

    write_ledger(ephemeral_pg_config.ledger_path, b.rows)
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    assert engine.ingest().sanity_passed is False

    sanity = engine.run_sanity()
    assert sanity.passed is False
    by_code = {c.code: c for c in sanity.checks}
    for failed_code in (
        "COLUMN_SHAPE", "VALID_DATES", "DOUBLE_ENTRY_BALANCE", "ENTRY_ID_SEQUENCE",
        "LINE_ID_SEQUENCE", "DATE_ORDERING", "WEEKEND_MANUAL_ENTRIES",
        "TAX_RATE_STABILITY", "OPENING_BALANCE_REPEATS",
    ):
        assert by_code[failed_code].passed is False, f"Expected {failed_code} to fail"


def test_cli_end_to_end_status_ingest_reset_sanity_and_missing_file_json(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    schema = ephemeral_pg_config.dataset
    env_file = write_pg_env_file(tmp_path / "pg.env", ephemeral_pg_config)
    for key in ("DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "DATASET"):
        monkeypatch.delenv(key, raising=False)
    base = ["--env-file", str(env_file), "--dataset", schema, "--json"]

    # 1. status before ingest
    before = cli_json(capsys, [*base, "status"])
    assert (before["ok"], before["command"], before["data"]["schema_exists"]) == (True, "status", False)

    # 2. Missing ledger file returns FileNotFoundError JSON envelope
    missing = cli_json(capsys, [*base, "ingest", "--ledger", str(tmp_path / "missing.csv")], expect_rc=1)
    assert (missing["ok"], missing["error"]["type"]) == (False, "FileNotFoundError")

    # 3. subcommand ingest --ledger
    assert ephemeral_pg_config.ledger_path is not None
    write_ledger(ephemeral_pg_config.ledger_path, _clean_synthetic_rows())
    ing = cli_json(capsys, [*base, "ingest", "--ledger", str(ephemeral_pg_config.ledger_path)])
    assert ing["data"]["journal_entries_loaded"] == 4
    assert ing["data"]["journal_lines_loaded"] == 9
    assert ing["data"]["sanity_passed"] is True

    # 4. top-level --ingest --reset using cwd data/<schema>/ledger.csv
    write_ledger(tmp_path / "data" / schema / "ledger.csv", _clean_synthetic_rows())
    monkeypatch.chdir(tmp_path)
    top_ing = cli_json(capsys, [*base, "--ingest", "--reset"])
    assert (top_ing["ok"], top_ing["command"], top_ing["data"]["journal_entries_loaded"]) == (True, "ingest", 4)

    # 5. sanity --json
    sanity = cli_json(capsys, [*base, "sanity"])
    assert sanity["ok"] is True and sanity["command"] == "sanity"
    assert sanity["data"]["passed"] is True and len(sanity["data"]["checks"]) >= 10


def test_cli_and_config_redact_secrets_including_malformed_urls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for key in (
        "DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD",
        "PGDATABASE", "BEARER_TOKEN", "CORTEA_TOKEN",
    ):
        monkeypatch.delenv(key, raising=False)

    bad_url_pw = f"pw-{secrets.token_hex(8)}"
    bad_pg_pw = f"pg-{secrets.token_hex(8)}"
    bad_bearer = f"tok-{secrets.token_hex(8)}"
    bad_env = tmp_path / "bad.env"
    bad_env.write_text(
        f"DATABASE_URL=postgresql://baduser:{bad_url_pw}@127.0.0.1:1/nodb\n"
        f"PGPASSWORD={bad_pg_pw}\nBEARER_TOKEN={bad_bearer}\n",
        encoding="utf-8",
    )

    err = cli_json(
        capsys,
        ["--env-file", str(bad_env), "--dataset", "test_bad_conn", "--json", "status"],
        expect_rc=1,
    )
    raw_err = str(err)
    assert err["ok"] is False and err["dataset"] == "test_bad_conn" and err["error"]["type"]
    for secret in (bad_url_pw, bad_pg_pw, bad_bearer):
        assert secret not in raw_err

    runtime_pw = f"urlpw-{secrets.token_hex(8)}"
    cfg = AppConfig(database_url=f"postgresql://user:{runtime_pw}@db.host:5432/app")
    assert runtime_pw not in cfg.redact_secrets(f"auth failed for {runtime_pw} on host")

    malformed_url = f"postgresql://user:{runtime_pw}@[invalid-host/app"
    redacted = AppConfig(database_url=malformed_url, bearer_token=bad_bearer).redact_secrets(
        f"failed url={malformed_url} token={bad_bearer}"
    )
    assert malformed_url not in redacted and bad_bearer not in redacted


def test_ledger_header_validation_and_quote_notnull_copy(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())

    # 1. Swapped Credit and Debit columns must NOT swap amounts
    swapped_header = list(LEDGER_HEADER)
    deb_i, cred_i = swapped_header.index("Debit"), swapped_header.index("Credit")
    swapped_header[deb_i], swapped_header[cred_i] = swapped_header[cred_i], swapped_header[deb_i]
    swapped_rows = []
    for row in _clean_synthetic_rows()[:2]:
        r = list(row)
        r[deb_i], r[cred_i] = r[cred_i], r[deb_i]
        swapped_rows.append(r)

    write_ledger(ephemeral_pg_config.ledger_path, swapped_rows, header=swapped_header)
    assert engine.ingest().journal_entries_loaded == 1

    with db.connect(ephemeral_pg_config) as conn:
        db.set_search_path(conn, ephemeral_pg_config.dataset)
        assert conn.execute(
            "SELECT debit_cents, credit_cents FROM journal_lines WHERE line_num = 1"
        ).fetchone() == (10000005, 0)

        # Verify stream_copy_rows QUOTE_NOTNULL preserves "" vs None (NULL)
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE copy_empty_check (id INT PRIMARY KEY, req TEXT NOT NULL, opt TEXT)"
            )
            db.stream_copy_rows(
                cur, "copy_empty_check", ("id", "req", "opt"), [(1, "", None), (2, "non-empty", "")]
            )
        conn.commit()
        assert conn.execute("SELECT id, req, opt FROM copy_empty_check ORDER BY id").fetchall() == [
            (1, "", None),
            (2, "non-empty", ""),
        ]

    # 2. Missing & duplicate required columns rejected before COPY
    write_ledger(ephemeral_pg_config.ledger_path, [], header=[c for c in LEDGER_HEADER if c != "Credit"])
    with pytest.raises(ValueError, match="missing required columns"):
        engine.ingest()

    dup_header = list(LEDGER_HEADER)
    dup_header[-1] = "Debit"
    write_ledger(ephemeral_pg_config.ledger_path, [], header=dup_header)
    with pytest.raises(ValueError, match="Duplicate"):
        engine.ingest()


def test_ledger_index_drop_is_schema_qualified_and_oversized_suffix_survives_sanity(
    ephemeral_pg_config: AppConfig,
    pg_base_config: AppConfig,
    tmp_path: Path,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    # Numeric suffix exceeding signed 64-bit BIGINT max (9223372036854775807)
    rows = make_entry(
        "GJ-2025-9223372036854775808",
        [("CASH 001 Cash", "10.00", ""), ("CAPITAL 001 Retained earnings", "", "10.00")],
        line_seq=9223372036854775808, doc="DOC-1", memo="Big suffix test", company=("Co", "C1"),
    )
    write_ledger(ephemeral_pg_config.ledger_path, rows)

    with (
        ephemeral_schema_ctx(pg_base_config, tmp_path, prefix="test_fb_") as fb_cfg,
        db.connect(ephemeral_pg_config) as conn,
    ):
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(fb_cfg.dataset)))
        conn.execute(
            sql.SQL("CREATE TABLE {}.dummy (entry_number TEXT)").format(sql.Identifier(fb_cfg.dataset))
        )
        conn.execute(
            sql.SQL("CREATE INDEX idx_jl_entry ON {}.dummy (entry_number)").format(
                sql.Identifier(fb_cfg.dataset)
            )
        )
        db.ensure_schema(conn, ephemeral_pg_config.dataset)
        conn.execute(
            sql.SQL("SET search_path TO {}, {}").format(
                sql.Identifier(ephemeral_pg_config.dataset),
                sql.Identifier(fb_cfg.dataset),
            )
        )
        cortea_ledger.ingest_ledger(conn, ephemeral_pg_config.dataset, ephemeral_pg_config.ledger_path)
        sanity = cortea_ledger.run_ledger_sanity(conn, ephemeral_pg_config.dataset)
        conn.commit()

        assert sanity.passed is True
        by_code = {c.code: c for c in sanity.checks}
        assert by_code["ENTRY_ID_SEQUENCE"].details["min_id"] == 9223372036854775808
        assert by_code["LINE_ID_SEQUENCE"].passed and by_code["DATE_ORDERING"].passed
        assert conn.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND indexname = 'idx_jl_entry'",
            (fb_cfg.dataset,),
        ).fetchone() is not None


def test_http_adapter_archive_download_auth_and_redirect_origin_guard() -> None:
    sent_urls: list[str] = []
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_urls.append(str(request.url))
        seen_requests.append(request)
        match request.url.path:
            case "/api/practice/ledger.csv":
                return httpx.Response(200, content=b"Entry number,Line\nGJ-1,1\n")
            case "/api/practice/pbc" if request.url.host == "example.test":
                return httpx.Response(307, headers={"Location": "https://evil.example/steal"})
            case "/api/downgrade/pbc":
                return httpx.Response(307, headers={"Location": "http://example.test/api/downgrade/pbc"})
            case "/api/same/pbc":
                return httpx.Response(307, headers={"Location": "/api/same/pbc-final"})
            case "/api/same/pbc-final":
                return httpx.Response(
                    200,
                    json={"status": "ready", "resolved_scope": {"transaction_ids": ["GJ-1"]},
                          "documents": [], "unavailable": []},
                )
            case _:
                return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://example.test",
        bearer_token="top-secret-bearer-token",
        transport=httpx.MockTransport(handler),
    )

    assert adapter.download_dataset_archive("practice", "ledger.csv") == b"Entry number,Line\nGJ-1,1\n"
    assert seen_requests[0].headers["Authorization"] == "Bearer top-secret-bearer-token"
    with pytest.raises(ValueError, match="artifact"):
        adapter.download_dataset_archive("practice", "../etc/passwd")
    with pytest.raises(RuntimeError) as exc_info:
        adapter.download_dataset_archive("practice", "records.zip")
    assert "top-secret-bearer-token" not in str(exc_info.value)

    sent_urls.clear()
    with pytest.raises(GatewayError, match="redirect"):
        adapter.request_pbc("practice", ["GJ-1"], idempotency_key="k1")
    assert all("evil.example" not in u for u in sent_urls)

    sent_urls.clear()
    with pytest.raises(GatewayError, match="redirect"):
        adapter.request_pbc("downgrade", ["GJ-1"], idempotency_key="k2")
    assert all(not u.startswith("http://") for u in sent_urls)

    sent_urls.clear()
    assert adapter.request_pbc("same", ["GJ-1"], idempotency_key="k3")["status"] == "ready"
    assert len(sent_urls) == 2


def test_fake_gateway_replay_returns_independent_deep_copy() -> None:
    gw = FakeAuditClueAdapter(pbc_grants={"GJ-1": [{"document_id": "doc-1", "filename": "inv.pdf"}]})
    first = gw.request_pbc("practice", ["GJ-1"], idempotency_key="idem-1")
    first["entries"].clear()
    replay = gw.request_pbc("practice", ["GJ-1"], idempotency_key="idem-1")
    assert replay["entries"][0]["entry_number"] == "GJ-1"
    replay["entries"][0]["documents"].clear()
    assert len(gw.request_pbc("practice", ["GJ-1"], idempotency_key="idem-1")["entries"][0]["documents"]) == 1


def test_ledger_memo_parsing_handles_deposit_and_duplicate_pymt_formats() -> None:
    from cortea.ledger import extract_memo_entities

    assert extract_memo_entities("General", "Deposit - Acme Inc inv INV-1")[0] == "Acme Inc"
    assert extract_memo_entities("Accounts Payable", "Acme Inc duplicate pymt inv INV-1")[0] == "Acme Inc"
    assert extract_memo_entities("Sales", "Acme Inc inv INV-1")[0] == "Acme Inc"
