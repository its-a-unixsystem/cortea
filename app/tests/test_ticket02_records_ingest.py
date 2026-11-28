"""Integration tests for Ticket 02: Schema-adaptive Company Records ingest & master normalization."""

from __future__ import annotations

import csv
import json
import time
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
_CHECKOUT_PRACTICE_DATA = WORKTREE_ENV.parent / "data" / "practice"
PRACTICE_DATA_DIR = (
    _CHECKOUT_PRACTICE_DATA
    if _CHECKOUT_PRACTICE_DATA.is_dir()
    else MAIN_REPO_ENV.parent / "data" / "practice"
)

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
        bearer_token="test-secret-token-t02",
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


def _write_ledger(path: Path, rows: list[list[str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(LEDGER_HEADER)
        writer.writerows(rows)
    return path


def _minimal_balanced_ledger_rows() -> list[list[str]]:
    return [
        [
            "GJ-2025-0000001", "1", "JEL-00000001", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances carried forward",
            "Source account 1010 Operating Checking", "50000.00", "",
            "SYSTEM", "Alice Chief", "posted", "Nova Corp", "NC01", "", "p-00001",
        ],
        [
            "GJ-2025-0000001", "2", "JEL-00000002", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances carried forward",
            "Source account 3100 Retained Surplus", "", "50000.00",
            "SYSTEM", "Alice Chief", "posted", "Nova Corp", "NC01", "", "p-00001",
        ],
    ]


def _write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode("utf-8"))


def test_dynamic_csv_ingest_custom_kind_preambles_crlf_and_tb_footers(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _minimal_balanced_ledger_rows())

    rdir = ephemeral_pg_config.records_dir
    # index.csv with CRLF endings, custom unseen kind, preambled CSV, header-on-line-1 CSV,
    # duplicate CSVs across kinds, and a trial balance with all 3 summary footer rows.
    _write_text(
        rdir / "index.csv",
        (
            "path,kind,subject ids,title\r\n"
            "custom_rebates/2025-Q1.csv,custom_rebates,2025-Q1,Dealer rebate schedule\r\n"
            "flat_schedule/no-preamble.csv,flat_schedule,FLAT-1,Header-on-line-1 schedule\r\n"
            "trial_balance/2025-01.csv,trial_balance,2025-01,Trial balance\r\n"
            "access_rights/all.csv,access_rights,all,Access rights\r\n"
            "company/access-rights.csv,company,,Company access rights copy\r\n"
        ),
    )

    # 1. Brand-new custom CSV with multi-line preamble + CRLF
    _write_text(
        rdir / "custom_rebates/2025-Q1.csv",
        (
            "Record,Dealer rebate schedule\r\n"
            "Program,Gold Tier 2025\r\n"
            "Quarter,2025-Q1\r\n"
            "\r\n"
            "Dealer Code,Rebate Amount,Journal entry\r\n"
            "DLR-01,1250.50,GJ-2025-0000001\r\n"
            "DLR-02,750.00,GJ-2025-0000001\r\n"
        ),
    )

    # 2. Header-on-line-1 CSV (no blank line preamble)
    _write_text(
        rdir / "flat_schedule/no-preamble.csv",
        (
            "Contract ID,Vendor Name,Monthly Fee\n"
            "CTR-100,Orbit Logistics,4500.00\n"
        ),
    )

    # 3. Trial balance CSV with duplicate preamble key AND all 3 footer rows including Net of closing balances
    _write_text(
        rdir / "trial_balance/2025-01.csv",
        (
            "Record,Trial balance\r\n"
            "Period,2025-01\r\n"
            "Period,2025-01\r\n"
            "Basis,general ledger\r\n"
            "\r\n"
            "Account,Opening balance,Debits,Credits,Closing balance\r\n"
            "1010 Operating Checking,50000.00,1000.00,500.00,50500.00\r\n"
            "3100 Retained Surplus,-50000.00,0.00,500.00,-50500.00\r\n"
            "Total debits,1000.00\r\n"
            "Total credits,1000.00\r\n"
            "Net of closing balances,0.00\r\n"
        ),
    )

    # 4. Duplicate CSVs under two kinds
    dup_csv = (
        "Record,Access rights\r\n"
        "\r\n"
        "Role,Title,Right\r\n"
        "ap,AP Clerk,enter supplier invoices\r\n"
    )
    _write_text(rdir / "access_rights/all.csv", dup_csv)
    _write_text(rdir / "company/access-rights.csv", dup_csv)

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    report = engine.ingest()

    assert report.records_loaded == 5
    assert report.company_documents_loaded == 0
    assert set(report.dynamic_tables_created) == {
        "rec_custom_rebates_2025_q1",
        "rec_flat_schedule_no_preamble",
        "rec_trial_balance_2025_01",
        "rec_access_rights_all",
        "rec_company_access_rights",
    }

    status = engine.get_status()
    assert status.dynamic_tables_count == 5
    assert status.company_documents_count == 0

    # Verify DB contents directly for dynamic tables, preamble JSONB, and TB footer skipping
    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        custom_rows = conn.execute(
            "SELECT dealer_code, rebate_amount, journal_entry FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code"
        ).fetchall()
        assert custom_rows == [
            ("DLR-01", "1250.50", "GJ-2025-0000001"),
            ("DLR-02", "750.00", "GJ-2025-0000001"),
        ]

        flat_rows = conn.execute(
            "SELECT contract_id, vendor_name, monthly_fee FROM rec_flat_schedule_no_preamble"
        ).fetchall()
        assert flat_rows == [("CTR-100", "Orbit Logistics", "4500.00")]

        tb_rows = conn.execute(
            "SELECT account FROM rec_trial_balance_2025_01 ORDER BY account"
        ).fetchall()
        assert tb_rows == [("1010 Operating Checking",), ("3100 Retained Surplus",)]

        meta_map = {
            r[0]: (r[1], r[2], r[3])
            for r in conn.execute(
                "SELECT table_name, kind, source_path, preamble_json FROM record_meta"
            ).fetchall()
        }
        assert meta_map["rec_custom_rebates_2025_q1"][0] == "custom_rebates"
        assert meta_map["rec_custom_rebates_2025_q1"][1] == "custom_rebates/2025-Q1.csv"
        assert meta_map["rec_custom_rebates_2025_q1"][2]["Program"] == "Gold Tier 2025"
        assert meta_map["rec_flat_schedule_no_preamble"][2] == {}
        assert meta_map["rec_trial_balance_2025_01"][2]["Period"] == "2025-01"

    # Also verify CLI --json output for status reports dynamic_tables_count
    env_path = WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV
    rc = main(["--dataset", ephemeral_pg_config.dataset, "--env-file", str(env_path), "--json", "status"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["data"]["dynamic_tables_count"] == 5
    assert payload["data"]["company_documents_count"] == 0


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


def test_html_and_pdf_extraction_into_company_documents_with_gin_fts(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _minimal_balanced_ledger_rows())

    rdir = ephemeral_pg_config.records_dir
    _write_text(
        rdir / "index.csv",
        (
            "path,kind,subject ids,title\r\n"
            "covenant_certificate/RCF-99-Q1.html,covenant_certificate,RCF-99|2025-Q1,Covenant compliance certificate\r\n"
            "policy/POL-TRAVEL.pdf,policy,POL-TRAVEL,Corporate travel reimbursement policy\r\n"
        ),
    )

    _write_text(
        rdir / "covenant_certificate/RCF-99-Q1.html",
        """<!doctype html>
<html>
<head>
  <title>Covenant Certificate RCF-99</title>
  <style>.hidden-css-token { color: red; }</style>
  <script>var hiddenScriptToken = 123;</script>
</head>
<body>
  <svg><text>HiddenSvgToken</text></svg>
  <div class="date">2025-04-15</div>
  <div class="subject">Covenant compliance certificate</div>
  <div class="metabar">
    <div><div class="lb">Facility</div><div class="vl">RCF-99</div></div>
    <div><div class="lb">Quarter</div><div class="vl">2025-Q1</div></div>
  </div>
  <table class="kv">
    <tr><th>Certified by</th><td>Dana K. Sterling (p-00042)</td></tr>
    <tr><th>Covenants complied with</th><td>Yes</td></tr>
  </table>
  <section class="sec">
    <h3>Basis</h3>
    <p>Computed from unaudited quarterly financials.</p>
  </section>
  <table class="lines">
    <thead><tr><th>Covenant</th><th>Required</th><th>Reported</th></tr></thead>
    <tbody>
      <tr><td>Leverage</td><td>at most 3.5</td><td>1.85</td></tr>
      <tr><td>Interest cover</td><td>at least 4.0</td><td>7.20</td></tr>
    </tbody>
  </table>
  <div class="signoff">
    <div class="sig">
      <div class="sig-name">Dana K. Sterling</div>
      <div class="sig-role">Chief Financial Officer</div>
    </div>
  </div>
</body>
</html>
""",
    )

    pdf_path = rdir / "policy/POL-TRAVEL.pdf"
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    pdf_path.write_bytes(
        _build_minimal_pdf_bytes(
            [
                "Corporate travel reimbursement policy",
                "Policy: POL-TRAVEL",
                "Effective: 2025-01-01",
                "Receipts are required for all meals exceeding 75 USD.",
            ]
        )
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    report = engine.ingest()

    assert report.records_loaded == 2
    assert report.company_documents_loaded == 2
    assert report.dynamic_tables_created == ()

    status = engine.get_status()
    assert status.company_documents_count == 2
    assert status.dynamic_tables_count == 0

    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        html_row = conn.execute(
            """
            SELECT doc_kind, subject_ids, title, kv_json, tables_json, raw_text
            FROM company_documents
            WHERE doc_path = 'covenant_certificate/RCF-99-Q1.html'
            """
        ).fetchone()
        assert html_row is not None
        doc_kind, subj, title, kv, tables, raw_text = html_row
        assert doc_kind == "covenant_certificate"
        assert subj == "RCF-99|2025-Q1"
        assert title == "Covenant compliance certificate"
        assert kv["Facility"] == "RCF-99"
        assert kv["Certified by"] == "Dana K. Sterling (p-00042)"
        assert kv["Document date"] == "2025-04-15"
        assert len(tables) == 1
        assert tables[0][0] == {"Covenant": "Leverage", "Required": "at most 3.5", "Reported": "1.85"}
        assert "hidden-css-token" not in raw_text
        assert "hiddenScriptToken" not in raw_text
        assert "HiddenSvgToken" not in raw_text

        pdf_row = conn.execute(
            """
            SELECT doc_kind, subject_ids, title, kv_json, raw_text
            FROM company_documents
            WHERE doc_path = 'policy/POL-TRAVEL.pdf'
            """
        ).fetchone()
        assert pdf_row is not None
        assert pdf_row[0] == "policy"
        assert pdf_row[1] == "POL-TRAVEL"
        assert pdf_row[2] == "Corporate travel reimbursement policy"
        assert pdf_row[3].get("Policy") == "POL-TRAVEL"
        assert "75 USD" in pdf_row[4]

        # Verify GIN index on search_tsv and full-text search execution
        fts_hits = conn.execute(
            """
            SELECT doc_path
            FROM company_documents
            WHERE search_tsv @@ websearch_to_tsquery('english', 'reimbursement meals')
            """
        ).fetchall()
        assert fts_hits == [("policy/POL-TRAVEL.pdf",)]

        gin_idx = conn.execute(
            """
            SELECT indexname, indexdef
            FROM pg_indexes
            WHERE schemaname = %s AND tablename = 'company_documents'
            """,
            (ephemeral_pg_config.dataset,),
        ).fetchall()
        assert any("using gin" in idx_def.lower() and "search_tsv" in idx_def for _, idx_def in gin_idx)


def test_canonical_master_tables_normalization_dedup_actor_resolution_and_unmapped_titles(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None

    # Ledger includes an AP invoice matching a supplier and a Sales invoice matching a customer
    ledger_rows = _minimal_balanced_ledger_rows() + [
        [
            "GJ-2025-0000002", "1", "JEL-00000003", "JEL-00000003", "01/05/2025",
            "Accounts Payable", "INV-8001", "Helios Components Ltd inv INV-8001",
            "Source account 6200 Supplies expense", "2500.00", "",
            "Cara Clerk", "Bob Controller", "posted", "Nova Corp", "NC01", "p-00003", "p-00002",
        ],
        [
            "GJ-2025-0000002", "2", "JEL-00000004", "JEL-00000003", "01/05/2025",
            "Accounts Payable", "INV-8001", "Helios Components Ltd inv INV-8001",
            "Source account 2000 Trade creditors", "", "2500.00",
            "Cara Clerk", "Bob Controller", "posted", "Nova Corp", "NC01", "p-00003", "p-00002",
        ],
        [
            "GJ-2025-0000003", "1", "JEL-00000005", "JEL-00000005", "01/06/2025",
            "Sales", "SINV-10", "Orion Orbital Corp inv SINV-10",
            "Source account 1200 Trade debtors", "4000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000003", "2", "JEL-00000006", "JEL-00000005", "01/06/2025",
            "Sales", "SINV-10", "Orion Orbital Corp inv SINV-10",
            "Source account 4000 Subscription revenue", "", "4000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
    ]
    _write_ledger(ephemeral_pg_config.ledger_path, ledger_rows)

    rdir = ephemeral_pg_config.records_dir
    _write_text(
        rdir / "index.csv",
        (
            "path,kind,subject ids,title\r\n"
            "chart_of_accounts/all.csv,chart_of_accounts,all,Chart of accounts\r\n"
            "authority_matrix/all.csv,authority_matrix,all,Authority matrix\r\n"
            "company/authority-matrix.csv,company,,Authority matrix copy\r\n"
            "access_rights/all.csv,access_rights,all,Access rights\r\n"
            "company/access-rights.csv,company,,Access rights copy\r\n"
            "company/staff-directory.csv,company,,Staff directory\r\n"
            "company/supplier-list.csv,company,,Supplier list\r\n"
            "company/customer-list.csv,company,,Customer list\r\n"
            "delegations/all.csv,delegations,all,Delegations\r\n"
            "disclosures/all.csv,disclosures,all,Disclosures\r\n"
            "opening_items/all.csv,opening_items,all,Opening items\r\n"
            "trial_balance/2025-01.csv,trial_balance,2025-01,Trial balance\r\n"
        ),
    )

    _write_text(
        rdir / "chart_of_accounts/all.csv",
        (
            "Record,Chart of accounts\r\n\r\n"
            "Account,Name\r\n"
            "1010,Operating Checking\r\n"
            "1200,Trade debtors\r\n"
            "2000,Trade creditors\r\n"
            "3100,Retained Surplus\r\n"
            "4000,Subscription revenue\r\n"
            "6200,Supplies expense\r\n"
        ),
    )

    # An explicit staff role remains separate from the synthetic role for unmapped titles.
    auth_csv = (
        "Record,Authority matrix\r\n\r\n"
        "Role,Title,Approval limit,Scope\r\n"
        "ceo,Chief Executive Officer,Unlimited,all\r\n"
        "controller,Financial Controller,100000.00,own function\r\n"
        "ap,AP Clerk,0.00,own function\r\n"
        "staff,General Staff,0.00,none\r\n"
    )
    _write_text(rdir / "authority_matrix/all.csv", auth_csv)
    _write_text(rdir / "company/authority-matrix.csv", auth_csv)

    ar_csv = (
        "Record,Access rights\r\n\r\n"
        "Role,Title,Right\r\n"
        "ap,AP Clerk,enter supplier invoices\r\n"
        "controller,Financial Controller,post manual journals\r\n"
    )
    _write_text(rdir / "access_rights/all.csv", ar_csv)
    _write_text(rdir / "company/access-rights.csv", ar_csv)

    # Mix of manager formats: "-", bare "p-00001", "Bob Controller (p-00002)", employee no "100002", plain name
    # Plus an unmapped operational job title ("Cryogenics Operator")
    _write_text(
        rdir / "company/staff-directory.csv",
        (
            "Record,Staff directory\r\n\r\n"
            "Person ID,Employee no,Name,Title,Department,Site,Manager\r\n"
            "p-00001,100001,Alice Chief,Chief Executive Officer,Exec,HQ,-\r\n"
            "p-00002,100002,Bob Controller,Financial Controller,Finance,HQ,p-00001\r\n"
            "p-00003,100003,Cara Clerk,AP Clerk,Finance,HQ,Bob Controller (p-00002)\r\n"
            "p-00004,100004,Dan Welder,Cryogenics Operator,Plant,Bay 2,100002\r\n"
            "p-00005,100005,Eve Tech,Quantum Technician,Plant,Bay 2,Bob Controller\r\n"
        ),
    )

    _write_text(
        rdir / "company/supplier-list.csv",
        (
            "Record,Supplier list\r\n\r\n"
            "Supplier ID,Name,Category,City\r\n"
            "supplier-00001,Helios Components Ltd,Hardware,Austin\r\n"
        ),
    )

    _write_text(
        rdir / "company/customer-list.csv",
        (
            "Record,Customer list\r\n\r\n"
            "Customer ID,Name,City\r\n"
            "customer-00001,Orion Orbital Corp,Denver\r\n"
        ),
    )

    # Delegations with mixed Name (p-xxx), bare p-xxx, Employee no, and Name
    _write_text(
        rdir / "delegations/all.csv",
        (
            "Record,Delegations\r\n\r\n"
            "From,To,Valid from,Valid to,Scope\r\n"
            "Bob Controller (p-00002),p-00003,2025-01-28,2025-01-31,period-end close\r\n"
            "100001,Bob Controller,2025-02-01,2025-02-10,standing journal approval\r\n"
        ),
    )

    _write_text(
        rdir / "disclosures/all.csv",
        (
            "Record,Disclosures\r\n\r\n"
            "Filed on,Employee,Supplier,Supplier ID,Nature\r\n"
            "2024-11-10,Dan Welder (p-00004),Helios Components Ltd,supplier-00001,relative owns supplier\r\n"
            "2024-12-01,100005,-,-,sibling works at Nevley Agency\r\n"
        ),
    )

    _write_text(
        rdir / "opening_items/all.csv",
        (
            "Record,Opening items\r\n\r\n"
            "Type,Party,Document,Document date,Amount,Settled by\r\n"
            "receivable,Orion Orbital Corp (customer-00001),SINV-01,2024-12-15,1234.56,GJ-2025-0000003\r\n"
            "payable,Helios Components Ltd (supplier-00001),INV-01,2024-12-20,789.01,-\r\n"
        ),
    )

    _write_text(
        rdir / "trial_balance/2025-01.csv",
        (
            "Record,Trial balance\r\n"
            "Period,2025-01\r\n"
            "\r\n"
            "Account,Opening balance,Debits,Credits,Closing balance\r\n"
            "1010 Operating Checking,50000.00,0.00,0.00,50000.00\r\n"
            "3100 Retained Surplus,-50000.00,0.00,0.00,-50000.00\r\n"
            "Total debits,0.00\r\n"
            "Total credits,0.00\r\n"
            "Net of closing balances,0.00\r\n"
        ),
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    report = engine.ingest()
    assert report.records_loaded == 12
    assert len(report.dynamic_tables_created) == 12

    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )

        # Duplicate authority records are merged; the fallback role has its own code.
        assert conn.execute("SELECT COUNT(*) FROM authority_limits").fetchone() == (5,)
        assert conn.execute("SELECT COUNT(*) FROM access_rights").fetchone() == (2,)
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone() == (6,)
        assert conn.execute("SELECT COUNT(*) FROM suppliers").fetchone() == (1,)
        assert conn.execute("SELECT COUNT(*) FROM customers").fetchone() == (1,)

        # Staff resolution: manager_person_id resolved across all 4 formats.
        staff_map = {
            r[0]: (r[1], r[2], r[3])
            for r in conn.execute(
                "SELECT person_id, role_code, manager_person_id, manager_raw FROM staff"
            ).fetchall()
        }
        assert staff_map["p-00001"] == ("ceo", None, None)
        assert staff_map["p-00002"] == ("controller", "p-00001", "p-00001")
        assert staff_map["p-00003"] == ("ap", "p-00002", "Bob Controller (p-00002)")
        assert staff_map["p-00004"] == ("staff_2", "p-00002", "100002")
        assert staff_map["p-00005"] == ("staff_2", "p-00002", "Bob Controller")

        # Delegations actor resolution across Name(p-xxx), bare p-xxx, emp_no, and Name
        del_rows = conn.execute(
            "SELECT from_person_id, from_name, to_person_id, to_name, scope FROM delegations ORDER BY delegation_id"
        ).fetchall()
        assert del_rows == [
            ("p-00002", "Bob Controller", "p-00003", "Cara Clerk", "period-end close"),
            ("p-00001", "Alice Chief", "p-00002", "Bob Controller", "standing journal approval"),
        ]

        # Disclosures actor resolution & "-" -> NULL
        disc_rows = conn.execute(
            "SELECT person_id, employee_name, supplier_name, supplier_id FROM disclosures ORDER BY disclosure_id"
        ).fetchall()
        assert disc_rows == [
            ("p-00004", "Dan Welder", "Helios Components Ltd", "supplier-00001"),
            ("p-00005", "Eve Tech", None, None),
        ]

        # Opening items parsed with exact cents & "-" -> NULL
        oi_rows = conn.execute(
            "SELECT item_type, party_name, party_id, amount_cents, settled_by_entry FROM opening_items ORDER BY id"
        ).fetchall()
        assert oi_rows == [
            ("receivable", "Orion Orbital Corp", "customer-00001", 123456, "GJ-2025-0000003"),
            ("payable", "Helios Components Ltd", "supplier-00001", 78901, None),
        ]

        # Trial balance lines loaded in exact cents with all 3 footer rows excluded
        tb_rows = conn.execute(
            "SELECT period, account_code, opening_cents, closing_cents FROM trial_balance_lines ORDER BY account_code"
        ).fetchall()
        assert tb_rows == [
            ("2025-01", "1010", 5000000, 5000000),
            ("2025-01", "3100", -5000000, -5000000),
        ]

        # Ledger ingest matched suppliers & customers automatically because master tables loaded first!
        je_matches = dict(
            conn.execute(
                "SELECT entry_number, (matched_supplier_id, matched_customer_id) FROM journal_entries"
            ).fetchall()
        )
        assert je_matches["GJ-2025-0000002"] == ("supplier-00001", None)
        assert je_matches["GJ-2025-0000003"] == (None, "customer-00001")


def test_semantic_account_archetype_mapper_on_non_anron_chart_and_source_cooccurrence(
    ephemeral_pg_config: AppConfig,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None

    # Completely non-Anron numbered chart of accounts covering all 13 archetypes +
    # ambiguous/cryptic accounts disambiguated by normal balance sign and Source co-occurrence.
    ledger_rows = [
        # 1. Opening balances establishing normal debit/credit sides
        [
            "GJ-2025-0000001", "1", "JEL-00000001", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 1010 Operating Checking", "100000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000001", "2", "JEL-00000002", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 1350 Raw Materials on Hand", "30000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000001", "3", "JEL-00000003", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 1510 Plant Machinery", "80000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000001", "4", "JEL-00000004", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 1590 Accum Depr - Machinery", "", "10000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000001", "5", "JEL-00000005", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 2500 Senior Bank Note", "", "50000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000001", "6", "JEL-00000006", "JEL-00000001", "01/01/2025",
            "General", "OPEN-1", "Opening balances",
            "Source account 3100 Common Stock", "", "150000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        # 2. Sales entry with cryptic tax account 9040 (smaller credit leg on Sales -> TAX_PAYABLE)
        [
            "GJ-2025-0000002", "1", "JEL-00000007", "JEL-00000007", "01/05/2025",
            "Sales", "S-1", "Client A inv S-1",
            "Source account 1200 Trade Debtors", "10800.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000002", "2", "JEL-00000008", "JEL-00000007", "01/05/2025",
            "Sales", "S-1", "Client A inv S-1",
            "Source account 4100 Subscription Income", "", "10000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000002", "3", "JEL-00000009", "JEL-00000007", "01/05/2025",
            "Sales", "S-1", "Client A inv S-1",
            "Source account 9040 Statutory Levy", "", "800.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        # 3. Cash receipt into cryptic 9010 clearing/bank account
        [
            "GJ-2025-0000003", "1", "JEL-00000010", "JEL-00000010", "01/06/2025",
            "Cash Receipts", "CR-1", "Cust rcpt - Client A inv S-1",
            "Source account 9010 Treasury Sweep", "10800.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000003", "2", "JEL-00000011", "JEL-00000010", "01/06/2025",
            "Cash Receipts", "CR-1", "Cust rcpt - Client A inv S-1",
            "Source account 1200 Trade Debtors", "", "10800.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        # 4. AP entry crediting cryptic 9030 subledger + normal 2000
        [
            "GJ-2025-0000004", "1", "JEL-00000012", "JEL-00000012", "01/07/2025",
            "Accounts Payable", "AP-1", "Vendor B inv AP-1",
            "Source account 6400 Cloud Hosting", "3000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000004", "2", "JEL-00000013", "JEL-00000012", "01/07/2025",
            "Accounts Payable", "AP-1", "Vendor B inv AP-1",
            "Source account 9030 Subledger Z", "", "3000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        # 5. Cash Disbursement debiting 9030 and crediting 9010 (partial payment so 9030 stays credit-normal, 9010 debit-normal)
        [
            "GJ-2025-0000005", "1", "JEL-00000014", "JEL-00000014", "01/08/2025",
            "Cash Disbursements", "PAY-1", "AP pymt - Vendor B inv AP-1",
            "Source account 9030 Subledger Z", "1000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000005", "2", "JEL-00000015", "JEL-00000014", "01/08/2025",
            "Cash Disbursements", "PAY-1", "AP pymt - Vendor B inv AP-1",
            "Source account 9010 Treasury Sweep", "", "1000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        # 6. Inventory COGS relief + Payroll + Interest income vs Interest expense + Bank charges + Stock count variance
        [
            "GJ-2025-0000006", "1", "JEL-00000016", "JEL-00000016", "01/09/2025",
            "Inventory", "DN-1", "Cost relief",
            "Source account 5100 Direct Fulfillment Cost", "2000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000006", "2", "JEL-00000017", "JEL-00000016", "01/09/2025",
            "Inventory", "DN-1", "Cost relief",
            "Source account 1350 Raw Materials on Hand", "", "2000.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000007", "1", "JEL-00000018", "JEL-00000018", "01/10/2025",
            "Payroll", "PR-1", "Monthly payroll",
            "Source account 6100 Staff Compensation", "8000.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000007", "2", "JEL-00000019", "JEL-00000018", "01/10/2025",
            "Payroll", "PR-1", "Monthly payroll",
            "Source account 2200 VAT Liability", "", "1500.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000007", "3", "JEL-00000020", "JEL-00000018", "01/10/2025",
            "Payroll", "PR-1", "Monthly payroll",
            "Source account 1010 Operating Checking", "", "6500.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000008", "1", "JEL-00000021", "JEL-00000021", "01/11/2025",
            "Bank", "BK-1", "Bank interest and fees",
            "Source account 1010 Operating Checking", "250.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000008", "2", "JEL-00000022", "JEL-00000021", "01/11/2025",
            "Bank", "BK-1", "Bank interest and fees",
            "Source account 6050 Bank Charges", "50.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000008", "3", "JEL-00000023", "JEL-00000021", "01/11/2025",
            "Bank", "BK-1", "Bank interest and fees",
            "Source account 4900 Interest", "", "300.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000009", "1", "JEL-00000024", "JEL-00000024", "01/12/2025",
            "General", "ADJ-1", "Interest charge and stock count variance",
            "Source account 7900 Interest", "400.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000009", "2", "JEL-00000025", "JEL-00000024", "01/12/2025",
            "General", "ADJ-1", "Interest charge and stock count variance",
            "Source account 1399 Stock Count Variance", "200.00", "",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
        [
            "GJ-2025-0000009", "3", "JEL-00000026", "JEL-00000024", "01/12/2025",
            "General", "ADJ-1", "Interest charge and stock count variance",
            "Source account 2000 Trade Creditors", "", "600.00",
            "SYSTEM", "", "posted", "Nova Corp", "NC01", "", "",
        ],
    ]
    _write_ledger(ephemeral_pg_config.ledger_path, ledger_rows)

    rdir = ephemeral_pg_config.records_dir
    _write_text(
        rdir / "index.csv",
        "path,kind,subject ids,title\r\nchart_of_accounts/all.csv,chart_of_accounts,all,Chart of accounts\r\n",
    )
    _write_text(
        rdir / "chart_of_accounts/all.csv",
        (
            "Record,Chart of accounts\r\n\r\n"
            "Account,Name\r\n"
            "1010,Operating Checking\r\n"
            "1200,Trade Debtors\r\n"
            "1350,Raw Materials on Hand\r\n"
            "1399,Stock Count Variance\r\n"
            "1510,Plant Machinery\r\n"
            "1590,Accum Depr - Machinery\r\n"
            "2000,Trade Creditors\r\n"
            "2200,VAT Liability\r\n"
            "2500,Senior Bank Note\r\n"
            "3100,Common Stock\r\n"
            "4100,Subscription Income\r\n"
            "4900,Interest\r\n"
            "5100,Direct Fulfillment Cost\r\n"
            "6050,Bank Charges\r\n"
            "6100,Staff Compensation\r\n"
            "6400,Cloud Hosting\r\n"
            "7900,Interest\r\n"
            "9010,Treasury Sweep\r\n"
            "9030,Subledger Z\r\n"
            "9040,Statutory Levy\r\n"
        ),
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine.ingest()

    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        archetypes = dict(
            conn.execute("SELECT account_code, archetype FROM accounts").fetchall()
        )

    assert archetypes["1010"] == "CASH"
    assert archetypes["1200"] == "AR"
    assert archetypes["1350"] == "INVENTORY"
    assert archetypes["1399"] == "OPEX"  # variance is NOT balance-sheet INVENTORY
    assert archetypes["1510"] == "FIXED_ASSET"
    assert archetypes["1590"] == "ACCUM_DEPR"
    assert archetypes["2000"] == "AP"
    assert archetypes["2200"] == "TAX_PAYABLE"
    assert archetypes["2500"] == "DEBT"
    assert archetypes["3100"] == "EQUITY"
    assert archetypes["4100"] == "REVENUE"
    assert archetypes["4900"] == "REVENUE"  # credit-normal "Interest" -> REVENUE
    assert archetypes["5100"] == "COGS"
    assert archetypes["6050"] == "OPEX"  # bank charges is NOT CASH
    assert archetypes["6100"] == "PAYROLL"
    assert archetypes["6400"] == "OPEX"
    assert archetypes["7900"] == "OPEX"  # debit-normal "Interest" -> OPEX
    assert archetypes["9010"] == "CASH"  # inferred from Cash Receipts + Cash Disbursements
    assert archetypes["9030"] == "AP"  # inferred from AP credit + Cash Disbursements debit
    assert archetypes["9040"] == "TAX_PAYABLE"  # inferred as smaller Sales credit leg


@pytest.mark.parametrize(
    ("occupied_roles", "baseline_role"),
    [("", "staff"), ("staff,Paying Agent,Unlimited,all\n", "staff_2")],
)
def test_unmapped_titles_autoseed_non_approving_role(
    ephemeral_pg_config: AppConfig, occupied_roles: str, baseline_role: str,
) -> None:
    assert ephemeral_pg_config.ledger_path is not None
    assert ephemeral_pg_config.records_dir is not None
    _write_ledger(ephemeral_pg_config.ledger_path, _minimal_balanced_ledger_rows())

    rdir = ephemeral_pg_config.records_dir
    _write_text(
        rdir / "index.csv",
        (
            "path,kind,subject ids,title\r\n"
            "authority_matrix/all.csv,authority_matrix,all,Authority matrix\r\n"
            "company/staff-directory.csv,company,,Staff directory\r\n"
        ),
    )
    # An approving staff role must not become the fallback for unmapped titles.
    _write_text(
        rdir / "authority_matrix/all.csv",
        (
            "Role,Title,Approval limit,Scope\n"
            "ceo,Chief Executive Officer,Unlimited,all\n"
            "mgr,Operations Lead,25000.00,own function\n"
            + occupied_roles
        ),
    )
    _write_text(
        rdir / "company/staff-directory.csv",
        (
            "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
            "p-00001,100001,Alice Chief,Chief Executive Officer,Exec,HQ,-\n"
            "p-00002,100002,Sam Machinist,CNC Machinist,Shop,Plant 1,p-00001\n"
        ),
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine.ingest()

    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        row = conn.execute(
            """
            SELECT s.role_code, al.approval_limit_cents, al.is_unlimited
            FROM staff s
            JOIN authority_limits al USING (role_code)
            WHERE s.person_id = 'p-00002'
            """
        ).fetchone()
        assert row is not None
        assert row[0] == baseline_role
        assert row[1] == 0
        assert row[2] is False


def test_practice_dataset_offline_smoke_ingest(
    ephemeral_pg_config: AppConfig,
) -> None:
    if not (PRACTICE_DATA_DIR / "ledger.csv").is_file() or not (
        PRACTICE_DATA_DIR / "records" / "index.csv"
    ).is_file():
        pytest.skip("data/practice/ dataset files not available locally")

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    t0 = time.monotonic()
    report = engine.ingest(
        ledger_path=PRACTICE_DATA_DIR / "ledger.csv",
        records_dir=PRACTICE_DATA_DIR / "records",
        reset_schema=True,
    )
    elapsed = time.monotonic() - t0

    assert elapsed < 180.0, f"Practice ingest took {elapsed:.1f}s (expected < 180s)"
    assert report.journal_entries_loaded == 45_165
    assert report.journal_lines_loaded == 107_930
    assert report.records_loaded == 87
    assert len(report.dynamic_tables_created) == 35
    assert report.company_documents_loaded == 52

    sanity = engine.run_sanity()
    checks_by_code = {c.code: c for c in sanity.checks}
    assert checks_by_code["COLUMN_SHAPE"].passed is True
    assert checks_by_code["VALID_DATES"].passed is True
    assert checks_by_code["DOUBLE_ENTRY_BALANCE"].passed is True
    assert checks_by_code["ENTRY_ID_SEQUENCE"].passed is True
    assert checks_by_code["LINE_ID_SEQUENCE"].passed is True
    assert checks_by_code["OPENING_BALANCE_REPEATS"].details["opening_entries_count"] == 1
    assert checks_by_code["MULTI_YEAR_PL_CUTOFF"].passed is True
    assert checks_by_code["MULTI_YEAR_PL_CUTOFF"].details["cutoff_mode"] == "unclosed_carryforward"

    status = engine.get_status()
    assert status.schema_exists is True
    assert status.journal_entries_count == 45_165
    assert status.journal_lines_count == 107_930
    assert status.dynamic_tables_count == 35
    assert status.company_documents_count == 52

    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(
                sql.Identifier(ephemeral_pg_config.dataset)
            )
        )
        # Canonical master counts & invariants (23 explicit roles + synthetic fallback role)
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone() == (40,)
        assert conn.execute("SELECT COUNT(*) FROM authority_limits").fetchone() == (24,)
        assert conn.execute("SELECT COUNT(*) FROM access_rights").fetchone() == (85,)
        assert conn.execute("SELECT COUNT(*) FROM staff").fetchone() == (350,)
        assert conn.execute("SELECT COUNT(*) FROM staff WHERE role_code IS NULL").fetchone() == (0,)
        assert conn.execute("SELECT COUNT(*) FROM staff WHERE manager_person_id IS NOT NULL").fetchone() == (349,)
        assert conn.execute("SELECT COUNT(*) FROM suppliers").fetchone() == (250,)
        assert conn.execute("SELECT COUNT(*) FROM customers").fetchone() == (666,)
        assert conn.execute("SELECT COUNT(*) FROM delegations").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM disclosures").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM opening_items").fetchone()[0] > 0

        # Trial balance: all 14 periods present, ZERO summary footer rows leaked
        tb_periods = conn.execute(
            "SELECT COUNT(DISTINCT period) FROM trial_balance_lines"
        ).fetchone()
        assert tb_periods == (14,)
        tb_footers = conn.execute(
            """
            SELECT COUNT(*) FROM trial_balance_lines
            WHERE LOWER(account_label) LIKE 'total%'
               OR LOWER(account_label) LIKE 'net of closing%'
            """
        ).fetchone()
        assert tb_footers == (0,)

        # Also verify dynamic rec_trial_balance_2025_01 excluded the 3rd footer row
        dyn_tb_footers = conn.execute(
            """
            SELECT COUNT(*) FROM rec_trial_balance_2025_01
            WHERE LOWER(account) LIKE 'total%'
               OR LOWER(account) LIKE 'net of closing%'
            """
        ).fetchone()
        assert dyn_tb_footers == (0,)

        # Semantic archetypes across all 40 Anron accounts
        archetypes = dict(
            conn.execute("SELECT account_code, archetype FROM accounts").fetchall()
        )
        assert len(set(archetypes.values())) == 13
        assert archetypes["CASH 001"] == "CASH"
        assert archetypes["CASH 002"] == "CASH"
        assert archetypes["AR 001"] == "AR"
        assert archetypes["AP 001"] == "AP"
        assert archetypes["SERVICE REVENUE 001"] == "REVENUE"
        assert archetypes["INTEREST 001"] == "REVENUE"
        assert archetypes["INTEREST EXPENSE 001"] == "OPEX"
        assert archetypes["COGS 001"] == "COGS"
        assert archetypes["INVENTORY 001"] == "INVENTORY"
        assert archetypes["INVENTORY ADJ 001"] == "OPEX"
        assert archetypes["BANK FEES 001"] == "OPEX"
        assert archetypes["FIXED ASSET 001"] == "FIXED_ASSET"
        assert archetypes["ACCUM DEPR 001"] == "ACCUM_DEPR"
        assert archetypes["LOAN 001"] == "DEBT"
        assert archetypes["CAPITAL 001"] == "EQUITY"
        assert archetypes["SALES TAX 001"] == "TAX_PAYABLE"
        assert archetypes["WH PAYABLE 001"] == "TAX_PAYABLE"
        assert archetypes["WAGES 001"] == "PAYROLL"
        assert archetypes["PAYROLL TAX 001"] == "PAYROLL"

        # Verify company_documents FTS works on real practice policies/resolutions
        fts_res = conn.execute(
            """
            SELECT COUNT(*) FROM company_documents
            WHERE search_tsv @@ websearch_to_tsquery('english', 'delegation authority')
            """
        ).fetchone()
        assert fts_res is not None and fts_res[0] >= 1


def test_read_record_csv_does_not_split_quoted_multiline_blank_lines(tmp_path: Path) -> None:
    from cortea.records import read_record_csv

    csv_file = tmp_path / "notes.csv"
    csv_file.write_text(
        'Name,Notes\nAlice,"First paragraph\n\nSecond paragraph"\nBob,"Single line"\n',
        encoding="utf-8",
    )
    preamble, headers, rows = read_record_csv(csv_file)
    assert preamble == {}
    assert headers == ["Name", "Notes"]
    assert len(rows) == 2
    assert rows[0] == ["Alice", "First paragraph\n\nSecond paragraph"]
    assert rows[1] == ["Bob", "Single line"]


def test_records_ingest_rejects_manifest_path_traversal_and_outside_symlink(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    outside = tmp_path / "secret.html"
    outside.write_text("<html><h1>Top Secret</h1></html>", encoding="utf-8")

    # 1. Parent directory traversal via ../
    records_dir = tmp_path / "rec_traversal"
    records_dir.mkdir()
    (records_dir / "index.csv").write_text(
        "path,kind,subject ids,title\n../secret.html,policy,,Secret\n",
        encoding="utf-8",
    )
    assert ephemeral_pg_config.ledger_path is not None
    with ephemeral_pg_config.ledger_path.parent.mkdir(parents=True, exist_ok=True) or open(
        ephemeral_pg_config.ledger_path, "w", encoding="utf-8", newline=""
    ) as fh:
        csv.writer(fh).writerow(LEDGER_HEADER)

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    with pytest.raises(ValueError, match="escapes records directory"):
        engine.ingest(ledger_path=ephemeral_pg_config.ledger_path, records_dir=records_dir)

    # 2. Symlink inside records_dir pointing outside
    records_sym = tmp_path / "rec_symlink"
    records_sym.mkdir()
    (records_sym / "link.html").symlink_to(outside)
    (records_sym / "index.csv").write_text(
        "path,kind,subject ids,title\nlink.html,policy,,Linked Secret\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="escapes records directory"):
        engine.ingest(ledger_path=ephemeral_pg_config.ledger_path, records_dir=records_sym)


def test_records_authority_fallback_parenthesized_pid_and_qualified_index_drop(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    from cortea import db as cortea_db
    from cortea import records as cortea_records

    records_dir = tmp_path / "rec_edge"
    records_dir.mkdir()
    (records_dir / "index.csv").write_text(
        "path,kind,subject ids,title\n"
        "auth.csv,authority_matrix,,Authority Matrix\n"
        "staff.csv,staff,,Staff\n"
        "delegations.csv,delegations,,Delegations\n",
        encoding="utf-8",
    )
    # Authority matrix defines `staff` with a positive $5,000 limit and NO zero-limit role
    (records_dir / "auth.csv").write_text(
        "Role,Title,Approval limit,Scope\n"
        "staff,Staff Buyer,5000.00,procurement\n",
        encoding="utf-8",
    )
    # Staff directory has lowercase p-00001 / p-00002; manager ref uses uppercase P-00001
    # Also includes a blank title row to verify QUOTE_NOTNULL empty-string handling
    (records_dir / "staff.csv").write_text(
        "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
        "p-00001,1001,Bob Boss,Staff Buyer,Ops,HQ,-\n"
        "p-00002,1002,Alice Clerk,Warehouse Clerk,Ops,HQ,Bob Boss (P-00001)\n"
        "p-00003,1003,No Title,,Ops,HQ,Bob Boss (P-00001)\n",
        encoding="utf-8",
    )
    (records_dir / "delegations.csv").write_text(
        "From,To,Valid from,Valid to,Scope\n"
        "Bob Boss (P-00001),Alice Clerk (P-00002),2025-01-01,2025-12-31,procurement\n",
        encoding="utf-8",
    )

    fallback_schema = f"test_{uuid.uuid4().hex[:12]}"
    try:
        with _raw_pg_connect(ephemeral_pg_config) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(fallback_schema)))
            conn.execute(
                sql.SQL("CREATE TABLE {}.dummy_docs (search_tsv TSVECTOR)").format(
                    sql.Identifier(fallback_schema)
                )
            )
            conn.execute(
                sql.SQL(
                    "CREATE INDEX idx_company_documents_tsv ON {}.dummy_docs USING GIN (search_tsv)"
                ).format(sql.Identifier(fallback_schema))
            )
            cortea_db.ensure_schema(conn, ephemeral_pg_config.dataset)
            conn.execute(
                sql.SQL("SET search_path TO {}, {}").format(
                    sql.Identifier(ephemeral_pg_config.dataset),
                    sql.Identifier(fallback_schema),
                )
            )
            cortea_records.ingest_records(conn, ephemeral_pg_config.dataset, records_dir)
            conn.commit()

            # 1. Fallback schema index must NOT have been dropped
            fallback_idx = conn.execute(
                "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND indexname = 'idx_company_documents_tsv'",
                (fallback_schema,),
            ).fetchone()
            assert fallback_idx is not None

            # 2. Staff buyer keeps `staff` ($5,000); unmapped titles get a $0 non-approving role
            staff_roles = {
                r[0]: (r[1], r[2], r[3], r[4])
                for r in conn.execute(
                    """
                    SELECT s.person_id, s.role_code, a.approval_limit_cents, s.manager_person_id, s.title
                    FROM staff s
                    JOIN authority_limits a ON a.role_code = s.role_code
                    """
                ).fetchall()
            }
            assert staff_roles["p-00001"] == ("staff", 500000, None, "Staff Buyer")
            assert staff_roles["p-00002"][0] != "staff"
            assert staff_roles["p-00002"][1] == 0
            assert staff_roles["p-00002"][2] == "p-00001"
            assert staff_roles["p-00003"][1] == 0
            assert staff_roles["p-00003"][2] == "p-00001"
            assert staff_roles["p-00003"][3] == ""

            # 3. Delegation stored canonical lowercase person_ids
            del_row = conn.execute(
                "SELECT from_person_id, to_person_id FROM delegations"
            ).fetchone()
            assert del_row == ("p-00001", "p-00002")
    finally:
        with _raw_pg_connect(ephemeral_pg_config) as conn:
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(fallback_schema))
            )
            conn.commit()




