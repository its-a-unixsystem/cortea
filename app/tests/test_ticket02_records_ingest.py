"""Integration tests for Ticket 02: Schema-adaptive Company Records ingest & master normalization."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from psycopg import sql

from cortea import db
from cortea import records as cortea_records
from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import IngestReport
from helpers import (
    LedgerBuilder,
    build_minimal_pdf,
    cli_json,
    ephemeral_schema_ctx,
    minimal_balanced_ledger_rows,
    resolve_env_path,
    write_ledger,
    write_records,
)


def _rich_synthetic_ledger_rows() -> list[list[str]]:
    """9 balanced entries covering all 20 non-Anron accounts plus supplier/customer matches."""
    b = LedgerBuilder(start_line_id=1, company=("Nova Corp", "NC01"))
    b.add(1, [
        ("1010 Operating Checking", "100000.00", ""), ("1350 Raw Materials on Hand", "30000.00", ""),
        ("1510 Plant Machinery", "80000.00", ""), ("1590 Accum Depr - Machinery", "", "10000.00"),
        ("2500 Senior Bank Note", "", "50000.00"), ("3100 Common Stock", "", "150000.00"),
    ], date="01/01/2025", doc="OPEN-1", memo="Opening balances")
    b.add(2, [
        ("1200 Trade Debtors", "10800.00", ""), ("4100 Subscription Income", "", "10000.00"),
        ("9040 Statutory Levy", "", "800.00"),
    ], date="01/05/2025", source="Sales", doc="SINV-10", memo="Orion Orbital Corp inv SINV-10")
    b.add(3, [("9010 Treasury Sweep", "10800.00", ""), ("1200 Trade Debtors", "", "10800.00")],
          date="01/06/2025", source="Cash Receipts", doc="CR-1", memo="Cust rcpt - Orion Orbital Corp inv SINV-10")
    b.add(4, [("6400 Cloud Hosting", "3000.00", ""), ("9030 Subledger Z", "", "3000.00")],
          date="01/07/2025", source="Accounts Payable", doc="INV-8001", memo="Helios Components Ltd inv INV-8001",
          preparer=("Cara Clerk", "p-00003"), approver=("Bob Controller", "p-00002"))
    b.add(5, [("9030 Subledger Z", "1000.00", ""), ("9010 Treasury Sweep", "", "1000.00")],
          date="01/08/2025", source="Cash Disbursements", doc="PAY-1", memo="AP pymt - Helios Components Ltd inv INV-8001")
    b.add(6, [("5100 Direct Fulfillment Cost", "2000.00", ""), ("1350 Raw Materials on Hand", "", "2000.00")],
          date="01/09/2025", source="Inventory", doc="DN-1", memo="Cost relief")
    b.add(7, [
        ("6100 Staff Compensation", "8000.00", ""), ("2200 VAT Liability", "", "1500.00"),
        ("1010 Operating Checking", "", "6500.00"),
    ], date="01/10/2025", source="Payroll", doc="PR-1", memo="Monthly payroll")
    b.add(8, [
        ("1010 Operating Checking", "250.00", ""), ("6050 Bank Charges", "50.00", ""), ("4900 Interest", "", "300.00"),
    ], date="01/11/2025", source="Bank", doc="BK-1", memo="Bank interest and fees")
    b.add(9, [
        ("7900 Interest", "400.00", ""), ("1399 Stock Count Variance", "200.00", ""), ("2000 Trade Creditors", "", "600.00"),
    ], date="01/12/2025", source="General", doc="ADJ-1", memo="Interest charge and stock count variance")
    return b.rows


_COVENANT_HTML = (
    "<!doctype html><html><head><title>Covenant Certificate RCF-99</title>"
    "<style>.hidden-css-token { color: red; }</style><script>var hiddenScriptToken = 123;</script></head>"
    "<body><svg><text>HiddenSvgToken</text></svg><div class='date'>2025-04-15</div>"
    "<div class='subject'>Covenant compliance certificate</div>"
    "<div class='metabar'><div><div class='lb'>Facility</div><div class='vl'>RCF-99</div></div>"
    "<div><div class='lb'>Quarter</div><div class='vl'>2025-Q1</div></div></div>"
    "<table class='kv'><tr><th>Certified by</th><td>Dana K. Sterling (p-00042)</td></tr>"
    "<tr><th>Covenants complied with</th><td>Yes</td></tr></table>"
    "<section class='sec'><h3>Basis</h3><p>Computed from unaudited quarterly financials.</p></section>"
    "<table class='lines'><thead><tr><th>Covenant</th><th>Required</th><th>Reported</th></tr></thead>"
    "<tbody><tr><td>Leverage</td><td>at most 3.5</td><td>1.85</td></tr>"
    "<tr><td>Interest cover</td><td>at least 4.0</td><td>7.20</td></tr></tbody></table>"
    "<div class='signoff'><div class='sig'><div class='sig-name'>Dana K. Sterling</div>"
    "<div class='sig-role'>Chief Financial Officer</div></div></div></body></html>"
)


@pytest.fixture(scope="module")
def rich_records_dataset(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[InvestigationEngine, IngestReport]]:
    """Single module-scoped ingest exercising dynamic CSVs, HTML/PDF docs, masters & archetypes."""
    root = tmp_path_factory.mktemp("ticket02_rich")
    with ephemeral_schema_ctx(pg_base_config, root) as cfg:
        assert cfg.ledger_path is not None and cfg.records_dir is not None
        write_ledger(cfg.ledger_path, _rich_synthetic_ledger_rows())

        auth_csv = (
            "Record,Authority matrix\r\n\r\nRole,Title,Approval limit,Scope\r\n"
            "ceo,Chief Executive Officer,Unlimited,all\r\n"
            "controller,Financial Controller,100000.00,own function\r\n"
            "ap,AP Clerk,0.00,own function\r\nstaff,General Staff,0.00,none\r\n"
        )
        access_csv = (
            "Record,Access rights\r\n\r\nRole,Title,Right\r\n"
            "ap,AP Clerk,enter supplier invoices\r\ncontroller,Financial Controller,post manual journals\r\n"
        )
        write_records(
            cfg.records_dir,
            [
                ("custom_rebates/2025-Q1.csv", "custom_rebates", "2025-Q1", "Dealer rebate schedule",
                 ("Record,Dealer rebate schedule\r\nProgram,Gold Tier 2025\r\nQuarter,2025-Q1\r\n\r\n"
                  "Dealer Code,Rebate Amount,Journal entry\r\n"
                  "DLR-01,1250.50,GJ-2025-0000001\r\nDLR-02,750.00,GJ-2025-0000001\r\n")),
                ("flat_schedule/no-preamble.csv", "flat_schedule", "FLAT-1", "Header-on-line-1 schedule",
                 "Contract ID,Vendor Name,Monthly Fee\nCTR-100,Orbit Logistics,4500.00\n"),
                ("trial_balance/2025-01.csv", "trial_balance", "2025-01", "Trial balance",
                 ("Record,Trial balance\r\nPeriod,2025-01\r\nPeriod,2025-01\r\nBasis,general ledger\r\n\r\n"
                  "Account,Opening balance,Debits,Credits,Closing balance\r\n"
                  "1010 Operating Checking,50000.00,1000.00,500.00,50500.00\r\n"
                  "3100 Common Stock,-50000.00,0.00,500.00,-50500.00\r\n"
                  "Total debits,1000.00\r\nTotal credits,1000.00\r\nNet of closing balances,0.00\r\n")),
                ("chart_of_accounts/all.csv", "chart_of_accounts", "all", "Chart of accounts",
                 ("Record,Chart of accounts\r\n\r\nAccount,Name\r\n"
                  "1010,Operating Checking\r\n1200,Trade Debtors\r\n1350,Raw Materials on Hand\r\n"
                  "1399,Stock Count Variance\r\n1510,Plant Machinery\r\n1590,Accum Depr - Machinery\r\n"
                  "2000,Trade Creditors\r\n2200,VAT Liability\r\n2500,Senior Bank Note\r\n"
                  "3100,Common Stock\r\n4100,Subscription Income\r\n4900,Interest\r\n"
                  "5100,Direct Fulfillment Cost\r\n6050,Bank Charges\r\n6100,Staff Compensation\r\n"
                  "6400,Cloud Hosting\r\n7900,Interest\r\n9010,Treasury Sweep\r\n"
                  "9030,Subledger Z\r\n9040,Statutory Levy\r\n")),
                ("authority_matrix/all.csv", "authority_matrix", "all", "Authority matrix", auth_csv),
                ("company/authority-matrix.csv", "company", "", "Authority matrix copy", auth_csv),
                ("access_rights/all.csv", "access_rights", "all", "Access rights", access_csv),
                ("company/access-rights.csv", "company", "", "Access rights copy", access_csv),
                ("company/staff-directory.csv", "company", "", "Staff directory",
                 ("Record,Staff directory\r\n\r\nPerson ID,Employee no,Name,Title,Department,Site,Manager\r\n"
                  "p-00001,100001,Alice Chief,Chief Executive Officer,Exec,HQ,-\r\n"
                  "p-00002,100002,Bob Controller,Financial Controller,Finance,HQ,p-00001\r\n"
                  "p-00003,100003,Cara Clerk,AP Clerk,Finance,HQ,Bob Controller (p-00002)\r\n"
                  "p-00004,100004,Dan Welder,Cryogenics Operator,Plant,Bay 2,100002\r\n"
                  "p-00005,100005,Eve Tech,Quantum Technician,Plant,Bay 2,Bob Controller\r\n")),
                ("company/supplier-list.csv", "company", "", "Supplier list",
                 ("Record,Supplier list\r\n\r\nSupplier ID,Name,Category,City\r\n"
                  "supplier-00001,Helios Components Ltd,Hardware,Austin\r\n")),
                ("company/customer-list.csv", "company", "", "Customer list",
                 ("Record,Customer list\r\n\r\nCustomer ID,Name,City\r\n"
                  "customer-00001,Orion Orbital Corp,Denver\r\n")),
                ("delegations/all.csv", "delegations", "all", "Delegations",
                 ("Record,Delegations\r\n\r\nFrom,To,Valid from,Valid to,Scope\r\n"
                  "Bob Controller (p-00002),p-00003,2025-01-28,2025-01-31,period-end close\r\n"
                  "100001,Bob Controller,2025-02-01,2025-02-10,standing journal approval\r\n")),
                ("disclosures/all.csv", "disclosures", "all", "Disclosures",
                 ("Record,Disclosures\r\n\r\nFiled on,Employee,Supplier,Supplier ID,Nature\r\n"
                  "2024-11-10,Dan Welder (p-00004),Helios Components Ltd,supplier-00001,relative owns supplier\r\n"
                  "2024-12-01,100005,-,-,sibling works at Nevley Agency\r\n")),
                ("opening_items/all.csv", "opening_items", "all", "Opening items",
                 ("Record,Opening items\r\n\r\nType,Party,Document,Document date,Amount,Settled by\r\n"
                  "receivable,Orion Orbital Corp (customer-00001),SINV-01,2024-12-15,1234.56,GJ-2025-0000002\r\n"
                  "payable,Helios Components Ltd (supplier-00001),INV-01,2024-12-20,789.01,-\r\n")),
                ("covenant_certificate/RCF-99-Q1.html", "covenant_certificate", "RCF-99|2025-Q1",
                 "Covenant compliance certificate", _COVENANT_HTML),
                ("policy/POL-TRAVEL.pdf", "policy", "POL-TRAVEL", "Corporate travel reimbursement policy",
                 build_minimal_pdf([
                     "Corporate travel reimbursement policy", "Policy: POL-TRAVEL",
                     "Effective: 2025-01-01", "Receipts are required for all meals exceeding 75 USD.",
                 ])),
            ],
            crlf=True,
        )
        eng = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
        yield eng, eng.ingest()


def test_dynamic_csv_preambles_crlf_tb_footers_and_cli_status(
    rich_records_dataset: tuple[InvestigationEngine, IngestReport],
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine, report = rich_records_dataset
    cfg = engine.config
    assert (report.records_loaded, report.company_documents_loaded, len(report.dynamic_tables_created)) == (16, 2, 14)
    assert {
        "rec_custom_rebates_2025_q1", "rec_flat_schedule_no_preamble",
        "rec_trial_balance_2025_01", "rec_access_rights_all", "rec_company_access_rights",
    } <= set(report.dynamic_tables_created)

    status = engine.get_status()
    assert (status.dynamic_tables_count, status.company_documents_count) == (14, 2)

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        assert conn.execute(
            "SELECT dealer_code, rebate_amount, journal_entry FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code"
        ).fetchall() == [("DLR-01", "1250.50", "GJ-2025-0000001"), ("DLR-02", "750.00", "GJ-2025-0000001")]
        assert conn.execute(
            "SELECT contract_id, vendor_name, monthly_fee FROM rec_flat_schedule_no_preamble"
        ).fetchall() == [("CTR-100", "Orbit Logistics", "4500.00")]
        assert conn.execute("SELECT account FROM rec_trial_balance_2025_01 ORDER BY account").fetchall() == [
            ("1010 Operating Checking",), ("3100 Common Stock",),
        ]
        meta = {
            r[0]: r[1:]
            for r in conn.execute("SELECT table_name, kind, source_path, preamble_json FROM record_meta").fetchall()
        }
        assert meta["rec_custom_rebates_2025_q1"][:2] == ("custom_rebates", "custom_rebates/2025-Q1.csv")
        assert meta["rec_custom_rebates_2025_q1"][2]["Program"] == "Gold Tier 2025"
        assert meta["rec_flat_schedule_no_preamble"][2] == {}
        assert meta["rec_trial_balance_2025_01"][2]["Period"] == "2025-01"

    payload = cli_json(capsys, ["--dataset", cfg.dataset, "--env-file", str(resolve_env_path()), "--json", "status"])
    assert (payload["ok"], payload["data"]["dynamic_tables_count"], payload["data"]["company_documents_count"]) == (
        True, 14, 2,
    )


def test_html_and_pdf_extraction_into_company_documents_with_gin_fts(
    rich_records_dataset: tuple[InvestigationEngine, IngestReport],
) -> None:
    engine, _ = rich_records_dataset
    cfg = engine.config
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        html_row = conn.execute(
            "SELECT doc_kind, subject_ids, title, kv_json, tables_json, raw_text "
            "FROM company_documents WHERE doc_path = 'covenant_certificate/RCF-99-Q1.html'"
        ).fetchone()
        assert html_row is not None
        doc_kind, subj, title, kv, tables, raw_text = html_row
        assert (doc_kind, subj, title) == ("covenant_certificate", "RCF-99|2025-Q1", "Covenant compliance certificate")
        assert (kv["Facility"], kv["Certified by"], kv["Document date"]) == (
            "RCF-99", "Dana K. Sterling (p-00042)", "2025-04-15",
        )
        assert tables[0][0] == {"Covenant": "Leverage", "Required": "at most 3.5", "Reported": "1.85"}
        assert all(tok not in raw_text for tok in ("hidden-css-token", "hiddenScriptToken", "HiddenSvgToken"))

        pdf_row = conn.execute(
            "SELECT doc_kind, subject_ids, title, kv_json, raw_text "
            "FROM company_documents WHERE doc_path = 'policy/POL-TRAVEL.pdf'"
        ).fetchone()
        assert pdf_row is not None and pdf_row[:3] == ("policy", "POL-TRAVEL", "Corporate travel reimbursement policy")
        assert pdf_row[3].get("Policy") == "POL-TRAVEL" and "75 USD" in pdf_row[4]
        assert conn.execute(
            "SELECT doc_path FROM company_documents "
            "WHERE search_tsv @@ websearch_to_tsquery('english', 'reimbursement meals')"
        ).fetchall() == [("policy/POL-TRAVEL.pdf",)]
        gin_idx = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = 'company_documents'",
            (cfg.dataset,),
        ).fetchall()
        assert any("using gin" in d.lower() and "search_tsv" in d for (d,) in gin_idx)


def test_canonical_masters_dedup_actor_resolution_and_semantic_archetypes(
    rich_records_dataset: tuple[InvestigationEngine, IngestReport],
) -> None:
    engine, _ = rich_records_dataset
    cfg = engine.config
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        assert conn.execute(
            "SELECT (SELECT COUNT(*) FROM authority_limits), (SELECT COUNT(*) FROM access_rights), "
            "(SELECT COUNT(*) FROM accounts), (SELECT COUNT(*) FROM suppliers), (SELECT COUNT(*) FROM customers)"
        ).fetchone() == (5, 2, 20, 1, 1)

        assert {
            r[0]: r[1:]
            for r in conn.execute("SELECT person_id, role_code, manager_person_id, manager_raw FROM staff").fetchall()
        } == {
            "p-00001": ("ceo", None, None),
            "p-00002": ("controller", "p-00001", "p-00001"),
            "p-00003": ("ap", "p-00002", "Bob Controller (p-00002)"),
            "p-00004": ("staff_2", "p-00002", "100002"),
            "p-00005": ("staff_2", "p-00002", "Bob Controller"),
        }
        assert conn.execute(
            "SELECT from_person_id, from_name, to_person_id, to_name, scope FROM delegations ORDER BY delegation_id"
        ).fetchall() == [
            ("p-00002", "Bob Controller", "p-00003", "Cara Clerk", "period-end close"),
            ("p-00001", "Alice Chief", "p-00002", "Bob Controller", "standing journal approval"),
        ]
        assert conn.execute(
            "SELECT person_id, employee_name, supplier_name, supplier_id FROM disclosures ORDER BY disclosure_id"
        ).fetchall() == [
            ("p-00004", "Dan Welder", "Helios Components Ltd", "supplier-00001"),
            ("p-00005", "Eve Tech", None, None),
        ]
        assert conn.execute(
            "SELECT item_type, party_name, party_id, amount_cents, settled_by_entry FROM opening_items ORDER BY id"
        ).fetchall() == [
            ("receivable", "Orion Orbital Corp", "customer-00001", 123456, "GJ-2025-0000002"),
            ("payable", "Helios Components Ltd", "supplier-00001", 78901, None),
        ]
        assert conn.execute(
            "SELECT period, account_code, opening_cents, closing_cents FROM trial_balance_lines ORDER BY account_code"
        ).fetchall() == [("2025-01", "1010", 5000000, 5050000), ("2025-01", "3100", -5000000, -5050000)]

        je_matches = dict(
            conn.execute("SELECT entry_number, (matched_supplier_id, matched_customer_id) FROM journal_entries").fetchall()
        )
        assert je_matches["GJ-2025-0000002"] == (None, "customer-00001")
        assert je_matches["GJ-2025-0000004"] == ("supplier-00001", None)

        assert dict(conn.execute("SELECT account_code, archetype FROM accounts").fetchall()) == {
            "1010": "CASH", "1200": "AR", "1350": "INVENTORY", "1399": "OPEX",
            "1510": "FIXED_ASSET", "1590": "ACCUM_DEPR", "2000": "AP", "2200": "TAX_PAYABLE",
            "2500": "DEBT", "3100": "EQUITY", "4100": "REVENUE", "4900": "REVENUE",
            "5100": "COGS", "6050": "OPEX", "6100": "PAYROLL", "6400": "OPEX",
            "7900": "OPEX", "9010": "CASH", "9030": "AP", "9040": "TAX_PAYABLE",
        }


def test_unmapped_titles_autoseed_staff_role_when_unused(ephemeral_pg_config: AppConfig) -> None:
    assert ephemeral_pg_config.ledger_path is not None and ephemeral_pg_config.records_dir is not None
    write_ledger(ephemeral_pg_config.ledger_path, minimal_balanced_ledger_rows())
    write_records(
        ephemeral_pg_config.records_dir,
        [
            ("authority_matrix/all.csv", "authority_matrix", "all", "Authority matrix",
             ("Role,Title,Approval limit,Scope\nceo,Chief Executive Officer,Unlimited,all\n"
              "mgr,Operations Lead,25000.00,own function\n")),
            ("company/staff-directory.csv", "company", "", "Staff directory",
             ("Person ID,Employee no,Name,Title,Department,Site,Manager\n"
              "p-00001,100001,Alice Chief,Chief Executive Officer,Exec,HQ,-\n"
              "p-00002,100002,Sam Machinist,CNC Machinist,Shop,Plant 1,p-00001\n")),
        ],
    )
    InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter()).ingest()
    with db.connect(ephemeral_pg_config) as conn:
        db.set_search_path(conn, ephemeral_pg_config.dataset)
        assert conn.execute(
            "SELECT s.role_code, al.approval_limit_cents, al.is_unlimited "
            "FROM staff s JOIN authority_limits al USING (role_code) WHERE s.person_id = 'p-00002'"
        ).fetchone() == ("staff", 0, False)


def test_records_ingest_rejects_manifest_path_traversal_and_outside_symlink(
    ephemeral_pg_config: AppConfig, tmp_path: Path,
) -> None:
    outside = tmp_path / "secret.html"
    outside.write_text("<html><h1>Top Secret</h1></html>", encoding="utf-8")
    assert ephemeral_pg_config.ledger_path is not None
    write_ledger(ephemeral_pg_config.ledger_path, [])
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())

    for name, rel, make_link in (("rec_traversal", "../secret.html", False), ("rec_symlink", "link.html", True)):
        rdir = tmp_path / name
        rdir.mkdir()
        if make_link:
            (rdir / rel).symlink_to(outside)
        (rdir / "index.csv").write_text(f"path,kind,subject ids,title\n{rel},policy,,Secret\n", encoding="utf-8")
        with pytest.raises(ValueError, match="escapes records directory"):
            engine.ingest(ledger_path=ephemeral_pg_config.ledger_path, records_dir=rdir)


def test_records_authority_fallback_parenthesized_pid_and_qualified_index_drop(
    ephemeral_pg_config: AppConfig, pg_base_config: AppConfig, tmp_path: Path,
) -> None:
    records_dir = write_records(
        tmp_path / "rec_edge",
        [
            ("auth.csv", "authority_matrix", "", "Authority Matrix",
             "Role,Title,Approval limit,Scope\nstaff,Staff Buyer,5000.00,procurement\n"),
            ("staff.csv", "staff", "", "Staff",
             ("Person ID,Employee no,Name,Title,Department,Site,Manager\n"
              "p-00001,1001,Bob Boss,Staff Buyer,Ops,HQ,-\n"
              "p-00002,1002,Alice Clerk,Warehouse Clerk,Ops,HQ,Bob Boss (P-00001)\n"
              "p-00003,1003,No Title,,Ops,HQ,Bob Boss (P-00001)\n")),
            ("delegations.csv", "delegations", "", "Delegations",
             ("From,To,Valid from,Valid to,Scope\n"
              "Bob Boss (P-00001),Alice Clerk (P-00002),2025-01-01,2025-12-31,procurement\n")),
        ],
    )
    with (
        ephemeral_schema_ctx(pg_base_config, tmp_path, prefix="test_fb_") as fb_cfg,
        db.connect(ephemeral_pg_config) as conn,
    ):
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(fb_cfg.dataset)))
        conn.execute(sql.SQL("CREATE TABLE {}.dummy_docs (search_tsv TSVECTOR)").format(sql.Identifier(fb_cfg.dataset)))
        conn.execute(
            sql.SQL("CREATE INDEX idx_company_documents_tsv ON {}.dummy_docs USING GIN (search_tsv)").format(
                sql.Identifier(fb_cfg.dataset)
            )
        )
        db.ensure_schema(conn, ephemeral_pg_config.dataset)
        conn.execute(
            sql.SQL("SET search_path TO {}, {}").format(
                sql.Identifier(ephemeral_pg_config.dataset), sql.Identifier(fb_cfg.dataset),
            )
        )
        cortea_records.ingest_records(conn, ephemeral_pg_config.dataset, records_dir)
        conn.commit()

        assert conn.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND indexname = 'idx_company_documents_tsv'",
            (fb_cfg.dataset,),
        ).fetchone() is not None
        staff_roles = {
            r[0]: r[1:]
            for r in conn.execute(
                "SELECT s.person_id, s.role_code, a.approval_limit_cents, s.manager_person_id, s.title "
                "FROM staff s JOIN authority_limits a ON a.role_code = s.role_code"
            ).fetchall()
        }
        assert staff_roles["p-00001"] == ("staff", 500000, None, "Staff Buyer")
        assert staff_roles["p-00002"][0] != "staff" and staff_roles["p-00002"][1:3] == (0, "p-00001")
        assert staff_roles["p-00003"][1:] == (0, "p-00001", "")
        assert conn.execute("SELECT from_person_id, to_person_id FROM delegations").fetchone() == ("p-00001", "p-00002")


def test_practice_dataset_offline_smoke_ingest(
    practice_ingested: tuple[InvestigationEngine, IngestReport, float],
) -> None:
    engine, report, elapsed = practice_ingested
    cfg = engine.config
    assert elapsed < 180.0, f"Practice ingest took {elapsed:.1f}s (expected < 180s)"
    assert (
        report.journal_entries_loaded, report.journal_lines_loaded, report.records_loaded,
        len(report.dynamic_tables_created), report.company_documents_loaded,
    ) == (45_165, 107_930, 87, 35, 52)

    checks = {c.code: c for c in engine.run_sanity().checks}
    assert all(checks[c].passed for c in (
        "COLUMN_SHAPE", "VALID_DATES", "DOUBLE_ENTRY_BALANCE",
        "ENTRY_ID_SEQUENCE", "LINE_ID_SEQUENCE", "MULTI_YEAR_PL_CUTOFF",
    ))
    assert checks["OPENING_BALANCE_REPEATS"].details["opening_entries_count"] == 1
    assert checks["MULTI_YEAR_PL_CUTOFF"].details["cutoff_mode"] == "unclosed_carryforward"

    status = engine.get_status()
    assert (
        status.schema_exists, status.journal_entries_count, status.journal_lines_count,
        status.dynamic_tables_count, status.company_documents_count,
    ) == (True, 45_165, 107_930, 35, 52)

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        counts = conn.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM accounts), (SELECT COUNT(*) FROM authority_limits), "
            "(SELECT COUNT(*) FROM access_rights), (SELECT COUNT(*) FROM staff), "
            "(SELECT COUNT(*) FROM staff WHERE role_code IS NULL), "
            "(SELECT COUNT(*) FROM staff WHERE manager_person_id IS NOT NULL), "
            "(SELECT COUNT(*) FROM suppliers), (SELECT COUNT(*) FROM customers), "
            "(SELECT COUNT(*) FROM delegations), (SELECT COUNT(*) FROM disclosures), "
            "(SELECT COUNT(*) FROM opening_items), (SELECT COUNT(DISTINCT period) FROM trial_balance_lines), "
            "(SELECT COUNT(*) FROM trial_balance_lines WHERE LOWER(account_label) LIKE 'total%' "
            "   OR LOWER(account_label) LIKE 'net of closing%'), "
            "(SELECT COUNT(*) FROM rec_trial_balance_2025_01 WHERE LOWER(account) LIKE 'total%' "
            "   OR LOWER(account) LIKE 'net of closing%'), "
            "(SELECT COUNT(*) FROM company_documents "
            " WHERE search_tsv @@ websearch_to_tsquery('english', 'delegation authority'))"
        ).fetchone()
        assert counts is not None
        assert counts[:8] == (40, 24, 85, 350, 0, 349, 250, 666)
        assert counts[8] > 0 and counts[9] > 0 and counts[10] > 0
        assert counts[11:14] == (14, 0, 0) and counts[14] >= 1

        archetypes = dict(conn.execute("SELECT account_code, archetype FROM accounts").fetchall())
        assert len(set(archetypes.values())) == 13
        for code, expected in {
            "CASH 001": "CASH", "CASH 002": "CASH", "AR 001": "AR", "AP 001": "AP",
            "SERVICE REVENUE 001": "REVENUE", "INTEREST 001": "REVENUE", "INTEREST EXPENSE 001": "OPEX",
            "COGS 001": "COGS", "INVENTORY 001": "INVENTORY", "INVENTORY ADJ 001": "OPEX",
            "BANK FEES 001": "OPEX", "FIXED ASSET 001": "FIXED_ASSET", "ACCUM DEPR 001": "ACCUM_DEPR",
            "LOAN 001": "DEBT", "CAPITAL 001": "EQUITY", "SALES TAX 001": "TAX_PAYABLE",
            "WH PAYABLE 001": "TAX_PAYABLE", "WAGES 001": "PAYROLL", "PAYROLL TAX 001": "PAYROLL",
        }.items():
            assert archetypes[code] == expected


def test_read_record_csv_does_not_split_quoted_multiline_blank_lines(tmp_path: Path) -> None:
    csv_file = tmp_path / "notes.csv"
    csv_file.write_text('Name,Notes\nAlice,"First paragraph\n\nSecond paragraph"\nBob,"Single line"\n', encoding="utf-8")
    assert cortea_records.read_record_csv(csv_file) == (
        {}, ["Name", "Notes"], [["Alice", "First paragraph\n\nSecond paragraph"], ["Bob", "Single line"]],
    )
