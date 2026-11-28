"""Integration tests for Ticket 03: Discovery Agent schema, document search & read-only SQL surface."""

from __future__ import annotations

from collections.abc import Iterator

import psycopg
import pytest

from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from helpers import (
    LedgerBuilder,
    build_minimal_pdf,
    cli_json,
    ephemeral_schema_ctx,
    resolve_env_path,
    write_ledger,
    write_records,
)


def _sample_ledger_rows() -> list[list[str]]:
    b = LedgerBuilder(start_line_id=1, company=("Helios Labs", "HL01"))
    b.add(
        1,
        [("1010 Operating Cash", "50000.00", ""), ("3100 Retained Earnings", "", "50000.00")],
        date="01/01/2025", doc="OPEN-1", memo="Opening balances carried forward",
        approver=("Alice Chief", "p-00001"),
    )
    b.add(
        2,
        [("5100 Office Expense", "1250.50", ""), ("2000 Accounts Payable", "", "1250.50")],
        date="01/15/2025", source="Accounts Payable", doc="INV-9001",
        memo="Northwind Supplies inv INV-9001",
        preparer=("Bob Clerk", "p-00002"), approver=("Alice Chief", "p-00001"),
    )
    b.add(
        3,
        [("2000 Accounts Payable", "1250.50", ""), ("1010 Operating Cash", "", "1250.50")],
        date="01/20/2025", source="Cash Disbursements", doc="PAY-100",
        memo="DROP TABLE; INSERT test literal memo",
        preparer=("Bob Clerk", "p-00002"), approver=("Alice Chief", "p-00001"),
    )
    return b.rows


_POLICY_HTML = """<!doctype html>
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
</html>"""

_MINUTES_HTML = """<!doctype html>
<html>
<head><title>Audit Committee Minutes Q1 2025</title></head>
<body>
  <h1>Audit Committee Minutes Q1 2025</h1>
  <section class="sec">
    <h3>Inventory Variance Review</h3>
    <p>The committee noted unexplained warehouse shrinkage at Depot West and requested quarterly physical stock counts.</p>
  </section>
</body>
</html>"""


@pytest.fixture(scope="module")
def discovery_engine(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[InvestigationEngine]:
    """Single module-scoped read-only dataset shared across discovery tests."""
    root = tmp_path_factory.mktemp("ticket03_disc")
    with ephemeral_schema_ctx(pg_base_config, root) as cfg:
        assert cfg.ledger_path is not None and cfg.records_dir is not None
        write_ledger(cfg.ledger_path, _sample_ledger_rows())
        rebate_rows = "".join(
            f"DLR-0{i},{i * 100}.00,GJ-2025-0000002\r\n" for i in range(1, 7)
        )
        write_records(
            cfg.records_dir,
            [
                (
                    "custom_rebates/2025-Q1.csv", "custom_rebates", "2025-Q1", "Dealer rebate schedule",
                    ("Record,Dealer rebate schedule\r\nProgram,Platinum 2025\r\nQuarter,2025-Q1\r\n\r\n"
                    f"Dealer Code,Rebate Amount,Journal entry\r\n{rebate_rows}"),
                ),
                (
                    "chart_of_accounts/all.csv", "chart_of_accounts", "all", "Chart of accounts",
                    ("Record,Chart of accounts\r\n\r\nAccount,Name\r\n"
                     "1010,Operating Cash\r\n2000,Accounts Payable\r\n"
                     "3100,Retained Earnings\r\n5100,Office Expense\r\n"),
                ),
                ("policy/POL-EXP.html", "policy", "POL-EXP|EXPENSE", "Expense reimbursement policy", _POLICY_HTML),
                (
                    "board_resolution/BR-2025-01.pdf", "board_resolution", "BR-2025-01", "Board treasury mandate",
                    build_minimal_pdf([
                        "Board Resolution BR-2025-01",
                        "Resolution Date: 2025-02-10",
                        "Authority: Outbound international wire transfers above 50000 USD require dual CFO and Treasurer authorization.",
                        "Payment Runs: Supplier payment runs are restricted to Wednesdays and Fridays.",
                    ]),
                ),
                ("meeting_minutes/2025-03-audit.html", "meeting_minutes", "AUDIT-2025-Q1",
                 "Audit committee minutes", _MINUTES_HTML),
            ],
            crlf=True,
        )
        eng = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
        eng.ingest()
        yield eng


def test_list_schema_discovers_core_and_dynamic_tables_and_table_detail(
    discovery_engine: InvestigationEngine,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = discovery_engine.config
    by_name = {t.table_name: t for t in discovery_engine.list_schema()}
    assert {"journal_lines", "journal_entries", "rec_custom_rebates_2025_q1", "rec_chart_of_accounts_all"} <= by_name.keys()

    jl = by_name["journal_lines"]
    assert (jl.kind, jl.row_count, jl.source_path, jl.sample_rows) == ("core", 6, None, ())
    assert {"entry_number", "debit_cents"} <= {col for col, _ in jl.columns}

    rebates = by_name["rec_custom_rebates_2025_q1"]
    assert (rebates.kind, rebates.row_count, rebates.source_path, rebates.sample_rows) == (
        "custom_rebates", 6, "custom_rebates/2025-Q1.csv", (),
    )
    assert [col for col, _ in rebates.columns] == ["dealer_code", "rebate_amount", "journal_entry"]

    detail = discovery_engine.list_schema(table_name="rec_custom_rebates_2025_q1")[0]
    assert (detail.preamble["Program"], detail.preamble["Quarter"]) == ("Platinum 2025", "2025-Q1")
    assert len(detail.sample_rows) == 5 and detail.sample_rows[0]["dealer_code"] == "DLR-01"

    with pytest.raises(ValueError, match="no_such_table"):
        discovery_engine.list_schema(table_name="no_such_table")

    base = ["--dataset", cfg.dataset, "--env-file", str(resolve_env_path())]
    p1 = cli_json(capsys, [*base, "schema", "--json"])
    assert p1["ok"] is True and p1["command"] == "schema"
    assert {i["table_name"]: i["row_count"] for i in p1["data"]}["rec_custom_rebates_2025_q1"] == 6

    p2 = cli_json(capsys, [*base, "schema", "--table", "journal_entries", "--json"])
    assert len(p2["data"]) == 1 and len(p2["data"][0]["sample_rows"]) == 3
    assert p2["data"][0]["sample_rows"][0]["posting_date"] == "2025-01-01"


def test_docs_list_show_and_search_html_and_pdf_company_records(
    discovery_engine: InvestigationEngine,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = discovery_engine.config
    by_path = {d.doc_path: d for d in discovery_engine.list_company_docs()}
    assert set(by_path) == {
        "policy/POL-EXP.html",
        "board_resolution/BR-2025-01.pdf",
        "meeting_minutes/2025-03-audit.html",
    }
    assert by_path["policy/POL-EXP.html"].subject_ids == ("POL-EXP", "EXPENSE")
    assert by_path["board_resolution/BR-2025-01.pdf"].doc_kind == "board_resolution"
    assert [d.doc_path for d in discovery_engine.list_company_docs(kind="policy")] == ["policy/POL-EXP.html"]

    html_doc = discovery_engine.get_company_doc("policy/POL-EXP.html")
    assert (html_doc.doc_kind, html_doc.subject_ids) == ("policy", ("POL-EXP", "EXPENSE"))
    assert html_doc.kv["Policy code"] == "POL-EXP" and html_doc.kv["Receipt threshold"] == "75.00 USD"
    assert html_doc.tables[0][0]["Tier"] == "Standard" and html_doc.tables[0][1]["Approver"] == "VP Finance"
    assert "itemized merchant receipts" in html_doc.raw_text

    pdf_doc = discovery_engine.get_company_doc("board_resolution/BR-2025-01.pdf")
    assert (pdf_doc.doc_kind, pdf_doc.subject_ids) == ("board_resolution", ("BR-2025-01",))
    assert "Wednesdays and Fridays" in pdf_doc.raw_text and pdf_doc.kv.get("Resolution Date") == "2025-02-10"

    with pytest.raises(ValueError, match="missing/doc.html"):
        discovery_engine.get_company_doc("missing/doc.html")

    # Full-text search: stemming, PDF, OR + limit, empty, invalid inputs
    html_hits = discovery_engine.search_company_docs("merchant receipt")
    assert len(html_hits) == 1 and html_hits[0].doc_path == "policy/POL-EXP.html"
    assert "receipt" in html_hits[0].snippet.lower()

    pdf_hits = discovery_engine.search_company_docs("Wednesdays Fridays payment runs")
    assert len(pdf_hits) == 1 and pdf_hits[0].doc_path == "board_resolution/BR-2025-01.pdf"
    assert "wednesday" in pdf_hits[0].snippet.lower()

    assert len(discovery_engine.search_company_docs("shrinkage OR receipt")) == 2
    assert len(discovery_engine.search_company_docs("shrinkage OR receipt", limit=1)) == 1
    assert discovery_engine.search_company_docs("nonexistentquantumtokenxyz") == []
    with pytest.raises(ValueError, match="query"):
        discovery_engine.search_company_docs("   ")
    with pytest.raises(ValueError, match="limit"):
        discovery_engine.search_company_docs("receipt", limit=0)

    # CLI seam: docs list, show, search
    base = ["--dataset", cfg.dataset, "--env-file", str(resolve_env_path())]
    p_list = cli_json(capsys, [*base, "docs", "list", "--kind", "board_resolution", "--json"])
    assert p_list["command"] == "docs.list" and p_list["data"][0]["doc_path"] == "board_resolution/BR-2025-01.pdf"

    p_show = cli_json(capsys, [*base, "docs", "show", "policy/POL-EXP.html", "--json"])
    assert p_show["command"] == "docs.show" and p_show["data"]["kv"]["Owner"] == "VP Finance"

    p_search = cli_json(capsys, [*base, "docs", "search", "warehouse shrinkage", "--limit", "5", "--json"])
    assert p_search["command"] == "docs.search"
    assert p_search["data"][0]["doc_path"] == "meeting_minutes/2025-03-audit.html"
    assert "shrinkage" in p_search["data"][0]["snippet"].lower()


def test_readonly_query_select_with_truncation_literals_and_cli(
    discovery_engine: InvestigationEngine,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = discovery_engine.config
    res = discovery_engine.run_readonly_query(
        """
        -- Aggregate rebates per entry
        WITH rebate_totals AS (
            SELECT journal_entry, COUNT(*) AS dealer_cnt
            FROM rec_custom_rebates_2025_q1 GROUP BY journal_entry
        )
        SELECT je.entry_number, je.posting_date, SUM(je.total_debit_cents) AS total_cents, rt.dealer_cnt
        FROM journal_entries je
        JOIN rebate_totals rt ON rt.journal_entry = je.entry_number
        GROUP BY je.entry_number, je.posting_date, rt.dealer_cnt
        ORDER BY je.entry_number;
        """
    )
    assert (res.dataset, res.columns, res.row_count, res.truncated) == (
        cfg.dataset, ("entry_number", "posting_date", "total_cents", "dealer_cnt"), 1, False,
    )
    assert res.rows[0] == {
        "entry_number": "GJ-2025-0000002", "posting_date": "2025-01-15",
        "total_cents": 125050, "dealer_cnt": 6,
    }

    r_trunc = discovery_engine.run_readonly_query(
        "SELECT dealer_code FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code", limit=2
    )
    assert (r_trunc.row_count, r_trunc.truncated) == (2, True)
    assert [r["dealer_code"] for r in r_trunc.rows] == ["DLR-01", "DLR-02"]

    r_exact = discovery_engine.run_readonly_query(
        "SELECT dealer_code FROM rec_custom_rebates_2025_q1 ORDER BY dealer_code", limit=6
    )
    assert (r_exact.row_count, r_exact.truncated) == (6, False)

    r_lit = discovery_engine.run_readonly_query(
        "/* safe analytical lookup */ SELECT entry_number, memo FROM journal_entries "
        "WHERE memo = 'DROP TABLE; INSERT test literal memo'"
    )
    assert r_lit.row_count == 1 and r_lit.rows[0]["entry_number"] == "GJ-2025-0000003"

    payload = cli_json(
        capsys,
        [
            "--dataset", cfg.dataset, "--env-file", str(resolve_env_path()),
            "query", "SELECT entry_number, posting_date FROM journal_entries ORDER BY entry_number",
            "--limit", "2", "--json",
        ],
    )
    assert (payload["command"], payload["data"]["row_count"], payload["data"]["truncated"]) == ("query", 2, True)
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


def test_readonly_query_rejects_mutating_sql_and_enforces_pg_readonly_transaction(
    discovery_engine: InvestigationEngine,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = discovery_engine.config
    for mutating_sql in _MUTATING_SQL_CASES:
        with pytest.raises(ValueError):
            discovery_engine.run_readonly_query(mutating_sql)

    check = discovery_engine.run_readonly_query(
        "SELECT (SELECT COUNT(*) FROM rec_custom_rebates_2025_q1) AS rebates, "
        "(SELECT COUNT(*) FROM journal_entries) AS entries"
    )
    assert check.rows[0] == {"rebates": 6, "entries": 3}

    tx = discovery_engine.run_readonly_query(
        "SELECT current_setting('transaction_read_only') AS ro, current_setting('statement_timeout') AS st"
    )
    assert tx.rows[0]["ro"] == "on" and tx.rows[0]["st"] != "0"

    with pytest.raises((ValueError, psycopg.Error)):
        discovery_engine.run_readonly_query("SELECT set_config('transaction_read_only', 'off', true)")

    err = cli_json(
        capsys,
        [
            "--dataset", cfg.dataset, "--env-file", str(resolve_env_path()),
            "query", "DROP TABLE journal_entries", "--json",
        ],
        expect_rc=1,
    )
    assert (err["ok"], err["dataset"], err["error"]["type"]) == (False, cfg.dataset, "ValueError")
    assert "DROP" in err["error"]["message"]


def test_discovery_uningested_and_ledger_only_schema(ephemeral_pg_config: AppConfig) -> None:
    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    with pytest.raises(ValueError, match="not been ingested"):
        engine.list_schema()

    assert ephemeral_pg_config.ledger_path is not None
    write_ledger(ephemeral_pg_config.ledger_path, _sample_ledger_rows())
    engine.ingest()

    je_info = engine.list_schema(table_name="journal_entries")[0]
    col_types = dict(je_info.columns)
    assert col_types["debit_accounts"] == "text[]" and col_types["total_debit_cents"] == "bigint"
    assert isinstance(je_info.sample_rows[0]["debit_accounts"], list)

    assert engine.list_company_docs() == []
    assert engine.search_company_docs("policy") == []
    with pytest.raises(ValueError, match="not found"):
        engine.get_company_doc("policy/POL-EXP.html")

    dup = engine.run_readonly_query("SELECT 1 AS val, 2 AS val")
    assert (dup.columns, dup.rows) == (("val", "val_2"), ({"val": 1, "val_2": 2},))
    with pytest.raises(ValueError, match="limit"):
        engine.run_readonly_query("SELECT 1", limit=0)
