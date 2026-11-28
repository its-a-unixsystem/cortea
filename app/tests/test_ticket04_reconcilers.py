"""Offline integration coverage for reconciliations through detect and findings."""

from __future__ import annotations

import pytest

from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import IngestReport, Reconciliation, Severity
from helpers import (
    LedgerBuilder,
    cli_json,
    resolve_env_path,
    set_rule_config,
    write_ledger,
    write_records,
)


@pytest.fixture
def reconciled_engine(ephemeral_pg_config: AppConfig) -> InvestigationEngine:
    cfg = ephemeral_pg_config
    assert cfg.ledger_path is not None and cfg.records_dir is not None

    b = LedgerBuilder(start_line_id=1, company=("Nova Corp", "NC01"), approver=("SYSTEM", ""))
    b.add(
        1,
        [("1200 Trade receivables", "200.00", ""), ("2100 Trade payables", "", "100.00"),
         ("3100 Retained surplus", "", "100.00")],
        date="01/01/2025", doc="OPEN", memo="Opening balances carried forward",
    )
    b.add(
        2,
        [("1010 Operating checking", "100.01", ""), ("1200 Trade receivables", "", "100.01")],
        date="01/08/2025", doc="R-1", memo="Cust rcpt - NORTH LOGISTICS",
    )
    b.add(
        3,
        [("1010 Operating checking", "40.99", ""), ("1200 Trade receivables", "", "40.99")],
        date="02/12/2025", doc="R-3", memo="Cust rcpt - West Logistics LLC",
    )
    b.add(
        4,
        [("2100 Trade payables", "25.00", ""), ("1010 Operating checking", "", "25.00")],
        date="02/15/2025", doc="P-1", memo="Supplier payment",
    )
    write_ledger(cfg.ledger_path, b.rows)

    tb_header = "Account,Opening balance,Debits,Credits,Closing balance\n"
    feb_mid = (
        tb_header
        + "1010 Operating checking,100.01,40.99,0,141\n"
        "1200 Trade receivables,99.99,0,40.99,59\n"
        "2100 Trade payables,-100,0,0,-100\n"
        "3100 Retained surplus,-100,0,0,-100\n"
    )
    write_records(
        cfg.records_dir,
        [
            ("chart.csv", "chart_of_accounts", "", "Chart",
             ("Account,Name\n1010,Operating checking\n1200,Trade receivables\n"
             "2100,Trade payables\n3100,Retained surplus\n")),
            ("customers.csv", "customers", "", "Customer master",
             ("Customer ID,Name\nC-001,North Logistics LLC\n"
             "C-002,West Logistics Inc\nC-003,North Logistics Corp\n")),
            ("returns/retention.csv", "warehouse_retention", "", "Custom schedule",
             ("Journal.Entry,Rebate Amount (USD)\nGJ-2025-0000002,101.01\nGJ-2025-0000003,39.99\n"
             "GJ-2025-0000004,($25.00)\nGJ-2025-9999999,25.00\n"
             "GJ-2025-0000002 / GJ-2025-0000003,100.01\n,25.00\nGJ-2025-0000002,TBD\n")),
            ("returns/ambiguous.csv", "warehouse_retention", "", "Ambiguous columns",
             "Journal entry,Interest Amount,Fee Amount\nGJ-2025-0000002,100.01,1.01\n"),
            ("returns/duplicate.csv", "warehouse_retention", "", "Duplicate sanitized columns",
             "Journal entry,Amount,Amount ($)\nGJ-2025-0000002,100.01,101.01\n"),
            ("exhibits/payments.html", "amendment", "", "Payment schedule",
             ("<html><h1>Payment amended schedule</h1>"
             "<table><thead><tr><th>Journal&nbsp;Entry</th><th>Amount</th><th>Amount_2</th></tr></thead>"
             "<tbody><tr><td>GJ-2025-0000002</td><td>USD 100.01</td><td>700</td></tr></tbody></table>"
             "<table><thead><tr><th>Journal Entry</th><th>Amount</th></tr></thead>"
             "<tbody><tr><td>GJ-2025-0000004</td><td>$25.06</td></tr></tbody></table></html>")),
            ("receivables-and-payables.csv", "opening_items", "", "Opening items",
             ("Type,Party,Document,Amount,Settled by\n"
             "receivable,North Logistics (C-001),R-1,101.01,GJ-2025-0000002\n"
             "receivable,South Logistics,R-2,58.00,GJ-2025-9999998\n"
             "receivable,North Logistics (C-001),R-3,40.99,GJ-2025-0000003\n"
             "payable,East Logistics,P-1,90.00,-\n")),
            ("tb/jan.csv", "trial_balance", "2025-01", "January Trial Balance",
             tb_header + "1010 Operating checking,0,100.01,0,100.01\n"
             "1200 Trade receivables,200,0,100.01,99.99\n"
             "2100 Trade payables,-100,0,0,-100\n3100 Retained surplus,-100,0,0,-100\n"),
            ("tb/feb.csv", "trial_balance", "2025-02", "February Trial Balance",
             tb_header + "1010 Operating checking,100.01,41.99,26,116\n"
             "1200 Trade receivables,99.99,0,40.99,59\n2100 Trade payables,-100,25,0,-75\n"),
            ("tb/feb-12.csv", "trial_balance", "2025-02-12", "February 12 Trial Balance", feb_mid),
            ("tb/feb-13.csv", "trial_balance", "2025-02-13", "February 13 Trial Balance", feb_mid),
            ("tb/invalid.csv", "trial_balance", "2025-02-30", "Invalid Trial Balance period",
             tb_header + "1010 Operating checking,100.01,40.99,25,116\n"),
            ("tb/year.csv", "trial_balance", "2025", "Annual Trial Balance",
             tb_header + "1010 Operating checking,0,141,25,116\n"
             "1200 Trade receivables,200,0,141,59\n"
             "2100 Trade payables,-100,25,0,-75\n3100 Retained surplus,-100,0,0,-100\n"),
        ],
    )
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest(reset_schema=True)
    return engine


def test_detect_reconciles_schedules_opening_items_and_trial_balance(
    reconciled_engine: InvestigationEngine,
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    report = reconciled_engine.run_detection()
    checks = {item.record_ref: item for item in report.reconciliations}
    assert checks["returns/retention.csv"] == Reconciliation("schedule", "returns/retention.csv", 3, 200, 4)
    assert (checks["returns/ambiguous.csv"].checked_rows, checks["returns/ambiguous.csv"].unmatched_rows) == (0, 1)
    assert checks["returns/duplicate.csv"] == Reconciliation("schedule", "returns/duplicate.csv", 0, 0, 1)
    assert (checks["exhibits/payments.html#table-1"].checked_rows,
            checks["exhibits/payments.html#table-1"].variance_cents) == (1, 0)
    assert (checks["exhibits/payments.html#table-2"].checked_rows,
            checks["exhibits/payments.html#table-2"].variance_cents) == (1, 6)
    assert checks["tb/jan.csv"] == Reconciliation("trial_balance", "tb/jan.csv", 4, 0)
    assert checks["tb/year.csv"] == Reconciliation("trial_balance", "tb/year.csv", 4, 0)
    assert checks["tb/feb.csv"] == Reconciliation("trial_balance", "tb/feb.csv", 3, 200, 1)
    assert checks["tb/feb-12.csv"] == Reconciliation("trial_balance", "tb/feb-12.csv", 4, 0)
    assert checks["tb/feb-13.csv"] == Reconciliation("trial_balance", "tb/feb-13.csv", 4, 0)
    assert checks["tb/invalid.csv"] == Reconciliation("trial_balance", "tb/invalid.csv", 0, 0, 1)
    opening = checks["receivables-and-payables.csv"]
    assert (opening.kind, opening.variance_cents, opening.unmatched_rows) == ("opening_items", 1100, 2)

    findings = reconciled_engine.list_findings()
    custom = [item for item in findings if item.record_ref == "returns/retention.csv"]
    assert {item.entry_number for item in custom if item.code == "SCHEDULE_MISMATCH"} == {
        "GJ-2025-0000002", "GJ-2025-0000003",
    }
    assert [item.entry_number for item in custom if item.code == "SCHEDULE_MISSING_ENTRY"] == ["GJ-2025-9999999"]
    assert sum(item.code == "SCHEDULE_UNMATCHED" for item in custom) == 3

    tb = [item for item in findings if item.code == "TB_MISMATCH"]
    assert len(tb) == 1 and tb[0].record_ref == "tb/feb.csv"
    assert all(term in tb[0].summary for term in ("1010", "debits", "credits"))
    assert any(i.code == "TB_UNMATCHED" and "3100" in i.summary and i.record_ref == "tb/feb.csv" for i in findings)
    assert any(
        i.code == "TB_UNMATCHED" and "2025-02-30" in i.summary and i.record_ref == "tb/invalid.csv"
        for i in findings
    )

    opening_findings = [item for item in findings if item.record_ref == "receivables-and-payables.csv"]
    assert {(item.code, item.entry_number) for item in opening_findings} == {
        ("OPENING_ITEM_MISMATCH", "GJ-2025-0000002"),
        ("OPENING_ITEM_MISMATCH", "GJ-2025-0000003"),
        ("OPENING_ITEM_MISMATCH", "GJ-2025-0000001"),
        ("OPENING_ITEM_MISSING_SETTLEMENT_ENTRY", "GJ-2025-9999998"),
    }
    assert any("R-2" in item.summary for item in opening_findings)
    wrong_party = next(item for item in opening_findings if item.entry_number == "GJ-2025-0000003")
    assert all(term in wrong_party.summary for term in ("R-3", "North Logistics", "West Logistics"))

    cli_args = ["--dataset", ephemeral_pg_config.dataset, "--env-file", str(resolve_env_path()), "--json"]
    cli_report = cli_json(capsys, [*cli_args, "detect"])["data"]
    assert cli_report["static_findings_count"] == report.static_findings_count
    february = next(item for item in cli_report["reconciliations"] if item["record_ref"] == "tb/feb.csv")
    assert (february["variance_cents"], february["unmatched_rows"]) == (200, 1)
    cli_findings = cli_json(capsys, [*cli_args, "findings"])["data"]
    assert any(
        item["code"] == "SCHEDULE_MISMATCH" and item["record_ref"] == "exhibits/payments.html#table-2"
        for item in cli_findings
    )

    # Changing AR classification affects the next detect without re-ingesting.
    set_rule_config(ephemeral_pg_config, {"account_archetype_overrides": {" 1200 ": "opex"}})
    rerun = reconciled_engine.run_detection()
    opening_after = next(item for item in rerun.reconciliations if item.kind == "opening_items")
    assert (opening_after.variance_cents, opening_after.unmatched_rows) == (1000, 4)


def test_practice_reconciles_nonempty_clean_schedules_offline(
    practice_ingested: tuple[InvestigationEngine, IngestReport, float],
) -> None:
    engine, _, _ = practice_ingested
    report = engine.run_detection()
    summaries = {item.record_ref: item for item in report.reconciliations}
    for path, checked_rows in (
        ("loan_statement/TL-01.csv", 28),
        ("rent_schedule/LS-01.csv", 13),
        ("insurance_policy/POL-112435.html#table-1", 12),
    ):
        assert summaries[path] == Reconciliation("schedule", path, checked_rows, 0)
    trial_balances = [item for item in report.reconciliations if item.kind == "trial_balance"]
    assert len(trial_balances) == 14
    assert all(
        item.checked_rows > 0 and item.variance_cents == 0 and item.unmatched_rows == 0
        for item in trial_balances
    )
    assert summaries["opening_items/all.csv"] == Reconciliation(
        "opening_items", "opening_items/all.csv", checked_rows=1256, variance_cents=0,
    )
    assert any(
        item.code == "DECLARED_INTEREST" and item.entry_number == "GJ-2025-0007895"
        for item in engine.list_findings(severity=Severity.INFO)
    )
