"""Offline integration coverage for reconciliations through detect and findings."""

from __future__ import annotations

import json

import pytest
from psycopg import sql

from cortea.adapters import FakeAuditClueAdapter
from cortea.cli import main
from cortea.config import REPO_ROOT, AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import Reconciliation, Severity
from test_ticket02_records_ingest import (
    MAIN_REPO_ENV,
    WORKTREE_ENV,
    _raw_pg_connect,
    _write_ledger,
    _write_text,
    ephemeral_pg_config,  # noqa: F401 (pytest fixture)
)


@pytest.fixture
def reconciled_engine(
    ephemeral_pg_config: AppConfig,  # noqa: F811
) -> InvestigationEngine:
    cfg = ephemeral_pg_config
    assert cfg.ledger_path is not None
    assert cfg.records_dir is not None

    ledger_rows: list[list[str]] = []
    for entry, date, document, memo, legs in (
        (1, "01/01/2025", "OPEN", "Opening balances carried forward", (
            ("1200 Trade receivables", "200.00", ""),
            ("2100 Trade payables", "", "100.00"),
            ("3100 Retained surplus", "", "100.00"),
        )),
        (2, "01/08/2025", "R-1", "Cust rcpt - NORTH LOGISTICS", (
            ("1010 Operating checking", "100.01", ""),
            ("1200 Trade receivables", "", "100.01"),
        )),
        (3, "02/12/2025", "R-3", "Cust rcpt - West Logistics LLC", (
            ("1010 Operating checking", "40.99", ""),
            ("1200 Trade receivables", "", "40.99"),
        )),
        (4, "02/15/2025", "P-1", "Supplier payment", (
            ("2100 Trade payables", "25.00", ""),
            ("1010 Operating checking", "", "25.00"),
        )),
    ):
        parent_line = f"JEL-{len(ledger_rows) + 1:08}"
        for line, (account, debit, credit) in enumerate(legs, start=1):
            ledger_rows.append([
                f"GJ-2025-{entry:07}", str(line), f"JEL-{len(ledger_rows) + 1:08}",
                parent_line, date, "General", document, memo, f"Source account {account}",
                debit, credit, "SYSTEM", "SYSTEM", "posted", "Nova Corp", "NC01", "", "",
            ])
    _write_ledger(cfg.ledger_path, ledger_rows)

    records = cfg.records_dir
    _write_text(
        records / "index.csv",
        "path,kind,subject ids,title\n"
        "chart.csv,chart_of_accounts,,Chart\n"
        "customers.csv,customers,,Customer master\n"
        "returns/retention.csv,warehouse_retention,,Custom schedule\n"
        "returns/ambiguous.csv,warehouse_retention,,Ambiguous columns\n"
        "returns/duplicate.csv,warehouse_retention,,Duplicate sanitized columns\n"
        "exhibits/payments.html,amendment,,Payment schedule\n"
        "receivables-and-payables.csv,opening_items,,Opening items\n"
        "tb/jan.csv,trial_balance,2025-01,January Trial Balance\n"
        "tb/feb.csv,trial_balance,2025-02,February Trial Balance\n"
        "tb/feb-12.csv,trial_balance,2025-02-12,February 12 Trial Balance\n"
        "tb/feb-13.csv,trial_balance,2025-02-13,February 13 Trial Balance\n"
        "tb/invalid.csv,trial_balance,2025-02-30,Invalid Trial Balance period\n"
        "tb/year.csv,trial_balance,2025,Annual Trial Balance\n",
    )
    _write_text(
        records / "chart.csv",
        "Account,Name\n"
        "1010,Operating checking\n"
        "1200,Trade receivables\n"
        "2100,Trade payables\n"
        "3100,Retained surplus\n",
    )
    _write_text(
        records / "customers.csv",
        "Customer ID,Name\n"
        "C-001,North Logistics LLC\n"
        "C-002,West Logistics Inc\n"
        "C-003,North Logistics Corp\n",
    )
    _write_text(
        records / "returns/retention.csv",
        "Journal.Entry,Rebate Amount (USD)\n"
        "GJ-2025-0000002,101.01\n"
        "GJ-2025-0000003,39.99\n"
        "GJ-2025-0000004,($25.00)\n"
        "GJ-2025-9999999,25.00\n"
        "GJ-2025-0000002 / GJ-2025-0000003,100.01\n"
        ",25.00\n"
        "GJ-2025-0000002,TBD\n",
    )
    _write_text(
        records / "returns/ambiguous.csv",
        "Journal entry,Interest Amount,Fee Amount\nGJ-2025-0000002,100.01,1.01\n",
    )
    _write_text(
        records / "returns/duplicate.csv",
        "Journal entry,Amount,Amount ($)\nGJ-2025-0000002,100.01,101.01\n",
    )
    _write_text(
        records / "exhibits/payments.html",
        "<html><h1>Payment amended schedule</h1>"
        "<table><thead><tr><th>Journal&nbsp;Entry</th><th>Amount</th><th>Amount_2</th></tr></thead>"
        "<tbody><tr><td>GJ-2025-0000002</td><td>USD 100.01</td><td>700</td></tr></tbody></table>"
        "<table><thead><tr><th>Journal Entry</th><th>Amount</th></tr></thead>"
        "<tbody><tr><td>GJ-2025-0000004</td><td>$25.06</td></tr></tbody></table></html>",
    )
    _write_text(
        records / "receivables-and-payables.csv",
        "Type,Party,Document,Amount,Settled by\n"
        "receivable,North Logistics (C-001),R-1,101.01,GJ-2025-0000002\n"
        "receivable,South Logistics,R-2,58.00,GJ-2025-9999998\n"
        "receivable,North Logistics (C-001),R-3,40.99,GJ-2025-0000003\n"
        "payable,East Logistics,P-1,90.00,-\n",
    )
    tb_header = "Account,Opening balance,Debits,Credits,Closing balance\n"
    _write_text(
        records / "tb/jan.csv",
        tb_header + "1010 Operating checking,0,100.01,0,100.01\n"
        "1200 Trade receivables,200,0,100.01,99.99\n"
        "2100 Trade payables,-100,0,0,-100\n"
        "3100 Retained surplus,-100,0,0,-100\n",
    )
    _write_text(
        records / "tb/feb.csv",
        tb_header + "1010 Operating checking,100.01,41.99,26,116\n"
        "1200 Trade receivables,99.99,0,40.99,59\n"
        "2100 Trade payables,-100,25,0,-75\n",
    )
    # The February 12 receipt belongs to both cutoffs; the February 15 payment belongs to neither.
    for day in (12, 13):
        _write_text(
            records / f"tb/feb-{day}.csv",
            tb_header + "1010 Operating checking,100.01,40.99,0,141\n"
            "1200 Trade receivables,99.99,0,40.99,59\n"
            "2100 Trade payables,-100,0,0,-100\n"
            "3100 Retained surplus,-100,0,0,-100\n",
        )
    _write_text(
        records / "tb/invalid.csv",
        tb_header + "1010 Operating checking,100.01,40.99,25,116\n",
    )
    _write_text(
        records / "tb/year.csv",
        tb_header + "1010 Operating checking,0,141,25,116\n"
        "1200 Trade receivables,200,0,141,59\n"
        "2100 Trade payables,-100,25,0,-75\n"
        "3100 Retained surplus,-100,0,0,-100\n",
    )
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest(reset_schema=True)
    return engine


def test_detect_reconciles_schedules_opening_items_and_trial_balance(
    reconciled_engine: InvestigationEngine,
    ephemeral_pg_config: AppConfig,  # noqa: F811
    capsys: pytest.CaptureFixture[str],
) -> None:
    report = reconciled_engine.run_detection()
    checks = {item.record_ref: item for item in report.reconciliations}
    assert checks["returns/retention.csv"] == Reconciliation(
        "schedule", "returns/retention.csv", checked_rows=3, variance_cents=200, unmatched_rows=4,
    )
    assert checks["returns/ambiguous.csv"].checked_rows == 0
    assert checks["returns/ambiguous.csv"].unmatched_rows == 1
    assert checks["returns/duplicate.csv"] == Reconciliation("schedule", "returns/duplicate.csv", 0, 0, 1)
    assert checks["exhibits/payments.html#table-1"].checked_rows == 1
    assert checks["exhibits/payments.html#table-1"].variance_cents == 0
    assert checks["exhibits/payments.html#table-2"].checked_rows == 1
    assert checks["exhibits/payments.html#table-2"].variance_cents == 6
    assert checks["tb/jan.csv"] == Reconciliation("trial_balance", "tb/jan.csv", 4, 0)
    assert checks["tb/year.csv"] == Reconciliation("trial_balance", "tb/year.csv", 4, 0)
    assert checks["tb/feb.csv"] == Reconciliation("trial_balance", "tb/feb.csv", 3, 200, 1)
    assert checks["tb/feb-12.csv"] == Reconciliation("trial_balance", "tb/feb-12.csv", 4, 0)
    assert checks["tb/feb-13.csv"] == Reconciliation("trial_balance", "tb/feb-13.csv", 4, 0)
    assert checks["tb/invalid.csv"] == Reconciliation("trial_balance", "tb/invalid.csv", 0, 0, 1)
    opening = checks["receivables-and-payables.csv"]
    assert opening.kind == "opening_items"
    assert opening.variance_cents == 1100  # $1 settlement and $10 opening AP control variances.
    assert opening.unmatched_rows == 2  # Missing entry and a settlement for the wrong customer.

    findings = reconciled_engine.list_findings()
    custom = [item for item in findings if item.record_ref == "returns/retention.csv"]
    assert {item.entry_number for item in custom if item.code == "SCHEDULE_MISMATCH"} == {
        "GJ-2025-0000002", "GJ-2025-0000003",
    }
    assert [item.entry_number for item in custom if item.code == "SCHEDULE_MISSING_ENTRY"] == [
        "GJ-2025-9999999",
    ]
    assert sum(item.code == "SCHEDULE_UNMATCHED" for item in custom) == 3
    tb = [item for item in findings if item.code == "TB_MISMATCH"]
    assert len(tb) == 1
    assert tb[0].record_ref == "tb/feb.csv"
    assert all(term in tb[0].summary for term in ("1010", "debits", "credits"))
    assert any(
        item.code == "TB_UNMATCHED" and "3100" in item.summary and item.record_ref == "tb/feb.csv"
        for item in findings
    )
    assert any(
        item.code == "TB_UNMATCHED" and "2025-02-30" in item.summary and item.record_ref == "tb/invalid.csv"
        for item in findings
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

    env_path = WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV
    cli_args = ["--dataset", ephemeral_pg_config.dataset, "--env-file", str(env_path), "--json"]
    assert main([*cli_args, "detect"]) == 0
    cli_report = json.loads(capsys.readouterr().out)["data"]
    assert cli_report["static_findings_count"] == report.static_findings_count
    february = next(item for item in cli_report["reconciliations"] if item["record_ref"] == "tb/feb.csv")
    assert february["variance_cents"] == 200
    assert february["unmatched_rows"] == 1
    assert main([*cli_args, "findings"]) == 0
    cli_findings = json.loads(capsys.readouterr().out)["data"]
    assert any(
        item["code"] == "SCHEDULE_MISMATCH"
        and item["record_ref"] == "exhibits/payments.html#table-2"
        for item in cli_findings
    )

    # Changing the AR classification affects the next detect, without re-ingesting the ledger.
    with _raw_pg_connect(ephemeral_pg_config) as conn:
        conn.execute(
            sql.SQL("UPDATE {} SET value_json = %s::jsonb WHERE key = %s").format(
                sql.Identifier(ephemeral_pg_config.dataset, "rule_config")
            ),
            (json.dumps({" 1200 ": "opex"}), "account_archetype_overrides"),
        )
    rerun = reconciled_engine.run_detection()
    opening = next(item for item in rerun.reconciliations if item.kind == "opening_items")
    assert opening.variance_cents == 1000
    assert opening.unmatched_rows == 4


def test_practice_reconciles_nonempty_clean_schedules_offline(
    ephemeral_pg_config: AppConfig,  # noqa: F811
) -> None:
    practice_dir = REPO_ROOT / "data" / "practice"
    ledger_path = practice_dir / "ledger.csv"
    records_dir = practice_dir / "records"
    if not ledger_path.is_file() or not (records_dir / "index.csv").is_file():
        pytest.skip("data/practice/ dataset files not available locally")

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    engine.ingest(ledger_path=ledger_path, records_dir=records_dir, reset_schema=True)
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
