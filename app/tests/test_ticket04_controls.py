"""Stage 2 governance and Counterparty rules through ingest, detect, and findings."""

from __future__ import annotations

import pytest

from cortea import db
from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from helpers import (
    cli_json,
    make_entry,
    resolve_env_path,
    set_rule_config,
    write_ledger,
    write_records,
)


def _entry(number: int) -> str:
    return f"GJ-2025-{number:07d}"


def _ledger_entry(
    number: int,
    source: str,
    memo: str,
    *,
    date: str = "01/30/2025",
    doc: str = "internal journal",
    preparer: tuple[str, str] = ("Dana Ledger", "p-00003"),
    approver: tuple[str, str] = ("Ana Controller", "p-00001"),
    accounts: tuple[str, str] = ("6000 General expense", "2010 Trade payable"),
    amount: str = "250.00",
) -> list[list[str]]:
    return make_entry(
        number,
        [(accounts[0], amount, ""), (accounts[1], "", amount)],
        line_seq=number * 2 - 1,
        date=date,
        source=source,
        doc=doc,
        memo=memo,
        preparer=preparer,
        approver=approver,
        company=("Synthetic Ltd", "SYN"),
    )


def _ingest(
    cfg: AppConfig, entries: list[list[list[str]]], records: dict[tuple[str, str], str]
) -> InvestigationEngine:
    assert cfg.ledger_path is not None and cfg.records_dir is not None
    write_ledger(cfg.ledger_path, [line for entry in entries for line in entry])
    write_records(
        cfg.records_dir,
        [(filename, kind, "all", kind, contents) for (filename, kind), contents in records.items()],
    )
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest()
    return engine


_GOVERNANCE_RECORDS = {
    ("authority.csv", "authority_matrix"): (
        "Role,Title,Approval limit,Scope\n"
        "controller,Controller,1000.00,own function\n"
        "exec,Executive,Unlimited,all\n"
        "treasury,Treasury Manager,1000.00,wire payments\n"
        "ledger,Ledger Operator,0.00,own function\n"
        "cash,Payment Operator,0.00,none\n"
        "unconfirmed,Unconfirmed Manager,,all\n"
    ),
    ("staff.csv", "staff"): (
        "Person ID,Employee no,Name,Title,Department,Manager\n"
        "p-00001,101,Ana Controller,Controller,Finance,p-00002\n"
        "p-00002,102,Bea Director,Executive,Management,-\n"
        "p-00003,103,Dana Ledger,Ledger Operator,Finance,p-00001\n"
        "p-00004,104,Lee Operator,Press Operator,Production,p-00001\n"
        "p-00005,105,Kim Treasury,Treasury Manager,Treasury,p-00002\n"
        "p-00006,106,Pat Payments,Payment Operator,Finance,p-00005\n"
        "p-00007,107,Sam Manager,Unconfirmed Manager,Finance,p-00002\n"
    ),
    ("access.csv", "access_rights"): (
        "Role,Title,Right\n"
        "ledger,Ledger Operator,post manual journals\n"
        "ledger,Ledger Operator,enter supplier invoices\n"
        "cash,Payment Operator,release payment runs\n"
        "cash,Payment Operator,submit expense claims\n"
        "treasury,Treasury Manager,release payment runs\n"
    ),
    ("accounts.csv", "chart_of_accounts"): (
        "Account,Name\n6000,General expense\n2010,Trade payable\n1050,Settlement suspense\n"
    ),
}


def test_access_authority_and_alternative_delegations(ephemeral_pg_config: AppConfig) -> None:
    dana = ("DANA LEDGER", "103")
    close = "Month-end close adjustment"
    engine = _ingest(
        ephemeral_pg_config,
        [
            _ledger_entry(1, " General ", close, approver=dana, preparer=("Lee Operator", "")),
            _ledger_entry(2, "General", close, approver=dana, date="02/03/2025"),
            _ledger_entry(3, "General", "Wire payment - Orbit Bank LLC", doc="WIRE-200", approver=dana),
            _ledger_entry(4, "General", "Reclass entries", approver=dana, amount="1000.01"),
            _ledger_entry(5, "General", "Reclass entries", approver=("Ana Controller", "P-00001"),
                          preparer=("ANA CONTROLLER (p-00001)", "")),
            _ledger_entry(6, "General", "Reclass entries", preparer=("Dana Ledger", "p-99999"),
                          approver=("missing", "p-88888")),
            _ledger_entry(7, "Accounts   Payable", "Polymer Tools Ltd inv INV-22"),
            _ledger_entry(8, "General", close, approver=("Lee Operator", "p-00004")),
            _ledger_entry(9, "General", "Wire payment - Orbit Bank LLC", doc="WIRE-201",
                          approver=("Kim Treasury", "p-00005")),
            _ledger_entry(10, "General", close, approver=("Sam Manager", "p-00007"), amount="0.00"),
            _ledger_entry(11, "General", close, approver=("Kim Treasury", "p-00005")),
            _ledger_entry(12, "General", close, date="01/31/2025", approver=dana,
                          preparer=("SYSTEM", ""), amount="1000.00"),
            _ledger_entry(13, "General", close, approver=("Pat Payments", "p-00006")),
            _ledger_entry(14, "General", close, date="01/28/2025", approver=dana),
            _ledger_entry(15, "General", close, approver=("Ana Controller", "p-00001")),
            _ledger_entry(16, "General", "Ordinary journal", approver=("P-00003", "")),
        ],
        _GOVERNANCE_RECORDS | {
            ("delegations.csv", "delegations"): (
                "From,To,Valid from,Valid to,Scope\n"
                "p-00001,p-00003,2025-01-29,2025-01-31,period-end close\n"
                "p-00007,p-00003,2025-01-29,2025-01-31,period-end close\n"
                "p-00001,p-00003,2024-01-29,2024-01-31,standing journal approval\n"
                "p-00002,p-00004,,2025-01-31,period-end close\n"
                "p-00002,p-00001,2024-01-29,2024-01-31,period-end close\n"
                "p-00001,p-00003,2025-01-29,2025-01-31,standing journal approval\n"
            ),
        },
    )

    engine.run_detection()
    hits = {(f.code, f.entry_number, f.actor_id) for f in engine.list_findings()}
    expected_hits = {
        ("ACCESS_RIGHT_MISMATCH", _entry(1), "p-00004"),
        ("DELEGATION_OUT_OF_WINDOW", _entry(2), "p-00003"),
        ("DELEGATION_SCOPE_MISMATCH", _entry(3), "p-00003"),
        ("AUTHORITY_LIMIT_EXCEEDED", _entry(4), "p-00003"),
        ("SELF_APPROVAL", _entry(5), "p-00001"),
        ("UNKNOWN_PREPARER", _entry(6), "p-99999"),
        ("UNKNOWN_APPROVER", _entry(6), "p-88888"),
        ("DELEGATION_OUT_OF_WINDOW", _entry(8), "p-00004"),
        ("AUTHORITY_LIMIT_EXCEEDED", _entry(10), "p-00007"),
        ("AUTHORITY_SCOPE_MISMATCH", _entry(11), "p-00005"),
        ("AUTHORITY_LIMIT_EXCEEDED", _entry(13), "p-00006"),
        ("DELEGATION_OUT_OF_WINDOW", _entry(14), "p-00003"),
    }
    assert expected_hits <= hits
    clean_entries = {_entry(i) for i in (1, 5, 7, 9, 12, 15, 16)}
    assert not any(
        code.startswith(("AUTHORITY_", "DELEGATION_", "UNKNOWN_")) and entry in clean_entries
        for code, entry, _ in hits
    )
    assert not any(
        code == "ACCESS_RIGHT_MISMATCH" and entry in {_entry(3), _entry(7)}
        for code, entry, _ in hits
    )


def test_cli_counterparty_matches_require_independent_records(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    engine = _ingest(
        ephemeral_pg_config,
        [
            _ledger_entry(1, "Accounts Payable", "Polaris Components Inc. inv X-1"),
            _ledger_entry(2, "Sales", "Orion Customers Ltd inv X-2", preparer=("SYSTEM", ""), approver=("", "")),
            _ledger_entry(3, "General", "Wire payment - Amber Estates LLC retainer"),
            _ledger_entry(4, "General", "Wire payment - Maple Leasing Ltd monthly retainer"),
            _ledger_entry(5, "General", "Wire payment - Comet Assurance Ltd premium ABC"),
            _ledger_entry(6, "General", "Wire payment - Silver Planning LLC advisory"),
            _ledger_entry(7, "General", "Wire payment - Unlisted Services Ltd retainer"),
            _ledger_entry(8, "General", "Wire payment - Reported Services Ltd retainer"),
            _ledger_entry(9, "General", "Wire payment - Amber Estates Holdings LLC retainer"),
            _ledger_entry(10, "General", "Wire payment - Gamma Energy Corp"),
            _ledger_entry(11, "General", "Wire payment - Moon Grid LLC"),
            _ledger_entry(12, "General", "Wire payment - Capital Advisory LLC"),
            _ledger_entry(13, "General", "Wire payment - Tamarind Agency service fee"),
            _ledger_entry(14, "General", "Wire payment - Hazel Planning service fee January"),
        ],
        _GOVERNANCE_RECORDS | {
            ("suppliers.csv", "suppliers"): (
                "Supplier ID,Name,Category\n"
                "supplier-1,Polaris Components LLC,Hardware\n"
                "supplier-2,Capital Advisory LLC,Consulting\n"
            ),
            ("customers.csv", "customers"): "Customer ID,Name\ncustomer-1,Orion Customers LLC\n",
            ("registry.csv", "previously_unseen"): "Lessor Name,Contract\nAmber Estates Ltd,RE-33\n",
            ("lease.html", "new_document_kind"): (
                "<h1>Lease</h1><table><thead><tr><th>Landlord</th></tr></thead>"
                "<tbody><tr><td>Maple Leasing LLC</td></tr></tbody></table>"
                '<table class="kv"><tr><th>Insurer</th><td>Comet Assurance Inc.</td></tr></table>'
                "<p>The maintenance guarantee is provided by Gamma Energy Ltd.</p>"
            ),
            ("disclosures.csv", "company"): (
                "Filed on,Employee,Supplier,Supplier ID,Nature\n"
                "2024-05-01,103,-,supplier-1,shareholding in supplier\n"
                '2024-05-02,p-00004,-,-,"a relative owns Silver Planning, which provides services"\n'
                "2025-02-01,p-00003,Reported Services Ltd,-,family interest\n"
                '2024-05-03,p-00004,-,-,"a relative owns Tamarind Agency, which provides services"\n'
                "2024-05-04,p-00003,Hazel Planning,-,family interest\n"
            ),
            ("outside-interest.html", "company"): (
                "<h1>Outside interest</h1><p>A relative owns Moon Grid LLC.</p>"
            ),
        },
    )
    args = ["--dataset", ephemeral_pg_config.dataset, "--env-file", str(resolve_env_path()), "--json"]
    assert cli_json(capsys, [*args, "detect"])["ok"] is True
    results = cli_json(capsys, [*args, "findings"])["data"]
    assert {r["entry_number"] for r in results if r["code"] == "OFF_MASTER_COUNTERPARTY"} == {
        _entry(i) for i in (6, 7, 8, 9, 11, 13, 14)
    }
    declared = {(r["entry_number"], r["actor_id"]): r for r in results if r["code"] == "DECLARED_INTEREST"}
    assert set(declared) == {
        (_entry(1), "p-00003"), (_entry(6), "p-00004"), (_entry(8), "p-00003"),
        (_entry(13), "p-00004"), (_entry(14), "p-00003"),
    }
    assert "disclosures" in declared[_entry(1), "p-00003"]["record_ref"]
    assert "not recorded as" in declared[_entry(6), "p-00004"]["summary"]
    assert "after" in declared[_entry(8), "p-00003"]["summary"]

    set_rule_config(ephemeral_pg_config, {
        "counterparty_memo_patterns": [r"^wire payment - (Capital) Advisory LLC$"],
    })
    engine.run_detection()
    assert {f.entry_number for f in engine.list_findings() if f.code == "OFF_MASTER_COUNTERPARTY"} == {_entry(12)}


def test_detection_applies_live_rule_config_without_reingest(ephemeral_pg_config: AppConfig) -> None:
    engine = _ingest(
        ephemeral_pg_config,
        [
            _ledger_entry(1, "Accounts Payable", "AP pymt - Polaris Components LLC inv A1",
                          date="01/11/2025", preparer=("Pat Payments", "p-00006")),
            _ledger_entry(2, "Accounts Payable", "Supplier settlement", date="01/11/2025",
                          accounts=("2010 Trade payable", "1050 Settlement suspense")),
            _ledger_entry(3, "Expense Claims", "Expense claim employee 106", amount="1250.00",
                          preparer=("Pat Payments", "p-00006")),
            _ledger_entry(4, "Purchasing", "Purchase order PO-450", doc="PO-450", amount="3000.00"),
            _ledger_entry(5, "General", "Payee: Outside Testing LLC / REF 5"),
            _ledger_entry(6, "Accounts Payable", "AP pymt - Polaris Components LLC inv A1",
                          date="01/11/2025", preparer=("Lee Operator", "p-00004")),
        ],
        _GOVERNANCE_RECORDS,
    )
    engine.run_detection()
    initial = {(f.code, f.entry_number) for f in engine.list_findings()}
    assert {("OFF_SCHEDULE_PAYMENT", _entry(1)), ("EXPENSE_SECOND_APPROVAL_REVIEW", _entry(3)),
            ("ACCESS_RIGHT_MISMATCH", _entry(6))} <= initial
    assert not ({("ACCESS_RIGHT_MISMATCH", _entry(1)), ("OFF_SCHEDULE_PAYMENT", _entry(2)),
                 ("PURCHASE_ORDER_APPROVAL_REVIEW", _entry(4)), ("OFF_MASTER_COUNTERPARTY", _entry(5))} & initial)

    # Legacy incidental zero-limit payment role for an unmapped title still flags mismatch.
    with db.connect(ephemeral_pg_config) as conn:
        db.set_search_path(conn, ephemeral_pg_config.dataset)
        conn.execute("UPDATE staff SET role_code = 'cash' WHERE person_id = 'p-00004'")
        conn.commit()
    engine.run_detection()
    legacy_access = {f.entry_number for f in engine.list_findings() if f.code == "ACCESS_RIGHT_MISMATCH"}
    assert _entry(6) in legacy_access and _entry(1) not in legacy_access

    set_rule_config(ephemeral_pg_config, {
        "payment_weekdays": [6],
        "expense_second_approval_threshold_cents": 200_000,
        "purchase_order_approval_threshold_cents": 200_000,
        "counterparty_memo_patterns": [r"^payee: (.+?) / ref [0-9]+$"],
        "role_title_overrides": {" PRESS OPERATOR ": "cash"},
        "account_archetype_overrides": {" 1050 ": " cash ", "2010": ["OPEX"], "": "AP"},
    })
    engine.run_detection()
    changed = {(f.code, f.entry_number) for f in engine.list_findings()}
    assert {("PURCHASE_ORDER_APPROVAL_REVIEW", _entry(4)), ("OFF_MASTER_COUNTERPARTY", _entry(5)),
            ("ACCESS_RIGHT_MISMATCH", _entry(2))} <= changed
    assert not ({("OFF_SCHEDULE_PAYMENT", _entry(1)), ("EXPENSE_SECOND_APPROVAL_REVIEW", _entry(3)),
                 ("OFF_MASTER_COUNTERPARTY", _entry(1)), ("ACCESS_RIGHT_MISMATCH", _entry(6))} & changed)

    set_rule_config(ephemeral_pg_config, {"payment_weekdays": [2], "role_title_overrides": {}})
    engine.run_detection()
    restored = {(f.code, f.entry_number) for f in engine.list_findings()}
    assert {("OFF_SCHEDULE_PAYMENT", _entry(2)), ("ACCESS_RIGHT_MISMATCH", _entry(6))} <= restored
    assert ("ACCESS_RIGHT_MISMATCH", _entry(1)) not in restored
