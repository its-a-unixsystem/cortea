"""Integration tests for Ticket 05: 3-bucket scoring, Preparer-Trap guard, clustering & sampling."""

from __future__ import annotations

import json
from typing import Any

import pytest

from cortea import db
from cortea.adapters import FakeAuditClueAdapter
from cortea.cli import main
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import ClusterKind, ConfidenceTier
from helpers import (
    MAIN_REPO_ENV,
    PRACTICE_DATA_DIR,
    WORKTREE_ENV,
    write_ledger,
    write_text,
)


def _entry(number: int, year: int = 2025) -> str:
    return f"GJ-{year}-{number:07d}"


def _ledger_entry(
    number: int,
    source: str,
    memo: str,
    *,
    year: int = 2025,
    date: str = "02/15/2025",
    doc: str = "DOC-1",
    preparer: tuple[str, str] = ("Dana Ledger", "p-00003"),
    approver: tuple[str, str] = ("Ana Controller", "p-00001"),
    accounts: tuple[str, str] = ("6000 General expense", "2010 Trade payable"),
    amount: str = "250.00",
) -> list[list[str]]:
    first = f"JEL-{number * 2 - 1:08d}"
    return [
        [
            _entry(number, year=year),
            str(line),
            line_id,
            first,
            date,
            source,
            doc,
            memo,
            f"Source account {account}",
            debit,
            credit,
            preparer[0],
            approver[0],
            "posted",
            "Synthetic Corp",
            "SYN",
            preparer[1],
            approver[1],
        ]
        for line, (line_id, account, debit, credit) in enumerate(
            (
                (first, accounts[0], amount, ""),
                (f"JEL-{number * 2:08d}", accounts[1], "", amount),
            ),
            start=1,
        )
    ]


def _ingest_fixture(
    cfg: AppConfig,
    entries: list[list[list[str]]],
    records_files: dict[tuple[str, str], str],
) -> InvestigationEngine:
    assert cfg.ledger_path is not None and cfg.records_dir is not None
    write_ledger(cfg.ledger_path, [line for entry in entries for line in entry])
    index_lines = ["path,kind,subject ids,title\n"]
    for (filename, kind), content in records_files.items():
        index_lines.append(f"{filename},{kind},all,{kind}\n")
        write_text(cfg.records_dir / filename, content)
    write_text(cfg.records_dir / "index.csv", "".join(index_lines))
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest()
    return engine


def _base_records() -> dict[tuple[str, str], str]:
    return {
        ("authority.csv", "authority_matrix"): (
            "Role,Title,Approval limit,Scope\n"
            "exec,Executive,Unlimited,all\n"
            "controller,Controller,100000.00,own function\n"
            "ap_clerk,AP Clerk,0.00,own function\n"
            "ap_override,Senior AP Specialist,0.00,own function\n"
            "gl,GL Accountant,0.00,own function\n"
            "sales_rep,Sales Representative,0.00,none\n"
            "wh_sup,Warehouse Supervisor,5000.00,own function\n"
        ),
        ("staff.csv", "staff"): (
            "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
            "p-00001,101,Ana Controller,Controller,Finance,HQ,p-00002\n"
            "p-00002,102,Bea Executive,Executive,Management,HQ,-\n"
            "p-00003,103,Dana Ledger,GL Accountant,Finance,HQ,p-00001\n"
            "p-00004,104,Evan Clerk,AP Clerk,Finance,HQ,p-00001\n"
            "p-00005,105,Fiona Override,Senior AP Specialist,Finance,HQ,p-00001\n"
            "p-00006,106,Greg Sales,Sales Representative,Sales,HQ,p-00002\n"
            "p-00007,107,Hector Stores,Warehouse Supervisor,Operations,DEPOT-9,p-00002\n"
        ),
        ("access.csv", "access_rights"): (
            "Role,Title,Right\n"
            "gl,GL Accountant,post manual journals\n"
            "ap_clerk,AP Clerk,enter supplier invoices\n"
            "ap_clerk,AP Clerk,release payment runs\n"
            "ap_override,Senior AP Specialist,enter supplier invoices\n"
            "ap_override,Senior AP Specialist,release payment runs\n"
            "ap_override,Senior AP Specialist,override duplicate check\n"
            "controller,Controller,post manual journals\n"
        ),
        ("accounts.csv", "chart_of_accounts"): (
            "Account,Name\n"
            "1000,Cash\n"
            "1200,Accounts receivable\n"
            "1300,Inventory\n"
            "2010,Accounts payable\n"
            "4000,Sales revenue\n"
            "5000,Cost of goods sold\n"
            "5100,Inventory shrinkage adjustment\n"
            "6000,General expense\n"
        ),
        ("suppliers.csv", "suppliers"): (
            "Supplier ID,Name,Category,City\n"
            "sup-1,Valid Parts LLC,Components,Austin\n"
            "sup-2,Steady Tools Inc,Supplies,Denver\n"
        ),
        ("customers.csv", "customers"): (
            "Customer ID,Name,City\n"
            "cust-1,Acme Buyer Corp,Chicago\n"
        ),
    }


def test_three_bucket_synergy_resolution_discount_and_cli_json(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = ephemeral_pg_config
    env_file = WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV
    cli = ["--env-file", str(env_file), "--dataset", cfg.dataset]

    # Un-ingested dataset fails cleanly on clusters, suspects, sample.
    for cmd in ("clusters", "suspects", "sample"):
        assert main([*cli, cmd, "--json"]) == 1
        err = json.loads(capsys.readouterr().err)
        assert err["ok"] is False
        assert err["error"]["type"] == "ValueError"

    # Construct entries exercising 3-bucket synergy (2.0x), 2-bucket synergy (1.5x),
    # and paired resolution discounting (0.05x).
    entries = [
        # Entry 1: 3-bucket synergy -> B1 (OFF_MASTER_COUNTERPARTY=50, SELF_APPROVAL=45)
        # + B2 (B2_DIRECT_GL_WIRE_BYPASS=25)
        # + B3 (B3_QUARTER_END_MANUAL=10, B3_ROUND_THOUSAND_MANUAL=10)
        # Raw = 140, 3 buckets -> 2.0x -> final_score = 280.0
        _ledger_entry(
            1,
            "General",
            "Wire payment - Phantom Shell LLC advisory",
            date="03/31/2025",
            doc="WIRE-901",
            preparer=("Dana Ledger", "p-00003"),
            approver=("Dana Ledger", "p-00003"),
            accounts=("6000 General expense", "1000 Cash"),
            amount="20000.00",
        ),
        # Entry 2: 2-bucket synergy -> B1 (OFF_MASTER_COUNTERPARTY=50)
        # + B2 (B2_DIRECT_GL_WIRE_BYPASS=25), non-quarter-end & non-round amount -> 2 buckets (1.5x)
        # Raw = 75, 2 buckets -> 1.5x -> final_score = 112.5
        _ledger_entry(
            2,
            "General",
            "Wire payment - Unregistered Advisory LLC fee",
            date="02/14/2025",
            doc="WIRE-902",
            preparer=("Dana Ledger", "p-00003"),
            approver=("Bea Executive", "p-00002"),
            accounts=("6000 General expense", "1000 Cash"),
            amount="12345.67",
        ),
        # Entry 3 + 4: Paired voided AP entry (both get 0.05x resolution discount!)
        # Entry 3 has B1 (SELF_APPROVAL=45) + B2 (B2_UNDER_AP_THRESHOLD=0 since approved)
        # + B3 (B3_QUARTER_END_MANUAL=10, B3_ROUND_THOUSAND_MANUAL=10)
        # Paired with Entry 4 ("Void duplicate entry - ...") -> 0.05x discounted!
        _ledger_entry(
            3,
            "Accounts Payable",
            "Valid Parts LLC inv INV-55500",
            date="03/31/2025",
            doc="INV-55500",
            preparer=("Evan Clerk", "p-00004"),
            approver=("Evan Clerk", "p-00004"),
            accounts=("6000 General expense", "2010 Accounts payable"),
            amount="10000.00",
        ),
        _ledger_entry(
            4,
            "Accounts Payable",
            "Void duplicate entry - Valid Parts LLC inv INV-55500",
            date="04/01/2025",
            doc="INV-55500",
            preparer=("Evan Clerk", "p-00004"),
            approver=("Ana Controller", "p-00001"),
            accounts=("2010 Accounts payable", "6000 General expense"),
            amount="10000.00",
        ),
    ]

    engine = _ingest_fixture(cfg, entries, _base_records())
    report = engine.run_detection()

    assert report.metered_units == 0
    assert report.scored_entries_count >= 3
    assert report.clusters_count >= 1
    assert report.suspects_count >= 1
    assert engine.get_status().clusters_count == report.clusters_count

    # Verify persisted 3-bucket synergy & 0.05x resolution discount directly via SQL read seam.
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        scores = {
            row[0]: {
                "raw_points": float(row[1]),
                "buckets_hit": int(row[2]),
                "synergy_mult": float(row[3]),
                "is_resolved": bool(row[4]),
                "final_score": float(row[5]),
            }
            for row in conn.execute(
                "SELECT entry_number, raw_points, buckets_hit, synergy_mult, is_resolved, final_score "
                "FROM entry_risk_scores"
            )
        }

    # Entry 1: 3 buckets -> 2.0x synergy, unresolved.
    e1 = scores[_entry(1)]
    assert e1["buckets_hit"] == 3
    assert e1["synergy_mult"] == pytest.approx(2.0)
    assert e1["is_resolved"] is False
    assert e1["final_score"] == pytest.approx(round(e1["raw_points"] * 2.0, 2))

    # Entry 2: 2 buckets -> 1.5x synergy, unresolved.
    e2 = scores[_entry(2)]
    assert e2["buckets_hit"] == 2
    assert e2["synergy_mult"] == pytest.approx(1.5)
    assert e2["is_resolved"] is False
    assert e2["final_score"] == pytest.approx(round(e2["raw_points"] * 1.5, 2))
    assert e1["final_score"] > e2["final_score"]

    # Entry 3: paired with Void entry 4 -> 0.05x resolution discount!
    e3 = scores[_entry(3)]
    assert e3["is_resolved"] is True
    assert e3["final_score"] == pytest.approx(
        round(e3["raw_points"] * e3["synergy_mult"] * 0.05, 2)
    )
    assert e3["final_score"] < 15.0

    # Verify CLI trailing --json on clusters, suspects, sample!
    def run_json(*args: str) -> dict[str, Any]:
        rc = main([*cli, *args])
        out = capsys.readouterr()
        assert rc == 0, out.err
        payload = json.loads(out.out)
        assert payload["ok"] is True
        return payload

    clusters_data = run_json("clusters", "--json")["data"]
    assert len(clusters_data) == report.clusters_count
    off_master_clusters = [
        c for c in clusters_data if c["kind"] == ClusterKind.SHELL_OR_OFF_MASTER_WIRE
    ]
    assert len(off_master_clusters) >= 2
    assert _entry(1) in off_master_clusters[0]["entry_numbers"]
    # Resolved entry 3 must NOT appear in any cluster!
    all_cluster_entries = {en for c in clusters_data for en in c["entry_numbers"]}
    assert _entry(3) not in all_cluster_entries

    suspects_data = run_json("suspects", "--limit", "5", "--json")["data"]
    assert 1 <= len(suspects_data) <= 5
    top_suspect = suspects_data[0]
    assert top_suspect["actor_id"] == "p-00003"
    assert top_suspect["confidence_tier"] == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert top_suspect["preparer_trap_likely"] is False

    sample_data = run_json("sample", "--max-per-cluster", "2", "--json")["data"]
    assert len(sample_data) == len(clusters_data)
    for proposal in sample_data:
        assert 1 <= len(proposal["proposed_entry_numbers"]) <= 2
        assert proposal["net_new_unit_cost"] == len(proposal["proposed_entry_numbers"])


def test_bucket2_and_bucket3_statistical_rules_and_live_config_override(
    ephemeral_pg_config: AppConfig,
) -> None:
    cfg = ephemeral_pg_config
    recs = _base_records()
    recs[("suppliers.csv", "suppliers")] = (
        "Supplier ID,Name,Category,City\n"
        "sup-1,Valid Parts LLC,Components,Austin\n"
        "sup-2,Steady Tools Inc,Supplies,Denver\n"
        "sup-3,Dup Vendor LLC,Services,Boston\n"
        "sup-4,Split Supply Corp,Parts,Dallas\n"
        "sup-5,Fast Insider LLC,Advisory,Miami\n"
        "sup-6,Drift Metals Inc,Raw,Seattle\n"
    )

    entries: list[list[list[str]]] = []
    seq = 1

    def add_entry(
        source: str,
        memo: str,
        *,
        year: int = 2025,
        date: str = "02/10/2025",
        doc: str = "DOC",
        preparer: tuple[str, str] = ("Evan Clerk", "p-00004"),
        approver: tuple[str, str] = ("Ana Controller", "p-00001"),
        accounts: tuple[str, str] = ("6000 General expense", "2010 Accounts payable"),
        amount: str = "1000.00",
    ) -> str:
        nonlocal seq
        en = _entry(seq, year=year)
        entries.append(
            _ledger_entry(
                seq,
                source,
                memo,
                year=year,
                date=date,
                doc=doc,
                preparer=preparer,
                approver=approver,
                accounts=accounts,
                amount=amount,
            )
        )
        seq += 1
        return en

    # 1. Fuzzy-duplicate invoices: -1, R, /2, and 1-edit transposition (all net outflow > 1x)
    # Plus a voided duplicate (net outflow <= 1x) that must NOT trigger.
    dup_a1 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800100",
        date="02/05/2025", doc="INV-800100", amount="4321.00",
    )
    dup_a2 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800100-1",
        date="03/15/2025", doc="INV-800100-1", amount="4321.00",
    )
    dup_a_pay = add_entry(
        "Cash Disbursements", "AP pymt - Dup Vendor LLC inv INV-800100-1",
        date="04/14/2025", doc="PAY-1",
        accounts=("2010 Accounts payable", "1000 Cash"), amount="4321.00",
    )
    dup_r1 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800200",
        date="02/06/2025", doc="INV-800200", amount="3210.00",
    )
    dup_r2 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800200R",
        date="03/20/2025", doc="INV-800200R", amount="3210.00",
    )
    dup_s1 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800300",
        date="02/07/2025", doc="INV-800300", amount="2345.00",
    )
    dup_s2 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800300/2",
        date="03/22/2025", doc="INV-800300/2", amount="2345.00",
    )
    dup_t1 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800456",
        date="02/08/2025", doc="INV-800456", amount="1876.00",
    )
    dup_t2 = add_entry(
        "Accounts Payable", "Dup Vendor LLC inv INV-800465",  # adjacent transposition 56 -> 65
        date="03/25/2025", doc="INV-800465", amount="1876.00",
    )
    # Voided duplicate pair (net AP = 1x -> must NOT be flagged as unrecovered duplicate!)
    void_orig = add_entry(
        "Accounts Payable", "Valid Parts LLC inv INV-700111",
        date="02/10/2025", doc="INV-700111", amount="2111.00",
    )
    add_entry(
        "Accounts Payable", "Valid Parts LLC inv INV-700111-1",
        date="02/12/2025", doc="INV-700111-1", amount="2111.00",
    )
    add_entry(
        "Accounts Payable", "Void duplicate entry - Valid Parts LLC inv INV-700111-1",
        date="02/13/2025", doc="INV-700111-1",
        accounts=("2010 Accounts payable", "6000 General expense"), amount="2111.00",
    )

    # 2. Threshold proximity [95%, 100%) against AP ($25k), expense ($1,000), and approver DoA ($100k)
    prox_ap = add_entry(
        "Accounts Payable", "Valid Parts LLC inv INV-910001",
        date="04/05/2025", doc="INV-910001", approver=("", ""), amount="24250.00",
    )
    not_prox_ap_low = add_entry(
        "Accounts Payable", "Valid Parts LLC inv INV-910002",
        date="04/06/2025", doc="INV-910002", approver=("", ""), amount="23000.00",
    )
    prox_ec = add_entry(
        "Expense Claims", "Expense claim EC-901 employee 106",
        date="04/07/2025", doc="EC-901", amount="960.00",
    )
    prox_doa = add_entry(
        "General", "Accrual adjustment manual",
        date="04/08/2025", doc="JE-901",
        preparer=("Dana Ledger", "p-00003"), approver=("Ana Controller", "p-00001"),
        amount="96500.00",
    )
    not_prox_doa_exact = add_entry(
        "General", "Exact limit entry manual",
        date="04/09/2025", doc="JE-902",
        preparer=("Dana Ledger", "p-00003"), approver=("Ana Controller", "p-00001"),
        amount="100000.00",
    )

    # 3. 7-day split AP bills & 7-day split expense claims
    split_ap_1 = add_entry(
        "Accounts Payable", "Split Supply Corp inv INV-510001",
        date="05/01/2025", doc="INV-510001", amount="14000.00",
    )
    split_ap_2 = add_entry(
        "Accounts Payable", "Split Supply Corp inv INV-510002",
        date="05/05/2025", doc="INV-510002", amount="13500.00",
    )
    split_ec_1 = add_entry(
        "Expense Claims", "Expense claim EC-501 employee 107",
        date="05/10/2025", doc="EC-501", amount="210.00",
    )
    split_ec_2 = add_entry(
        "Expense Claims", "Expense claim EC-502 employee 107",
        date="05/12/2025", doc="EC-502", amount="220.00",
    )
    split_ec_3 = add_entry(
        "Expense Claims", "Expense claim EC-503 employee 107",
        date="05/14/2025", doc="EC-503", amount="230.00",
    )

    # 4. Payment-speed z-score outlier: 10 baseline 30-day payments + 2 rapid 2-day payments
    for idx in range(1, 11):
        day = idx
        inv_doc = f"INV-BASE-{idx:03d}"
        add_entry(
            "Accounts Payable", f"Steady Tools Inc inv {inv_doc}",
            date=f"01/{day:02d}/2025", doc=inv_doc, amount=f"{500 + idx}.00",
        )
        add_entry(
            "Cash Disbursements", f"AP pymt - Steady Tools Inc inv {inv_doc}",
            date=f"02/{day:02d}/2025", doc=f"PAY-BASE-{idx:03d}",
            accounts=("2010 Accounts payable", "1000 Cash"), amount=f"{500 + idx}.00",
        )
    rapid_inv_1 = add_entry(
        "Accounts Payable", "Fast Insider LLC inv INV-FAST-01",
        date="06/10/2025", doc="INV-FAST-01", amount="6123.00",
    )
    rapid_pay_1 = add_entry(
        "Cash Disbursements", "AP pymt - Fast Insider LLC inv INV-FAST-01",
        date="06/12/2025", doc="PAY-FAST-01",
        accounts=("2010 Accounts payable", "1000 Cash"), amount="6123.00",
    )
    rapid_inv_2 = add_entry(
        "Accounts Payable", "Fast Insider LLC inv INV-FAST-02",
        date="07/10/2025", doc="INV-FAST-02", amount="6456.00",
    )
    rapid_pay_2 = add_entry(
        "Cash Disbursements", "AP pymt - Fast Insider LLC inv INV-FAST-02",
        date="07/12/2025", doc="PAY-FAST-02",
        accounts=("2010 Accounts payable", "1000 Cash"), amount="6456.00",
    )

    # 5. H2-vs-H1 spend drift: 4 H1 bills at ~$1,000, 4 H2 bills at ~$2,500 (2.5x >= 1.75x)
    drift_h1: list[str] = []
    drift_h2: list[str] = []
    for m_idx in range(1, 5):
        drift_h1.append(
            add_entry(
                "Accounts Payable", f"Drift Metals Inc inv INV-DRIFT-H1-{m_idx}",
                date=f"0{m_idx}/15/2025", doc=f"INV-DRIFT-H1-{m_idx}", amount=f"{1000 + m_idx * 10}.00",
            )
        )
    for m_idx in range(7, 11):
        drift_h2.append(
            add_entry(
                "Accounts Payable", f"Drift Metals Inc inv INV-DRIFT-H2-{m_idx}",
                date=f"{m_idx:02d}/15/2025", doc=f"INV-DRIFT-H2-{m_idx}", amount=f"{2500 + m_idx * 10}.00",
            )
        )

    # 6. Post-period credit-note reversal: Dec 2025 sale reversed by Jan 2026 credit note
    late_sale = add_entry(
        "Sales", "Acme Buyer Corp inv INV-S900 SR 106",
        year=2025, date="12/29/2025", doc="INV-S900",
        preparer=("Dana Ledger", "p-00003"), approver=("", ""),
        accounts=("1200 Accounts receivable", "4000 Sales revenue"), amount="18500.00",
    )
    jan_cn = add_entry(
        "Sales", "Acme Buyer Corp credit note CN-S900 SR 106",
        year=2026, date="01/05/2026", doc="CN-S900",
        preparer=("Dana Ledger", "p-00003"), approver=("Ana Controller", "p-00001"),
        accounts=("4000 Sales revenue", "1200 Accounts receivable"), amount="18500.00",
    )

    engine = _ingest_fixture(cfg, entries, recs)
    engine.run_detection()

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        rules_by_entry: dict[str, set[str]] = {}
        for en, rcodes in conn.execute("SELECT entry_number, rule_codes FROM entry_risk_scores"):
            rules_by_entry[en] = set(rcodes)

    # Verify fuzzy duplicates (-1, R, /2, 1-edit transposition) + paid disbursement; voided excluded.
    for dup_en in (dup_a1, dup_a2, dup_r1, dup_r2, dup_s1, dup_s2, dup_t1, dup_t2):
        assert "B2_UNRECOVERED_DUPLICATE_INVOICE" in rules_by_entry.get(dup_en, set()), dup_en
    assert "B2_DUPLICATE_INVOICE_PAID" in rules_by_entry.get(dup_a_pay, set())
    assert "B2_UNRECOVERED_DUPLICATE_INVOICE" not in rules_by_entry.get(void_orig, set())

    # Verify threshold proximity [95%, 100%)
    assert "B2_UNDER_AP_THRESHOLD" in rules_by_entry.get(prox_ap, set())
    assert "B2_UNDER_AP_THRESHOLD" not in rules_by_entry.get(not_prox_ap_low, set())
    assert "B2_UNDER_EXPENSE_THRESHOLD" in rules_by_entry.get(prox_ec, set())
    assert "B2_JUST_UNDER_APPROVER_DOA" in rules_by_entry.get(prox_doa, set())
    assert "B2_JUST_UNDER_APPROVER_DOA" not in rules_by_entry.get(not_prox_doa_exact, set())

    # Verify 7-day split AP bills & split expense claims
    assert "B2_SPLIT_AP_UNDER_THRESHOLD" in rules_by_entry.get(split_ap_1, set())
    assert "B2_SPLIT_AP_UNDER_THRESHOLD" in rules_by_entry.get(split_ap_2, set())
    for ec_en in (split_ec_1, split_ec_2, split_ec_3):
        assert "B2_SPLIT_EXPENSE_CLAIMS" in rules_by_entry.get(ec_en, set())

    # Verify rapid payment z-score outlier + cluster + smart sample pairing
    for en in (rapid_inv_1, rapid_pay_1, rapid_inv_2, rapid_pay_2):
        assert "B3_RAPID_PAYMENT_OUTLIER" in rules_by_entry.get(en, set())

    # Verify H2-vs-H1 spend drift
    for en in drift_h2:
        assert "B2_SUPPLIER_PRICE_DRIFT" in rules_by_entry.get(en, set())
    for en in drift_h1:
        assert "B2_SUPPLIER_PRICE_DRIFT" not in rules_by_entry.get(en, set())

    # Verify post-period credit-note reversal
    assert "B3_POST_PERIOD_CREDIT_REVERSAL" in rules_by_entry.get(late_sale, set())
    assert "B3_POST_PERIOD_CREDIT_REVERSAL" in rules_by_entry.get(jan_cn, set())

    # Verify clusters cover duplicate billing, rapid-paid supplier, and revenue cutoff!
    clusters = engine.list_clusters()
    kinds = {c.kind for c in clusters}
    assert ClusterKind.UNRECOVERED_DUPLICATE_BILLING in kinds
    assert ClusterKind.RAPID_PAID_INSIDER_SUPPLIER in kinds
    assert ClusterKind.REVENUE_CUTOFF_OR_FAKE_SALES in kinds

    # Verify live rule_config override changes scoring without re-ingesting.
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            "UPDATE rule_config SET value_json = '3.0'::jsonb WHERE key = 'price_drift_ratio'"
        )
        conn.commit()
    engine.run_detection()
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        after_rules = {
            en: set(rcodes)
            for en, rcodes in conn.execute("SELECT entry_number, rule_codes FROM entry_risk_scores")
        }
    for en in drift_h2:
        assert "B2_SUPPLIER_PRICE_DRIFT" not in after_rules.get(en, set())


def test_multi_role_attribution_preparer_trap_guard_and_sample_cache_deduction(
    ephemeral_pg_config: AppConfig,
) -> None:
    cfg = ephemeral_pg_config
    recs = _base_records()

    # 35 suppliers so dispersed clerks cross the >= 30 counterparties threshold.
    sup_lines = ["Supplier ID,Name,Category,City\n"]
    for i in range(1, 36):
        sup_lines.append(f"sup-{i:02d},Vendor {i:02d} Components LLC,Parts,City{i}\n")
    recs[("suppliers.csv", "suppliers")] = "".join(sup_lines)
    recs[("disclosures.csv", "disclosures")] = (
        "Filed on,Employee,Supplier,Supplier ID,Nature\n"
        "2024-06-01,p-00001,Vendor 01 Components LLC,sup-01,spouse owns shares\n"
    )

    entries: list[list[list[str]]] = []
    seq = 1

    def add_entry(
        source: str,
        memo: str,
        *,
        date: str = "02/10/2025",
        doc: str = "DOC",
        preparer: tuple[str, str] = ("Evan Clerk", "p-00004"),
        approver: tuple[str, str] = ("Ana Controller", "p-00001"),
        accounts: tuple[str, str] = ("6000 General expense", "2010 Accounts payable"),
        amount: str = "1000.00",
    ) -> str:
        nonlocal seq
        en = _entry(seq)
        entries.append(
            _ledger_entry(
                seq,
                source,
                memo,
                date=date,
                doc=doc,
                preparer=preparer,
                approver=approver,
                accounts=accounts,
                amount=amount,
            )
        )
        seq += 1
        return en

    # Identical dispersed workload (210 entries across 35 suppliers, 10 flagged across 10 suppliers)
    # for Evan Clerk (p-00004, no high-risk override rights) vs Fiona Override (p-00005, has
    # 'override duplicate check' right).
    for clerk in (("Evan Clerk", "p-00004"), ("Fiona Override", "p-00005")):
        for s_idx in range(1, 36):
            for k in range(6):
                flagged = s_idx <= 10 and k == 0
                add_entry(
                    "Accounts Payable",
                    f"Vendor {s_idx:02d} Components LLC inv INV-{clerk[1]}-{s_idx:02d}-{k}",
                    date=f"0{(k % 6) + 1}/12/2025",
                    doc=f"INV-{clerk[1]}-{s_idx:02d}-{k}",
                    preparer=clerk,
                    approver=("", "") if flagged else ("Ana Controller", "p-00001"),
                    amount="24321.50" if flagged else "512.34",
                )

    # Concentrated off-master wire scheme by Dana Ledger (p-00003) approved by Ana Controller (p-00001).
    add_entry(
        "General",
        "Wire payment - Shadow Consulting LLC advisory",
        date="03/31/2025",
        doc="WIRE-777",
        preparer=("Dana Ledger", "p-00003"),
        approver=("Ana Controller", "p-00001"),
        accounts=("6000 General expense", "1000 Cash"),
        amount="15000.00",
    )
    add_entry(
        "General",
        "Wire payment - Shadow Consulting LLC retainer",
        date="04/15/2025",
        doc="WIRE-778",
        preparer=("Dana Ledger", "p-00003"),
        approver=("Ana Controller", "p-00001"),
        accounts=("6000 General expense", "1000 Cash"),
        amount="15000.00",
    )

    # Multi-role memo attribution:
    # 1) Expense claim naming employee 106 (Greg Sales, p-00006) in [95%, 100%) threshold proximity.
    add_entry(
        "Expense Claims",
        "Expense claim EC-700 employee 106",
        date="04/10/2025",
        doc="EC-700",
        preparer=("Dana Ledger", "p-00003"),
        approver=("Bea Executive", "p-00002"),
        amount="975.00",
    )
    # 2) Large inventory shrinkage write-off mentioning DEPOT-9 -> attributes to Hector Stores (p-00007).
    add_entry(
        "General",
        "Stock count shrinkage adjustment SC-2025-04 DEPOT-9",
        date="04/20/2025",
        doc="SC-2025-04",
        preparer=("Dana Ledger", "p-00003"),
        approver=("Bea Executive", "p-00002"),
        accounts=("5100 Inventory shrinkage adjustment", "1300 Inventory"),
        amount="12500.00",
    )

    engine = _ingest_fixture(cfg, entries, recs)
    engine.run_detection()

    suspects = engine.list_suspects(limit=25)
    by_id = {s.actor_id: s for s in suspects}

    # Verify Preparer-Trap guard: Evan Clerk damped 0.30x, Fiona Override undamped!
    assert "p-00004" in by_id
    assert "p-00005" in by_id
    evan = by_id["p-00004"]
    fiona = by_id["p-00005"]
    assert evan.preparer_trap_likely is True
    assert fiona.preparer_trap_likely is False
    assert fiona.score == pytest.approx(round(evan.score / 0.30, 2), rel=0.02)
    assert fiona.score > evan.score

    # Concentrated suspect (Dana Ledger) is NOT damped.
    dana = by_id["p-00003"]
    assert dana.preparer_trap_likely is False
    assert dana.score > evan.score

    # Declared interest tagged on Ana Controller (p-00001).
    ana = by_id["p-00001"]
    assert ana.declared_interest is True

    # Multi-role memo attribution picked up claimant (p-00006) & stock/site lead (p-00007).
    assert "p-00006" in by_id
    assert "p-00007" in by_id
    for suspect in suspects:
        assert suspect.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # Verify propose_sample respects max_per_cluster and deducts cached PBC entries.
    proposals_before = engine.propose_sample(max_per_cluster=2)
    assert len(proposals_before) >= 1
    target_proposal = proposals_before[0]
    assert 1 <= len(target_proposal.proposed_entry_numbers) <= 2
    assert target_proposal.net_new_unit_cost == len(target_proposal.proposed_entry_numbers)

    # Cache one entry via the public Ticket 07 PBC seam using FakeAuditClueAdapter.
    cached_entry = target_proposal.proposed_entry_numbers[0]
    engine.request_pbc([cached_entry], dry_run=False)

    proposals_after = engine.propose_sample(max_per_cluster=2)
    updated_proposal = next(p for p in proposals_after if p.cluster_id == target_proposal.cluster_id)
    assert updated_proposal.net_new_unit_cost == target_proposal.net_new_unit_cost - 1


def test_practice_dataset_offline_scoring_clustering_and_sample_smoke(
    ephemeral_pg_config: AppConfig,
) -> None:
    ledger_csv = PRACTICE_DATA_DIR / "ledger.csv"
    records_dir = PRACTICE_DATA_DIR / "records"
    if not ledger_csv.is_file() or not records_dir.is_dir():
        pytest.skip(f"Offline practice dataset not available at {PRACTICE_DATA_DIR}")

    engine = InvestigationEngine(ephemeral_pg_config, gateway=FakeAuditClueAdapter())
    ingest_report = engine.ingest(ledger_path=ledger_csv, records_dir=records_dir)
    assert ingest_report.journal_entries_loaded > 40_000

    report = engine.run_detection()
    assert report.metered_units == 0
    assert report.scored_entries_count > 0
    assert 5 <= report.clusters_count <= 50
    assert report.suspects_count >= 5
    assert engine.get_status().clusters_count == report.clusters_count

    clusters = engine.list_clusters()
    assert len(clusters) == report.clusters_count
    cluster_kinds = {c.kind for c in clusters}
    for expected_kind in (
        ClusterKind.SHELL_OR_OFF_MASTER_WIRE,
        ClusterKind.RAPID_PAID_INSIDER_SUPPLIER,
        ClusterKind.UNRECOVERED_DUPLICATE_BILLING,
        ClusterKind.REVENUE_CUTOFF_OR_FAKE_SALES,
        ClusterKind.EXPENSE_REIMBURSEMENT_FRAUD,
        ClusterKind.INVENTORY_SHRINKAGE_OR_MISCOUNT,
    ):
        assert expected_kind in cluster_kinds, f"Missing expected cluster kind {expected_kind}"

    suspects = engine.list_suspects(limit=25)
    assert 1 <= len(suspects) <= 25
    assert all(s.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL for s in suspects)
    # Scores are sorted descending.
    assert [s.score for s in suspects] == sorted((s.score for s in suspects), reverse=True)
    assert any(s.declared_interest for s in engine.list_suspects(limit=100))

    proposals = engine.propose_sample(max_per_cluster=3)
    assert len(proposals) == len(clusters)
    for proposal in proposals:
        assert 1 <= len(proposal.proposed_entry_numbers) <= 3
        assert proposal.net_new_unit_cost == len(proposal.proposed_entry_numbers)


def test_scoring_excludes_insurance_policies_regardless_of_prefix(
    ephemeral_pg_config: AppConfig,
) -> None:
    """Insurance policy wires are excluded via doc_kind/general matching, not hardcoded 'POL-' prefix."""
    cfg = ephemeral_pg_config
    assert cfg.ledger_path is not None and cfg.records_dir is not None

    recs = _base_records()
    entries = [
        _ledger_entry(
            1,
            "General",
            "Wire payment - Nordic Assurance Corp COV-884422 2025-03",
            date="03/10/2025",
            doc="WIRE-INS-01",
            preparer=("Ana Controller", "p-00001"),
            approver=("Bea Executive", "p-00002"),
            accounts=("6000 General expense", "1000 Cash"),
            amount="5000.00",
        ),
        _ledger_entry(
            2,
            "General",
            "Wire payment - Alpha Services LLC advisory fee",
            date="03/11/2025",
            doc="WIRE-ORD-02",
            preparer=("Ana Controller", "p-00001"),
            approver=("Bea Executive", "p-00002"),
            accounts=("6000 General expense", "1000 Cash"),
            amount="5000.00",
        ),
    ]
    write_ledger(cfg.ledger_path, [line for entry in entries for line in entry])
    index_lines = ["path,kind,subject ids,title\n"]
    for (filename, kind), content in recs.items():
        index_lines.append(f"{filename},{kind},all,{kind}\n")
        write_text(cfg.records_dir / filename, content)
    index_lines.append(
        "insurance_policy/COV-884422.html,insurance_policy,COV-884422,Commercial Coverage Schedule\n"
    )
    write_text(
        cfg.records_dir / "insurance_policy/COV-884422.html",
        "<html><body><h1>Coverage COV-884422</h1><p>Insurer: Nordic Assurance Corp</p></body></html>",
    )
    write_text(cfg.records_dir / "index.csv", "".join(index_lines))

    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest()
    engine.run_detection()

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        sigs = {
            (str(en), str(rc))
            for en, rc in conn.execute("SELECT entry_number, rule_code FROM entry_risk_signals")
        }
    assert ("GJ-2025-0000001", "B2_DIRECT_GL_WIRE_BYPASS") not in sigs
    assert ("GJ-2025-0000001", "B3_ROUND_THOUSAND_MANUAL") not in sigs
    assert ("GJ-2025-0000002", "B2_DIRECT_GL_WIRE_BYPASS") in sigs
    assert ("GJ-2025-0000002", "B3_ROUND_THOUSAND_MANUAL") in sigs




