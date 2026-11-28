"""Integration tests for Ticket 09: Case Dossiers, 3-Gate Blaming, Reasoning & Export."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import pytest
from psycopg import sql

from cortea import db
from cortea.adapters import FakeAuditClueAdapter, StubLlmBriefingAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import ConfidenceTier, Dossier, DossierState
from helpers import (
    LedgerBuilder,
    cli_json,
    ephemeral_schema_ctx,
    write_ledger,
    write_pg_env_file,
    write_records,
)


def _build_ticket09_dataset(cfg: AppConfig) -> dict[str, str]:
    """Build a compact dataset covering Culprit, Preparer Trap, Look-Alike, Delegation, Board Res, Reversal & Tier 2."""
    assert cfg.ledger_path is not None and cfg.records_dir is not None

    records_items: list[tuple[str, str, str, str, str | bytes]] = [
        (
            "authority_matrix/all.csv",
            "authority_matrix",
            "all",
            "Authority Matrix",
            (
                "Role,Title,Approval limit,Scope\n"
                "exec,Executive,Unlimited,all\n"
                "controller,Controller,50000.00,own function\n"
                "ap_clerk,AP Clerk,0.00,own function\n"
                "ops_mgr,Operations Manager,25000.00,own function\n"
                "purch_mgr,Procurement Manager,25000.00,own function\n"
                "wh_sup,Warehouse Supervisor,5000.00,own function\n"
                "staff,Staff,0.00,none\n"
            ),
        ),
        (
            "access_rights/all.csv",
            "access_rights",
            "all",
            "Access Rights",
            (
                "Role,Title,Right\n"
                "ap_clerk,AP Clerk,enter supplier invoices\n"
                "ap_clerk,AP Clerk,release payment runs\n"
                "controller,Controller,post manual journals\n"
                "controller,Controller,approve supplier invoices\n"
                "ops_mgr,Operations Manager,approve supplier invoices\n"
                "purch_mgr,Procurement Manager,request supplier onboarding\n"
                "wh_sup,Warehouse Supervisor,confirm goods receipts\n"
            ),
        ),
        (
            "company/staff-directory.csv",
            "staff",
            "all",
            "Staff Directory",
            (
                "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
                "p-00001,1001,Alice Controller,Controller,Finance,HQ,p-00002\n"
                "p-00002,1002,Bob Executive,Executive,Executive,HQ,-\n"
                "p-00003,1003,Evan Clerk,AP Clerk,Finance,HQ,p-00001\n"
                "p-00004,1004,Victor Culprit,Operations Manager,Operations,PLANT-1,p-00002\n"
                "p-00005,1005,Diana Disclosed,Procurement Manager,Procurement,HQ,p-00002\n"
                "p-00006,1006,Gavin Corroborated,Warehouse Supervisor,Operations,PLANT-1,p-00004\n"
                "p-00007,1007,Nora Lead,Staff,Sales,HQ,p-00002\n"
            ),
        ),
        (
            "chart_of_accounts/all.csv",
            "chart_of_accounts",
            "all",
            "Chart of Accounts",
            (
                "Account,Name\n"
                "1010,Cash Operating\n"
                "1200,Accounts Receivable\n"
                "1400,Inventory\n"
                "2010,Accounts Payable\n"
                "3100,Retained Earnings\n"
                "4010,Product Sales\n"
                "6010,Consulting Expense\n"
                "6100,Inventory Shrinkage\n"
            ),
        ),
        (
            "company/supplier-list.csv",
            "suppliers",
            "all",
            "Supplier List",
            (
                "Supplier ID,Name,Category,City\n"
                "supplier-00001,Reliable Parts Inc,Parts,Boston\n"
                "supplier-00002,Kinfolk Services Ltd,Consulting,Boston\n"
                "supplier-00003,Beacon Advisors Ltd,Consulting,New York\n"
            ),
        ),
        (
            "company/customer-list.csv",
            "customers",
            "all",
            "Customer List",
            (
                "Customer ID,Name,City\n"
                "customer-00001,Acme Industrial Corp,Chicago\n"
            ),
        ),
        (
            "disclosures/all.csv",
            "disclosures",
            "p-00005|supplier-00002",
            "Conflict of Interest Disclosures",
            (
                "Filed on,Employee,Supplier,Supplier ID,Nature\n"
                "2025-01-10,Diana Disclosed (p-00005),Kinfolk Services Ltd,supplier-00002,"
                "Spouse is director and beneficial owner of Kinfolk Services Ltd\n"
            ),
        ),
        (
            "delegations/all.csv",
            "delegations",
            "p-00002|p-00001",
            "Delegations",
            (
                "From,To,Valid from,Valid to,Scope\n"
                "Bob Executive (p-00002),Alice Controller (p-00001),2025-01-01,2025-12-31,"
                "standing journal approval\n"
            ),
        ),
        (
            "policy/POL-PROC.html",
            "policy",
            "p-00004|p-00006",
            "Procurement and Receiving Policy",
            (
                "<html><head><title>Procurement Policy</title></head><body>"
                "<h1>Procurement and Receiving Policy</h1>"
                "<table class='kv'><tr><th>Policy ID</th><td>POL-PROC</td></tr>"
                "<tr><th>Threshold</th><td>$25,000</td></tr></table>"
                "<div class='sec'><h3>Goods Receipts</h3>"
                "<p>All deliveries must be logged in the warehouse stores log before AP payment.</p>"
                "</div></body></html>"
            ),
        ),
        (
            "board_resolution/BR-2025-01.html",
            "board_resolution",
            "p-00001|supplier-00003",
            "Board Resolution Approving Beacon Advisors Engagement",
            (
                "<html><head><title>Board Resolution BR-2025-01</title></head><body>"
                "<h1>Board Resolution BR-2025-01</h1>"
                "<div class='sec'><h3>Resolution</h3>"
                "<p>Resolved that the Board hereby approves and authorizes the $75,000 strategic "
                "engagement with Beacon Advisors Ltd overseen by Alice Controller (p-00001) "
                "and recorded under GJ-2025-0000009.</p>"
                "</div></body></html>"
            ),
        ),
    ]
    write_records(cfg.records_dir, records_items)

    b = LedgerBuilder(start_line_id=100, company=("SynthMfg Inc", "SM01"))
    b.add(
        1,
        [("1010 Cash Operating", "500000.00", ""), ("3100 Retained Earnings", "", "500000.00")],
        date="01/01/2025",
        source="General",
        doc="OPEN-1",
        memo="Opening balances carried forward",
        preparer=("SYSTEM", ""),
        approver=("Bob Executive", "p-00002"),
    )

    # 1. Undisclosed shell supplier keyed passively by Evan Clerk (Preparer Trap); true culprit Victor Culprit.
    shell_ap_1 = "GJ-2025-0000002"
    b.add(
        shell_ap_1,
        [("6010 Consulting Expense", "24500.00", ""), ("2010 Accounts Payable", "", "24500.00")],
        date="03/10/2025",
        source="Accounts Payable",
        doc="INV-SH-01",
        memo="Phantom Logistics LLC inv INV-SH-01",
        preparer=("Evan Clerk", "p-00003"),
        approver=("", ""),
    )
    shell_pay_1 = "GJ-2025-0000003"
    b.add(
        shell_pay_1,
        [("2010 Accounts Payable", "24500.00", ""), ("1010 Cash Operating", "", "24500.00")],
        date="03/11/2025",
        source="Cash Disbursements",
        doc="INV-SH-01",
        memo="AP pymt - Phantom Logistics LLC inv INV-SH-01",
        preparer=("Evan Clerk", "p-00003"),
        approver=("", ""),
    )

    # 2. Disclosed Look-Alike: Diana Disclosed on Kinfolk Services Ltd.
    disclosed_ap = "GJ-2025-0000004"
    b.add(
        disclosed_ap,
        [("6010 Consulting Expense", "24800.00", ""), ("2010 Accounts Payable", "", "24800.00")],
        date="04/05/2025",
        source="Accounts Payable",
        doc="INV-KF-01",
        memo="Kinfolk Services Ltd inv INV-KF-01",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Diana Disclosed", "p-00005"),
    )

    # 3. Corroborated multi-record breach: Gavin Corroborated self-approves $18k write-off over $5k limit.
    corrob_entry = "GJ-2025-0000005"
    b.add(
        corrob_entry,
        [("6100 Inventory Shrinkage", "18000.00", ""), ("1400 Inventory", "", "18000.00")],
        date="06/30/2025",
        source="General",
        doc="ADJ-PLANT-1",
        memo="Stock count shrinkage write-off PLANT-1",
        preparer=("Gavin Corroborated", "p-00006"),
        approver=("Gavin Corroborated", "p-00006"),
    )

    # 4. Ledger-only circumstantial lead for Nora Lead (no PBC fetched).
    lead_entry = "GJ-2025-0000006"
    b.add(
        lead_entry,
        [("1200 Accounts Receivable", "32000.00", ""), ("4010 Product Sales", "", "32000.00")],
        date="12/31/2025",
        source="Sales",
        doc="INV-9001",
        memo="Acme Industrial Corp inv INV-9001 SR 1007",
        preparer=("Nora Lead", "p-00007"),
        approver=("", ""),
    )

    # 5. Reversed / voided duplicate AP invoice pair (resolved -> Gate 2 must block!).
    reversed_ap = "GJ-2025-0000007"
    b.add(
        reversed_ap,
        [("6010 Consulting Expense", "19000.00", ""), ("2010 Accounts Payable", "", "19000.00")],
        date="05/02/2025",
        source="Accounts Payable",
        doc="INV-DUP-99",
        memo="Reliable Parts Inc inv INV-DUP-99",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Victor Culprit", "p-00004"),
    )
    reversal_void = "GJ-2025-0000008"
    b.add(
        reversal_void,
        [("2010 Accounts Payable", "19000.00", ""), ("6010 Consulting Expense", "", "19000.00")],
        date="05/03/2025",
        source="Accounts Payable",
        doc="INV-DUP-99",
        memo="Void duplicate entry - Reliable Parts Inc inv INV-DUP-99",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Alice Controller", "p-00001"),
    )

    # 6. Board-resolution-authorized engagement for Beacon Advisors Ltd overseen by Alice Controller.
    board_res_entry = "GJ-2025-0000009"
    b.add(
        board_res_entry,
        [("6010 Consulting Expense", "75000.00", ""), ("2010 Accounts Payable", "", "75000.00")],
        date="05/12/2025",
        source="Accounts Payable",
        doc="INV-BA-01",
        memo="Beacon Advisors Ltd inv INV-BA-01",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Alice Controller", "p-00001"),
    )

    # 7. Delegated journal approval: Alice Controller ($50k limit) approves $80k General journal
    #    within Bob Executive's standing journal approval delegation (2025-01-01..2025-12-31).
    delegated_entry = "GJ-2025-0000010"
    b.add(
        delegated_entry,
        [("6010 Consulting Expense", "80000.00", ""), ("2010 Accounts Payable", "", "80000.00")],
        date="05/20/2025",
        source="General",
        doc="JRN-DEL-01",
        memo="Accrual adjustment Reliable Parts Inc",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Alice Controller", "p-00001"),
    )

    write_ledger(cfg.ledger_path, b.rows)
    return {
        "shell_ap_1": shell_ap_1,
        "shell_pay_1": shell_pay_1,
        "disclosed_ap": disclosed_ap,
        "corrob_entry": corrob_entry,
        "lead_entry": lead_entry,
        "reversed_ap": reversed_ap,
        "reversal_void": reversal_void,
        "board_res_entry": board_res_entry,
        "delegated_entry": delegated_entry,
    }


@pytest.fixture(scope="module")
def ticket09_module_env(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[AppConfig, dict[str, str]]]:
    """Ingest, detect, and populate granted PBC vault ONCE per module in one ephemeral schema."""
    root = tmp_path_factory.mktemp("ticket09")
    with ephemeral_schema_ctx(pg_base_config, root, prefix="test_t09_") as cfg:
        entries = _build_ticket09_dataset(cfg)

        doc_victor_po = (
            b"<html><head><title>PO-7741</title></head><body>"
            b"<h1>Purchase Order PO-7741</h1>"
            b"<table class='kv'>"
            b"<tr><th>Supplier</th><td>Phantom Logistics LLC</td></tr>"
            b"<tr><th>Requested By</th><td>Victor Culprit (p-00004)</td></tr>"
            b"<tr><th>Beneficial Owner</th><td>Victor Culprit (p-00004)</td></tr>"
            b"<tr><th>Override User</th><td>Victor Culprit (p-00004)</td></tr>"
            b"<tr><th>Entered By</th><td>Evan Clerk (p-00003)</td></tr>"
            b"</table></body></html>"
        )
        doc_diana = (
            b"Supplier: Kinfolk Services Ltd (supplier-00002)\n"
            b"Requested By: Diana Disclosed (p-00005)\n"
            b"Director: Diana Disclosed\n"
        )
        doc_gavin = (
            b"Inventory Adjustment Memo\n"
            b"Facility: PLANT-1\n"
            b"Reference: ADJ-PLANT-1\n"
            b"Noted Personnel: Gavin Corroborated (p-00006)\n"
            b"Variance Amount: $18,000.00\n"
        )
        doc_reversed = (
            b"Supplier: Reliable Parts Inc (supplier-00001)\n"
            b"Requested By: Victor Culprit (p-00004)\n"
            b"Note: Duplicate submission later voided.\n"
        )
        doc_board = (
            b"Supplier: Beacon Advisors Ltd (supplier-00003)\n"
            b"Requested By: Alice Controller (p-00001)\n"
            b"Engagement approved under Board Resolution BR-2025-01.\n"
        )
        doc_delegated = (
            b"Journal Support Memo\n"
            b"Prepared by: Evan Clerk (p-00003)\n"
            b"Approved under standing delegation by: Alice Controller (p-00001)\n"
        )

        gw = FakeAuditClueAdapter(
            pbc_grants={
                entries["shell_ap_1"]: [
                    {"document_id": "doc-vic-po", "filename": "po_7741.html", "content_type": "text/html"}
                ],
                entries["disclosed_ap"]: [
                    {"document_id": "doc-dia-po", "filename": "kinfolk_po.txt", "content_type": "text/plain"}
                ],
                entries["corrob_entry"]: [
                    {"document_id": "doc-gav-memo", "filename": "plant1_memo.txt", "content_type": "text/plain"}
                ],
                entries["reversed_ap"]: [
                    {"document_id": "doc-rev-po", "filename": "dup_po.txt", "content_type": "text/plain"}
                ],
                entries["board_res_entry"]: [
                    {"document_id": "doc-br-po", "filename": "beacon_po.txt", "content_type": "text/plain"}
                ],
                entries["delegated_entry"]: [
                    {"document_id": "doc-del-memo", "filename": "delegated_memo.txt", "content_type": "text/plain"}
                ],
            },
            documents={
                "doc-vic-po": doc_victor_po,
                "doc-dia-po": doc_diana,
                "doc-gav-memo": doc_gavin,
                "doc-rev-po": doc_reversed,
                "doc-br-po": doc_board,
                "doc-del-memo": doc_delegated,
            },
        )

        eng = InvestigationEngine(cfg, gateway=gw)
        eng.ingest(reset_schema=True)
        eng.run_detection()
        eng.request_pbc(
            [
                entries["shell_ap_1"],
                entries["disclosed_ap"],
                entries["corrob_entry"],
                entries["reversed_ap"],
                entries["board_res_entry"],
                entries["delegated_entry"],
            ],
            dry_run=False,
        )
        yield cfg, entries


@pytest.fixture
def t09_env(
    ticket09_module_env: tuple[AppConfig, dict[str, str]],
) -> tuple[InvestigationEngine, AppConfig, dict[str, str]]:
    """Truncate only the dossiers table between tests so the module schema stays fast."""
    cfg, entries = ticket09_module_env
    with db.connect(cfg) as conn:
        if "dossiers" in db.existing_tables(conn, cfg.dataset):
            db.set_search_path(conn, cfg.dataset)
            conn.execute(sql.SQL("TRUNCATE TABLE dossiers"))
            conn.commit()
    return InvestigationEngine(replace(cfg)), cfg, entries


def test_dossier_crud_lifecycle_and_citation_validation(
    t09_env: tuple[InvestigationEngine, AppConfig, dict[str, str]],
) -> None:
    """Verify full dossier CRUD, all 6 lifecycle states, status count, and strict citation validation."""
    eng, cfg, entries = t09_env

    assert eng.get_status().dossiers_count == 0

    created = eng.create_dossier(
        slug="case-victor",
        actor_name="Victor Culprit",
        employee_id="p-00004",
    )
    assert created.slug == "case-victor"
    assert created.dataset == cfg.dataset
    assert created.state == DossierState.LEAD
    assert created.actor_name == "Victor Culprit"
    assert created.employee_id == "p-00004"
    assert created.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert created.gate_active_proof is False
    assert created.gate_exoneration_checked is False
    assert eng.get_status().dossiers_count == 1

    # Duplicate slug rejected.
    with pytest.raises(ValueError, match="already exists"):
        eng.create_dossier(slug="case-victor", actor_name="Victor Culprit", employee_id="p-00004")

    # Unknown dossier slug rejected.
    with pytest.raises(ValueError, match="not found"):
        eng.get_dossier("no-such-case")

    # Reject JEL-* Journal Line IDs, unknown entry numbers, ungranted PBC docs, and missing record paths.
    with pytest.raises(ValueError, match="Journal Line"):
        eng.update_dossier("case-victor", add_entries=["JEL-00000100"])
    with pytest.raises(ValueError, match="Journal Entr"):
        eng.update_dossier("case-victor", add_entries=["GJ-2025-9999999"])
    with pytest.raises(ValueError, match="PBC Document"):
        eng.update_dossier("case-victor", add_documents=["doc-ungranted-999"])
    with pytest.raises(ValueError, match="Company Record"):
        eng.update_dossier("case-victor", add_records=["policy/NO-SUCH-DOC.html"])

    # Valid updates deduplicate citations and transition across all 6 lifecycle states.
    updated = eng.update_dossier(
        "case-victor",
        state=DossierState.INVESTIGATING,
        add_entries=[entries["shell_ap_1"], entries["shell_pay_1"], entries["shell_ap_1"]],
        add_documents=["doc-vic-po", "doc-vic-po"],
        add_records=["policy/POL-PROC.html", "disclosures/all.csv"],
        reasoning="Victor Culprit requested and owned undisclosed vendor Phantom Logistics LLC.",
    )
    assert updated.state == DossierState.INVESTIGATING
    assert updated.entry_numbers == (entries["shell_ap_1"], entries["shell_pay_1"])
    assert updated.document_ids == ("doc-vic-po",)
    assert updated.record_paths == ("policy/POL-PROC.html", "disclosures/all.csv")
    assert "Phantom Logistics LLC" in updated.reasoning

    for lifecycle_state in (
        DossierState.CLEARED_INNOCENT,
        DossierState.READY_TO_ACCUSE,
        DossierState.ACCUSED,
        DossierState.WITHDRAWN,
        DossierState.LEAD,
    ):
        transitioned = eng.update_dossier("case-victor", state=lifecycle_state)
        assert transitioned.state == lifecycle_state

    reloaded = eng.get_dossier("case-victor")
    assert reloaded == transitioned


def test_three_gate_evaluation_tiers_preparer_trap_lookalike_and_exonerations(
    t09_env: tuple[InvestigationEngine, AppConfig, dict[str, str]],
) -> None:
    """Verify automatic 3-gate checks across Culprit, Preparer Trap, Declared Look-Alike, Tier 2, Delegation, Board Res & Reversal."""
    eng, _, entries = t09_env

    # 1. Undisclosed Culprit with direct active PBC proof -> Gate 1 & Gate 2 PASS -> TIER_1_PROVEN.
    eng.create_dossier(slug="victor-culprit", actor_name="Victor Culprit", employee_id="p-00004")
    victor = eng.update_dossier(
        "victor-culprit",
        state=DossierState.READY_TO_ACCUSE,
        add_entries=[entries["shell_ap_1"], entries["shell_pay_1"]],
        add_documents=["doc-vic-po"],
        add_records=["policy/POL-PROC.html"],
    )
    assert victor.gate_active_proof is True
    assert victor.gate_exoneration_checked is True
    assert victor.confidence_tier == ConfidenceTier.TIER_1_PROVEN

    # Gate 3: record explicit bystander exoneration for passive AP clerk Evan Clerk (idempotent upsert).
    victor_ex = eng.exonerate_actor(
        "victor-culprit",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying invoices requested by Victor Culprit.",
    )
    assert victor_ex.exonerated_actors == (
        ("p-00003", "Passive AP Preparer Trap keying invoices requested by Victor Culprit."),
    )
    victor_ex2 = eng.exonerate_actor(
        "victor-culprit",
        actor_id="p-00003",
        reason="Exonerated AP clerk (Preparer Trap); zero active authority or ownership.",
    )
    assert victor_ex2.exonerated_actors == (
        ("p-00003", "Exonerated AP clerk (Preparer Trap); zero active authority or ownership."),
    )
    assert victor_ex2.confidence_tier == ConfidenceTier.TIER_1_PROVEN

    # 2. Preparer Trap (Evan Clerk) citing the same entry & PBC doc -> Gate 1 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="evan-trap", actor_name="Evan Clerk", employee_id="p-00003")
    evan = eng.update_dossier(
        "evan-trap",
        add_entries=[entries["shell_ap_1"]],
        add_documents=["doc-vic-po"],
    )
    assert evan.gate_active_proof is False
    assert evan.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # 3. Declared Look-Alike (Diana Disclosed) covered by disclosures/all.csv -> Gate 2 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="diana-lookalike", actor_name="Diana Disclosed", employee_id="p-00005")
    diana = eng.update_dossier(
        "diana-lookalike",
        add_entries=[entries["disclosed_ap"]],
        add_documents=["doc-dia-po"],
    )
    assert diana.gate_exoneration_checked is False
    assert diana.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # 4. Corroborated Multi-Record Breach (Gavin Corroborated) -> Gate 1 & Gate 2 PASS -> TIER_2_CORROBORATED.
    eng.create_dossier(slug="gavin-corrob", actor_name="Gavin Corroborated", employee_id="p-00006")
    gavin = eng.update_dossier(
        "gavin-corrob",
        add_entries=[entries["corrob_entry"]],
        add_documents=["doc-gav-memo"],
        add_records=["policy/POL-PROC.html", "authority_matrix/all.csv"],
    )
    assert gavin.gate_active_proof is True
    assert gavin.gate_exoneration_checked is True
    assert gavin.confidence_tier == ConfidenceTier.TIER_2_CORROBORATED

    # 5. Ledger-only lead (Nora Lead, 0 PBC docs) -> Gate 1 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="nora-lead", actor_name="Nora Lead", employee_id="p-00007")
    nora = eng.update_dossier("nora-lead", add_entries=[entries["lead_entry"]])
    assert nora.gate_active_proof is False
    assert nora.gate_exoneration_checked is True
    assert nora.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # 6. Exoneration by ledger reversal (voided duplicate AP entry) -> Gate 2 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="victor-reversed", actor_name="Victor Culprit", employee_id="p-00004")
    rev = eng.update_dossier(
        "victor-reversed",
        add_entries=[entries["reversed_ap"]],
        add_documents=["doc-rev-po"],
    )
    assert rev.gate_exoneration_checked is False
    assert rev.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # 7. Exoneration by board_resolution (BR-2025-01 authorizes Beacon Advisors) -> Gate 2 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="alice-board-res", actor_name="Alice Controller", employee_id="p-00001")
    br = eng.update_dossier(
        "alice-board-res",
        add_entries=[entries["board_res_entry"]],
        add_documents=["doc-br-po"],
    )
    assert br.gate_exoneration_checked is False
    assert br.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # 8. Exoneration by valid delegation (Bob Executive -> Alice Controller) -> Gate 2 FAILS -> TIER_3_CIRCUMSTANTIAL.
    eng.create_dossier(slug="alice-delegated", actor_name="Alice Controller", employee_id="p-00001")
    deleg = eng.update_dossier(
        "alice-delegated",
        add_entries=[entries["delegated_entry"]],
        add_documents=["doc-del-memo"],
    )
    assert deleg.gate_exoneration_checked is False
    assert deleg.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL


def test_draft_reasoning_stub_bounds_grounding_and_injected_adapter(
    t09_env: tuple[InvestigationEngine, AppConfig, dict[str, str]],
) -> None:
    """Verify deterministic grounded StubLlmBriefingAdapter (50..4000 chars) and custom adapter injection."""
    eng, cfg, entries = t09_env

    eng.create_dossier(slug="victor-draft", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "victor-draft",
        state=DossierState.READY_TO_ACCUSE,
        add_entries=[entries["shell_ap_1"], entries["shell_pay_1"]],
        add_documents=["doc-vic-po"],
        add_records=["policy/POL-PROC.html"],
    )
    eng.exonerate_actor(
        "victor-draft",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying received invoices.",
    )

    draft1 = eng.draft_dossier_reasoning("victor-draft")
    draft2 = eng.draft_dossier_reasoning("victor-draft")
    assert draft1 == draft2
    assert 50 <= len(draft1) <= 4000
    assert "#" not in draft1 and "**" not in draft1 and "```" not in draft1
    # Grounded strictly in local citations.
    for expected_token in (
        "Victor Culprit",
        "p-00004",
        entries["shell_ap_1"],
        entries["shell_pay_1"],
        "doc-vic-po",
        "policy/POL-PROC.html",
        "p-00003",
        ConfidenceTier.TIER_1_PROVEN.value,
    ):
        assert expected_token in draft1
    # Zero hallucinated uncited IDs from the same dataset.
    assert entries["disclosed_ap"] not in draft1
    assert "doc-dia-po" not in draft1
    # Persisted on the dossier.
    assert eng.get_dossier("victor-draft").reasoning == draft1

    # Boundary tests on StubLlmBriefingAdapter directly: empty dossier & very large dossier stay 50..4000 chars.
    stub = StubLlmBriefingAdapter()
    minimal = Dossier(
        slug="min-case",
        dataset=cfg.dataset,
        state=DossierState.LEAD,
        actor_name="Jo Li",
        employee_id="p-9",
    )
    min_text = stub.draft_reasoning(minimal)
    assert 50 <= len(min_text) <= 4000

    massive = Dossier(
        slug="max-case",
        dataset=cfg.dataset,
        state=DossierState.READY_TO_ACCUSE,
        actor_name="Victor Culprit",
        employee_id="p-00004",
        confidence_tier=ConfidenceTier.TIER_1_PROVEN,
        gate_active_proof=True,
        gate_exoneration_checked=True,
        entry_numbers=tuple(f"GJ-2025-{i:07d}" for i in range(1, 101)),
        document_ids=tuple(f"doc-granted-{i:03d}" for i in range(1, 21)),
        record_paths=tuple(f"policy/POL-VERY-LONG-RECORD-NAME-{i:03d}.html" for i in range(1, 50)),
        exonerated_actors=tuple(
            (f"p-{i:05d}", "Passive AP clerk exonerated after reviewing primary PBC records " * 3)
            for i in range(1, 30)
        ),
    )
    max_text = stub.draft_reasoning(massive)
    assert 50 <= len(max_text) <= 4000

    # Custom injected LlmBriefingAdapter is invoked and length-validated.
    class _CustomAdapter:
        def __init__(self, output: str) -> None:
            self.output = output
            self.seen_slugs: list[str] = []

        def draft_reasoning(self, dossier: Dossier) -> str:
            self.seen_slugs.append(dossier.slug)
            return self.output

    custom = _CustomAdapter(
        f"Custom grounded summary for {entries['shell_ap_1']} and doc-vic-po implicating Victor Culprit (p-00004)."
    )
    custom_eng = InvestigationEngine(replace(cfg), briefing=custom)
    custom_draft = custom_eng.draft_dossier_reasoning("victor-draft")
    assert custom.seen_slugs == ["victor-draft"]
    assert custom_draft == custom.output
    assert custom_eng.get_dossier("victor-draft").reasoning == custom.output

    short_eng = InvestigationEngine(replace(cfg), briefing=_CustomAdapter("Too short."))
    with pytest.raises(ValueError, match="50"):
        short_eng.draft_dossier_reasoning("victor-draft")


def test_dossier_markdown_export_and_cli_workflow(
    t09_env: tuple[InvestigationEngine, AppConfig, dict[str, str]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify end-to-end CLI dossier commands with trailing --json and judge-ready Markdown export."""
    _, cfg, entries = t09_env
    env_file = write_pg_env_file(tmp_path / "pg.env", cfg)
    base = ["--env-file", str(env_file), "--dataset", cfg.dataset]

    # 1. dossier create --json
    created = cli_json(
        capsys,
        [
            *base,
            "dossier",
            "create",
            "cli-victor",
            "--name",
            "Victor Culprit",
            "--employee-id",
            "p-00004",
            "--json",
        ],
    )
    assert created["ok"] is True
    assert created["command"] == "dossier.create"
    assert created["data"]["slug"] == "cli-victor"
    assert created["data"]["state"] == "lead"

    # 2. dossier update --json (including error envelope on JEL-* line ID)
    bad = cli_json(
        capsys,
        [*base, "dossier", "update", "cli-victor", "--entry", "JEL-00000100", "--json"],
        expect_rc=1,
    )
    assert bad["ok"] is False
    assert bad["error"]["type"] == "ValueError"

    updated = cli_json(
        capsys,
        [
            *base,
            "dossier",
            "update",
            "cli-victor",
            "--state",
            "ready_to_accuse",
            "--entry",
            entries["shell_ap_1"],
            "--entry",
            entries["shell_pay_1"],
            "--doc",
            "doc-vic-po",
            "--record",
            "policy/POL-PROC.html",
            "--json",
        ],
    )
    assert updated["command"] == "dossier.update"
    assert updated["data"]["confidence_tier"] == "TIER_1_PROVEN"
    assert updated["data"]["gate_active_proof"] is True
    assert updated["data"]["gate_exoneration_checked"] is True

    # 3. dossier exonerate --json
    exonerated = cli_json(
        capsys,
        [
            *base,
            "dossier",
            "exonerate",
            "cli-victor",
            "--actor-id",
            "p-00003",
            "--reason",
            "Passive AP Preparer Trap keying invoices requested by Victor Culprit.",
            "--json",
        ],
    )
    assert exonerated["command"] == "dossier.exonerate"
    assert exonerated["data"]["exonerated_actors"] == [
        ["p-00003", "Passive AP Preparer Trap keying invoices requested by Victor Culprit."]
    ]

    # 4. dossier draft-reasoning --json
    drafted = cli_json(capsys, [*base, "dossier", "draft-reasoning", "cli-victor", "--json"])
    assert drafted["command"] == "dossier.draft-reasoning"
    reasoning_text = drafted["data"]
    assert isinstance(reasoning_text, str)
    assert 50 <= len(reasoning_text) <= 4000

    # 5. dossier show --json
    shown = cli_json(capsys, [*base, "dossier", "show", "cli-victor", "--json"])
    assert shown["command"] == "dossier.show"
    assert shown["data"]["reasoning"] == reasoning_text
    assert shown["data"]["confidence_tier"] == "TIER_1_PROVEN"

    # 6. dossier export --output <path> --json
    out_md = tmp_path / "reports" / "cli-victor.md"
    exported = cli_json(
        capsys,
        [*base, "dossier", "export", "cli-victor", "--output", str(out_md), "--json"],
    )
    assert exported["command"] == "dossier.export"
    markdown = exported["data"]
    assert out_md.is_file()
    assert out_md.read_text(encoding="utf-8") == markdown

    # Verify all required judge-ready walkthrough sections and grounded facts are present.
    for token in (
        "# Case Dossier Walkthrough: cli-victor",
        "Victor Culprit",
        "p-00004",
        "TIER_1_PROVEN",
        "Gate 1",
        "Gate 2",
        "Gate 3",
        "PASS",
        entries["shell_ap_1"],
        entries["shell_pay_1"],
        "24,500.00",
        "doc-vic-po",
        "po_7741.html",
        "policy/POL-PROC.html",
        "Procurement and Receiving Policy",
        "p-00003",
        "Evan Clerk",
        "Passive AP Preparer Trap",
        reasoning_text,
    ):
        assert token in markdown, f"Missing expected token in exported Markdown: {token!r}"


def test_real_static_control_codes_enable_tier2_and_block_delegation_exoneration(
    pg_base_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Real static_controls finding codes drive TIER_2_CORROBORATED and block bad delegation exoneration."""
    with ephemeral_schema_ctx(pg_base_config, tmp_path, prefix="test_t09_codes_") as cfg:
        assert cfg.ledger_path is not None and cfg.records_dir is not None
        write_records(
            cfg.records_dir,
            [
                (
                    "authority_matrix/all.csv",
                    "authority_matrix",
                    "all",
                    "Authority Matrix",
                    (
                        "Role,Title,Approval limit,Scope\n"
                        "exec,Executive,Unlimited,all\n"
                        "controller,Controller,50000.00,own function\n"
                        "ap_clerk,AP Clerk,0.00,own function\n"
                        "ops_mgr,Operations Manager,25000.00,own function\n"
                    ),
                ),
                (
                    "access_rights/all.csv",
                    "access_rights",
                    "all",
                    "Access Rights",
                    (
                        "Role,Title,Right\n"
                        "ap_clerk,AP Clerk,enter supplier invoices\n"
                        "controller,Controller,post manual journals\n"
                        "ops_mgr,Operations Manager,approve supplier invoices\n"
                    ),
                ),
                (
                    "company/staff-directory.csv",
                    "staff",
                    "all",
                    "Staff Directory",
                    (
                        "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
                        "p-00001,1001,Alice Controller,Controller,Finance,HQ,p-00002\n"
                        "p-00002,1002,Bob Executive,Executive,Executive,HQ,-\n"
                        "p-00003,1003,Evan Clerk,AP Clerk,Finance,HQ,p-00001\n"
                        "p-00004,1004,Victor Culprit,Operations Manager,Operations,HQ,p-00002\n"
                    ),
                ),
                (
                    "chart_of_accounts/all.csv",
                    "chart_of_accounts",
                    "all",
                    "Chart of Accounts",
                    "Account,Name\n1010,Cash Operating\n2010,Accounts Payable\n6010,Consulting Expense\n",
                ),
                (
                    "company/supplier-list.csv",
                    "suppliers",
                    "all",
                    "Supplier List",
                    "Supplier ID,Name,Category,City\nsupplier-00001,Reliable Parts Inc,Parts,Boston\n",
                ),
                (
                    "company/customer-list.csv",
                    "customers",
                    "all",
                    "Customer List",
                    "Customer ID,Name,City\ncustomer-00001,Acme Corp,Chicago\n",
                ),
                (
                    "delegations/all.csv",
                    "delegations",
                    "p-00002|p-00001",
                    "Delegations",
                    (
                        "From,To,Valid from,Valid to,Scope\n"
                        "Bob Executive (p-00002),Alice Controller (p-00001),2025-01-01,2025-12-31,"
                        "standing journal approval\n"
                    ),
                ),
                (
                    "policy/POL-PROC.html",
                    "policy",
                    "p-00004",
                    "Procurement Policy",
                    "<html><body><h1>Procurement Policy</h1><p>DOA limits apply.</p></body></html>",
                ),
            ],
        )

        b = LedgerBuilder(start_line_id=100, company=("SynthMfg Inc", "SM01"))
        # Non-self-approval: Evan Clerk prepares, Victor Culprit approves $40k > $25k limit -> AUTHORITY_LIMIT_EXCEEDED
        b.add(
            1,
            [("6010 Consulting Expense", "40000.00", ""), ("2010 Accounts Payable", "", "40000.00")],
            date="03/15/2025",
            source="Accounts Payable",
            doc="INV-4001",
            memo="Reliable Parts Inc inv INV-4001",
            preparer=("Evan Clerk", "p-00003"),
            approver=("Victor Culprit", "p-00004"),
        )
        # Delegation scope breach: Alice approves $80k General wire outside 'standing journal approval' -> DELEGATION_SCOPE_MISMATCH
        b.add(
            2,
            [("6010 Consulting Expense", "80000.00", ""), ("1010 Cash Operating", "", "80000.00")],
            date="05/20/2025",
            source="General",
            doc="WIRE-8001",
            memo="Wire payment - Reliable Parts Inc consulting fee",
            preparer=("Evan Clerk", "p-00003"),
            approver=("Alice Controller", "p-00001"),
        )
        write_ledger(cfg.ledger_path, b.rows)

        gw = FakeAuditClueAdapter(
            pbc_grants={
                "GJ-2025-0000001": [
                    {"document_id": "doc-neutral-1", "filename": "inv_4001.txt", "content_type": "text/plain"}
                ],
                "GJ-2025-0000002": [
                    {"document_id": "doc-wire-2", "filename": "wire_8001.txt", "content_type": "text/plain"}
                ],
            },
            documents={
                "doc-neutral-1": b"Supplier Invoice INV-4001 for Reliable Parts Inc ($40,000.00).\n",
                "doc-wire-2": b"Wire Instruction WIRE-8001\nRequested By: Alice Controller (p-00001)\nAmount: $80,000.00\n",
            },
        )
        eng = InvestigationEngine(cfg, gateway=gw)
        eng.ingest(reset_schema=True)
        eng.run_detection()
        eng.request_pbc(["GJ-2025-0000001", "GJ-2025-0000002"])

        # Sanity: real static_controls findings exist
        finding_codes = {(f.entry_number, f.code) for f in eng.list_findings()}
        assert ("GJ-2025-0000001", "AUTHORITY_LIMIT_EXCEEDED") in finding_codes
        assert ("GJ-2025-0000002", "DELEGATION_SCOPE_MISMATCH") in finding_codes

        # 1. Non-self-approver with real AUTHORITY_LIMIT_EXCEEDED + neutral PBC + 2 records -> TIER_2_CORROBORATED
        eng.create_dossier(slug="vic-doa", actor_name="Victor Culprit", employee_id="p-00004")
        vic = eng.update_dossier(
            "vic-doa",
            add_entries=["GJ-2025-0000001"],
            add_documents=["doc-neutral-1"],
            add_records=["policy/POL-PROC.html", "authority_matrix/all.csv"],
        )
        assert vic.gate_active_proof is True
        assert vic.gate_exoneration_checked is True
        assert vic.confidence_tier == ConfidenceTier.TIER_2_CORROBORATED

        # 2. Delegation scope breach MUST NOT be wrongly exonerated by Gate 2 delegation check
        eng.create_dossier(slug="alice-wire", actor_name="Alice Controller", employee_id="p-00001")
        alice = eng.update_dossier(
            "alice-wire",
            add_entries=["GJ-2025-0000002"],
            add_documents=["doc-wire-2"],
        )
        assert alice.gate_active_proof is True
        assert alice.gate_exoneration_checked is True
        assert alice.confidence_tier == ConfidenceTier.TIER_1_PROVEN

        # 3. export_dossier must render freshly evaluated gates/tier even if underlying evidence changes
        with db.connect(cfg) as conn:
            db.set_search_path(conn, cfg.dataset)
            conn.execute(
                """
                INSERT INTO company_documents (doc_path, doc_kind, subject_ids, title, raw_text)
                VALUES (
                    'board_resolution/BR-2025-99.html',
                    'board_resolution',
                    'p-00001',
                    'Board Resolution BR-2025-99',
                    'Resolved that the Board hereby approves and authorizes GJ-2025-0000002.'
                )
                """
            )
            conn.commit()
        # Stored row is still stale TIER_1_PROVEN, but export_dossier must render fresh FAIL / TIER_3
        assert eng.get_dossier("alice-wire").confidence_tier == ConfidenceTier.TIER_1_PROVEN
        md = eng.export_dossier("alice-wire")
        assert "`TIER_3_CIRCUMSTANTIAL`" in md
        assert "`TIER_1_PROVEN`" not in md
        assert "**Gate 2 — Exoneration Check (`gate_exoneration_checked`):** FAIL —" in md





