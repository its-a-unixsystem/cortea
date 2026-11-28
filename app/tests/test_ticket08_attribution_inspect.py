"""Integration tests for Ticket 08: PBC actor re-attribution, confidence tiers, sample caching & inspect."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import pytest
from psycopg import sql

from cortea import db
from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import ConfidenceTier
from helpers import (
    LedgerBuilder,
    cli_json,
    ephemeral_schema_ctx,
    write_ledger,
    write_pg_env_file,
    write_records,
)


def _build_ticket08_dataset(cfg: AppConfig) -> dict[str, str]:
    """Create a compact, realistic dataset exercising Preparer Trap, Culprit, Look-Alike, and all 6 inspect targets."""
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
                "controller,Controller,100000.00,own function\n"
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
    ]
    write_records(cfg.records_dir, records_items)

    b = LedgerBuilder(start_line_id=100, company=("SynthMfg Inc", "SM01"))
    # Opening balance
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

    # Off-master shell supplier invoices keyed passively by Evan Clerk (Preparer Trap!).
    # Victor Culprit does NOT appear anywhere on the ledger for these entries!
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
    shell_ap_2 = "GJ-2025-0000004"
    b.add(
        shell_ap_2,
        [("6010 Consulting Expense", "24200.00", ""), ("2010 Accounts Payable", "", "24200.00")],
        date="03/13/2025",
        source="Accounts Payable",
        doc="INV-SH-02",
        memo="Phantom Logistics LLC inv INV-SH-02",
        preparer=("Evan Clerk", "p-00003"),
        approver=("", ""),
    )
    shell_pay_2 = "GJ-2025-0000005"
    b.add(
        shell_pay_2,
        [("2010 Accounts Payable", "24200.00", ""), ("1010 Cash Operating", "", "24200.00")],
        date="03/14/2025",
        source="Cash Disbursements",
        doc="INV-SH-02",
        memo="AP pymt - Phantom Logistics LLC inv INV-SH-02",
        preparer=("Evan Clerk", "p-00003"),
        approver=("", ""),
    )

    # Disclosed look-alike supplier entry involving Diana Disclosed (p-00005).
    disclosed_ap = "GJ-2025-0000006"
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

    # Corroborated breach entry for Gavin Corroborated (p-00006, limit $5k, no manual-journal right).
    corrob_entry = "GJ-2025-0000007"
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

    # Circumstantial ledger-only lead for Nora Lead (p-00007, no PBC docs fetched).
    lead_entry = "GJ-2025-0000008"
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

    # Routine clean AP entries for Reliable Parts Inc (baseline).
    for idx in range(9, 15):
        b.add(
            idx,
            [("1400 Inventory", "2000.00", ""), ("2010 Accounts Payable", "", "2000.00")],
            date=f"02/{idx:02d}/2025",
            source="Accounts Payable",
            doc=f"INV-RP-{idx}",
            memo=f"Reliable Parts Inc inv INV-RP-{idx}",
            preparer=("Evan Clerk", "p-00003"),
            approver=("Alice Controller", "p-00001"),
        )

    write_ledger(cfg.ledger_path, b.rows)
    return {
        "shell_ap_1": shell_ap_1,
        "shell_pay_1": shell_pay_1,
        "shell_ap_2": shell_ap_2,
        "shell_pay_2": shell_pay_2,
        "disclosed_ap": disclosed_ap,
        "corrob_entry": corrob_entry,
        "lead_entry": lead_entry,
    }


@pytest.fixture(scope="module")
def _ticket08_module_schema(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[AppConfig, dict[str, str]]]:
    """Ingest the synthetic Ticket 08 dataset ONCE per module in an ephemeral schema dropped on teardown."""
    root = tmp_path_factory.mktemp("ticket08")
    with ephemeral_schema_ctx(pg_base_config, root, prefix="test_t08_") as cfg:
        entries = _build_ticket08_dataset(cfg)
        InvestigationEngine(cfg, gateway=FakeAuditClueAdapter()).ingest(reset_schema=True)
        yield cfg, entries


@pytest.fixture
def ticket08_env(
    _ticket08_module_schema: tuple[AppConfig, dict[str, str]],
    tmp_path: Path,
) -> tuple[AppConfig, dict[str, str]]:
    """Fast per-test reset: clear pbc_* vault tables and assign a fresh local vault_dir."""
    base_cfg, entries = _ticket08_module_schema
    with db.connect(base_cfg) as conn:
        pbc_tables = sorted(
            {"pbc_entry_cache", "pbc_documents", "pbc_pending_batches", "pbc_document_actors"}
            & db.existing_tables(conn, base_cfg.dataset)
        )
        if pbc_tables:
            db.set_search_path(conn, base_cfg.dataset)
            tbls = sql.SQL(", ").join(sql.Identifier(t) for t in pbc_tables)
            conn.execute(sql.SQL("TRUNCATE TABLE {}").format(tbls))
            conn.commit()
    return replace(base_cfg, vault_dir=tmp_path / "vault"), entries


def test_pbc_actor_extraction_and_reattribution_promotes_culprit_above_preparer_trap(
    ticket08_env: tuple[AppConfig, dict[str, str]],
    tmp_path: Path,
) -> None:
    base_cfg, entries = ticket08_env
    cfg = replace(base_cfg, vault_dir=tmp_path / "vault")

    doc_po_html = (
        b"<html><head><title>Purchase Order &amp; Onboarding Packet</title></head><body>"
        b"<h1>Purchase Order PO-7741</h1>"
        b"<table class='kv'>"
        b"<tr><th>Supplier</th><td>Phantom Logistics LLC</td></tr>"
        b"<tr><th>Requested By</th><td>Victor Culprit (p-00004)</td></tr>"
        b"<tr><th>Supplier Onboarded By</th><td>Victor Culprit</td></tr>"
        b"<tr><th>Payment Terms Set By</th><td>Victor Culprit - Net 1 Immediate</td></tr>"
        b"<tr><th>Entered By</th><td>Evan Clerk (p-00003)</td></tr>"
        b"</table>"
        b"<div class='sec'><h3>Email Correspondence</h3>"
        b"<p>From: Victor Culprit (p-00004)</p>"
        b"<p>To: Evan Clerk (p-00003)</p>"
        b"<p>Please bypass normal waiting period and process Phantom Logistics LLC immediately.</p>"
        b"</div></body></html>"
    )

    doc_registry_csv = (
        b"Company,Beneficial Owner,Role,Bank Beneficiary,Goods Receipt Signer,Override User\n"
        b"Phantom Logistics LLC,Victor Culprit,Sole Director,Victor Culprit (p-00004),"
        b"Victor Culprit,Victor Culprit\n"
    )

    gw = FakeAuditClueAdapter(
        pbc_grants={
            entries["shell_ap_1"]: [
                {
                    "document_id": "doc-po-7741",
                    "filename": "po_7741_onboarding.html",
                    "content_type": "text/html",
                },
                {
                    "document_id": "doc-reg-7741",
                    "filename": "registry_and_grn_override.csv",
                    "content_type": "text/csv",
                },
            ]
        },
        documents={
            "doc-po-7741": doc_po_html,
            "doc-reg-7741": doc_registry_csv,
        },
    )

    engine = InvestigationEngine(cfg, gateway=gw)
    engine.run_detection()

    # Before PBC: Evan Clerk (Preparer Trap) ranks high on ledger data alone,
    # Victor Culprit is absent or TIER_3_CIRCUMSTANTIAL.
    suspects_before = engine.list_suspects(limit=25)
    before_by_id = {s.actor_id: s for s in suspects_before}
    assert "p-00003" in before_by_id
    assert before_by_id["p-00003"].confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert "p-00004" not in before_by_id or (
        before_by_id["p-00004"].confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    )

    # Fetch PBC documents -> automatically extracts pbc_document_actors & re-attributes suspects!
    pbc_res = engine.request_pbc([entries["shell_ap_1"]], dry_run=False)
    assert pbc_res.net_new_units == 1
    assert len(pbc_res.documents) == 2

    # Verify all 8 evidentiary roles were populated in pbc_document_actors for Victor Culprit.
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        actor_roles = {
            (str(aid), str(role), bool(active))
            for aid, role, active in conn.execute(
                "SELECT actor_id, evidentiary_role, is_active_culpability FROM pbc_document_actors"
            )
        }
    victor_active_roles = {role for aid, role, active in actor_roles if aid == "p-00004" and active}
    expected_roles = {
        "requester",
        "payment_terms_setter",
        "goods_receipt_signer",
        "registry_owner_or_director",
        "supplier_onboarder",
        "bank_beneficiary",
        "override_user",
        "correspondence_author",
    }
    assert expected_roles.issubset(victor_active_roles), f"Missing roles: {expected_roles - victor_active_roles}"
    # Passive clerical clerk must NOT have active culpability roles from these docs.
    evan_active_roles = {role for aid, role, active in actor_roles if aid == "p-00003" and active}
    assert evan_active_roles == set()

    # After PBC: Victor Culprit shoots to #1 as TIER_1_PROVEN with 2 linked PBC docs,
    # while passive Evan Clerk is shifted down and marked preparer_trap_likely.
    suspects_after = engine.list_suspects(limit=25)
    after_by_id = {s.actor_id: s for s in suspects_after}
    assert suspects_after[0].actor_id == "p-00004"
    victor = after_by_id["p-00004"]
    evan = after_by_id["p-00003"]
    assert victor.confidence_tier == ConfidenceTier.TIER_1_PROVEN
    assert victor.pbc_documents_linked == 2
    assert victor.preparer_trap_likely is False
    assert victor.score > evan.score
    assert evan.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert evan.preparer_trap_likely is True
    assert evan.score < before_by_id["p-00003"].score

    # Re-running detect preserves identical PBC re-attribution & idempotency!
    engine.run_detection()
    suspects_redetect = engine.list_suspects(limit=25)
    assert suspects_redetect[0].actor_id == "p-00004"
    assert suspects_redetect[0].confidence_tier == ConfidenceTier.TIER_1_PROVEN
    assert suspects_redetect[0].pbc_documents_linked == 2
    assert suspects_redetect[0].score == pytest.approx(victor.score)


def test_confidence_tiers_exoneration_and_sample_cache_prioritization(
    ticket08_env: tuple[AppConfig, dict[str, str]],
    tmp_path: Path,
) -> None:
    """Verify TIER_1_PROVEN > TIER_2_CORROBORATED > TIER_3_CIRCUMSTANTIAL, look-alike blocking, and sample cache flagging."""
    base_cfg, entries = ticket08_env
    cfg = replace(base_cfg, vault_dir=tmp_path / "vault_tiers")

    # 1. Active smoking-gun PBC for Victor Culprit (p-00004) on shell_ap_1 -> TIER_1_PROVEN.
    doc_victor = (
        b"Supplier: Phantom Logistics LLC\n"
        b"Beneficial Owner: Victor Culprit (p-00004)\n"
        b"Override User: Victor Culprit (p-00004)\n"
    )
    # 2. Corroborating (non-smoking-gun) PBC for Gavin Corroborated (p-00006) on corrob_entry -> TIER_2_CORROBORATED
    #    (paired with multiple Company Records/control breaches: DOA + access right + self-approval + policy doc).
    doc_gavin = (
        b"Inventory Adjustment Memo\n"
        b"Facility: PLANT-1\n"
        b"Reference: ADJ-PLANT-1\n"
        b"Noted Personnel: Gavin Corroborated (p-00006)\n"
        b"Variance Amount: $18,000.00\n"
    )
    # 3. Active PBC for Diana Disclosed (p-00005) on Kinfolk Services Ltd (supplier-00002),
    #    which is properly disclosed in disclosures/all.csv -> exoneration blocks TIER_1_PROVEN!
    doc_diana = (
        b"Supplier: Kinfolk Services Ltd (supplier-00002)\n"
        b"Requested By: Diana Disclosed (p-00005)\n"
        b"Director: Diana Disclosed\n"
    )

    gw = FakeAuditClueAdapter(
        pbc_grants={
            entries["shell_ap_1"]: [
                {"document_id": "doc-vic-1", "filename": "victor_registry.txt", "content_type": "text/plain"}
            ],
            entries["shell_ap_2"]: [
                {"document_id": "doc-vic-2", "filename": "victor_inv2.txt", "content_type": "text/plain"}
            ],
            entries["corrob_entry"]: [
                {"document_id": "doc-gav-1", "filename": "plant1_memo.txt", "content_type": "text/plain"}
            ],
            entries["disclosed_ap"]: [
                {"document_id": "doc-dia-1", "filename": "kinfolk_po.txt", "content_type": "text/plain"}
            ],
        },
        documents={
            "doc-vic-1": doc_victor,
            "doc-vic-2": doc_victor,
            "doc-gav-1": doc_gavin,
            "doc-dia-1": doc_diana,
        },
    )

    engine = InvestigationEngine(cfg, gateway=gw)
    engine.run_detection()

    # Check sample BEFORE any PBC fetch.
    samples_before = engine.propose_sample(max_per_cluster=2)
    off_master_before = next(p for p in samples_before if p.kind == "SHELL_OR_OFF_MASTER_WIRE")
    assert len(off_master_before.proposed_entry_numbers) == 2
    assert off_master_before.net_new_unit_cost == 2
    assert off_master_before.cached_entry_numbers == ()

    # Fetch PBC for shell_ap_1 (1 of 2 in OFF_MASTER), corrob_entry, and disclosed_ap.
    first_off_master = off_master_before.proposed_entry_numbers[0]
    second_off_master = off_master_before.proposed_entry_numbers[1]
    engine.request_pbc([first_off_master, entries["corrob_entry"], entries["disclosed_ap"]], dry_run=False)

    suspects = engine.list_suspects(limit=25)
    by_id = {s.actor_id: s for s in suspects}
    order = [s.actor_id for s in suspects]

    assert by_id["p-00004"].confidence_tier == ConfidenceTier.TIER_1_PROVEN
    assert by_id["p-00006"].confidence_tier == ConfidenceTier.TIER_2_CORROBORATED
    assert by_id["p-00006"].pbc_documents_linked >= 1
    assert by_id["p-00007"].confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert by_id["p-00007"].pbc_documents_linked == 0
    # Diana Disclosed is a Declared Look-Alike -> blocked from TIER_1_PROVEN!
    assert by_id["p-00005"].declared_interest is True
    assert by_id["p-00005"].confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    # Tier ordering: TIER_1_PROVEN before TIER_2_CORROBORATED before TIER_3_CIRCUMSTANTIAL.
    assert order.index("p-00004") < order.index("p-00006") < order.index("p-00007")

    # Sample after caching first entry: net_new_unit_cost drops 2 -> 1,
    # uncached entry prioritized first, cached entry flagged cleanly.
    samples_mid = engine.propose_sample(max_per_cluster=2)
    off_master_mid = next(p for p in samples_mid if p.cluster_id == off_master_before.cluster_id)
    assert off_master_mid.net_new_unit_cost == 1
    assert off_master_mid.cached_entry_numbers == (first_off_master,)
    assert off_master_mid.proposed_entry_numbers[0] == second_off_master

    # Cache the remaining entry in OFF_MASTER -> net_new_unit_cost == 0 and deprioritized below unsampled clusters.
    engine.request_pbc([second_off_master], dry_run=False)
    samples_after = engine.propose_sample(max_per_cluster=2)
    off_master_after = next(p for p in samples_after if p.cluster_id == off_master_before.cluster_id)
    assert off_master_after.net_new_unit_cost == 0
    assert set(off_master_after.cached_entry_numbers) == {first_off_master, second_off_master}
    # Clusters with remaining net_new_unit_cost > 0 precede fully-cached net_new_unit_cost == 0 clusters.
    unsampled_indices = [i for i, p in enumerate(samples_after) if p.net_new_unit_cost > 0]
    fully_cached_indices = [i for i, p in enumerate(samples_after) if p.net_new_unit_cost == 0]
    assert unsampled_indices and fully_cached_indices
    assert max(unsampled_indices) < min(fully_cached_indices)


def test_inspect_resolves_all_six_target_kinds_and_cli_trailing_json(
    ticket08_env: tuple[AppConfig, dict[str, str]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify inspect resolves actor (p-... & emp no), counterparty, cluster, entry, company_record, and pbc_document."""
    base_cfg, entries = ticket08_env
    cfg = replace(base_cfg, vault_dir=tmp_path / "vault_inspect")

    doc_victor = (
        b"Supplier: Phantom Logistics LLC\n"
        b"Requested By: Victor Culprit (p-00004)\n"
        b"Beneficial Owner: Victor Culprit (p-00004)\n"
        b"Entered By: Evan Clerk (p-00003)\n"
    )
    doc_diana = (
        b"Supplier: Kinfolk Services Ltd (supplier-00002)\n"
        b"Director: Diana Disclosed (p-00005)\n"
    )

    gw = FakeAuditClueAdapter(
        pbc_grants={
            entries["shell_ap_1"]: [
                {"document_id": "doc-insp-1", "filename": "shell_packet.txt", "content_type": "text/plain"}
            ],
            entries["disclosed_ap"]: [
                {"document_id": "doc-insp-2", "filename": "kinfolk_reg.txt", "content_type": "text/plain"}
            ],
        },
        documents={
            "doc-insp-1": doc_victor,
            "doc-insp-2": doc_diana,
        },
    )

    engine = InvestigationEngine(cfg, gateway=gw)
    engine.run_detection()
    engine.request_pbc([entries["shell_ap_1"], entries["disclosed_ap"]], dry_run=False)

    # 1. Actor by person_id AND by employee_no
    act_pid = engine.inspect("p-00004")
    assert act_pid.kind == "actor"
    assert act_pid.target == "p-00004"
    assert act_pid.attributes["actor"]["employee_no"] == "1004"
    assert act_pid.attributes["suspect_summary"]["confidence_tier"] == ConfidenceTier.TIER_1_PROVEN
    assert any(d["document_id"] == "doc-insp-1" for d in act_pid.attributes["pbc_documents"])
    assert entries["shell_ap_1"] in [e["entry_number"] for e in act_pid.attributes["linked_entries"]]

    act_emp = engine.inspect("1004")
    assert act_emp.kind == "actor"
    assert act_emp.target == "p-00004"

    # Actor exoneration cues: Diana has disclosure exoneration, Evan has Preparer Trap exoneration.
    diana_view = engine.inspect("p-00005")
    assert diana_view.kind == "actor"
    assert any(c["type"] == "disclosure" for c in diana_view.attributes["exoneration_cues"])
    evan_view = engine.inspect("p-00003")
    assert evan_view.kind == "actor"
    assert any(c["type"] == "preparer_trap" for c in evan_view.attributes["exoneration_cues"])

    # 2. Counterparty (master supplier + off-master supplier + master customer)
    cp_master = engine.inspect("supplier-00002")
    assert cp_master.kind == "counterparty"
    assert cp_master.attributes["is_off_master"] is False
    assert cp_master.attributes["counterparty_type"] == "supplier"
    assert any(c["type"] == "disclosure" for c in cp_master.attributes["exoneration_cues"])

    cp_off = engine.inspect("Phantom Logistics LLC")
    assert cp_off.kind == "counterparty"
    assert cp_off.attributes["is_off_master"] is True
    assert entries["shell_ap_1"] in [e["entry_number"] for e in cp_off.attributes["linked_entries"]]
    assert any(d["document_id"] == "doc-insp-1" for d in cp_off.attributes["pbc_documents"])

    cp_cust = engine.inspect("customer-00001")
    assert cp_cust.kind == "counterparty"
    assert cp_cust.attributes["counterparty_type"] == "customer"

    # 3. Hypothesis Cluster
    clusters = engine.list_clusters()
    off_cluster = next(c for c in clusters if c.kind == "SHELL_OR_OFF_MASTER_WIRE")
    clu_view = engine.inspect(off_cluster.cluster_id)
    assert clu_view.kind == "cluster"
    assert clu_view.target == off_cluster.cluster_id
    assert entries["shell_ap_1"] in clu_view.attributes["cached_entry_numbers"]
    assert any(d["document_id"] == "doc-insp-1" for d in clu_view.attributes["pbc_documents"])
    assert any(a["actor_id"] == "p-00004" for a in clu_view.attributes["candidate_actors"])

    # 4. Journal Entry
    je_view = engine.inspect(entries["shell_ap_1"])
    assert je_view.kind == "journal_entry"
    assert je_view.target == entries["shell_ap_1"]
    assert len(je_view.attributes["lines"]) == 2
    assert "A_OFF_MASTER_COUNTERPARTY" in je_view.attributes["rules_hit"]
    assert any(d["document_id"] == "doc-insp-1" for d in je_view.attributes["pbc_documents"])
    assert any(a["actor_id"] == "p-00004" for a in je_view.attributes["pbc_actors"])

    # 5. Company Record (HTML doc path + CSV record path)
    rec_html = engine.inspect("policy/POL-PROC.html")
    assert rec_html.kind == "company_record"
    assert rec_html.target == "policy/POL-PROC.html"
    assert "Procurement and Receiving Policy" in rec_html.attributes["title"]
    assert "stores log" in rec_html.attributes["raw_text"].lower()

    rec_csv = engine.inspect("disclosures/all.csv")
    assert rec_csv.kind == "company_record"
    assert rec_csv.attributes["kind"] == "disclosures"
    assert rec_csv.attributes["row_count"] >= 1

    # 6. Granted PBC Document
    pbc_view = engine.inspect("doc-insp-1")
    assert pbc_view.kind == "pbc_document"
    assert pbc_view.target == "doc-insp-1"
    assert pbc_view.attributes["entry_number"] == entries["shell_ap_1"]
    assert any(
        a["actor_id"] == "p-00004" and a["is_active_culpability"]
        for a in pbc_view.attributes["pbc_actors"]
    )
    assert "A_OFF_MASTER_COUNTERPARTY" in pbc_view.attributes["rules_hit"]

    # Unknown target fails cleanly with ValueError.
    with pytest.raises(ValueError, match="Could not resolve"):
        engine.inspect("NO_SUCH_TARGET_XYZ")

    # Verify CLI trailing --json on inspect, suspects, and sample!
    env_file = write_pg_env_file(tmp_path / "t08.env", cfg)
    cli_base = ["--env-file", str(env_file), "--dataset", cfg.dataset]

    insp_payload = cli_json(capsys, [*cli_base, "inspect", "p-00004", "--json"])
    assert insp_payload["ok"] is True
    assert insp_payload["command"] == "inspect"
    assert insp_payload["data"]["kind"] == "actor"
    assert insp_payload["data"]["target"] == "p-00004"

    err_payload = cli_json(capsys, [*cli_base, "inspect", "UNKNOWN_XYZ", "--json"], expect_rc=1)
    assert err_payload["ok"] is False
    assert err_payload["error"]["type"] == "ValueError"

    susp_payload = cli_json(capsys, [*cli_base, "suspects", "--json"])
    assert susp_payload["data"][0]["actor_id"] == "p-00004"
    assert susp_payload["data"][0]["confidence_tier"] == "TIER_1_PROVEN"
    assert susp_payload["data"][0]["pbc_documents_linked"] == 1

    samp_payload = cli_json(capsys, [*cli_base, "sample", "--max-per-cluster", "2", "--json"])
    off_samp = next(p for p in samp_payload["data"] if p["cluster_id"] == off_cluster.cluster_id)
    assert off_samp["net_new_unit_cost"] == 1
    assert off_samp["cached_entry_numbers"] == [entries["shell_ap_1"]]
