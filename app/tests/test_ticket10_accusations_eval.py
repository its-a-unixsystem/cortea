"""Integration and gateway tests for Ticket 10: Accusation Submission, Withdrawal & Score Evaluation."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from cortea import db
from cortea.adapters.gateway import (
    FakeAuditClueAdapter,
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
)
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import ConfidenceTier, DossierState, RuleBucket, Severity
from helpers import (
    LedgerBuilder,
    cli_json,
    ephemeral_schema_ctx,
    write_ledger,
    write_pg_env_file,
    write_records,
)

# ---------------------------------------------------------------------------
# Slice 1: HttpAuditClueAdapter & FakeAuditClueAdapter accusation contracts
# ---------------------------------------------------------------------------


def test_http_adapter_accusations_submit_list_withdraw_and_security() -> None:
    secret_token = "super-secret-bearer-xyz"
    seen_requests: list[tuple[str, str, dict[str, Any] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == f"Bearer {secret_token}"
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        seen_requests.append((request.method, request.url.path, body))

        if request.method == "POST" and request.url.path == "/api/practice/accuse":
            return httpx.Response(
                200,
                json={
                    "accusation_id": "acc-100",
                    "name": body["name"],
                    "employee_id": body["employee_id"],
                    "correct": True,
                    "entries_matched": 2,
                    "entries_cited": len(body["transaction_ids"]),
                },
            )
        if request.method == "GET" and request.url.path == "/api/practice/accuse":
            return httpx.Response(
                200,
                json={
                    "limit": 200,
                    "accusations": [
                        {
                            "accusation_id": "acc-100",
                            "name": "Victor Culprit",
                            "employee_id": "p-00004",
                            "transaction_ids": ["GJ-2025-0000005", "GJ-2025-0000006"],
                            "correct": True,
                        }
                    ],
                },
            )
        if request.method == "GET" and request.url.path == "/api/final/accuse":
            return httpx.Response(
                200,
                json=[
                    {
                        "accusation_id": "acc-200",
                        "name": "Victor Culprit",
                        "employee_id": "p-00004",
                        "status": "standing",
                        "correct": None,
                        "remaining": 19,
                    }
                ],
            )
        if request.method == "DELETE" and request.url.path == "/api/final/accuse/acc-200":
            return httpx.Response(204)
        if request.method == "DELETE" and request.url.path == "/api/final/accuse/acc-201":
            return httpx.Response(
                200,
                json={"withdrawn": True},
            )
        if request.method == "POST" and request.url.path == "/api/final/accuse":
            return httpx.Response(
                429,
                headers={"Retry-After": "3"},
                text=f"rate limited token={secret_token}",
            )
        if request.method == "GET" and request.url.path == "/api/leak/accuse":
            return httpx.Response(
                500,
                text=f"server exploded with {secret_token}",
            )
        if request.method == "POST" and request.url.path == "/api/redir/accuse":
            return httpx.Response(
                302,
                headers={"Location": f"https://evil.attacker.test/steal?t={secret_token}"},
            )
        return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test",
        bearer_token=secret_token,
        transport=httpx.MockTransport(handler),
    )

    submit_resp = adapter.submit_accusation(
        "practice",
        {
            "name": "Victor Culprit",
            "employee_id": "p-00004",
            "transaction_ids": ["GJ-2025-0000005", "GJ-2025-0000006"],
            "document_ids": ["doc-1"],
            "reasoning": "X" * 60,
        },
    )
    assert submit_resp["accusation_id"] == "acc-100"
    assert submit_resp["correct"] is True
    assert submit_resp["entries_matched"] == 2

    # List handles both envelope object {"accusations": [...]} and raw JSON array [...]
    listed_practice = adapter.list_accusations("practice")
    assert len(listed_practice) == 1
    assert listed_practice[0]["accusation_id"] == "acc-100"

    listed_final = adapter.list_accusations("final")
    assert len(listed_final) == 1
    assert listed_final[0]["accusation_id"] == "acc-200"

    # Withdraw handles both 204 No Content and 200 JSON payload
    withdrawn_204 = adapter.withdraw_accusation("final", "acc-200")
    assert withdrawn_204["accusation_id"] == "acc-200"
    assert withdrawn_204["status"] == "withdrawn"

    withdrawn_200 = adapter.withdraw_accusation("final", "acc-201")
    assert withdrawn_200 == {"withdrawn": True}

    # Path traversal on accusation_id rejected locally before HTTP call
    calls_before = len(seen_requests)
    for bad_id in ("", "   ", "../acc-1", "a/b", "acc..1", "acc 1"):
        with pytest.raises(ValueError, match="Invalid accusation_id"):
            adapter.withdraw_accusation("final", bad_id)
    assert len(seen_requests) == calls_before

    # Retryable 429 redacts secret and parses Retry-After
    with pytest.raises(GatewayRetryableError) as retry_exc:
        adapter.submit_accusation("final", {"name": "Victor Culprit"})
    assert retry_exc.value.status_code == 429
    assert retry_exc.value.retry_after == 3.0
    assert secret_token not in str(retry_exc.value)
    assert "***REDACTED***" in str(retry_exc.value)

    # 500 error redacts secret
    with pytest.raises(GatewayError) as err_exc:
        adapter.list_accusations("leak")
    assert err_exc.value.status_code == 500
    assert secret_token not in str(err_exc.value)
    assert "***REDACTED***" in str(err_exc.value)

    # Cross-origin redirect blocked and secret redacted
    with pytest.raises(GatewayError, match="unapproved origin") as redir_exc:
        adapter.submit_accusation("redir", {"name": "Victor Culprit"})
    assert secret_token not in str(redir_exc.value)


def test_fake_adapter_practice_and_final_accusation_modes() -> None:
    practice_gw = FakeAuditClueAdapter(
        accusation_mode="practice",
        practice_culprits={"p-00004": ["GJ-2025-0000005", "GJ-2025-0000006"]},
    )
    ok_res = practice_gw.submit_accusation(
        "test_prac",
        {
            "name": "Victor Culprit",
            "employee_id": "p-00004",
            "transaction_ids": ["GJ-2025-0000005", "GJ-2025-0000099"],
            "document_ids": ["doc-1"],
            "reasoning": "R" * 60,
        },
    )
    assert ok_res["correct"] is True
    assert ok_res["entries_matched"] == 1
    assert ok_res["entries_cited"] == 2
    assert ok_res["status"] == "correct"

    wrong_res = practice_gw.submit_accusation(
        "test_prac",
        {
            "name": "Gavin Wrong",
            "employee_id": "p-00006",
            "transaction_ids": ["GJ-2025-0000010"],
            "document_ids": ["doc-2"],
            "reasoning": "R" * 60,
        },
    )
    assert wrong_res["correct"] is False
    assert wrong_res["entries_matched"] == 0
    assert wrong_res["entries_cited"] == 1
    assert wrong_res["status"] == "incorrect"
    assert len(practice_gw.list_accusations("test_prac")) == 2

    with pytest.raises(GatewayError, match="practice"):
        practice_gw.withdraw_accusation("test_prac", ok_res["accusation_id"])

    # Body schema mirrors the server (additionalProperties: false)
    with pytest.raises(GatewayError, match="unknown=\\['entry_numbers'\\]") as bad_body:
        practice_gw.submit_accusation(
            "test_prac",
            {
                "name": "Victor Culprit",
                "entry_numbers": ["GJ-2025-0000005"],
                "document_ids": ["doc-1"],
                "reasoning": "R" * 60,
            },
        )
    assert bad_body.value.status_code == 400

    # Final mode: blind 20-slot withdrawable standing slate
    final_gw = FakeAuditClueAdapter(accusation_mode="final", final_slot_limit=2)
    f1 = final_gw.submit_accusation(
        "test_final",
        {
            "name": "Victor Culprit",
            "employee_id": "p-00004",
            "transaction_ids": ["GJ-2025-0000005"],
            "document_ids": ["doc-1"],
            "reasoning": "R" * 60,
        },
    )
    assert f1["correct"] is None
    assert f1["status"] == "standing"
    assert f1["remaining"] == 1

    f2 = final_gw.submit_accusation(
        "test_final",
        {
            "name": "Gavin Corroborated",
            "employee_id": "p-00006",
            "transaction_ids": ["GJ-2025-0000006"],
            "document_ids": ["doc-2"],
            "reasoning": "R" * 60,
        },
    )
    assert f2["remaining"] == 0
    assert len(final_gw.list_accusations("test_final")) == 2

    # Slot limit enforced
    with pytest.raises(GatewayError, match="limit"):
        final_gw.submit_accusation(
            "test_final",
            {
                "name": "Extra Suspect",
                "employee_id": "p-00009",
                "transaction_ids": ["GJ-2025-0000007"],
                "document_ids": ["doc-3"],
                "reasoning": "R" * 60,
            },
        )

    # Withdrawal frees a slot and removes from standing list
    wd = final_gw.withdraw_accusation("test_final", f1["accusation_id"])
    assert wd == {"withdrawn": True}
    standing = final_gw.list_accusations("test_final")
    assert [item["accusation_id"] for item in standing] == [f2["accusation_id"]]


# ---------------------------------------------------------------------------
# Module-scoped ephemeral PostgreSQL fixture for Ticket 10 integration tests
# ---------------------------------------------------------------------------


def _build_ticket10_dataset(cfg: AppConfig) -> dict[str, Any]:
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
                "controller,Controller,post manual journals\n"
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
                "2010,Accounts Payable\n"
                "3100,Retained Earnings\n"
                "6010,Consulting Expense\n"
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
            "Customer ID,Name,City\ncustomer-00001,Acme Corp,Chicago\n",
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
            "policy/POL-PROC.html",
            "policy",
            "p-00004|p-00006",
            "Procurement Policy",
            (
                "<html><body><h1>Procurement Policy</h1>"
                "<p>All invoices above approval limits require independent manager sign-off.</p>"
                "</body></html>"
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
        approver=("Alice Controller", "p-00001"),
    )
    # GJ-2025-0000002 & GJ-2025-0000003: Victor Culprit shell vendor wire/AP
    b.add(
        2,
        [("6010 Consulting Expense", "24500.00", ""), ("2010 Accounts Payable", "", "24500.00")],
        date="02/10/2025",
        source="Accounts Payable",
        doc="INV-SH-101",
        memo="ShadowWorks LLC inv INV-SH-101 advisory",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Victor Culprit", "p-00004"),
    )
    b.add(
        3,
        [("6010 Consulting Expense", "19500.00", ""), ("2010 Accounts Payable", "", "19500.00")],
        date="02/15/2025",
        source="Accounts Payable",
        doc="INV-SH-102",
        memo="ShadowWorks LLC inv INV-SH-102 advisory",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Victor Culprit", "p-00004"),
    )
    # GJ-2025-0000004: Diana Disclosed (Declared Look-Alike)
    b.add(
        4,
        [("6010 Consulting Expense", "12000.00", ""), ("2010 Accounts Payable", "", "12000.00")],
        date="03/01/2025",
        source="Accounts Payable",
        doc="INV-KF-201",
        memo="Kinfolk Services Ltd inv INV-KF-201 consulting",
        preparer=("Evan Clerk", "p-00003"),
        approver=("Diana Disclosed", "p-00005"),
    )
    # GJ-2025-0000005: Gavin Corroborated (self-approved over DOA limit -> TIER_2_CORROBORATED)
    b.add(
        5,
        [("6010 Consulting Expense", "14000.00", ""), ("2010 Accounts Payable", "", "14000.00")],
        date="03/10/2025",
        source="Accounts Payable",
        doc="INV-RP-301",
        memo="Reliable Parts Inc inv INV-RP-301 consulting",
        preparer=("Gavin Corroborated", "p-00006"),
        approver=("Gavin Corroborated", "p-00006"),
    )
    # GJ-2025-0000006: Nora Lead (ledger-only lead -> TIER_3_CIRCUMSTANTIAL)
    b.add(
        6,
        [("6010 Consulting Expense", "1500.00", ""), ("2010 Accounts Payable", "", "1500.00")],
        date="03/12/2025",
        source="Accounts Payable",
        doc="INV-RP-302",
        memo="Reliable Parts Inc inv INV-RP-302 supplies",
        preparer=("Nora Lead", "p-00007"),
        approver=("Alice Controller", "p-00001"),
    )
    # Add 100 more small entries (7..106) so >100 entry count boundary can be tested natively
    for idx in range(7, 107):
        b.add(
            idx,
            [("6010 Consulting Expense", "100.00", ""), ("2010 Accounts Payable", "", "100.00")],
            date="04/01/2025",
            source="Accounts Payable",
            doc=f"INV-BULK-{idx:03d}",
            memo=f"Reliable Parts Inc inv INV-BULK-{idx:03d}",
            preparer=("Evan Clerk", "p-00003"),
            approver=("Alice Controller", "p-00001"),
        )
    write_ledger(cfg.ledger_path, b.rows)

    pbc_grants: dict[str, list[dict[str, Any]]] = {
        "GJ-2025-0000002": [
            {
                "document_id": "doc-victor-reg",
                "filename": "shadowworks_registry.html",
                "content_type": "text/html",
            },
        ],
        "GJ-2025-0000004": [
            {
                "document_id": "doc-diana-reg",
                "filename": "kinfolk_registry.html",
                "content_type": "text/html",
            },
        ],
        "GJ-2025-0000005": [
            {
                "document_id": "doc-gavin-inv",
                "filename": "gavin_invoice.html",
                "content_type": "text/html",
            },
        ],
        "GJ-2025-0000007": [
            {
                "document_id": f"doc-bulk-{i:02d}",
                "filename": f"bulk_{i:02d}.html",
                "content_type": "text/html",
            }
            for i in range(1, 22)
        ],
    }
    documents: dict[str, bytes] = {
        "doc-victor-reg": (
            b"<html><body><h1>Company Registry Extract</h1>"
            b"<p>Entity: ShadowWorks LLC</p>"
            b"<p>Director and Beneficial Owner: Victor Culprit (p-00004)</p>"
            b"</body></html>"
        ),
        "doc-diana-reg": (
            b"<html><body><h1>Company Registry Extract</h1>"
            b"<p>Entity: Kinfolk Services Ltd</p>"
            b"<p>Beneficial Owner / Director: Diana Disclosed (p-00005)</p>"
            b"</body></html>"
        ),
        "doc-gavin-inv": (
            b"<html><body><h1>Supplier Invoice INV-RP-301</h1>"
            b"<p>Supplier: Reliable Parts Inc. Amount: $14,000.00.</p>"
            b"</body></html>"
        ),
    }
    for i in range(1, 22):
        documents[f"doc-bulk-{i:02d}"] = (
            f"<html><body><p>Routine invoice copy #{i}</p></body></html>".encode()
        )

    return {
        "pbc_grants": pbc_grants,
        "documents": documents,
        "bulk_entries": [f"GJ-2025-{idx:07d}" for idx in range(7, 107)],
        "bulk_docs": [f"doc-bulk-{i:02d}" for i in range(1, 22)],
    }


@pytest.fixture(scope="module")
def t10_env(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[dict[str, Any]]:
    """ONE module-scoped ephemeral schema shared by all Ticket 10 PostgreSQL tests."""
    root = tmp_path_factory.mktemp("ticket10")
    with ephemeral_schema_ctx(pg_base_config, root, prefix="test_t10_") as cfg:
        meta = _build_ticket10_dataset(cfg)
        seed_gw = FakeAuditClueAdapter(
            pbc_grants=meta["pbc_grants"],
            documents=meta["documents"],
            initial_units_used=0,
        )
        eng = InvestigationEngine(cfg, gateway=seed_gw)
        eng.ingest(reset_schema=True)
        eng.run_detection()
        eng.request_pbc(["GJ-2025-0000002", "GJ-2025-0000004", "GJ-2025-0000005", "GJ-2025-0000007"])
        yield {
            "cfg": cfg,
            "root": root,
            "meta": meta,
            "pbc_units_used": seed_gw.get_usage(cfg.dataset)["units_used"],
        }


def _clean_dossiers_and_accusations(cfg: AppConfig) -> None:
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        tables = db.existing_tables(conn, cfg.dataset)
        if "accusations" in tables:
            conn.execute("DELETE FROM accusations")
        if "dossiers" in tables:
            conn.execute("DELETE FROM dossiers")
        conn.commit()


# ---------------------------------------------------------------------------
# Slice 2: Local pre-validation gates (zero gateway calls on every failure)
# ---------------------------------------------------------------------------


def test_submit_accusation_prevalidation_blocks_all_invalid_inputs_before_network(
    t10_env: dict[str, Any],
) -> None:
    cfg: AppConfig = t10_env["cfg"]
    meta: dict[str, Any] = t10_env["meta"]
    _clean_dossiers_and_accusations(cfg)

    gw = FakeAuditClueAdapter(accusation_mode="practice")
    eng = InvestigationEngine(cfg, gateway=gw)
    valid_reasoning = (
        "Victor Culprit (p-00004) is named in Company Registry Extract doc-victor-reg as "
        "Director and Beneficial Owner of off-master vendor ShadowWorks LLC and approved "
        "invoices GJ-2025-0000002 and GJ-2025-0000003."
    )

    # 1. Valid TIER_1_PROVEN dossier, but missing --confirm (confirm=False)
    eng.create_dossier(slug="victor-ok", actor_name="Victor Culprit", employee_id="p-00004")
    d_ok = eng.update_dossier(
        "victor-ok",
        add_entries=["GJ-2025-0000002", "GJ-2025-0000003"],
        add_documents=["doc-victor-reg"],
        reasoning=valid_reasoning,
    )
    assert d_ok.confidence_tier == ConfidenceTier.TIER_1_PROVEN
    assert d_ok.gate_active_proof is True
    assert d_ok.gate_exoneration_checked is True

    with pytest.raises(ValueError, match="--confirm"):
        eng.submit_accusation("victor-ok", confirm=False)

    # 2. Reasoning too short (< 50 chars) & too long (> 4000 chars) & HTML markup
    eng.update_dossier("victor-ok", reasoning="Too short reasoning.")
    with pytest.raises(ValueError, match="50"):
        eng.submit_accusation("victor-ok", confirm=True)

    eng.update_dossier("victor-ok", reasoning="A" * 4001)
    with pytest.raises(ValueError, match="4000"):
        eng.submit_accusation("victor-ok", confirm=True)

    eng.update_dossier("victor-ok", reasoning="<script>alert(1)</script> " + ("x" * 60))
    with pytest.raises(ValueError, match="plain-text|HTML"):
        eng.submit_accusation("victor-ok", confirm=True)

    # Restore valid reasoning
    eng.update_dossier("victor-ok", reasoning=valid_reasoning)

    # 3. Name > 120 chars
    eng.create_dossier(slug="long-name", actor_name="V" * 121, employee_id="p-00004")
    eng.update_dossier(
        "long-name",
        add_entries=["GJ-2025-0000002"],
        add_documents=["doc-victor-reg"],
        reasoning=valid_reasoning,
    )
    with pytest.raises(ValueError, match="120"):
        eng.submit_accusation("long-name", confirm=True)

    # 4. Empty employee_id & short name (<2) simulated via direct dossier state guard
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            "UPDATE dossiers SET actor_name = 'X', employee_id = 'p-00004' WHERE slug = 'long-name'"
        )
        conn.commit()
    with pytest.raises(ValueError, match="2"):
        eng.submit_accusation("long-name", confirm=True)

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            "UPDATE dossiers SET actor_name = 'Victor Culprit', employee_id = '  ' "
            "WHERE slug = 'long-name'"
        )
        conn.commit()
    with pytest.raises(ValueError, match="employee_id"):
        eng.submit_accusation("long-name", confirm=True)

    # 5. Entry count bounds: 0 entries and 101 entries, plus invalid entry in DB
    eng.create_dossier(slug="entry-bounds", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "entry-bounds",
        add_documents=["doc-victor-reg"],
        reasoning=valid_reasoning,
    )
    with pytest.raises(ValueError, match="Journal Entr"):
        eng.submit_accusation("entry-bounds", confirm=True)

    eng.update_dossier(
        "entry-bounds",
        add_entries=["GJ-2025-0000002", *meta["bulk_entries"]],
    )
    with pytest.raises(ValueError, match="100"):
        eng.submit_accusation("entry-bounds", confirm=True)

    # 6. Document count bounds: 0 docs and 21 docs
    eng.create_dossier(slug="doc-bounds", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "doc-bounds",
        add_entries=["GJ-2025-0000002"],
        reasoning=valid_reasoning,
    )
    with pytest.raises(ValueError, match="document_id|PBC Document|TIER_3"):
        eng.submit_accusation("doc-bounds", confirm=True)

    eng.update_dossier(
        "doc-bounds",
        add_documents=["doc-victor-reg", *meta["bulk_docs"][:20]],
    )
    with pytest.raises(ValueError, match="20"):
        eng.submit_accusation("doc-bounds", confirm=True)

    # 7. TIER_3_CIRCUMSTANTIAL (Nora Lead: fails gate_active_proof)
    eng.create_dossier(slug="nora-tier3", actor_name="Nora Lead", employee_id="p-00007")
    d_nora = eng.update_dossier(
        "nora-tier3",
        add_entries=["GJ-2025-0000006"],
        add_documents=["doc-bulk-01"],
        reasoning=valid_reasoning,
    )
    assert d_nora.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    assert d_nora.gate_active_proof is False
    with pytest.raises(ValueError, match="TIER_3_CIRCUMSTANTIAL|gate_active_proof"):
        eng.submit_accusation("nora-tier3", confirm=True)

    # 8. Declared Look-Alike (Diana Disclosed: fails gate_exoneration_checked)
    eng.create_dossier(slug="diana-gate2", actor_name="Diana Disclosed", employee_id="p-00005")
    d_diana = eng.update_dossier(
        "diana-gate2",
        add_entries=["GJ-2025-0000004"],
        add_documents=["doc-diana-reg"],
        reasoning=valid_reasoning,
    )
    assert d_diana.gate_active_proof is True
    assert d_diana.gate_exoneration_checked is False
    with pytest.raises(ValueError, match="gate_exoneration_checked|TIER_3_CIRCUMSTANTIAL"):
        eng.submit_accusation("diana-gate2", confirm=True)

    # 9. Explicitly test ungranted doc & missing entry in DB (simulating tampered/stale dossier)
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            "UPDATE dossiers SET entry_numbers = '[\"GJ-9999-9999999\"]'::jsonb "
            "WHERE slug = 'victor-ok'"
        )
        conn.commit()
    with pytest.raises(ValueError, match="GJ-9999-9999999"):
        eng.submit_accusation("victor-ok", confirm=True)

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            "UPDATE dossiers SET entry_numbers = '[\"GJ-2025-0000002\"]'::jsonb, "
            "document_ids = '[\"doc-not-in-vault\"]'::jsonb WHERE slug = 'victor-ok'"
        )
        conn.commit()
    with pytest.raises(ValueError, match="doc-not-in-vault"):
        eng.submit_accusation("victor-ok", confirm=True)

    # ZERO network calls were made across all validation failures!
    assert gw.accusation_submissions == []
    assert eng.get_dossier("victor-ok").state != DossierState.ACCUSED


# ---------------------------------------------------------------------------
# Slice 3: Practice mode submission, persistence, dossier transition & eval
# ---------------------------------------------------------------------------


def test_practice_mode_submission_listing_and_score_eval(t10_env: dict[str, Any]) -> None:
    cfg: AppConfig = t10_env["cfg"]
    _clean_dossiers_and_accusations(cfg)

    gw = FakeAuditClueAdapter(
        accusation_mode="practice",
        practice_culprits={"p-00004": ["GJ-2025-0000002"]},
        initial_units_used=4,
        transient_failures=[(429, 0.0), (503, 0.0)],
    )
    eng = InvestigationEngine(cfg, gateway=gw)
    with db.connect(cfg) as conn:
        started = conn.execute("SELECT clock_timestamp()").fetchone()[0]

    # Create TIER_1_PROVEN culprit dossier (Victor) and TIER_2_CORROBORATED non-culprit dossier (Gavin)
    eng.create_dossier(slug="victor-prac", actor_name="Victor Culprit", employee_id="p-00004")
    d_vic = eng.update_dossier(
        "victor-prac",
        add_entries=["GJ-2025-0000002", "GJ-2025-0000003"],
        add_documents=["doc-victor-reg"],
        reasoning=(
            "Company Registry Extract doc-victor-reg identifies Victor Culprit (p-00004) as "
            "Director and Beneficial Owner of unregistered supplier ShadowWorks LLC across "
            "GJ-2025-0000002 and GJ-2025-0000003."
        ),
    )
    assert d_vic.confidence_tier == ConfidenceTier.TIER_1_PROVEN
    eng.exonerate_actor(
        "victor-prac",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying received ShadowWorks LLC invoices.",
    )

    eng.create_dossier(slug="gavin-prac", actor_name="Gavin Corroborated", employee_id="p-00006")
    d_gav = eng.update_dossier(
        "gavin-prac",
        add_entries=["GJ-2025-0000005"],
        add_documents=["doc-gavin-inv"],
        add_records=["policy/POL-PROC.html", "authority_matrix/all.csv"],
        reasoning=(
            "Gavin Corroborated (p-00006) self-approved invoice INV-RP-301 (GJ-2025-0000005) for "
            "$14,000 exceeding his $5,000 DOA limit per authority_matrix/all.csv and policy/POL-PROC.html, "
            "supported by PBC document doc-gavin-inv."
        ),
    )
    assert d_gav.confidence_tier == ConfidenceTier.TIER_2_CORROBORATED

    # Submit both accusations; transient 429/503 are retried under the shared request quota
    res_vic = eng.submit_accusation("victor-prac", confirm=True)
    assert res_vic.accusation_id is not None
    assert res_vic.status == "correct"
    assert set(gw.accusation_submissions[0][1]) == {
        "name", "employee_id", "transaction_ids", "document_ids", "reasoning",
    }
    assert gw.accusation_submissions[0][1]["transaction_ids"] == [
        "GJ-2025-0000002", "GJ-2025-0000003",
    ]
    with db.connect(cfg) as conn:
        reserved = conn.execute(
            "SELECT count(*) FROM cortea_pbc_protocol.request_slots WHERE started_at >= %s",
            (started,),
        ).fetchone()[0]
    assert reserved == 3
    assert res_vic.metadata["correct"] is True
    assert res_vic.metadata["entries_matched"] == 1
    assert res_vic.metadata["entries_cited"] == 2
    assert eng.get_dossier("victor-prac").state == DossierState.ACCUSED

    res_gav = eng.submit_accusation("gavin-prac", confirm=True)
    assert res_gav.accusation_id is not None
    assert res_gav.status == "incorrect"
    assert res_gav.metadata["correct"] is False
    assert res_gav.metadata["entries_matched"] == 0
    assert res_gav.metadata["entries_cited"] == 1
    assert eng.get_dossier("gavin-prac").state == DossierState.ACCUSED

    # Verify accusations persisted in PostgreSQL
    listed = eng.list_accusations()
    assert len(listed) == 2
    assert {item.accusation_id for item in listed} == {res_vic.accusation_id, res_gav.accusation_id}
    assert {item.metadata["dossier_slug"] for item in listed} == {"victor-prac", "gavin-prac"}

    # Verify practice score evaluation
    score = eng.evaluate_score()
    assert score.dataset == cfg.dataset
    assert score.accusations_submitted == 2
    assert score.culprits_found == 1
    assert score.culprits_total == 6
    assert score.wrong_accusations == 1
    assert score.standing_accusations == 2
    assert score.remaining_slots is None
    assert score.metered_units_used == 4
    assert score.tier_counts[ConfidenceTier.TIER_1_PROVEN.value] == 1
    assert score.tier_counts[ConfidenceTier.TIER_2_CORROBORATED.value] == 1
    assert score.tier_counts[ConfidenceTier.TIER_3_CIRCUMSTANTIAL.value] == 0

    by_slug = {d["dossier_slug"]: d for d in score.details}
    assert by_slug["victor-prac"]["correct"] is True
    assert by_slug["victor-prac"]["entries_matched"] == 1
    assert by_slug["victor-prac"]["entries_cited"] == 2
    assert by_slug["gavin-prac"]["correct"] is False
    assert by_slug["gavin-prac"]["entries_matched"] == 0
    assert by_slug["gavin-prac"]["entries_cited"] == 1


# ---------------------------------------------------------------------------
# Slice 4: Final mode standing submission, listing, withdrawal & eval slots
# ---------------------------------------------------------------------------


def test_final_mode_standing_submission_withdrawal_and_eval_slots(
    t10_env: dict[str, Any],
) -> None:
    cfg: AppConfig = t10_env["cfg"]
    _clean_dossiers_and_accusations(cfg)

    gw = FakeAuditClueAdapter(
        accusation_mode="final",
        final_slot_limit=20,
        initial_units_used=7,
    )
    eng = InvestigationEngine(cfg, gateway=gw)

    eng.create_dossier(slug="victor-fin", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "victor-fin",
        add_entries=["GJ-2025-0000002"],
        add_documents=["doc-victor-reg"],
        reasoning=(
            "Company Registry Extract doc-victor-reg establishes Victor Culprit (p-00004) as "
            "undisclosed beneficial owner of ShadowWorks LLC on entry GJ-2025-0000002."
        ),
    )
    eng.exonerate_actor(
        "victor-fin",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying received invoices.",
    )

    eng.create_dossier(slug="gavin-fin", actor_name="Gavin Corroborated", employee_id="p-00006")
    eng.update_dossier(
        "gavin-fin",
        add_entries=["GJ-2025-0000005"],
        add_documents=["doc-gavin-inv"],
        add_records=["policy/POL-PROC.html", "authority_matrix/all.csv"],
        reasoning=(
            "Gavin Corroborated (p-00006) self-approved GJ-2025-0000005 above DOA limits per "
            "authority_matrix/all.csv and policy/POL-PROC.html backed by doc-gavin-inv."
        ),
    )

    f1 = eng.submit_accusation("victor-fin", confirm=True)
    f2 = eng.submit_accusation("gavin-fin", confirm=True)
    assert f1.accusation_id is not None and f2.accusation_id is not None
    assert f1.status == "standing"
    assert f1.metadata["correct"] is None
    assert f1.metadata["remaining"] == 19
    assert f2.metadata["remaining"] == 18
    assert eng.get_dossier("victor-fin").state == DossierState.ACCUSED
    assert eng.get_dossier("gavin-fin").state == DossierState.ACCUSED

    eval_before = eng.evaluate_score()
    assert eval_before.culprits_total == 20
    assert eval_before.culprits_found is None
    assert eval_before.wrong_accusations is None
    assert eval_before.standing_accusations == 2
    assert eval_before.remaining_slots == 18
    assert eval_before.metered_units_used == 7
    assert eval_before.tier_counts[ConfidenceTier.TIER_1_PROVEN.value] == 1
    assert eval_before.tier_counts[ConfidenceTier.TIER_2_CORROBORATED.value] == 1

    # Withdraw gavin-fin standing accusation
    wd = eng.withdraw_accusation(f2.accusation_id)
    assert wd.accusation_id == f2.accusation_id
    assert wd.status == "withdrawn"
    assert wd.metadata["dossier_slug"] == "gavin-fin"
    assert eng.get_dossier("gavin-fin").state == DossierState.WITHDRAWN
    assert eng.get_dossier("victor-fin").state == DossierState.ACCUSED

    standing = eng.list_accusations()
    assert [item.accusation_id for item in standing] == [f1.accusation_id]

    eval_after = eng.evaluate_score()
    assert eval_after.accusations_submitted == 2
    assert eval_after.culprits_total == 20
    assert eval_after.culprits_found is None
    assert eval_after.wrong_accusations is None
    assert eval_after.standing_accusations == 1
    assert eval_after.remaining_slots == 19
    assert eval_after.metered_units_used == 7
    assert eval_after.tier_counts[ConfidenceTier.TIER_1_PROVEN.value] == 1
    assert eval_after.tier_counts[ConfidenceTier.TIER_2_CORROBORATED.value] == 0


# ---------------------------------------------------------------------------
# Slice 5: CLI trailing --json support for accuse submit/list/withdraw & eval
# ---------------------------------------------------------------------------


def test_cli_accuse_and_eval_trailing_json_end_to_end(
    t10_env: dict[str, Any],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg: AppConfig = t10_env["cfg"]
    root: Path = t10_env["root"]
    _clean_dossiers_and_accusations(cfg)

    env_file = write_pg_env_file(root / "t10_cli.env", cfg)
    gw = FakeAuditClueAdapter(accusation_mode="final", final_slot_limit=20, initial_units_used=5)
    monkeypatch.setattr(InvestigationEngine, "_get_gateway", lambda self: gw)

    eng = InvestigationEngine(cfg, gateway=gw)
    eng.create_dossier(slug="victor-cli", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "victor-cli",
        add_entries=["GJ-2025-0000002"],
        add_documents=["doc-victor-reg"],
        reasoning=(
            "Company Registry Extract doc-victor-reg confirms Victor Culprit (p-00004) owns "
            "ShadowWorks LLC on entry GJ-2025-0000002 without disclosure."
        ),
    )
    eng.exonerate_actor(
        "victor-cli",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying received invoices.",
    )

    base = ["--env-file", str(env_file), "--dataset", cfg.dataset]

    # Missing --confirm fails with exit 1 and JSON error envelope (trailing --json!)
    err_env = cli_json(capsys, [*base, "accuse", "submit", "victor-cli", "--json"], expect_rc=1)
    assert err_env["ok"] is False
    assert err_env["error"]["type"] == "ValueError"
    assert "--confirm" in err_env["error"]["message"]
    assert gw.accusation_submissions == []

    # Submit with --confirm and trailing --json
    sub_env = cli_json(
        capsys,
        [*base, "accuse", "submit", "victor-cli", "--confirm", "--json"],
    )
    assert sub_env["ok"] is True
    assert sub_env["command"] == "accuse.submit"
    acc_id = sub_env["data"]["accusation_id"]
    assert acc_id is not None
    assert sub_env["data"]["status"] == "standing"

    # List with trailing --json
    list_env = cli_json(capsys, [*base, "accuse", "list", "--json"])
    assert list_env["ok"] is True
    assert list_env["command"] == "accuse.list"
    assert len(list_env["data"]) == 1
    assert list_env["data"][0]["accusation_id"] == acc_id

    # Eval with trailing --json
    eval_env = cli_json(capsys, [*base, "eval", "--json"])
    assert eval_env["ok"] is True
    assert eval_env["command"] == "eval"
    assert eval_env["data"]["standing_accusations"] == 1
    assert eval_env["data"]["remaining_slots"] == 19
    assert eval_env["data"]["metered_units_used"] == 5

    # Withdraw with trailing --json
    wd_env = cli_json(capsys, [*base, "accuse", "withdraw", acc_id, "--json"])
    assert wd_env["ok"] is True
    assert wd_env["command"] == "accuse.withdraw"
    assert wd_env["data"]["status"] == "withdrawn"

    # Eval after withdrawal reflects 0 standing and 20 remaining slots
    eval_after = cli_json(capsys, [*base, "eval", "--json"])
    assert eval_after["data"]["standing_accusations"] == 0
    assert eval_after["data"]["remaining_slots"] == 20


def test_submit_accusation_re_evaluates_stale_gates_and_persists_update(
    t10_env: dict[str, Any],
) -> None:
    """submit_accusation must re-evaluate 3-gate state fresh and persist updated gates before POST."""
    cfg: AppConfig = t10_env["cfg"]
    _clean_dossiers_and_accusations(cfg)

    gw = FakeAuditClueAdapter(accusation_mode="practice")
    eng = InvestigationEngine(cfg, gateway=gw)

    eng.create_dossier(slug="victor-stale", actor_name="Victor Culprit", employee_id="p-00004")
    d0 = eng.update_dossier(
        "victor-stale",
        add_entries=["GJ-2025-0000002"],
        add_documents=["doc-victor-reg"],
        reasoning=(
            "Company Registry Extract doc-victor-reg names Victor Culprit (p-00004) as "
            "Director and Beneficial Owner of ShadowWorks LLC on entry GJ-2025-0000002."
        ),
    )
    assert d0.confidence_tier == ConfidenceTier.TIER_1_PROVEN
    assert d0.gate_exoneration_checked is True

    # New board resolution arrives after dossier update (stored dossier gates are now stale).
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        conn.execute(
            """
            INSERT INTO company_documents (doc_path, doc_kind, subject_ids, title, raw_text)
            VALUES (
                'board_resolution/BR-STALE-01.html',
                'board_resolution',
                'p-00004',
                'Board Resolution BR-STALE-01',
                'Resolved that the Board hereby approves and authorizes GJ-2025-0000002.'
            )
            """
        )
        conn.commit()

    try:
        with pytest.raises(ValueError, match="TIER_3_CIRCUMSTANTIAL|gate_exoneration_checked"):
            eng.submit_accusation("victor-stale", confirm=True)
        assert gw.accusation_submissions == []
        refreshed = eng.get_dossier("victor-stale")
        assert refreshed.gate_exoneration_checked is False
        assert refreshed.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    finally:
        with db.connect(cfg) as conn:
            db.set_search_path(conn, cfg.dataset)
            conn.execute(
                "DELETE FROM company_documents WHERE doc_path = 'board_resolution/BR-STALE-01.html'"
            )
            conn.commit()


def test_submit_accusation_enforces_gate3_for_unexonerated_adjacent_bystanders(
    t10_env: dict[str, Any],
) -> None:
    """Gate 3 blocks submission until adjacent Preparer Traps / Declared Look-Alikes on cited entries are exonerated."""
    cfg: AppConfig = t10_env["cfg"]
    _clean_dossiers_and_accusations(cfg)

    gw = FakeAuditClueAdapter(
        accusation_mode="practice",
        practice_culprits={"p-00004": ["GJ-2025-0000002"]},
    )
    eng = InvestigationEngine(cfg, gateway=gw)

    # Evan Clerk (p-00003) was naturally tagged preparer_trap_likely=TRUE on GJ-2025-0000002.
    eng.create_dossier(slug="victor-gate3", actor_name="Victor Culprit", employee_id="p-00004")
    eng.update_dossier(
        "victor-gate3",
        add_entries=["GJ-2025-0000002"],
        add_documents=["doc-victor-reg"],
        reasoning=(
            "Company Registry Extract doc-victor-reg proves Victor Culprit (p-00004) owns "
            "ShadowWorks LLC on entry GJ-2025-0000002 while AP clerk Evan Clerk only keyed it."
        ),
    )

    with pytest.raises(ValueError, match=r"Gate 3.*p-00003.*cortea dossier exonerate"):
        eng.submit_accusation("victor-gate3", confirm=True)
    assert gw.accusation_submissions == []

    eng.exonerate_actor(
        "victor-gate3",
        actor_id="p-00003",
        reason="Passive AP Preparer Trap keying received invoices.",
    )
    res = eng.submit_accusation("victor-gate3", confirm=True)
    assert res.status == "correct"
    assert len(gw.accusation_submissions) == 1

    # Single-actor dossier with no adjacent bystander submits without requiring exonerate_actor.
    eng.create_dossier(slug="gavin-gate3", actor_name="Gavin Corroborated", employee_id="p-00006")
    eng.update_dossier(
        "gavin-gate3",
        add_entries=["GJ-2025-0000005"],
        add_documents=["doc-gavin-inv"],
        add_records=["policy/POL-PROC.html", "authority_matrix/all.csv"],
        reasoning=(
            "Gavin Corroborated (p-00006) self-approved GJ-2025-0000005 exceeding DOA limits per "
            "authority_matrix/all.csv and policy/POL-PROC.html backed by doc-gavin-inv."
        ),
    )
    gavin_res = eng.submit_accusation("gavin-gate3", confirm=True)
    assert gavin_res.accusation_id is not None
    assert len(gw.accusation_submissions) == 2


def test_withdraw_on_fresh_schema_persists_record_and_eval_tier_fallback(
    pg_base_config: AppConfig,
    tmp_path: Path,
) -> None:
    """withdraw_accusation persists audit record on fresh schema; evaluate_score falls back to response tier."""
    with ephemeral_schema_ctx(pg_base_config, tmp_path, prefix="test_t10_fresh_") as cfg:
        with db.connect(cfg) as conn:
            db.ensure_schema(conn, cfg.dataset, reset=True)
            conn.commit()

        gw = FakeAuditClueAdapter(accusation_mode="final", final_slot_limit=20)
        remote = gw.submit_accusation(
            cfg.dataset,
            {
                "name": "Remote Culprit",
                "employee_id": "p-00999",
                "transaction_ids": ["GJ-2025-0000001"],
                "document_ids": ["doc-remote-1"],
                "reasoning": "R" * 60,
            },
        )
        remote_id = str(remote["accusation_id"])

        eng = InvestigationEngine(cfg, gateway=gw)
        wd = eng.withdraw_accusation(remote_id)
        assert wd.status == "withdrawn"

        with db.connect(cfg) as conn:
            db.set_search_path(conn, cfg.dataset)
            assert "accusations" in db.existing_tables(conn, cfg.dataset)
            row = conn.execute(
                "SELECT accusation_id, status, withdrawn_at FROM accusations WHERE accusation_id = %s",
                (remote_id,),
            ).fetchone()
            assert row is not None
            assert row[0] == remote_id
            assert row[1] == "withdrawn"
            assert row[2] is not None

            # Verify evaluate_score falls back to response_json['confidence_tier'] when slug is missing from dossiers
            conn.execute(
                "ALTER TABLE accusations DROP CONSTRAINT IF EXISTS accusations_dossier_slug_fkey"
            )
            conn.execute(
                """
                UPDATE accusations
                SET dossier_slug = 'deleted-dossier-slug',
                    response_json = response_json || '{"confidence_tier": "TIER_2_CORROBORATED"}'::jsonb
                WHERE accusation_id = %s
                """,
                (remote_id,),
            )
            conn.commit()

        score = eng.evaluate_score()
        assert score.accusations_submitted == 1
        assert score.details[0]["dossier_slug"] == "deleted-dossier-slug"
        assert score.details[0]["confidence_tier"] == ConfidenceTier.TIER_2_CORROBORATED.value


def test_ingest_reset_preserves_dossiers_accusations_pbc_actors_and_rules(
    pg_base_config: AppConfig,
    tmp_path: Path,
) -> None:
    """--ingest --reset drops scratch/ingest tables while preserving all durable investigation state."""
    with ephemeral_schema_ctx(pg_base_config, tmp_path, prefix="test_reset_dur_") as cfg:
        meta = _build_ticket10_dataset(cfg)
        gw = FakeAuditClueAdapter(
            pbc_grants=meta["pbc_grants"],
            documents=meta["documents"],
            accusation_mode="final",
            final_slot_limit=20,
        )
        eng = InvestigationEngine(cfg, gateway=gw)
        eng.ingest(reset_schema=True)
        eng.run_detection()
        eng.request_pbc(["GJ-2025-0000002"])

        eng.set_rule_config("expense_receipt_cap_cents", 7777)
        eng.add_sql_rule(
            code="PERSIST_RESET_RULE",
            bucket=RuleBucket.B1_CONTROL,
            points=25.0,
            severity=Severity.HIGH,
            sql="SELECT entry_number, approver_id AS actor_id, memo AS summary FROM journal_entries WHERE total_debit_cents > 2000000",
            description="Persists across --ingest --reset",
        )
        eng.create_dossier(slug="victor-reset", actor_name="Victor Culprit", employee_id="p-00004")
        eng.update_dossier(
            "victor-reset",
            add_entries=["GJ-2025-0000002"],
            add_documents=["doc-victor-reg"],
            reasoning=(
                "Company Registry Extract doc-victor-reg confirms Victor Culprit (p-00004) owns "
                "ShadowWorks LLC on GJ-2025-0000002 while Evan Clerk passively keyed it."
            ),
        )
        eng.exonerate_actor(
            "victor-reset",
            actor_id="p-00003",
            reason="Passive AP Preparer Trap keying received invoices.",
        )
        acc = eng.submit_accusation("victor-reset", confirm=True)
        assert acc.accusation_id is not None

        with db.connect(cfg) as conn:
            db.set_search_path(conn, cfg.dataset)
            conn.execute("CREATE TABLE temp_scratch (id INT)")
            pbc_actor_count_before = db.table_row_count(conn, cfg.dataset, "pbc_document_actors")
            conn.commit()
        assert pbc_actor_count_before > 0

        # Re-ingest with reset_schema=True
        pbc_calls_before = len(gw.pbc_requests)
        eng.ingest(reset_schema=True)

        # Scratch table dropped, while all durable tables survive intact
        with db.connect(cfg) as conn:
            tables = db.existing_tables(conn, cfg.dataset)
            assert "temp_scratch" not in tables
            assert db.table_row_count(conn, cfg.dataset, "pbc_document_actors") == pbc_actor_count_before
            assert db.table_row_count(conn, cfg.dataset, "accusations") == 1

        # PBC cache survived with 0 new gateway calls
        res = eng.request_pbc(["GJ-2025-0000002"])
        assert res.cached_entries == ("GJ-2025-0000002",)
        assert len(gw.pbc_requests) == pbc_calls_before

        # Dossier, accusation, dynamic_rules, and rule_config override all survived
        dossier_after = eng.get_dossier("victor-reset")
        assert dossier_after.state == DossierState.ACCUSED
        catalog = eng.list_rules()
        assert catalog.config_overrides["expense_receipt_cap_cents"] == 7777
        assert any(r.code == "PERSIST_RESET_RULE" for r in catalog.dynamic_rules)




