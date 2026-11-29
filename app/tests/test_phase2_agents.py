"""Offline unit and integration tests for Phase 2 Autonomous Agents (Discovery, Investigator, Runner)."""

from __future__ import annotations

import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "app" / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "app" / "src"))

import psycopg
import pytest
from agents.cli_client import BudgetCoordinator, BudgetExceededError, CorteaCliClient
from agents.discovery_agent import (
    DiscoveryConfig,
    deduplicate_governance_docs,
    run_discovery,
)
from agents.investigator_agent import (
    investigate_cluster,
)
from agents.llm import ScriptedLlmClient
from agents.runner import RunnerConfig, review_standing_accusations, run_pipeline
from psycopg import sql

from cortea import (
    accusations,
    attribution,
    db,
    dossiers,
    dynamic_rules,
    ledger,
    pbc,
    records,
    scoring,
    static_rules,
)
from cortea.adapters.gateway import FakeAuditClueAdapter
from cortea.cli import _dispatch, _to_jsonable, build_parser
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine


def _init_schema_tables(conn: psycopg.Connection[Any], schema: str) -> None:
    db.ensure_schema(conn, schema)
    with conn.cursor() as cur:
        cur.execute(ledger._LEDGER_DDL)
        cur.execute(records._RECORD_META_DDL + "\n" + records._CANONICAL_MASTER_DDL)
    scoring.ensure_storage(conn)
    static_rules.ensure_storage(conn)
    dynamic_rules.ensure_storage(conn)
    dossiers.ensure_dossiers_table(conn)
    accusations.ensure_accusations_table(conn)
    pbc.ensure_pbc_tables(conn)
    attribution.ensure_attribution_tables(conn)


def _make_engine_executor(engine: InvestigationEngine):
    parser = build_parser()

    def executor(args: Sequence[str]) -> dict[str, Any]:
        parsed = parser.parse_args(list(args))
        try:
            cmd_name, result = _dispatch(parsed, engine)
            return {"ok": True, "command": cmd_name, "data": _to_jsonable(result)}
        except (ValueError, KeyError, OSError, RuntimeError, psycopg.Error) as exc:
            return {"ok": False, "error": {"type": type(exc).__name__, "message": str(exc)}}

    return executor


def test_budget_coordinator_dry_run_and_caps() -> None:
    """Test BudgetCoordinator 0-unit dry-run pass-through, cluster cap, and global cap enforcement."""
    coordinator = BudgetCoordinator(max_total_units=3)

    # Fake client simulating PBC calls
    requested_dry_runs: list[list[str]] = []
    requested_live_runs: list[list[str]] = []

    def mock_executor(args: Sequence[str]) -> dict[str, Any]:
        subcmd = args[0]
        if subcmd == "pbc":
            is_dry = "--dry-run" in args
            entries = [a for a in args[1:] if not a.startswith("--")]
            if is_dry:
                requested_dry_runs.append(entries)
                net_new = 0 if entries == ["GJ-CACHED"] else len(entries)
                return {
                    "ok": True,
                    "data": {
                        "dry_run": True,
                        "requested_entries": entries,
                        "cached_entries": ["GJ-CACHED"] if entries == ["GJ-CACHED"] else [],
                        "net_new_units": net_new,
                        "documents": [],
                    },
                }
            else:
                requested_live_runs.append(entries)
                net_new = 0 if entries == ["GJ-CACHED"] else len(entries)
                return {
                    "ok": True,
                    "data": {
                        "dry_run": False,
                        "requested_entries": entries,
                        "cached_entries": ["GJ-CACHED"] if entries == ["GJ-CACHED"] else [],
                        "net_new_units": net_new,
                        "documents": [{"document_id": f"doc-{e}"} for e in entries],
                    },
                }
        return {"ok": True, "data": {}}

    cli = CorteaCliClient(dataset="test_schema", executor=mock_executor)

    # 1. Cached entry dry-run costs 0 units and does not charge cluster cap
    res0 = coordinator.request_pbc_guarded(cli, "cluster_1", ["GJ-CACHED"], max_cluster_units=2)
    assert res0.get("net_new_units") == 0
    assert coordinator.spent_new_units == 0
    assert coordinator.get_cluster_spent("cluster_1") == 0

    # 2. First live entry on cluster_1 (costs 1 unit)
    res1 = coordinator.request_pbc_guarded(cli, "cluster_1", ["GJ-001"], max_cluster_units=2)
    assert res1.get("net_new_units") == 1
    assert coordinator.spent_new_units == 1
    assert coordinator.get_cluster_spent("cluster_1") == 1

    # 3. Second live entry on cluster_1 (costs 1 unit)
    res2 = coordinator.request_pbc_guarded(cli, "cluster_1", ["GJ-002"], max_cluster_units=2)
    assert res2.get("net_new_units") == 1
    assert coordinator.spent_new_units == 2
    assert coordinator.get_cluster_spent("cluster_1") == 2

    # 4. Third live entry on cluster_1 exceeds cluster cap of 2
    with pytest.raises(BudgetExceededError, match="Budget exceeded for cluster cluster_1"):
        coordinator.request_pbc_guarded(cli, "cluster_1", ["GJ-003"], max_cluster_units=2)

    # 5. Live entry on cluster_2 (remaining global budget is 3 - 2 = 1)
    res3 = coordinator.request_pbc_guarded(cli, "cluster_2", ["GJ-101"], max_cluster_units=2)
    assert res3.get("net_new_units") == 1
    assert coordinator.spent_new_units == 3
    assert coordinator.remaining_units == 0

    # 6. Global budget is now completely exhausted
    with pytest.raises(BudgetExceededError, match="Budget exceeded"):
        coordinator.request_pbc_guarded(cli, "cluster_2", ["GJ-102"], max_cluster_units=2)


def test_discovery_agent_deduplication() -> None:
    """Test deduplicate_governance_docs suppresses .pdf copies when .html twins exist."""
    input_docs = [
        {"doc_path": "policy/POL-EXP.html", "doc_kind": "policy", "title": "Expense Policy"},
        {"doc_path": "policy/policy-exp.pdf", "doc_kind": "policy", "title": "Expense Policy"},
        {"doc_path": "company/loan_agreement.pdf", "doc_kind": "loan_agreement", "title": "Loan Agreement"},
        {"doc_path": "meeting_minutes/board_res.htm", "doc_kind": "board_resolution", "title": "Board Resolution 2025"},
        {"doc_path": "meeting_minutes/board_res.pdf", "doc_kind": "board_resolution", "title": "Board Resolution 2025"},
        {"doc_path": "invoices/inv-001.pdf", "doc_kind": "invoice", "title": "Invoice 001"},
    ]

    deduped = deduplicate_governance_docs(input_docs)
    paths = [d["doc_path"] for d in deduped]

    assert "policy/POL-EXP.html" in paths
    assert "policy/policy-exp.pdf" not in paths
    assert "company/loan_agreement.pdf" in paths
    assert "meeting_minutes/board_res.htm" in paths
    assert "meeting_minutes/board_res.pdf" not in paths
    assert "invoices/inv-001.pdf" not in paths


def test_discovery_agent_dry_run_guards_and_execution(
    ephemeral_pg_config: AppConfig,
) -> None:
    """Test Discovery Agent dynamic rule dry-run guard rejects broken/0-row/overly-broad SQL."""
    with db.connect(ephemeral_pg_config) as conn:
        _init_schema_tables(conn, ephemeral_pg_config.dataset)
        cur = conn.cursor()
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.authority_limits (role_code, title)
                VALUES ('AP_CLERK', 'AP Clerk')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.staff (person_id, employee_no, name, norm_name, title, role_code)
                VALUES ('p-01', 'EMP01', 'Alice User', 'alice user', 'AP Clerk', 'AP_CLERK')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.journal_entries (entry_number, source, preparer_id, line_count, total_debit_cents, total_credit_cents, debit_accounts, credit_accounts)
                VALUES
                    ('GJ-001', 'AP', 'p-01', 2, 10000, 10000, ARRAY['6000-EXP'], ARRAY['1000-CASH']),
                    ('GJ-002', 'AP', 'p-01', 2, 10000, 10000, ARRAY['6000-EXP'], ARRAY['1000-CASH']),
                    ('GJ-003', 'AP', 'p-01', 2, 10000, 10000, ARRAY['6000-EXP'], ARRAY['1000-CASH'])
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        conn.commit()

    engine = InvestigationEngine(ephemeral_pg_config)
    executor = _make_engine_executor(engine)
    cli = CorteaCliClient(dataset=ephemeral_pg_config.dataset, executor=executor)

    llm = ScriptedLlmClient()

    # Script the map pass JSON response
    llm.queue_json({
        "config_overrides": [
            {"key": "payment_weekdays", "value_json": "[2, 4]"},
        ],
        "sql_invariants": [
            {"name": "test_invariant", "description": "test description", "target_tables": ["journal_entries"]},
        ],
        "named_approvals_or_red_flags": [],
    })

    # Script the rule synthesis tool turns:
    # 1. Broken SQL (syntax error)
    # 2. 0-row SQL
    # 3. Overly broad SQL (> max_rule_rows = 2)
    # 4. Valid config override
    # 5. Valid SQL dynamic rule
    llm.queue_tool_loop(
        steps=[
            (
                "register_dynamic_sql_rule",
                {
                    "code": "ERR_SYNTAX",
                    "bucket": "B2_CONCEALMENT",
                    "points": 35.0,
                    "severity": "HIGH",
                    "sql": "SELECT entry_number FROM non_existent_table_xyz",
                },
            ),
            (
                "register_dynamic_sql_rule",
                {
                    "code": "ERR_ZERO",
                    "bucket": "B2_CONCEALMENT",
                    "points": 35.0,
                    "severity": "HIGH",
                    "sql": "SELECT entry_number, 'p-01' AS actor_id, 'zero' AS summary FROM journal_entries WHERE 1=0",
                },
            ),
            (
                "register_dynamic_sql_rule",
                {
                    "code": "ERR_TOO_BROAD",
                    "bucket": "B2_CONCEALMENT",
                    "points": 35.0,
                    "severity": "HIGH",
                    "sql": "SELECT entry_number, preparer_id AS actor_id, 'all rows' AS summary FROM journal_entries",
                },
            ),
            (
                "apply_rule_config",
                {
                    "key": "payment_weekdays",
                    "value_json": "[2, 4]",
                },
            ),
            (
                "register_dynamic_sql_rule",
                {
                    "code": "VALID_RULE",
                    "bucket": "B2_CONCEALMENT",
                    "points": 45.0,
                    "severity": "HIGH",
                    "sql": "SELECT entry_number, preparer_id AS actor_id, 'single match' AS summary FROM journal_entries WHERE entry_number = 'GJ-001'",
                    "description": "Matches exact suspicious entry",
                },
            ),
        ],
        final_text="Discovery completed successfully.",
    )

    disc_cfg = DiscoveryConfig(max_rule_rows=2, max_rule_hit_ratio=0.5)
    summary = run_discovery(cli, llm, disc_cfg)

    assert summary.sql_errors_count == 1
    assert summary.sql_rejections_count == 2
    assert "VALID_RULE" in summary.dynamic_rules_registered
    assert summary.overrides_applied.get("payment_weekdays") == [2, 4]

    rules_info = cli.rules_list()
    assert "VALID_RULE" in [r.get("code") for r in rules_info.get("dynamic_rules", [])]


def test_investigator_gate0_and_preparer_trap_auto_exonerate(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Test Gate-0 clears 100% resolved clusters at 0 units, and auto-exonerates Preparer Trap clerks."""
    with db.connect(ephemeral_pg_config) as conn:
        _init_schema_tables(conn, ephemeral_pg_config.dataset)
        cur = conn.cursor()
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.authority_limits (role_code, title)
                VALUES ('AP_CLERK', 'AP Clerk'), ('CFO', 'CFO')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.staff (person_id, employee_no, name, norm_name, title, role_code)
                VALUES
                    ('p-clerk', 'EMP-C', 'Cara Clerk', 'cara clerk', 'AP Clerk', 'AP_CLERK'),
                    ('p-culprit', 'EMP-D', 'Dan Culprit', 'dan culprit', 'CFO', 'CFO')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.actor_suspects (actor_id, name, role_code, score, preparer_trap_likely)
                VALUES
                    ('p-clerk', 'Cara Clerk', 'AP_CLERK', 40.0, TRUE),
                    ('p-culprit', 'Dan Culprit', 'CFO', 90.0, FALSE)
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.journal_entries (entry_number, source, preparer_id, approver_id, line_count, total_debit_cents, total_credit_cents, debit_accounts, credit_accounts)
                VALUES
                    ('GJ-RESOLVED-1', 'AP', 'p-clerk', 'p-culprit', 2, 10000, 10000, ARRAY['6000-EXP'], ARRAY['1000-CASH']),
                    ('GJ-FRAUD-1', 'AP', 'p-clerk', 'p-culprit', 2, 500000, 500000, ARRAY['6000-EXP'], ARRAY['1000-CASH'])
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.entry_risk_scores (entry_number, raw_points, buckets_hit, synergy_mult, is_resolved, final_score, amount_cents, risk_weighted_dollars, rule_codes)
                VALUES
                    ('GJ-RESOLVED-1', 40.0, 1, 1.0, TRUE, 40.0, 10000, 100.0, ARRAY['R_RESOLVED']),
                    ('GJ-FRAUD-1', 95.0, 2, 1.5, FALSE, 95.0, 500000, 5000.0, ARRAY['R_SUSPICIOUS'])
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.hypothesis_clusters (cluster_id, kind, title, score, entry_numbers, candidate_actor_ids, sample_entry_numbers, rationale)
                VALUES
                    ('cluster_resolved', 'resolved', 'Resolved Entries', 80.0, ARRAY['GJ-RESOLVED-1'], ARRAY['p-clerk'], ARRAY['GJ-RESOLVED-1'], 'Resolved entries'),
                    ('cluster_fraud', 'fraud', 'Suspicious Diversion', 95.0, ARRAY['GJ-FRAUD-1'], ARRAY['p-culprit'], ARRAY['GJ-FRAUD-1'], 'Suspicious entries')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        conn.commit()

    # Fake PBC Gateway supplying documentary evidence for GJ-FRAUD-1
    doc_bytes = b"Executive Override: Dan Culprit authorizes wire transfer to private account without PO."
    fake_gateway = FakeAuditClueAdapter(
        pbc_grants={
            "GJ-FRAUD-1": [
                {
                    "document_id": "doc_override_dan",
                    "filename": "override_approval.txt",
                    "content_type": "text/plain",
                }
            ]
        },
        documents={
            "doc_override_dan": doc_bytes,
        },
        practice_culprits={"Dan Culprit": ["GJ-FRAUD-1"]},
        accusation_mode="practice",
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=fake_gateway)
    executor = _make_engine_executor(engine)
    cli = CorteaCliClient(dataset=ephemeral_pg_config.dataset, executor=executor)

    budget = BudgetCoordinator(max_total_units=10)
    llm = ScriptedLlmClient()

    # 1. Gate 0 Short-Circuit on 100% resolved cluster (0 units spent)
    resolved_cluster = {"cluster_id": "cluster_resolved", "score": 80.0, "buckets_hit": ["B1_CONTROL"]}
    outcome_res = investigate_cluster(resolved_cluster, cli, llm, budget)
    assert outcome_res.outcome == "cleared_resolved"
    assert outcome_res.units_spent == 0

    # 2. Unresolved cluster with Preparer Trap:
    # Model fetches PBC for GJ-FRAUD-1, sees Dan Culprit authorized it, and submits culprit dossier
    llm.queue_tool_loop(
        steps=[
            ("fetch_pbc", {"entry_number": "GJ-FRAUD-1"}),
            (
                "submit_culprit_dossier",
                {
                    "actor_name": "Dan Culprit",
                    "employee_id": "p-culprit",
                    "entry_numbers": ["GJ-FRAUD-1"],
                    "document_ids": ["doc_override_dan"],
                    "reasoning": (
                        "Primary documentary evidence in PBC override doc_override_dan proves Dan Culprit directly authorized "
                        "the wire transfer override for personal diversion, while Cara Clerk only entered the voucher routinely."
                    ),
                },
            ),
        ],
        final_text="Investigation complete.",
    )

    fraud_cluster = {"cluster_id": "cluster_fraud", "score": 95.0, "buckets_hit": ["B1_CONTROL", "B2_CONCEALMENT"]}
    export_dir = tmp_path / "dossiers"
    outcome_fraud = investigate_cluster(fraud_cluster, cli, llm, budget, export_dir=export_dir)

    assert outcome_fraud.outcome == "accused"
    assert outcome_fraud.culprit_id == "p-culprit"
    assert outcome_fraud.slug is not None
    assert budget.is_already_accused("p-culprit") is True

    # Verify dossier shows Cara Clerk was auto-exonerated (Gate 3 passed)
    dossier = cli.dossier_show(outcome_fraud.slug)
    assert dossier.get("gate_exoneration_checked") is True
    exon_list = dossier.get("exonerated_actors") or dossier.get("exonerations") or []
    exonerated_ids = [e[0] if isinstance(e, (list, tuple)) else (e.get("actor_id") if isinstance(e, dict) else str(e)) for e in exon_list]
    assert "p-clerk" in exonerated_ids

    # Verify exported markdown dossier exists
    exp_file = export_dir / f"{outcome_fraud.slug}.md"
    assert exp_file.is_file()
    content = exp_file.read_text(encoding="utf-8")
    assert "Dan Culprit" in content
    assert "doc_override_dan" in content


def test_runner_review_standing_accusations_withdraws_unconfirmed(
    ephemeral_pg_config: AppConfig,
) -> None:
    """Test final-mode review_standing_accusations and --review-only withdraw unconfirmed accusations via DELETE."""
    with db.connect(ephemeral_pg_config) as conn:
        _init_schema_tables(conn, ephemeral_pg_config.dataset)
        cur = conn.cursor()
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.authority_limits (role_code, title)
                VALUES ('AP_CLERK', 'AP Clerk'), ('CFO', 'CFO')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.staff (person_id, employee_no, name, norm_name, title, role_code)
                VALUES
                    ('p-innocent', 'EMP-I', 'Irene Innocent', 'irene innocent', 'AP Clerk', 'AP_CLERK'),
                    ('p-culprit', 'EMP-D', 'Dan Culprit', 'dan culprit', 'CFO', 'CFO')
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.actor_suspects (actor_id, name, role_code, score, preparer_trap_likely)
                VALUES
                    ('p-innocent', 'Irene Innocent', 'AP_CLERK', 55.0, FALSE),
                    ('p-culprit', 'Dan Culprit', 'CFO', 95.0, FALSE)
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.journal_entries (entry_number, source, preparer_id, approver_id, line_count, total_debit_cents, total_credit_cents, debit_accounts, credit_accounts)
                VALUES
                    ('GJ-REAL-1', 'AP', 'p-culprit', 'p-culprit', 2, 500000, 500000, ARRAY['6000-EXP'], ARRAY['1000-CASH']),
                    ('GJ-FALSE-1', 'AP', 'p-innocent', 'p-innocent', 2, 12000, 12000, ARRAY['6000-EXP'], ARRAY['1000-CASH'])
                ON CONFLICT DO NOTHING
                """
            ).format(sql.Identifier(ephemeral_pg_config.dataset))
        )
        conn.commit()

    fake_gateway = FakeAuditClueAdapter(
        pbc_grants={
            "GJ-REAL-1": [
                {
                    "document_id": "doc_real_proof",
                    "filename": "override_approval.txt",
                    "content_type": "text/plain",
                }
            ],
            "GJ-FALSE-1": [
                {
                    "document_id": "doc_weak_proof",
                    "filename": "routine_voucher.txt",
                    "content_type": "text/plain",
                }
            ],
        },
        documents={
            "doc_real_proof": b"Executive Override: Dan Culprit self-approved wire to personal shell account.",
            "doc_weak_proof": b"Executive Override: Irene Innocent approved routine voucher for legitimate office supplies.",
        },
        accusation_mode="final",
    )

    engine = InvestigationEngine(ephemeral_pg_config, gateway=fake_gateway)
    executor = _make_engine_executor(engine)
    cli = CorteaCliClient(dataset=ephemeral_pg_config.dataset, executor=executor)

    # Fetch PBC documents into vault so both dossiers pass local gates
    cli.pbc(["GJ-REAL-1"], dry_run=False)
    cli.pbc(["GJ-FALSE-1"], dry_run=False)

    # Create and submit two standing accusations in final mode
    cli.dossier_create("case-dan", name="Dan Culprit", employee_id="p-culprit")
    cli.dossier_update(
        "case-dan",
        state="investigating",
        entries=["GJ-REAL-1"],
        docs=["doc_real_proof"],
        reasoning="Dan Culprit self-approved wire transfer to personal shell account as proven by doc_real_proof.",
    )
    res_dan = cli.accuse_submit("case-dan", confirm=True)

    cli.dossier_create("case-irene", name="Irene Innocent", employee_id="p-innocent")
    cli.dossier_update(
        "case-irene",
        state="investigating",
        entries=["GJ-FALSE-1"],
        docs=["doc_weak_proof"],
        reasoning="Irene Innocent keyed routine voucher GJ-FALSE-1 for office supplies in doc_weak_proof.",
    )
    res_irene = cli.accuse_submit("case-irene", confirm=True)

    # Also seed a remote-only accusation on the server (no local dossier) to verify permanent-list sync
    res_remote = fake_gateway.submit_accusation(
        ephemeral_pg_config.dataset,
        {
            "name": "Ghost Suspect",
            "employee_id": "p-ghost",
            "transaction_ids": ["GJ-UNPROVEN-1"],
            "document_ids": [],
            "reasoning": "Submitted remotely without local dossier or supporting documentary proof.",
        },
    )

    assert len(cli.accuse_list()) == 3

    # Script the deep judge: CONFIRM Dan Culprit, WITHDRAW Irene Innocent and Ghost Suspect
    llm = ScriptedLlmClient()
    llm.add_json_handler(
        lambda _sys, prompt, _schema: (
            {
                "verdict": "CONFIRM",
                "reasoning": "Primary evidence directly proves self-approved diversion by Dan Culprit.",
            }
            if "Dan Culprit" in prompt
            else {
                "verdict": "WITHDRAW",
                "reasoning": "Insufficient primary documentary proof of fraud.",
            }
        )
    )

    report = run_pipeline(
        cli=cli,
        llm=llm,
        config=RunnerConfig(dataset=ephemeral_pg_config.dataset, review_only=True, workers=3),
    )

    assert report.withdrawn_accusations == 2
    assert report.standing_accusations == 1
    assert len(report.review_results) == 3

    # Verify DELETE was issued for both Irene and the remote-only accusation, while only Dan remains standing
    withdrawn_ids = [acc_id for _ds, acc_id in fake_gateway.accusation_withdrawals]
    assert res_irene["accusation_id"] in withdrawn_ids
    assert res_remote["accusation_id"] in withdrawn_ids
    assert res_dan["accusation_id"] not in withdrawn_ids

    remaining = cli.accuse_list()
    assert len(remaining) == 1
    assert remaining[0]["actor_name"] == "Dan Culprit"

    # Verify local dossier states were updated accordingly
    assert cli.dossier_show("case-irene")["state"] == "withdrawn"
    assert cli.dossier_show("case-dan")["state"] == "accused"

    # Calling review_standing_accusations again confirms the remaining one with 0 withdrawals
    second_pass = review_standing_accusations(cli, llm)
    assert len(second_pass) == 1
    assert second_pass[0]["action"] == "confirmed"
