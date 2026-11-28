"""Ticket 06 tests: Live Dynamic Rules, runtime rule_config overrides & live detect integration."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from cortea.adapters import FakeAuditClueAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from helpers import (
    LedgerBuilder,
    cli_json,
    ephemeral_schema_ctx,
    write_ledger,
    write_pg_env_file,
    write_records,
)


def _build_synthetic_dataset(cfg: AppConfig) -> None:
    assert cfg.ledger_path is not None and cfg.records_dir is not None

    lb = LedgerBuilder(company=("Helios Dynamics", "HD01"))
    # 1. Opening balance (clean)
    lb.add(
        1,
        [("1010 Operating Bank", "50000.00", ""), ("3100 Retained Surplus", "", "50000.00")],
        date="01/01/2025",
        source="General",
        doc="OPEN-1",
        memo="Opening balances carried forward",
        preparer=("SYSTEM", ""),
        approver=("Bea Director", "p-00002"),
    )
    # 2. Wednesday (ISO weekday 3) payment run — clean under Mon-Fri, flagged under [2, 4]
    lb.add(
        2,
        [("2010 Trade Payable", "500.00", ""), ("1010 Operating Bank", "", "500.00")],
        date="01/08/2025",
        source="Cash Disbursements",
        doc="PAY-100",
        memo="AP pymt - Acme Supply Ltd inv INV-100",
        preparer=("Ana Controller", "p-00001"),
        approver=("Bea Director", "p-00002"),
    )
    # 3. Direct GL wire crediting 1099 Treasury Clearing (not CASH until account_archetype_overrides)
    lb.add(
        3,
        [("6100 Advisory Expense", "4500.00", ""), ("1099 Treasury Clearing", "", "4500.00")],
        date="01/15/2025",
        source="General",
        doc="WIRE-77",
        memo="Wire payment - Vortex Advisory LLC retainer",
        preparer=("Ana Controller", "p-00001"),
        approver=("Bea Director", "p-00002"),
    )
    # 4. AP bill approved by unmapped operational title "Regional Lead" (cleared by role_title_overrides)
    lb.add(
        4,
        [("6100 Advisory Expense", "3000.00", ""), ("2010 Trade Payable", "", "3000.00")],
        date="01/20/2025",
        source="Accounts Payable",
        doc="INV-200",
        memo="Acme Supply Ltd inv INV-200",
        preparer=("Carl Clerk", "p-00003"),
        approver=("Dana Specialist", "p-00004"),
    )
    # 5. Unapproved AP bill at 96.5% of $25k threshold (B2_UNDER_AP_THRESHOLD = 25 pts, non-round);
    #    used to test Dynamic Rule B1 synergy (25 + 40) * 1.5 and non-preparer actor_id attribution.
    lb.add(
        5,
        [("6100 Advisory Expense", "24123.45", ""), ("2010 Trade Payable", "", "24123.45")],
        date="02/10/2025",
        source="Accounts Payable",
        doc="INV-300",
        memo="Vortex Advisory LLC inv INV-300 consulting",
        preparer=("Carl Clerk", "p-00003"),
        approver=("", ""),
    )
    write_ledger(cfg.ledger_path, lb.rows)

    records_items = [
        (
            "chart_of_accounts/all.csv",
            "chart_of_accounts",
            "all",
            "Chart of Accounts",
            (
                "Account,Name\n"
                "1010,Operating Bank\n"
                "1099,Treasury Clearing\n"
                "2010,Trade Payable\n"
                "3100,Retained Surplus\n"
                "6100,Advisory Expense\n"
            ),
        ),
        (
            "authority_matrix/all.csv",
            "authority_matrix",
            "all",
            "Authority Matrix",
            (
                "Role,Title,Approval limit,Scope\n"
                "controller,Controller,1000.00,own function\n"
                "exec,Executive,Unlimited,all\n"
                "ap_clerk,AP Clerk,0.00,none\n"
            ),
        ),
        (
            "access_rights/all.csv",
            "access_rights",
            "all",
            "Access Rights",
            (
                "Role,Title,Right\n"
                "controller,Controller,post manual journals\n"
                "controller,Controller,enter supplier invoices\n"
                "controller,Controller,release payment runs\n"
                "exec,Executive,post manual journals\n"
                "exec,Executive,enter supplier invoices\n"
                "exec,Executive,release payment runs\n"
                "ap_clerk,AP Clerk,enter supplier invoices\n"
            ),
        ),
        (
            "company/staff-directory.csv",
            "staff",
            "all",
            "Staff Directory",
            (
                "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
                "p-00001,101,Ana Controller,Controller,Finance,HQ,p-00002\n"
                "p-00002,102,Bea Director,Executive,Management,HQ,-\n"
                "p-00003,103,Carl Clerk,AP Clerk,Finance,HQ,p-00001\n"
                "p-00004,104,Dana Specialist,Regional Lead,Finance,HQ,p-00002\n"
                "p-00005,105,Evan Shadow,Procurement Analyst,Operations,HQ,p-00002\n"
            ),
        ),
        (
            "company/supplier-list.csv",
            "suppliers",
            "all",
            "Supplier List",
            (
                "Supplier ID,Name,Category,City\n"
                "supplier-00001,Acme Supply Ltd,Materials,Austin\n"
                "supplier-00002,Vortex Advisory LLC,Advisory,Austin\n"
            ),
        ),
    ]
    write_records(cfg.records_dir, records_items)


@pytest.fixture(scope="module")
def t06_env(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[InvestigationEngine, AppConfig, Path]]:
    """Single shared ephemeral PostgreSQL schema for Ticket 06 tests, dropped on teardown."""
    root = tmp_path_factory.mktemp("ticket06")
    with ephemeral_schema_ctx(pg_base_config, root, prefix="test_t06_") as cfg:
        _build_synthetic_dataset(cfg)
        env_file = write_pg_env_file(root / "pg.env", cfg)
        eng = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
        eng.ingest()
        yield eng, cfg, env_file


def test_rules_list_and_set_config_live_overrides_affect_detect(
    t06_env: tuple[InvestigationEngine, AppConfig, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """rules set-config persists JSON scalars/lists/objects/strings and alters detect live."""
    eng, cfg, env_file = t06_env
    base_cli = ["--dataset", cfg.dataset, "--env-file", str(env_file)]

    # Baseline detection with default rule_config
    baseline_report = eng.run_detection()
    assert baseline_report.dynamic_hits_count == 0
    baseline_findings = eng.list_findings()
    baseline_pairs = {(f.code, f.entry_number) for f in baseline_findings}
    assert ("OFF_SCHEDULE_PAYMENT", "GJ-2025-0000002") not in baseline_pairs
    assert ("AUTHORITY_LIMIT_EXCEEDED", "GJ-2025-0000004") in baseline_pairs

    # rules list --json (trailing --json) returns active config & empty dynamic rules
    listed = cli_json(capsys, [*base_cli, "rules", "list", "--json"])
    assert listed["ok"] is True
    assert listed["command"] == "rules.list"
    assert listed["data"]["dataset"] == cfg.dataset
    assert listed["data"]["dynamic_rules"] == []
    assert listed["data"]["config_overrides"]["payment_weekdays"] == [1, 2, 3, 4, 5]

    # Upsert list, object, scalar, and plain string overrides via CLI with trailing --json
    set_weekdays = cli_json(
        capsys, [*base_cli, "rules", "set-config", "payment_weekdays", "[2, 4]", "--json"]
    )
    assert set_weekdays["command"] == "rules.set-config"
    assert set_weekdays["data"]["config_overrides"]["payment_weekdays"] == [2, 4]

    set_roles = cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "set-config",
            "role_title_overrides",
            '{"Regional Lead": "exec"}',
            "--json",
        ],
    )
    assert set_roles["data"]["config_overrides"]["role_title_overrides"] == {
        "Regional Lead": "exec"
    }

    set_arch = cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "set-config",
            "account_archetype_overrides",
            '{"1099": "CASH"}',
            "--json",
        ],
    )
    assert set_arch["data"]["config_overrides"]["account_archetype_overrides"] == {
        "1099": "CASH"
    }

    set_scalar = cli_json(
        capsys, [*base_cli, "rules", "set-config", "expense_receipt_cap_cents", "7500", "--json"]
    )
    assert set_scalar["data"]["config_overrides"]["expense_receipt_cap_cents"] == 7500

    set_plain = cli_json(
        capsys, [*base_cli, "rules", "set-config", "company_policy_note", "tue-thu-only", "--json"]
    )
    assert set_plain["data"]["config_overrides"]["company_policy_note"] == "tue-thu-only"

    # Re-run detect: payment_weekdays flags GJ-2025-0000002, role_title_overrides clears GJ-2025-0000004,
    # and account_archetype_overrides turns 1099 into CASH so GJ-2025-0000003 triggers B2_DIRECT_GL_WIRE_BYPASS
    eng.run_detection()
    updated_pairs = {(f.code, f.entry_number) for f in eng.list_findings()}
    assert ("OFF_SCHEDULE_PAYMENT", "GJ-2025-0000002") in updated_pairs
    assert ("AUTHORITY_LIMIT_EXCEEDED", "GJ-2025-0000004") not in updated_pairs

    sig_res = eng.run_readonly_query(
        "SELECT rule_code FROM entry_risk_signals WHERE entry_number = 'GJ-2025-0000003'"
    )
    assert "B2_DIRECT_GL_WIRE_BYPASS" in {r["rule_code"] for r in sig_res.rows}


def test_add_sql_validation_and_disable_preserves_audit_trail(
    t06_env: tuple[InvestigationEngine, AppConfig, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """add-sql rejects mutating SQL and bad column shapes; disable preserves the rule row."""
    eng, cfg, env_file = t06_env
    base_cli = ["--dataset", cfg.dataset, "--env-file", str(env_file)]

    # 1. Reject mutating DDL/DML & multi-statement SQL before saving
    for bad_sql in (
        "DROP TABLE journal_entries",
        "DELETE FROM journal_entries RETURNING entry_number, preparer_id AS actor_id, memo AS summary",
        "WITH d AS (DELETE FROM findings RETURNING *) SELECT 'GJ-1' AS entry_number, NULL AS actor_id, 'x' AS summary",
        "SELECT entry_number, preparer_id AS actor_id, memo AS summary FROM journal_entries; DROP TABLE findings",
    ):
        err = cli_json(
            capsys,
            [
                *base_cli,
                "rules",
                "add-sql",
                "--code",
                "BAD_MUTATE",
                "--bucket",
                "B1_CONTROL",
                "--points",
                "30",
                "--severity",
                "HIGH",
                "--sql",
                bad_sql,
                "--json",
            ],
            expect_rc=1,
        )
        assert err["ok"] is False
        assert err["error"]["type"] == "ValueError"

    # 2. Reject read-only SQL missing required columns (entry_number, actor_id, summary)
    bad_cols_err = cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "add-sql",
            "--code",
            "BAD_SHAPE",
            "--bucket",
            "B2_CONCEALMENT",
            "--points",
            "25",
            "--severity",
            "MEDIUM",
            "--sql",
            "SELECT entry_number, memo FROM journal_entries",
            "--json",
        ],
        expect_rc=1,
    )
    assert bad_cols_err["ok"] is False
    assert "actor_id" in bad_cols_err["error"]["message"]
    assert "summary" in bad_cols_err["error"]["message"]

    # 3. Reject read-only SQL referencing a nonexistent table
    bad_tbl_err = cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "add-sql",
            "--code",
            "BAD_TABLE",
            "--bucket",
            "B1_CONTROL",
            "--points",
            "25",
            "--severity",
            "MEDIUM",
            "--sql",
            "SELECT entry_number, actor_id, summary FROM nonexistent_table_xyz",
            "--json",
        ],
        expect_rc=1,
    )
    assert bad_tbl_err["ok"] is False
    assert eng.get_status().dynamic_rules_count == 0
    assert eng.list_rules().dynamic_rules == ()

    # 4. Register a valid read-only SQL Dynamic Rule via CLI with trailing --json
    valid_sql = (
        "SELECT entry_number, 'p-00005'::text AS actor_id, "
        "'Policy violation: Vortex consulting exceeds cap'::text AS summary "
        "FROM journal_entries WHERE memo ILIKE '%Vortex%consulting%';"
    )
    added = cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "add-sql",
            "--code",
            "AUDIT_TRAIL_RULE",
            "--bucket",
            "B1_CONTROL",
            "--points",
            "40",
            "--severity",
            "HIGH",
            "--sql",
            valid_sql,
            "--description",
            "Flag consulting engagements over policy cap",
            "--json",
        ],
    )
    assert added["ok"] is True
    assert added["command"] == "rules.add-sql"
    assert added["data"]["code"] == "AUDIT_TRAIL_RULE"
    assert added["data"]["enabled"] is True
    assert added["data"]["points"] == 40.0
    assert eng.get_status().dynamic_rules_count == 1

    # 5. Disable rule: preserves audit trail in rules list, drops active count to 0
    disabled = cli_json(capsys, [*base_cli, "rules", "disable", "AUDIT_TRAIL_RULE", "--json"])
    assert disabled["ok"] is True
    assert disabled["command"] == "rules.disable"
    rules_by_code = {r["code"]: r for r in disabled["data"]["dynamic_rules"]}
    assert "AUDIT_TRAIL_RULE" in rules_by_code
    assert rules_by_code["AUDIT_TRAIL_RULE"]["enabled"] is False
    assert eng.get_status().dynamic_rules_count == 0

    # 6. Disabling a nonexistent rule code fails cleanly with ValueError
    missing_err = cli_json(
        capsys, [*base_cli, "rules", "disable", "NO_SUCH_RULE", "--json"], expect_rc=1
    )
    assert missing_err["ok"] is False
    assert missing_err["error"]["type"] == "ValueError"


def test_detect_executes_dynamic_rules_into_findings_synergy_suspects_and_clusters(
    t06_env: tuple[InvestigationEngine, AppConfig, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Enabled Dynamic Rules feed findings, 3-bucket synergy, actor attribution & clusters live."""
    eng, cfg, env_file = t06_env
    base_cli = ["--dataset", cfg.dataset, "--env-file", str(env_file)]

    # Baseline before enabling live Dynamic Rules (AUDIT_TRAIL_RULE is disabled from previous test)
    base_detect = cli_json(capsys, [*base_cli, "detect", "--json"])
    assert base_detect["data"]["dynamic_hits_count"] == 0
    base_suspect_ids = {s.actor_id for s in eng.list_suspects()}
    assert "p-00005" not in base_suspect_ids

    base_score_q = eng.run_readonly_query(
        "SELECT buckets_hit, final_score FROM entry_risk_scores WHERE entry_number = 'GJ-2025-0000005'"
    )
    assert base_score_q.row_count == 1
    assert base_score_q.rows[0]["buckets_hit"] == 1
    assert float(base_score_q.rows[0]["final_score"]) == pytest.approx(25.0)

    # 1. Add B1_CONTROL Dynamic Rule targeting GJ-2025-0000005 and attributing non-preparer p-00005
    cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "add-sql",
            "--code",
            "VORTEX_CONFLICT",
            "--bucket",
            "B1_CONTROL",
            "--points",
            "40",
            "--severity",
            "HIGH",
            "--sql",
            (
                "SELECT entry_number, 'p-00005'::text AS actor_id, "
                "'Undisclosed advisory conflict on Vortex consulting'::text AS summary "
                "FROM journal_entries WHERE entry_number = 'GJ-2025-0000005'"
            ),
            "--description",
            "Undisclosed advisory conflict",
            "--json",
        ],
    )

    # 2. Add a second Dynamic Rule emitting a custom cluster_kind on GJ-2025-0000003
    cli_json(
        capsys,
        [
            *base_cli,
            "rules",
            "add-sql",
            "--code",
            "CUSTOM_ADVISORY_WATCH",
            "--bucket",
            "B3_TIMING",
            "--points",
            "20",
            "--severity",
            "MEDIUM",
            "--sql",
            (
                "SELECT entry_number, 'p-00005'::text AS actor_id, "
                "'Retainer wire outside policy window'::text AS summary, "
                "'ADVISORY_POLICY_BREACH'::text AS cluster_kind "
                "FROM journal_entries WHERE entry_number = 'GJ-2025-0000003'"
            ),
            "--description",
            "Advisory wire timing breach",
            "--json",
        ],
    )
    assert eng.get_status().dynamic_rules_count == 2

    # 3. Re-run detect via CLI: both enabled rules execute, disabled AUDIT_TRAIL_RULE does not
    detect_resp = cli_json(capsys, [*base_cli, "detect", "--json"])
    assert detect_resp["ok"] is True
    assert detect_resp["data"]["dynamic_hits_count"] == 2

    finding_codes = {(f.code, f.entry_number, f.actor_id) for f in eng.list_findings()}
    assert ("VORTEX_CONFLICT", "GJ-2025-0000005", "p-00005") in finding_codes
    assert ("CUSTOM_ADVISORY_WATCH", "GJ-2025-0000003", "p-00005") in finding_codes
    assert all(f.code != "AUDIT_TRAIL_RULE" for f in eng.list_findings())

    # Cross-bucket synergy on GJ-2025-0000005: B2 (25) + B1 (40) = 65 * 1.5 = 97.5
    syn_q = eng.run_readonly_query(
        "SELECT buckets_hit, synergy_mult, final_score "
        "FROM entry_risk_scores WHERE entry_number = 'GJ-2025-0000005'"
    )
    assert syn_q.rows[0]["buckets_hit"] == 2
    assert float(syn_q.rows[0]["synergy_mult"]) == pytest.approx(1.5)
    assert float(syn_q.rows[0]["final_score"]) == pytest.approx(97.5)

    # Multi-role actor_id attribution brings p-00005 into suspects
    suspects = eng.list_suspects()
    suspect_by_id = {s.actor_id: s for s in suspects}
    assert "p-00005" in suspect_by_id
    assert suspect_by_id["p-00005"].name == "Evan Shadow"
    assert suspect_by_id["p-00005"].score >= 97.5

    # Hypothesis Clusters include both DYNAMIC_RULE and custom cluster_kind + smart samples
    clusters = eng.list_clusters()
    by_kind = {c.kind: c for c in clusters}
    assert "DYNAMIC_RULE" in by_kind
    assert "GJ-2025-0000005" in by_kind["DYNAMIC_RULE"].entry_numbers
    assert "p-00005" in by_kind["DYNAMIC_RULE"].candidate_actor_ids

    assert "ADVISORY_POLICY_BREACH" in by_kind
    assert "GJ-2025-0000003" in by_kind["ADVISORY_POLICY_BREACH"].entry_numbers

    sample_kinds = {s.kind for s in eng.propose_sample()}
    assert "DYNAMIC_RULE" in sample_kinds
    assert "ADVISORY_POLICY_BREACH" in sample_kinds

    # 4. Disable VORTEX_CONFLICT and re-run detect: hits drop to 1, synergy reverts to 25.0
    cli_json(capsys, [*base_cli, "rules", "disable", "VORTEX_CONFLICT", "--json"])
    detect_after = cli_json(capsys, [*base_cli, "detect", "--json"])
    assert detect_after["data"]["dynamic_hits_count"] == 1
    assert all(f.code != "VORTEX_CONFLICT" for f in eng.list_findings())
    reverted_q = eng.run_readonly_query(
        "SELECT buckets_hit, final_score FROM entry_risk_scores WHERE entry_number = 'GJ-2025-0000005'"
    )
    assert reverted_q.rows[0]["buckets_hit"] == 1
    assert float(reverted_q.rows[0]["final_score"]) == pytest.approx(25.0)


