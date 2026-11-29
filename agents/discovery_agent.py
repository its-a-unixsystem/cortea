"""Discovery Agent: Map-Reduce extraction of governance documents and precision SQL rule synthesis."""

from __future__ import annotations

import contextlib
import json
import logging
import re
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agents.cli_client import CorteaCliClient, CorteaCliError
from agents.llm import AgentLlmClient, ToolSpec

logger = logging.getLogger(__name__)

GOVERNANCE_DOC_KINDS = {
    "policy",
    "company",
    "board_resolution",
    "meeting_minutes",
    "covenant_certificate",
    "capital_event",
    "loan_agreement",
    "lease_agreement",
    "insurance_policy",
    "property_purchase_file",
    "property_title",
}

MAP_PASS_SCHEMA = {
    "type": "object",
    "properties": {
        "config_overrides": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "key": {"type": "string"},
                    "value_json": {"type": "string"},
                },
                "required": ["key", "value_json"],
            },
        },
        "sql_invariants": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "description": {"type": "string"},
                    "target_tables": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["name", "description"],
            },
        },
        "named_approvals_or_red_flags": {
            "type": "array",
            "items": {"type": "string"},
        },
    },
    "required": ["config_overrides", "sql_invariants"],
}


@dataclass
class DiscoveryConfig:
    """Configuration options for Stage 3 Discovery."""

    map_model: str = "gemini-4-hydrogen"
    synth_model: str = "gemini-4-hydrogen"
    max_workers: int = 6
    max_tool_turns: int = 6
    max_rule_hit_ratio: float = 0.05
    max_rule_rows: int = 250


@dataclass
class DiscoverySummary:
    """Telemetry report produced by Stage 3 Discovery."""

    overrides_applied: dict[str, Any] = field(default_factory=dict)
    dynamic_rules_registered: list[str] = field(default_factory=list)
    sql_errors_count: int = 0
    sql_rejections_count: int = 0
    findings_count: int = 0
    clusters_count: int = 0
    suspects_count: int = 0


def _normalize_stem(path: str) -> str:
    stem = Path(path).stem.lower()
    return re.sub(r"[^a-z0-9]+", "_", stem).strip("_")


def _normalize_title(title: str | None) -> str:
    return re.sub(r"[^a-z0-9]+", "", (title or "").lower())


def deduplicate_governance_docs(docs: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Partition and deduplicate governance documents, suppressing .pdf copies only when a true .html twin exists."""
    gov_docs = [d for d in docs if str(d.get("doc_kind") or "").lower() in GOVERNANCE_DOC_KINDS]

    html_stems: set[str] = set()
    html_subjects: set[str] = set()
    html_policy_titles: set[str] = set()

    for d in gov_docs:
        path = str(d.get("doc_path") or "")
        ext = Path(path).suffix.lower()
        if ext in (".html", ".htm"):
            stem = _normalize_stem(path)
            html_stems.add(stem)
            subj = str(d.get("subject_ids") or "").strip().lower()
            if subj:
                html_subjects.add(subj)
            if str(d.get("doc_kind") or "").lower() in ("policy", "company"):
                title = _normalize_title(d.get("title"))
                if title:
                    html_policy_titles.add(title)

    deduped: list[dict[str, Any]] = []
    for d in gov_docs:
        path = str(d.get("doc_path") or "")
        ext = Path(path).suffix.lower()
        if ext == ".pdf":
            stem = _normalize_stem(path)
            subj = str(d.get("subject_ids") or "").strip().lower()
            kind = str(d.get("doc_kind") or "").lower()
            title = _normalize_title(d.get("title"))
            if stem in html_stems:
                continue
            if subj and subj in html_subjects:
                continue
            if any(s.replace("policy_", "pol_") == stem.replace("policy_", "pol_") for s in html_stems):
                continue
            if kind in ("policy", "company") and not subj and title and title in html_policy_titles:
                continue
        deduped.append(d)

    return deduped


def _map_batch(
    cli: CorteaCliClient,
    llm: AgentLlmClient,
    batch: list[dict[str, Any]],
    model: str,
) -> dict[str, Any]:
    docs_payload: list[dict[str, Any]] = []
    for meta in batch:
        path = str(meta.get("doc_path") or "")
        try:
            full_doc = cli.docs_show(path)
            docs_payload.append({
                "doc_path": path,
                "doc_kind": meta.get("doc_kind"),
                "title": meta.get("title"),
                "raw_text": full_doc.get("raw_text", "")[:4000],
                "kv": full_doc.get("kv", {}),
                "tables": full_doc.get("tables", [])[:3],
            })
        except (CorteaCliError, OSError, ValueError, KeyError) as exc:
            logger.warning("Failed to show doc %s: %s", path, exc)

    prompt = (
        "You are an expert forensic audit investigator reviewing corporate governance, policies, and board resolutions.\n"
        "Extract:\n"
        "1. config_overrides: exact policy parameter overrides from corporate policies:\n"
        "   - payment_weekdays (list of ISO weekday integers 1=Mon..7=Sun, e.g. [2, 4] for Tue/Thu)\n"
        "   - ap_unapproved_threshold_cents\n"
        "   - reconciliation_tolerance_cents\n"
        "   - role_title_overrides\n"
        "   - account_archetype_overrides\n"
        "   Provide value_json as valid JSON string representation (e.g. '[2, 4]' or '7500').\n"
        "2. sql_invariants: specific operational constraints, loan covenants, or board authorizations that can be tested in SQL.\n"
        "3. named_approvals_or_red_flags: named vendors, authorized personnel, or declared exceptions.\n\n"
        f"DOCUMENTS:\n{json.dumps(docs_payload, indent=2)}"
    )

    try:
        return llm.generate_json(
            model=model,
            system_instruction="You are a precise corporate policy rule extraction engine. Return structured JSON only.",
            prompt=prompt,
            schema=MAP_PASS_SCHEMA,
        )
    except (RuntimeError, ValueError) as exc:
        logger.error("Map pass failed for batch: %s", exc)
        return {"config_overrides": [], "sql_invariants": [], "named_approvals_or_red_flags": []}


def run_discovery(
    cli: CorteaCliClient,
    llm: AgentLlmClient,
    config: DiscoveryConfig | None = None,
) -> DiscoverySummary:
    """Execute Stage 3 Agent Discovery over governance documents and dynamic SQL rule synthesis."""
    cfg = config or DiscoveryConfig()
    summary = DiscoverySummary()

    status = cli.status()
    total_entries = int(status.get("journal_entries_count") or 500)
    if total_entries == 0:
        try:
            cnt_res = cli.query("SELECT COUNT(*) AS cnt FROM journal_entries")
            total_entries = int(cnt_res[0].get("cnt", 500))
        except (CorteaCliError, OSError, ValueError, IndexError, KeyError):
            total_entries = 500

    docs_all = cli.docs_list()
    gov_docs = deduplicate_governance_docs(docs_all)

    # 1. Parallel Map Pass
    batches: list[list[dict[str, Any]]] = []
    batch_size = 4
    for i in range(0, len(gov_docs), batch_size):
        batches.append(gov_docs[i:i + batch_size])

    logger.info("Discovery: mapping %d governance docs in %d batches (%s)", len(gov_docs), len(batches), cfg.map_model)
    map_results: list[dict[str, Any]] = []
    if batches:
        workers = min(cfg.max_workers, len(batches))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_map_batch, cli, llm, b, cfg.map_model) for b in batches]
            for f in futures:
                try:
                    map_results.append(f.result())
                except (RuntimeError, ValueError, KeyError) as exc:
                    logger.error("Failed batch map execution: %s", exc)
    logger.info("Discovery: map pass complete; starting SQL rule synthesis (%s, max_turns=%d)", cfg.synth_model, cfg.max_tool_turns)

    all_config_candidates: list[dict[str, str]] = []
    all_sql_invariants: list[dict[str, Any]] = []
    all_red_flags: list[str] = []

    for res in map_results:
        all_config_candidates.extend(res.get("config_overrides", []))
        all_sql_invariants.extend(res.get("sql_invariants", []))
        all_red_flags.extend(res.get("named_approvals_or_red_flags", []))

    # 2. Rule Synthesis Tool Loop
    tools = [
        ToolSpec(
            name="inspect_table_schema",
            description="Inspect column definitions and sample rows for a database table.",
            parameters={
                "type": "object",
                "properties": {
                    "table_name": {"type": "string", "description": "Table name (e.g., journal_lines, staff, rec_item_master_items)"},
                },
                "required": ["table_name"],
            },
        ),
        ToolSpec(
            name="test_sql_query",
            description="Run a test read-only SQL query against the database (limit 50).",
            parameters={
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "Read-only SELECT statement"},
                },
                "required": ["sql"],
            },
        ),
        ToolSpec(
            name="apply_rule_config",
            description="Set a live policy parameter override in rule_config (e.g. payment_weekdays, expense_receipt_cap_cents).",
            parameters={
                "type": "object",
                "properties": {
                    "key": {"type": "string", "description": "Configuration key"},
                    "value_json": {"type": "string", "description": "JSON serialized value"},
                },
                "required": ["key", "value_json"],
            },
        ),
        ToolSpec(
            name="register_dynamic_sql_rule",
            description="Register a high-precision dynamic SQL rule. Must select entry_number, actor_id, summary.",
            parameters={
                "type": "object",
                "properties": {
                    "code": {"type": "string", "description": "Unique rule code like GHOST_PAYROLL or CAP_OPEX"},
                    "bucket": {"type": "string", "enum": ["B1_CONTROL", "B2_CONCEALMENT", "B3_TIMING"]},
                    "points": {"type": "number", "description": "Risk points 20..100"},
                    "severity": {"type": "string", "enum": ["INFO", "LOW", "MEDIUM", "HIGH", "CRITICAL"]},
                    "sql": {"type": "string", "description": "SELECT query returning entry_number, actor_id, summary"},
                    "description": {"type": "string", "description": "Explanation of the rule rationale"},
                },
                "required": ["code", "bucket", "points", "severity", "sql"],
            },
        ),
    ]

    def tool_handler(name: str, args: dict[str, Any]) -> Any:
        if name == "inspect_table_schema":
            tname = args.get("table_name", "")
            return cli.schema(table=tname)
        elif name == "test_sql_query":
            q = args.get("sql", "")
            return cli.query(q, limit=50)
        elif name == "apply_rule_config":
            k = args.get("key", "")
            val_raw = args.get("value_json", "")
            try:
                val = json.loads(val_raw)
            except (json.JSONDecodeError, ValueError):
                val = val_raw
            if k == "payment_weekdays" and isinstance(val, list):
                day_map = {
                    "monday": 1, "mon": 1,
                    "tuesday": 2, "tue": 2, "tues": 2,
                    "wednesday": 3, "wed": 3,
                    "thursday": 4, "thu": 4, "thur": 4, "thurs": 4,
                    "friday": 5, "fri": 5,
                    "saturday": 6, "sat": 6,
                    "sunday": 7, "sun": 7,
                }
                val = [day_map.get(str(d).strip().lower(), d) if isinstance(d, str) else d for d in val]
            try:
                cli.rules_set_config(k, val)
                summary.overrides_applied[k] = val
                return {"ok": True, "key": k, "applied": val}
            except (CorteaCliError, OSError, ValueError) as exc:
                return {"ok": False, "error": f"Failed to apply config '{k}': {exc}"}
        elif name == "register_dynamic_sql_rule":
            code = args.get("code", "")
            bucket = args.get("bucket", "B2_CONCEALMENT")
            points = float(args.get("points", 35.0))
            severity = args.get("severity", "HIGH")
            sql_query = args.get("sql", "")
            desc = args.get("description", "")

            # Dry-run guard inside handler: check required columns and row count
            clean_sql = sql_query.rstrip().rstrip(";")
            col_sql = f"SELECT * FROM ({clean_sql}) AS _dry_cols LIMIT 5"
            try:
                sample_rows = cli.query(col_sql, limit=5)
            except (CorteaCliError, OSError, ValueError) as exc:
                summary.sql_errors_count += 1
                return {"ok": False, "error": f"SQL dry-run execution failed: {exc}. Please refine query syntax."}

            if not sample_rows:
                summary.sql_rejections_count += 1
                return {
                    "ok": False,
                    "error": f"Rule '{code}' matched 0 rows on current dataset. Dynamic rules must match actual suspicious entries.",
                }

            missing_cols = {"entry_number", "actor_id", "summary"} - set(sample_rows[0].keys())
            if missing_cols:
                summary.sql_errors_count += 1
                return {
                    "ok": False,
                    "error": f"Rule '{code}' missing required columns {sorted(missing_cols)} (must return entry_number, actor_id, summary).",
                }

            test_sql = f"SELECT COUNT(*) AS cnt FROM ({clean_sql}) AS _dry_run_q"
            try:
                res = cli.query(test_sql, limit=10)
                row_list = res.get("rows") if isinstance(res, dict) else res
            except (CorteaCliError, OSError, ValueError) as exc:
                summary.sql_errors_count += 1
                return {"ok": False, "error": f"SQL dry-run count failed: {exc}."}

            cnt = int(row_list[0].get("cnt", 0)) if row_list else 0

            max_allowed = min(cfg.max_rule_rows, max(50, int(total_entries * cfg.max_rule_hit_ratio)))
            if cnt > max_allowed:
                summary.sql_rejections_count += 1
                return {
                    "ok": False,
                    "error": (
                        f"Rule '{code}' matched {cnt} rows, exceeding precision cap of {max_allowed} rows "
                        f"({cfg.max_rule_hit_ratio:.1%} hit ratio). Tighten filtering conditions to avoid noisy false positives."
                    ),
                }

            try:
                cli.rules_add_sql(
                    code=code,
                    bucket=bucket,
                    points=points,
                    severity=severity,
                    sql=sql_query,
                    description=desc,
                )
                summary.dynamic_rules_registered.append(code)
                return {"ok": True, "code": code, "rows_flagged": cnt}
            except (CorteaCliError, OSError, ValueError) as exc:
                summary.sql_errors_count += 1
                return {"ok": False, "error": f"Failed to register dynamic rule: {exc}"}

        return {"ok": False, "error": f"Unknown tool: {name}"}

    system_instruction = (
        "You are the senior forensic audit Discovery Agent for Cortea.\n"
        "Your mission is to calibrate static policy thresholds and synthesize high-precision SQL rules covering fraud archetypes.\n"
        "CRITICAL FRAUD ARCHETYPES CHECKLIST:\n"
        "1. Covenant certificate / tax filing / management report figures vs actual trial_balance_lines / journal_lines "
        "(attribute signatory actor_id and link a representative GJ-... entry in the period).\n"
        "2. Ghost payroll / post-termination payroll / shared bank accounts across rec_* staff and payroll tables.\n"
        "3. Supplier unit-price drift vs item master (rec_item_master_*).\n"
        "4. Operating expenses improperly capitalized into FIXED_ASSET accounts.\n"
        "5. Round-trip / company-funded customer sales.\n"
        "6. Lease / loan / property purchase variances vs contracts & board resolutions.\n\n"
        "ALWAYS dry-run rules via register_dynamic_sql_rule. Never register overly broad rules."
    )

    schema_lines: list[str] = []
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        col_rows = cli.query(
            """
            SELECT table_name, string_agg(column_name, ', ' ORDER BY ordinal_position) AS cols
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name NOT LIKE 'rec_trial_balance_20%'
            GROUP BY table_name
            ORDER BY table_name
            """,
            limit=120,
        )
        schema_lines = [f"- {r['table_name']}({r['cols']})" for r in col_rows if r.get("table_name")]

    initial_prompt = (
        f"Discovery phase starting. Total journal entries in dataset: {total_entries}.\n"
        f"ACTIVE SCHEMA TABLES & COLUMNS:\n" + "\n".join(schema_lines) + "\n\n"
        f"Config overrides found during Map phase:\n{json.dumps(all_config_candidates, indent=2)}\n\n"
        f"SQL invariants and policies identified:\n{json.dumps(all_sql_invariants[:28], indent=2)}\n\n"
        f"Red flags noted:\n{json.dumps(all_red_flags[:28], indent=2)}\n\n"
        "Apply valid rule_config overrides (e.g. payment_weekdays=[2,4]) immediately via apply_rule_config, "
        "test targeted queries with test_sql_query, and register high-precision dynamic SQL rules via "
        "register_dynamic_sql_rule (each returning entry_number, actor_id, summary) for every concrete fraud "
        "archetype in the data (e.g., covenant certificate misstatements vs trial_balance_lines/journal_lines, "
        "supplier unit-price inflation vs rec_item_master_*, improper capitalization into FIXED_ASSET, "
        "payroll/staff anomalies, lease/loan/property/dividend variances)."
    )

    llm.run_tool_loop(
        model=cfg.synth_model,
        system_instruction=system_instruction,
        initial_prompt=initial_prompt,
        tools=tools,
        tool_handler=tool_handler,
        max_turns=cfg.max_tool_turns,
    )

    # 3. Trigger Stage 2 re-detection to apply all overrides and dynamic rules
    cli.detect()

    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        summary.findings_count = len(cli.findings())
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        summary.clusters_count = len(cli.clusters())
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        summary.suspects_count = len(cli.suspects(limit=100))

    return summary
