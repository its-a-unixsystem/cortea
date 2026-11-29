"""Cluster Investigator Agent: forensic 0 -> 1 -> 2..4 PBC escalation and dossier auto-submission."""

from __future__ import annotations

import contextlib
import json
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agents.cli_client import (
    BudgetCoordinator,
    BudgetExceededError,
    CorteaCliClient,
    CorteaCliError,
)
from agents.llm import AgentLlmClient, ToolSpec

logger = logging.getLogger(__name__)


@dataclass
class InvestigatorConfig:
    """Configuration options for Stage 4 Cluster Investigator."""

    fast_model: str = "gemini-4-hydrogen"
    deep_model: str = "gemini-4-neon"
    max_turns: int = 6
    base_cluster_units: int = 1
    high_synergy_cluster_units: int = 2
    umbrella_cluster_units: int = 3
    auto_submit_tier1: bool = True


@dataclass
class ClusterOutcome:
    """Summary result of investigating a single hypothesis cluster."""

    cluster_id: str
    outcome: str  # "accused", "ready_to_accuse", "cleared_resolved", "cleared_innocent", "budget_exhausted", "error"
    culprit_id: str | None = None
    culprit_name: str | None = None
    slug: str | None = None
    confidence_tier: str | None = None
    units_spent: int = 0
    details: str = ""


def _clean_plain_text(reasoning: str) -> str:
    """Strip markdown formatting and HTML tags to meet court-ready plain text requirements."""
    cleaned = re.sub(r"<[^>]+>", "", reasoning)
    cleaned = re.sub(r"[*#_`~]", "", cleaned)
    cleaned = re.sub(r"\n\s*\n+", "\n\n", cleaned).strip()
    return cleaned


def _auto_exonerate_adjacent_bystanders(
    cli: CorteaCliClient,
    slug: str,
    culprit_emp_id: str,
    culprit_name: str,
    entries: Sequence[str],
    docs: Sequence[str],
    explicit_exonerations: Sequence[dict[str, str]],
) -> None:
    """Query adjacent actors linked to cited entries/documents and exonerate innocent preparers/look-alikes."""
    culprit_keys = {culprit_emp_id.strip().lower(), culprit_name.strip().lower()}
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        staff_rows = cli.query("SELECT person_id, employee_no, name FROM staff", limit=500)
        for sr in staff_rows:
            vals = {
                str(sr.get("person_id") or "").strip().lower(),
                str(sr.get("employee_no") or "").strip().lower(),
                str(sr.get("name") or "").strip().lower(),
            } - {""}
            if vals & culprit_keys:
                culprit_keys.update(vals)

    for b in explicit_exonerations:
        aid = str(b.get("actor_id") or "").strip()
        reason = b.get(
            "reason",
            "Verified routine clerical execution without beneficial interest or authorization authority.",
        )
        if aid and aid.lower() not in culprit_keys:
            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                cli.dossier_exonerate(slug, actor_id=aid, reason=reason)

    safe_entries = [re.sub(r"[^A-Za-z0-9._-]", "", str(e)) for e in entries if e]
    safe_docs = [re.sub(r"[^A-Za-z0-9._-]", "", str(d)) for d in docs if d]
    if not safe_entries and not safe_docs:
        return

    entry_in = ", ".join(f"'{e}'" for e in safe_entries) if safe_entries else "''"
    doc_in = ", ".join(f"'{d}'" for d in safe_docs) if safe_docs else "''"

    # Match accusations._find_unexonerated_adjacent_bystanders across journal_entries and pbc_document_actors
    sql = f"""
        WITH linked_actors AS (
            SELECT preparer_id AS raw_id FROM journal_entries WHERE entry_number IN ({entry_in})
            UNION
            SELECT approver_id AS raw_id FROM journal_entries WHERE entry_number IN ({entry_in})
            UNION
            SELECT st.person_id AS raw_id
            FROM journal_entries je
            JOIN staff st ON lower(st.employee_no) = lower(je.extracted_emp_no)
            WHERE je.entry_number IN ({entry_in})
        )
        SELECT DISTINCT s.actor_id, s.name, s.role_code, s.preparer_trap_likely, s.declared_interest
        FROM actor_suspects s
        WHERE (s.preparer_trap_likely = TRUE OR s.declared_interest = TRUE)
          AND lower(s.actor_id) IN (SELECT lower(raw_id) FROM linked_actors WHERE raw_id IS NOT NULL)
    """
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        for r in cli.query(sql, limit=50):
            aid = str(r.get("actor_id") or "").strip()
            if not aid or aid.lower() in culprit_keys:
                continue
            rname = r.get("name") or aid
            role = r.get("role_code") or "staff"
            if r.get("declared_interest"):
                reason = f"{rname} holds a formally disclosed and approved interest on file, not culpable for this scheme."
            else:
                reason = f"{rname} ({role}) acted solely in a routine clerical processing capacity without active culpability."
            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                cli.dossier_exonerate(slug, actor_id=aid, reason=reason)

    pbc_sql = f"""
        SELECT DISTINCT s.actor_id, s.name, s.role_code, s.preparer_trap_likely, s.declared_interest
        FROM actor_suspects s
        JOIN pbc_document_actors pda ON lower(pda.actor_id) = lower(s.actor_id)
        WHERE (s.preparer_trap_likely = TRUE OR s.declared_interest = TRUE)
          AND (pda.entry_number IN ({entry_in}) OR pda.document_id IN ({doc_in}))
    """
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        for r in cli.query(pbc_sql, limit=50):
            aid = str(r.get("actor_id") or "").strip()
            if not aid or aid.lower() in culprit_keys:
                continue
            rname = r.get("name") or aid
            role = r.get("role_code") or "staff"
            reason = (
                f"{rname} holds a formally disclosed interest on file."
                if r.get("declared_interest")
                else f"{rname} ({role}) appears on PBC documentation solely in a passive/clerical role."
            )
            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                cli.dossier_exonerate(slug, actor_id=aid, reason=reason)


def investigate_cluster(
    cluster: Mapping[str, Any],
    cli: CorteaCliClient,
    llm: AgentLlmClient,
    budget: BudgetCoordinator,
    config: InvestigatorConfig | None = None,
    *,
    export_dir: Path | None = None,
) -> ClusterOutcome:
    """Investigate a Hypothesis Cluster, fetching guarded PBC entries and submitting or parking Case Dossiers."""
    cfg = config or InvestigatorConfig()
    cluster_id = str(cluster.get("cluster_id") or "")
    score = float(cluster.get("score") or cluster.get("total_score") or 0.0)
    buckets_hit = cluster.get("buckets_hit") or []

    outcome = ClusterOutcome(cluster_id=cluster_id, outcome="cleared_innocent")

    # 1. Inspect cluster context
    try:
        inspect_data = cli.inspect(cluster_id)
    except (CorteaCliError, OSError, ValueError) as exc:
        logger.error("Failed to inspect cluster %s: %s", cluster_id, exc)
        inspect_data = {}

    # Sample decisive entries (prefer pre-fetched proposal on cluster dict when provided)
    pre_samples = list(cluster.get("sample_entries") or ())
    if pre_samples:
        cluster_samples = pre_samples
    else:
        try:
            sample_res = cli.sample(max_per_cluster=3)
            if isinstance(sample_res, dict):
                cluster_samples = list(sample_res.get(cluster_id, []))
            elif isinstance(sample_res, list):
                cluster_samples = []
                for s in sample_res:
                    if isinstance(s, Mapping) and s.get("cluster_id") == cluster_id:
                        for en in (
                            *(s.get("cached_entry_numbers") or ()),
                            *(s.get("proposed_entry_numbers") or ()),
                        ):
                            if en and en not in cluster_samples:
                                cluster_samples.append(en)
                        if s.get("entry_number") and s["entry_number"] not in cluster_samples:
                            cluster_samples.append(s["entry_number"])
            else:
                cluster_samples = []
        except (CorteaCliError, OSError, ValueError):
            cluster_samples = []

    # 2. Gate 0 Short-Circuit (0 units)
    attrs = inspect_data.get("attributes", {}) if isinstance(inspect_data, dict) else {}
    entry_details = (
        attrs.get("entries")
        or inspect_data.get("entries")
        or inspect_data.get("entry_details")
        or []
    )
    if entry_details and all(bool(e.get("is_resolved")) for e in entry_details):
        outcome.outcome = "cleared_resolved"
        outcome.details = "100% of cluster entries are paired reversals, repayments, or voided transactions."
        return outcome

    # 3. Determine cluster unit cap: single-counterparty clusters (::) need 1..2 units;
    # multi-actor umbrella clusters (no :: and >= 4 candidate actors) get up to umbrella_cluster_units.
    is_single_party = "::" in cluster_id
    cand_actors = cluster.get("candidate_actor_ids") or ()
    if not is_single_party and len(cand_actors) >= 3:
        cap = cfg.umbrella_cluster_units
    elif len(buckets_hit) >= 2 or score >= 250.0:
        cap = cfg.high_synergy_cluster_units
    else:
        cap = cfg.base_cluster_units

    initial_cluster_spent = budget.get_cluster_spent(cluster_id)

    # 4. Forensic Investigation Tool Loop
    tools = [
        ToolSpec(
            name="run_sql",
            description="Run read-only SQL query against PostgreSQL (limit 100). Cost: 0 units.",
            parameters={
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "Read-only SELECT query"},
                },
                "required": ["sql"],
            },
        ),
        ToolSpec(
            name="search_company_docs",
            description="Full-text search extracted Company Records. Cost: 0 units.",
            parameters={
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search phrase"},
                },
                "required": ["query"],
            },
        ),
        ToolSpec(
            name="show_company_doc",
            description="Read text and tables of a Company Record from records/. Cost: 0 units.",
            parameters={
                "type": "object",
                "properties": {
                    "doc_path": {"type": "string", "description": "Relative document path"},
                },
                "required": ["doc_path"],
            },
        ),
        ToolSpec(
            name="inspect_target",
            description="Inspect an Actor, Counterparty, Cluster, Entry, or PBC Document. Cost: 0 units.",
            parameters={
                "type": "object",
                "properties": {
                    "target": {"type": "string", "description": "Identifier or path"},
                },
                "required": ["target"],
            },
        ),
        ToolSpec(
            name="fetch_pbc",
            description="Fetch metered PBC document(s) for a Journal Entry number. Costs 1 Metered Unit if uncached.",
            parameters={
                "type": "object",
                "properties": {
                    "entry_number": {"type": "string", "description": "Journal Entry number (e.g. GJ-2025-0000100)"},
                },
                "required": ["entry_number"],
            },
        ),
        ToolSpec(
            name="submit_culprit_dossier",
            description="Assemble Case Dossier and evaluate confidence tier against primary evidence.",
            parameters={
                "type": "object",
                "properties": {
                    "actor_name": {"type": "string", "description": "Culprit full name"},
                    "employee_id": {"type": "string", "description": "Culprit employee or person ID"},
                    "entry_numbers": {"type": "array", "items": {"type": "string"}, "description": "Culpable GJ-... entry numbers"},
                    "document_ids": {"type": "array", "items": {"type": "string"}, "description": "Granted PBC document IDs"},
                    "record_paths": {"type": "array", "items": {"type": "string"}, "description": "Cited company record paths"},
                    "bystander_exonerations": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "actor_id": {"type": "string"},
                                "reason": {"type": "string"},
                            },
                            "required": ["actor_id", "reason"],
                        },
                        "description": "Exonerated clerical preparers or declared look-alike actors",
                    },
                    "reasoning": {"type": "string", "description": "Plain text forensic proof walkthrough (60..3800 chars)"},
                },
                "required": ["actor_name", "employee_id", "entry_numbers", "document_ids", "reasoning"],
            },
        ),
        ToolSpec(
            name="mark_cluster_innocent",
            description="Conclude cluster investigation without filing an accusation.",
            parameters={
                "type": "object",
                "properties": {
                    "reason": {"type": "string", "description": "Rationale for clearing the cluster"},
                },
                "required": ["reason"],
            },
        ),
    ]

    escalated_to_deep = False

    def tool_handler(name: str, args: dict[str, Any]) -> Any:
        nonlocal escalated_to_deep
        if name == "run_sql":
            return cli.query(args.get("sql", ""), limit=100)
        elif name == "search_company_docs":
            return cli.docs_search(args.get("query", ""), limit=10)
        elif name == "show_company_doc":
            return cli.docs_show(args.get("doc_path", ""))
        elif name == "inspect_target":
            return cli.inspect(args.get("target", ""))
        elif name == "fetch_pbc":
            entry_no = str(args.get("entry_number") or "").strip()
            safe_eno = re.sub(r"[^A-Za-z0-9._-]", "", entry_no)
            try:
                res = budget.request_pbc_guarded(cli, cluster_id, [entry_no], max_cluster_units=cap)
                doc_summaries: list[dict[str, Any]] = []
                with contextlib.suppress(CorteaCliError, OSError, ValueError):
                    doc_rows = cli.query(
                        f"""
                        SELECT document_id, filename, kv_json,
                               CASE
                                   WHEN filename LIKE 'bank_statement%' OR filename LIKE 'journal_voucher%'
                                   THEN left(raw_text, 400)
                                   ELSE left(raw_text, 1600)
                               END AS text_excerpt
                        FROM pbc_documents
                        WHERE entry_number = '{safe_eno}'
                        ORDER BY filename
                        """,
                        limit=30,
                    )
                    doc_summaries = list(doc_rows)
                actor_links: list[dict[str, Any]] = []
                with contextlib.suppress(CorteaCliError, OSError, ValueError):
                    actor_links = list(
                        cli.query(
                            f"""
                            SELECT document_id, actor_id, actor_name, evidentiary_role,
                                   is_active_culpability, counterparty_name, evidence_excerpt
                            FROM pbc_document_actors
                            WHERE entry_number = '{safe_eno}'
                            ORDER BY is_active_culpability DESC, actor_id
                            """,
                            limit=50,
                        )
                    )
                return {
                    "requested_entry": entry_no,
                    "net_new_units": res.get("net_new_units", 0),
                    "pbc_actor_links": actor_links,
                    "documents": doc_summaries or res.get("documents", []),
                }
            except BudgetExceededError as exc:
                outcome.outcome = "budget_exhausted"
                outcome.details = str(exc)
                return {"ok": False, "error": str(exc), "budget_exhausted": True}
            except (CorteaCliError, OSError, ValueError) as exc:
                return {"ok": False, "error": f"PBC request failed: {exc}"}
        elif name == "submit_culprit_dossier":
            emp_id = str(args.get("employee_id") or "").strip()
            name_val = str(args.get("actor_name") or "").strip()
            entries = list(args.get("entry_numbers") or [])
            doc_ids = list(args.get("document_ids") or [])
            rec_paths = list(args.get("record_paths") or [])
            exonerations = list(args.get("bystander_exonerations") or [])
            reasoning = _clean_plain_text(str(args.get("reasoning") or ""))

            if budget.is_already_accused(emp_id, name_val):
                return {
                    "ok": False,
                    "error": f"Actor {emp_id} ({name_val}) is already formally accused in another case. Skipping duplicate accusation.",
                }

            short_cluster = re.sub(r"[^a-z0-9]+", "", cluster_id.lower())[-6:]
            clean_emp = re.sub(r"[^a-z0-9]+", "-", emp_id.lower()).strip("-")
            slug = f"case-{clean_emp}-{short_cluster}"

            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                cli.dossier_create(slug, name=name_val, employee_id=emp_id)

            try:
                cli.dossier_update(
                    slug,
                    state="investigating",
                    entries=entries,
                    docs=doc_ids,
                    records=rec_paths,
                    reasoning=reasoning if len(reasoning) >= 60 else None,
                )
            except (CorteaCliError, OSError, ValueError) as exc:
                return {"ok": False, "error": f"Dossier citation validation failed: {exc}"}

            # Exonerate adjacent bystanders (Gate 3) after entries/docs are attached
            _auto_exonerate_adjacent_bystanders(
                cli, slug, emp_id, name_val, entries, doc_ids, exonerations,
            )

            if len(reasoning) < 60:
                with contextlib.suppress(CorteaCliError, OSError, ValueError):
                    drafted = cli.dossier_draft_reasoning(slug)
                    if isinstance(drafted, str) and len(drafted.strip()) >= 60:
                        reasoning = _clean_plain_text(drafted)
                    elif isinstance(drafted, Mapping) and len(str(drafted.get("reasoning") or "").strip()) >= 60:
                        reasoning = _clean_plain_text(str(drafted["reasoning"]))
                if len(reasoning) >= 60:
                    with contextlib.suppress(CorteaCliError, OSError, ValueError):
                        cli.dossier_update(slug, reasoning=reasoning)

            dossier = cli.dossier_show(slug)
            tier = dossier.get("confidence_tier")
            gate_active = bool(dossier.get("gate_active_proof"))
            gate_exon = bool(dossier.get("gate_exoneration_checked"))

            # Ambiguous TIER_2 escalation to deep_model with explicit veto power
            if tier == "TIER_2_CORROBORATED" and gate_active and gate_exon and not escalated_to_deep and cfg.deep_model:
                escalated_to_deep = True
                try:
                    pbc_snippets: list[dict[str, Any]] = []
                    for did in doc_ids[:4]:
                        with contextlib.suppress(CorteaCliError, OSError, ValueError):
                            pbc_snippets.append(cli.inspect(did))
                    review_prompt = (
                        f"Audit Case Dossier '{slug}' for suspect '{name_val}' ({emp_id}).\n"
                        f"Citations: entries={entries}, docs={doc_ids}, records={rec_paths}.\n"
                        f"Dossier state: {json.dumps(dossier, default=str)[:2500]}\n"
                        f"PBC Document details: {json.dumps(pbc_snippets, default=str)[:3500]}\n\n"
                        "Decide whether the evidence proves intentional fraud by THIS specific person "
                        "(not a clerical preparer, not a formally disclosed conflict of interest, not a board-authorized transaction). "
                        "Return verdict='ACCUSE' only if culpability is beyond reasonable doubt, else 'CLEAR_INNOCENT'."
                    )
                    verdict_obj = llm.generate_json(
                        model=cfg.deep_model,
                        system_instruction="You are a senior forensic judge preventing false accusations. Return structured JSON.",
                        prompt=review_prompt,
                        schema={
                            "type": "object",
                            "properties": {
                                "verdict": {"type": "string", "enum": ["ACCUSE", "CLEAR_INNOCENT"]},
                                "reasoning": {"type": "string"},
                            },
                            "required": ["verdict", "reasoning"],
                        },
                    )
                    if verdict_obj.get("verdict") == "CLEAR_INNOCENT":
                        cli.dossier_update(slug, state="cleared_innocent")
                        outcome.outcome = "cleared_innocent"
                        outcome.details = str(verdict_obj.get("reasoning") or "Cleared by senior judge review.")
                        return {"ok": True, "submitted": False, "cleared_innocent": True, "reason": outcome.details}
                    refined_reasoning = _clean_plain_text(str(verdict_obj.get("reasoning") or ""))
                    if len(refined_reasoning) >= 60:
                        cli.dossier_update(slug, reasoning=refined_reasoning)
                        dossier = cli.dossier_show(slug)
                        tier = dossier.get("confidence_tier")
                        gate_active = bool(dossier.get("gate_active_proof"))
                        gate_exon = bool(dossier.get("gate_exoneration_checked"))
                except (RuntimeError, ValueError) as exc:
                    logger.warning("Deep model review failed: %s", exc)

            outcome.culprit_id = emp_id
            outcome.culprit_name = name_val
            outcome.slug = slug
            outcome.confidence_tier = tier

            # Auto-submit Tier-1 if gates pass
            if tier == "TIER_1_PROVEN" and gate_active and gate_exon and cfg.auto_submit_tier1:
                if not budget.try_claim_accusation(emp_id, name_val):
                    return {
                        "ok": False,
                        "error": f"Actor {emp_id} ({name_val}) was concurrently accused in another cluster.",
                    }
                try:
                    cli.accuse_submit(slug, confirm=True)
                    outcome.outcome = "accused"
                    outcome.details = "Accusation submitted formally under TIER_1_PROVEN with active documentary proof."
                    if export_dir:
                        export_dir.mkdir(parents=True, exist_ok=True)
                        with contextlib.suppress(CorteaCliError, OSError, ValueError):
                            cli.dossier_export(slug, output=export_dir / f"{slug}.md")
                    return {"ok": True, "submitted": True, "slug": slug, "tier": tier}
                except (CorteaCliError, OSError, ValueError) as exc:
                    budget.release_accusation(emp_id, name_val)
                    outcome.outcome = "error"
                    outcome.details = f"Accusation submit failed: {exc}"
                    return {"ok": False, "error": str(exc)}

            if tier == "TIER_2_CORROBORATED" and gate_active and gate_exon:
                cli.dossier_update(slug, state="ready_to_accuse")
                outcome.outcome = "ready_to_accuse"
                outcome.details = "Parked in ready_to_accuse state for Wave 2 sweep."
                if export_dir:
                    export_dir.mkdir(parents=True, exist_ok=True)
                    with contextlib.suppress(CorteaCliError, OSError, ValueError):
                        cli.dossier_export(slug, output=export_dir / f"{slug}.md")
                return {"ok": True, "submitted": False, "slug": slug, "tier": tier, "state": "ready_to_accuse"}

            outcome.details = f"Dossier evaluated as {tier} (gate_active_proof={gate_active}, gate_exoneration_checked={gate_exon})."
            return {
                "ok": False,
                "submitted": False,
                "slug": slug,
                "tier": tier,
                "gate_active_proof": gate_active,
                "gate_exoneration_checked": gate_exon,
                "error": (
                    f"Dossier did not pass evidentiary gates ({tier}, active_proof={gate_active}, exoneration_checked={gate_exon}). "
                    "If exoneration_checked is False, a disclosure, delegation, board resolution, or reversal covers this transaction — "
                    "verify and call mark_cluster_innocent if lawful. If active_proof is False, inspect who actually authorized or "
                    "benefited in the PBC documents or fetch PBC for another decisive entry."
                ),
            }

        elif name == "mark_cluster_innocent":
            reason_text = str(args.get("reason") or "No fraud detected")
            outcome.outcome = "cleared_innocent"
            outcome.details = reason_text
            return {"ok": True, "marked_innocent": True, "reason": reason_text}

        return {"ok": False, "error": f"Unknown tool: {name}"}

    system_instruction = (
        "You are an elite forensic investigator for Cortea.\n"
        "Your mission is to prove whether the suspicious entries in this hypothesis cluster constitute intentional fraud.\n\n"
        "CRITICAL RULES TO AVOID FALSE ACCUSATIONS:\n"
        "1. PREPARER, SETUP & FINANCE EXECUTION TRAPS: NEVER accuse an AP/AR/Payroll/Treasury clerk OR a Finance Manager / "
        "Controller who routinely executes wires, keys payee setup forms, or posts vouchers across many counterparties — "
        "UNLESS primary documentary evidence proves THEY personally own the counterparty (company registry / UBO), "
        "diverted funds to their own bank account, or fabricated the underlying transaction! Always read ALL PBC documents "
        "(company registry extracts, contracts, purchase orders, email directives, shipping/stores logs) to find the true "
        "beneficial owner, kickback recipient, or scheme instigator.\n"
        "2. OPERATIONAL DISPUTES & DECLARED LOOK-ALIKES: Check `disclosures`, `delegations`, `board_resolution`, and "
        "`meeting_minutes` before accusing. Formally disclosed relationships, board-approved transactions, legitimate daily "
        "whole-dollar travel allowances, direct-to-site goods deliveries without a stores log entry (unless kickback or "
        "undisclosed supplier ownership is proven), routine clerical overrides (e.g., AP duplicate-check overrides paying "
        "the real supplier account, or AR billing-hold releases without personal benefit), benign revenue timing/credit notes "
        "without personal incentive gain, and passive family minority ownership in a long-established supplier where the "
        "employee never onboarded or approved the supplier are NOT fraud — call `mark_cluster_innocent`! "
        "Conversely, DO accuse when primary documents prove: (a) unauthorized supplier bank diversion, (b) self-approved "
        "off-master wire outside written delegation to the actor's own bank account, (c) off-master wire with a forged "
        "approval (`Changed by p-A` recording `approved as p-B` where `p-A != p-B`) or payee setup `Address as keyed` "
        "matching the actor's `Home address` instead of the entity's registered address, (d) undisclosed related-party "
        "supplier where the actor actively onboarded/approved/directed payments, (e) expense claim total inflated above "
        "attached receipts, or (f) HR creation of ghost employees (`Field=record | New value=created`) paid to an "
        "account whose holder name does NOT match the employee (or with 0 hours / flat pay — accuse the HR creator "
        "immediately; you may optionally fetch 1 payroll entry of that HR creator to corroborate the household/old-account link).\n"
        "3. PROBE LADDER (0 -> 1 -> 2..3): First inspect context and SQL (0 units). NEVER call `mark_cluster_innocent` "
        "at 0 units on high-signal anomaly clusters (`GHOST_PAYROLL_COHORT`, `EXPENSE_CLAIM_ABUSE`, `DUP_INV::*`, "
        "`OFF_MASTER::*`) just because ledger metadata looks routine — the smoking gun (HR ghost employee creation log, "
        "claim_form total exceeding expense_receipt, unauthorized vendor bank_notice diversion, forged approval in "
        "entry_change_history, or payee_setup address matching a staff member's home address) lives INSIDE the PBC "
        "documents! ALWAYS call `fetch_pbc` on the #1 highest-scoring sample entry first (1 unit) to inspect primary "
        "evidence, and stop fetching PBC as soon as active documentary proof identifies the true culprit or clears the cluster.\n"
        "4. ACCUSATION REQUIREMENTS: Cite ONLY culprit-tainted GJ-... entry numbers (never innocent original baseline bills), "
        "at least 1 granted PBC document ID from the vault proving active culpability, and relevant Company Record paths."
    )

    # Compact oversized entry lists in inspect_data so actor/rule metadata is never chopped off
    compact_inspect: dict[str, Any] = dict(inspect_data) if isinstance(inspect_data, Mapping) else {}
    if isinstance(compact_inspect.get("attributes"), Mapping):
        cattrs = dict(compact_inspect["attributes"])
        linked_list = cattrs.get("linked_entries")
        if isinstance(linked_list, list) and len(linked_list) > 12:
            cattrs["total_linked_entries_count"] = len(linked_list)
            cattrs["linked_entries"] = linked_list[:12]
        compact_inspect["attributes"] = cattrs

    top_entries_rows: list[dict[str, Any]] = []
    safe_cid = cluster_id.replace("'", "''")
    with contextlib.suppress(CorteaCliError, OSError, ValueError):
        top_entries_rows = list(
            cli.query(
                f"""
                SELECT ce.entry_number, je.posting_date, je.source, left(je.memo, 80) AS memo,
                       je.total_debit_cents, je.preparer_id, je.approver_id,
                       ers.final_score, ers.rule_codes
                FROM cluster_entries ce
                JOIN journal_entries je ON je.entry_number = ce.entry_number
                LEFT JOIN entry_risk_scores ers ON ers.entry_number = ce.entry_number
                WHERE ce.cluster_id = '{safe_cid}'
                  AND COALESCE(ers.is_resolved, FALSE) = FALSE
                ORDER BY COALESCE(ers.final_score, ce.entry_score) DESC
                LIMIT 8
                """,
                limit=8,
            )
        )

    def _should_stop_tool(tool_name: str, res: Any) -> bool:
        if not isinstance(res, Mapping):
            return False
        if tool_name == "mark_cluster_innocent" and res.get("marked_innocent"):
            return True
        return bool(
            tool_name == "submit_culprit_dossier"
            and (res.get("submitted") or res.get("state") == "ready_to_accuse" or res.get("cleared_innocent"))
        )

    initial_prompt = (
        f"HYPOTHESIS CLUSTER INVESTIGATION:\n"
        f"Cluster ID: {cluster_id}\n"
        f"Score: {score}\n"
        f"Buckets Hit: {buckets_hit}\n"
        f"Sample Decisive Entries: {cluster_samples}\n"
        f"Top Unresolved Cluster Entries:\n{json.dumps(top_entries_rows, indent=2, default=str)}\n\n"
        f"Cluster Context Packet:\n{json.dumps(compact_inspect, indent=2, default=str)[:7000]}\n\n"
        f"Cluster unit budget: {cap} units maximum.\n"
        "Investigate efficiently: inspect context/SQL (0 units), fetch PBC for 1 decisive entry when needed, "
        "identify the true culprit (never a passive preparer or routine wire-executing finance manager), "
        "and conclude by calling submit_culprit_dossier or mark_cluster_innocent."
    )

    llm.run_tool_loop(
        model=cfg.fast_model,
        system_instruction=system_instruction,
        initial_prompt=initial_prompt,
        tools=tools,
        tool_handler=tool_handler,
        max_turns=cfg.max_turns,
        stop_on_tool=_should_stop_tool,
    )

    outcome.units_spent = budget.get_cluster_spent(cluster_id) - initial_cluster_spent
    return outcome
