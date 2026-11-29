"""Autonomous pipeline orchestrator for Cortea Phase 2 & Phase 3 investigations."""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import json
import logging
import sys
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agents.cli_client import BudgetCoordinator, CorteaCliClient, CorteaCliError
from agents.discovery_agent import DiscoveryConfig, run_discovery
from agents.investigator_agent import (
    ClusterOutcome,
    InvestigatorConfig,
    investigate_cluster,
)
from agents.llm import AgentLlmClient, LiveGeminiInteractionsClient

logger = logging.getLogger(__name__)


@dataclass
class RunnerConfig:
    """Configuration settings for the autonomous investigation pipeline."""

    dataset: str = "practice"
    env_file: Path | None = None
    max_units: int | None = None
    workers: int = 12
    skip_detect: bool = False
    skip_discovery: bool = False
    skip_wave1: bool = False
    wave2_offset: int = 0
    wave2_limit: int = 30
    allow_tier2: bool = True
    max_tier2: int = 4
    review_standing: bool = True
    review_only: bool = False
    review_model: str = "gemini-4-neon"
    export_dir: Path = Path("dossiers_out")
    json_output: bool = False
    extra_env: Mapping[str, str] = field(default_factory=dict)


@dataclass
class RunnerReport:
    """Final telemetry and scoring report produced by the autonomous runner."""

    dataset: str
    wall_seconds: float
    units_spent: int
    culprits_found: int | None
    culprits_total: int
    standing_accusations: int
    wrong_accusations: int
    outcomes: list[dict[str, Any]]
    eval_score: dict[str, Any]
    discovery: dict[str, Any] | None = None
    new_wrong_accusations: int = 0
    review_results: list[dict[str, Any]] = field(default_factory=list)
    withdrawn_accusations: int = 0

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def _is_final_mode(dataset: str, eval_data: Mapping[str, Any] | None = None) -> bool:
    """Return True when the active dataset supports blind-mode final accusation withdrawal."""
    if isinstance(eval_data, Mapping):
        mode = str(eval_data.get("mode") or "").strip().lower()
        if mode == "final":
            return True
        if mode == "practice":
            return False
    low = dataset.strip().lower()
    return low == "final" or ("final" in low and not low.startswith(("practice", "bench_p")))


def _review_single_accusation(
    acc: Mapping[str, Any],
    cli: CorteaCliClient,
    llm: AgentLlmClient,
    *,
    deep_model: str,
) -> dict[str, Any] | None:
    """Audit one standing accusation from GET /api/{dataset}/accuse and withdraw it if not proven."""
    meta = acc.get("metadata") if isinstance(acc.get("metadata"), Mapping) else {}
    status_val = str(acc.get("status") or meta.get("status") or "standing").strip().lower()
    if status_val == "withdrawn":
        return None

    acc_id = str(
        acc.get("accusation_id") or acc.get("id") or meta.get("accusation_id") or meta.get("id") or ""
    ).strip()
    actor_name = str(acc.get("actor_name") or acc.get("name") or meta.get("name") or "").strip()
    employee_id = str(acc.get("employee_id") or meta.get("employee_id") or "").strip()
    slug = str(meta.get("dossier_slug") or acc.get("dossier_slug") or "").strip()

    if not acc_id:
        logger.warning("[Review] Skipping standing accusation without accusation_id: %s", actor_name or employee_id)
        return None

    safe_emp = employee_id.replace("'", "''")
    safe_name = actor_name.replace("'", "''")

    # Fallback lookup for local dossier by employee_id/actor_name if accusation came from another run/host
    if not slug and (safe_emp or safe_name):
        with contextlib.suppress(CorteaCliError, OSError, ValueError):
            d_rows = cli.query(
                f"""
                SELECT slug
                FROM dossiers
                WHERE lower(employee_id) = lower('{safe_emp}')
                   OR lower(actor_name) = lower('{safe_name}')
                ORDER BY updated_at DESC
                LIMIT 1
                """,
                limit=1,
            )
            if d_rows and d_rows[0].get("slug"):
                slug = str(d_rows[0]["slug"]).strip()

    # Gather zero-cost local evidence: dossier, PBC documents, actor profile, and company records
    dossier: dict[str, Any] = {}
    if slug:
        with contextlib.suppress(CorteaCliError, OSError, ValueError):
            d_res = cli.dossier_show(slug)
            if isinstance(d_res, Mapping):
                dossier = dict(d_res)

    cited_entries = list(
        dossier.get("cited_entries")
        or meta.get("transaction_ids")
        or acc.get("transaction_ids")
        or []
    )
    cited_docs = list(
        dossier.get("cited_documents")
        or meta.get("document_ids")
        or acc.get("document_ids")
        or []
    )
    cited_records = list(dossier.get("cited_records") or [])
    reasoning = str(dossier.get("reasoning") or meta.get("reasoning") or acc.get("reasoning") or "")

    pbc_snippets: list[dict[str, Any]] = []
    for did in cited_docs[:6]:
        with contextlib.suppress(CorteaCliError, OSError, ValueError):
            insp = cli.inspect(str(did))
            if isinstance(insp, Mapping):
                pbc_snippets.append(dict(insp))

    if not pbc_snippets and cited_entries:
        safe_entries = [str(e).replace("'", "''") for e in cited_entries[:6] if e]
        if safe_entries:
            entry_in = ", ".join(f"'{e}'" for e in safe_entries)
            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                pbc_snippets = list(
                    cli.query(
                        f"""
                        SELECT document_id, entry_number, filename, left(raw_text, 1200) AS text_excerpt
                        FROM pbc_documents
                        WHERE entry_number IN ({entry_in})
                        ORDER BY filename
                        LIMIT 6
                        """,
                        limit=6,
                    )
                )

    actor_profile: list[dict[str, Any]] = []
    if safe_emp or safe_name:
        with contextlib.suppress(CorteaCliError, OSError, ValueError):
            actor_profile = list(
                cli.query(
                    f"""
                    SELECT s.actor_id, s.name, s.role_code, s.score,
                           s.preparer_trap_likely, s.declared_interest
                    FROM actor_suspects s
                    WHERE lower(s.actor_id) = lower('{safe_emp}')
                       OR lower(s.name) = lower('{safe_name}')
                    LIMIT 5
                    """,
                    limit=5,
                )
            )

    company_doc_hits: list[dict[str, Any]] = []
    if actor_name:
        with contextlib.suppress(CorteaCliError, OSError, ValueError):
            hits = cli.docs_search(actor_name, limit=5)
            if isinstance(hits, list):
                company_doc_hits = [dict(h) for h in hits if isinstance(h, Mapping)]

    review_prompt = (
        f"STANDING ACCUSATION AUDIT (ID: {acc_id})\n"
        f"Accused Actor: {actor_name} (employee_id={employee_id})\n"
        f"Dossier Slug: {slug or '(none — remote-only standing accusation)'}\n"
        f"Cited Entries: {cited_entries}\n"
        f"Cited PBC Docs: {cited_docs}\n"
        f"Cited Company Records: {cited_records}\n"
        f"Accusation Reasoning:\n{reasoning[:2500]}\n\n"
        f"Actor Suspect Profile:\n{json.dumps(actor_profile, default=str)[:1000]}\n\n"
        f"Dossier State:\n{json.dumps(dossier, default=str)[:2500]}\n\n"
        f"Cited PBC Document Details:\n{json.dumps(pbc_snippets, default=str)[:4500]}\n\n"
        f"Company Record Mentions (disclosures / board resolutions / delegations):\n"
        f"{json.dumps(company_doc_hits, default=str)[:2000]}\n\n"
        "Audit whether this standing accusation proves intentional fraud by THIS specific person beyond reasonable doubt.\n"
        "Return verdict='WITHDRAW' if ANY of the following apply:\n"
        "1. The accused is a routine clerical preparer, AP/AR/Payroll/Treasury clerk, or finance manager executing wires "
        "without primary documentary proof that THEY personally benefited, forged an approval, or owned the shell/vendor.\n"
        "2. The transaction is covered by a formal conflict-of-interest disclosure, written delegation, board resolution, "
        "or benign operational dispute/timing issue.\n"
        "3. There is no solid primary documentary proof (or cited PBC documents do NOT directly tie this specific person "
        "to the fraudulent act).\n"
        "Return verdict='CONFIRM' ONLY if primary documentary evidence clearly proves culpability by this exact person."
    )

    try:
        verdict_obj = llm.generate_json(
            model=deep_model,
            system_instruction=(
                "You are the final forensic audit judge for Cortea. "
                "False accusations carry severe penalties; only confirmed culprits with solid primary documentary proof "
                "may remain standing. Return structured JSON with verdict ('CONFIRM' or 'WITHDRAW') and reasoning."
            ),
            prompt=review_prompt,
            schema={
                "type": "object",
                "properties": {
                    "verdict": {"type": "string", "enum": ["CONFIRM", "WITHDRAW"]},
                    "reasoning": {"type": "string"},
                },
                "required": ["verdict", "reasoning"],
            },
        )
    except (RuntimeError, ValueError) as exc:
        logger.warning("[Review] Deep judge failed for accusation %s (%s): %s", acc_id, actor_name, exc)
        return {
            "accusation_id": acc_id,
            "actor_name": actor_name,
            "employee_id": employee_id,
            "dossier_slug": slug or None,
            "verdict": "ERROR",
            "action": "kept_on_error",
            "reasoning": str(exc),
        }

    verdict = str(verdict_obj.get("verdict") or "").strip().upper()
    judge_reason = str(verdict_obj.get("reasoning") or "").strip()

    if verdict == "WITHDRAW":
        try:
            cli.accuse_withdraw(acc_id)
            logger.info(
                "[Review] WITHDREW accusation %s (%s / %s): %s",
                acc_id,
                actor_name,
                employee_id,
                judge_reason[:200],
            )
            return {
                "accusation_id": acc_id,
                "actor_name": actor_name,
                "employee_id": employee_id,
                "dossier_slug": slug or None,
                "verdict": "WITHDRAW",
                "action": "withdrawn",
                "reasoning": judge_reason,
            }
        except (CorteaCliError, OSError, ValueError) as exc:
            logger.error("[Review] Failed to withdraw accusation %s (%s): %s", acc_id, actor_name, exc)
            return {
                "accusation_id": acc_id,
                "actor_name": actor_name,
                "employee_id": employee_id,
                "dossier_slug": slug or None,
                "verdict": "WITHDRAW",
                "action": "withdraw_failed",
                "reasoning": f"{judge_reason} (withdraw error: {exc})",
            }

    logger.info(
        "[Review] CONFIRMED accusation %s (%s / %s): %s",
        acc_id,
        actor_name,
        employee_id,
        judge_reason[:200],
    )
    return {
        "accusation_id": acc_id,
        "actor_name": actor_name,
        "employee_id": employee_id,
        "dossier_slug": slug or None,
        "verdict": "CONFIRM",
        "action": "confirmed",
        "reasoning": judge_reason,
    }


def review_standing_accusations(
    cli: CorteaCliClient,
    llm: AgentLlmClient,
    *,
    deep_model: str = "gemini-4-neon",
    max_workers: int = 6,
) -> list[dict[str, Any]]:
    """Pull the permanent standing list from GET /api/{dataset}/accuse and audit/withdraw in parallel."""
    standing = [acc for acc in cli.accuse_list() if isinstance(acc, Mapping)]
    if not standing:
        return []

    worker_count = max(1, min(max_workers, len(standing)))
    results: list[dict[str, Any]] = []
    if worker_count == 1:
        for acc in standing:
            res = _review_single_accusation(acc, cli, llm, deep_model=deep_model)
            if res is not None:
                results.append(res)
        return results

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        futures = [
            pool.submit(_review_single_accusation, acc, cli, llm, deep_model=deep_model)
            for acc in standing
        ]
        for f in as_completed(futures):
            try:
                res = f.result()
                if res is not None:
                    results.append(res)
            except (CorteaCliError, OSError, ValueError, RuntimeError) as exc:
                logger.error("[Review] Worker raised unexpected exception: %s", exc)

    return results


def run_pipeline(
    cli: CorteaCliClient,
    llm: AgentLlmClient | None = None,
    config: RunnerConfig | None = None,
) -> RunnerReport:
    """Execute the end-to-end autonomous investigation workflow over the CLI client."""
    cfg = config or RunnerConfig()
    start_time = time.perf_counter()

    # Determine default max metered units
    if cfg.max_units is not None:
        effective_max_units = cfg.max_units
    elif cfg.dataset in ("practice",) or cfg.dataset.startswith(("bench_p", "bench_perturbed")):
        effective_max_units = 25
    else:
        effective_max_units = 110

    export_dataset_dir = cfg.export_dir / cfg.dataset
    export_dataset_dir.mkdir(parents=True, exist_ok=True)

    if llm is None:
        llm = LiveGeminiInteractionsClient(env_file=cfg.env_file)

    # Standalone review-only mode: audit standing accusations and withdraw unconfirmed ones
    if cfg.review_only:
        logger.info("Running standalone standing-accusation review pass for dataset %s...", cfg.dataset)
        review_results = review_standing_accusations(
            cli, llm, deep_model=cfg.review_model, max_workers=cfg.workers
        )
        withdrawn_count = sum(1 for r in review_results if r.get("action") == "withdrawn")
        final_eval = cli.eval_score()
        wall_sec = time.perf_counter() - start_time
        target_culprits = int(final_eval.get("culprits_total") or (6 if "practice" in cfg.dataset else 20))
        final_wrong = int(final_eval.get("wrong_accusations") or 0)
        return RunnerReport(
            dataset=cfg.dataset,
            wall_seconds=round(wall_sec, 2),
            units_spent=0,
            culprits_found=final_eval.get("culprits_found"),
            culprits_total=target_culprits,
            standing_accusations=int(final_eval.get("standing_accusations") or 0),
            wrong_accusations=final_wrong,
            outcomes=[],
            eval_score=final_eval,
            discovery=None,
            new_wrong_accusations=0,
            review_results=review_results,
            withdrawn_accusations=withdrawn_count,
        )

    # Stage 1: Check status and ingest if needed
    status = cli.status()
    if not status.get("schema_exists") or int(status.get("journal_entries_count") or 0) == 0:
        logger.info("Dataset %s not ingested. Ingesting...", cfg.dataset)
        cli.ingest()
        status = cli.status()

    # Stage 2: Run baseline static rule detection (unless skipped)
    if not cfg.skip_detect:
        cli.detect()

    # Initialize BudgetCoordinator and pre-seed with staff aliases and existing valid accusations
    budget = BudgetCoordinator(max_total_units=effective_max_units)
    try:
        staff_rows = cli.query("SELECT person_id, employee_no, name FROM staff", limit=2000)
        budget.register_staff(staff_rows)
    except (CorteaCliError, OSError, ValueError) as exc:
        logger.debug("Failed loading staff aliases: %s", exc)

    initial_wrong = 0
    try:
        standing = cli.accuse_list()
        for a in standing:
            meta = a.get("metadata") if isinstance(a.get("metadata"), Mapping) else {}
            status_val = str(a.get("status") or meta.get("status") or "")
            is_correct = a.get("correct") if "correct" in a else meta.get("correct")
            if status_val == "withdrawn":
                continue
            if is_correct is False or status_val == "incorrect":
                initial_wrong += 1
                continue
            aid = str(a.get("employee_id") or meta.get("employee_id") or meta.get("person_id") or "")
            aname = str(a.get("actor_name") or a.get("name") or meta.get("name") or "")
            if aid or aname:
                budget.mark_accused(aid, aname)
    except (CorteaCliError, OSError, ValueError) as exc:
        logger.debug("Failed checking existing accusations: %s", exc)

    # Stage 3: Agent Discovery (unless skipped)
    discovery_data: dict[str, Any] | None = None
    if not cfg.skip_discovery:
        disc_cfg = DiscoveryConfig(max_workers=min(cfg.workers, 6))
        disc_summary = run_discovery(cli, llm, disc_cfg)
        discovery_data = dataclasses.asdict(disc_summary)

    # Stage 4 Wave 1: Parallel Cluster Investigation
    outcomes: list[ClusterOutcome] = []
    inv_cfg = InvestigatorConfig()
    target_hint = 6 if ("practice" in cfg.dataset or cfg.dataset.startswith("bench_")) else 20
    batch_size = max(1, cfg.workers)

    if not cfg.skip_wave1:
        clusters = cli.clusters()
        sample_by_cluster: dict[str, list[str]] = {}
        try:
            sample_proposals = cli.sample(max_per_cluster=3)
            if isinstance(sample_proposals, list):
                for sp in sample_proposals:
                    if isinstance(sp, Mapping) and sp.get("cluster_id"):
                        cid = str(sp["cluster_id"])
                        entries = list(
                            dict.fromkeys([
                                *(sp.get("cached_entry_numbers") or ()),
                                *(sp.get("proposed_entry_numbers") or ()),
                            ])
                        )
                        sample_by_cluster[cid] = entries
        except (CorteaCliError, OSError, ValueError) as exc:
            logger.debug("Failed pre-fetching sample proposals: %s", exc)

        enriched_clusters: list[dict[str, Any]] = []
        for c in clusters:
            cd = dict(c)
            cid = str(cd.get("cluster_id") or "")
            if cid in sample_by_cluster:
                cd["sample_entries"] = sample_by_cluster[cid]
            enriched_clusters.append(cd)

        # Sort clusters using stratified round-robin across ClusterKind so every fraud archetype
        # (expense, revenue, inventory, dynamic SQL rules, wires, AP, duplicate billing) gets probed
        # before burning units on 15 repetitive single-supplier clusters of the same kind.
        enriched_clusters.sort(
            key=lambda c: float(c.get("score") or c.get("total_score") or 0.0),
            reverse=True,
        )
        kind_rank_counters: dict[str, int] = {}
        stratified_pairs: list[tuple[int, float, dict[str, Any]]] = []
        for c in enriched_clusters:
            cid = str(c.get("cluster_id") or "")
            raw_kind = str(c.get("kind") or "OTHER")
            # Give each Dynamic Rule cluster its own distinct stratum in Round 1
            bucket_key = cid if raw_kind == "DYNAMIC_RULE" else raw_kind
            rk = kind_rank_counters.get(bucket_key, 0)
            kind_rank_counters[bucket_key] = rk + 1
            sc = float(c.get("score") or c.get("total_score") or 0.0)
            stratified_pairs.append((rk, -sc, c))
        stratified_pairs.sort(key=lambda item: (item[0], item[1]))

        max_wave1 = max(16, target_hint * 2 + 4)
        prioritized_clusters = [item[2] for item in stratified_pairs[:max_wave1]]

        logger.info(
            "Starting Wave 1 on %d prioritized clusters (workers=%d, max_units=%d)",
            len(prioritized_clusters),
            batch_size,
            effective_max_units,
        )
        for b_start in range(0, len(prioritized_clusters), batch_size):
            batch = prioritized_clusters[b_start : b_start + batch_size]
            with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                future_to_cluster = {
                    pool.submit(
                        investigate_cluster,
                        c,
                        cli,
                        llm,
                        budget,
                        inv_cfg,
                        export_dir=export_dataset_dir,
                    ): c
                    for c in batch
                }
                for f in as_completed(future_to_cluster):
                    try:
                        res = f.result()
                        outcomes.append(res)
                        logger.info(
                            "[Cluster %s] outcome=%s culprit=%s tier=%s units=%d",
                            res.cluster_id,
                            res.outcome,
                            res.culprit_name or res.culprit_id or "-",
                            res.confidence_tier or "-",
                            res.units_spent,
                        )
                    except (CorteaCliError, OSError, ValueError, RuntimeError) as exc:
                        cid = future_to_cluster[f].get("cluster_id", "unknown")
                        logger.error("Cluster %s investigation raised exception: %s", cid, exc)
                        outcomes.append(ClusterOutcome(cluster_id=cid, outcome="error", details=str(exc)))

            if budget.remaining_units <= 0:
                break
            with contextlib.suppress(CorteaCliError, OSError, ValueError):
                mid_eval = cli.eval_score()
                mid_total = int(mid_eval.get("culprits_total") or target_hint)
                mid_found = mid_eval.get("culprits_found")
                if mid_found is not None and int(mid_found) >= mid_total:
                    logger.info("All %d/%d culprits found! Stopping Wave 1 early.", mid_found, mid_total)
                    break

    # Stage 4 Wave 2: Parallel Residual Recall Sweep
    eval_data = cli.eval_score()
    target_culprits = int(eval_data.get("culprits_total") or (6 if "practice" in cfg.dataset else 20))
    current_valid = (
        eval_data.get("culprits_found")
        if eval_data.get("culprits_found") is not None
        else eval_data.get("standing_accusations", 0)
    )

    if current_valid < target_culprits and budget.remaining_units > 0:
        logger.info(
            "Wave 2 sweep: found %s/%s culprits, remaining units: %d (workers=%d)",
            current_valid,
            target_culprits,
            budget.remaining_units,
            batch_size,
        )
        try:
            fetch_limit = cfg.wave2_offset + cfg.wave2_limit
            suspects = cli.suspects(limit=fetch_limit)[cfg.wave2_offset :]
            suspect_samples_map: dict[str, list[str]] = {}
            with_samples = cli.query(
                f"SELECT actor_id, sample_entries FROM actor_suspects ORDER BY score DESC LIMIT {max(40, fetch_limit + 10)}",
                limit=max(40, fetch_limit + 10),
            )
            for sr in with_samples:
                if sr.get("actor_id") and sr.get("sample_entries"):
                    suspect_samples_map[str(sr["actor_id"])] = list(sr["sample_entries"])

            wave2_targets: list[dict[str, Any]] = []
            for s in suspects:
                aid = str(s.get("actor_id") or "")
                aname = str(s.get("name") or "")
                if (
                    not aid
                    or budget.is_already_accused(aid, aname)
                    or s.get("preparer_trap_likely")
                    or s.get("declared_interest")
                ):
                    continue
                s_score = float(s.get("score") or 0.0)
                if s_score < 45.0:
                    continue

                wave2_targets.append({
                    "cluster_id": aid,
                    "score": s_score,
                    "buckets_hit": s.get("buckets_hit", ["B2_CONCEALMENT"]),
                    "actor_id": aid,
                    "sample_entries": suspect_samples_map.get(aid, []),
                })

            logger.info(
                "Wave 2: dispatching %d eligible suspects in batches of %d",
                len(wave2_targets),
                batch_size,
            )
            for b_start in range(0, len(wave2_targets), batch_size):
                batch = wave2_targets[b_start : b_start + batch_size]
                with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                    future_to_target = {
                        pool.submit(
                            investigate_cluster,
                            synth_cluster,
                            cli,
                            llm,
                            budget,
                            inv_cfg,
                            export_dir=export_dataset_dir,
                        ): synth_cluster
                        for synth_cluster in batch
                    }
                    for f in as_completed(future_to_target):
                        try:
                            res = f.result()
                            outcomes.append(res)
                            logger.info(
                                "[Wave 2 %s] outcome=%s culprit=%s tier=%s units=%d",
                                res.cluster_id,
                                res.outcome,
                                res.culprit_name or res.culprit_id or "-",
                                res.confidence_tier or "-",
                                res.units_spent,
                            )
                        except (CorteaCliError, OSError, ValueError, RuntimeError) as exc:
                            cid = future_to_target[f].get("cluster_id", "unknown")
                            logger.error("Wave 2 suspect %s raised exception: %s", cid, exc)
                            outcomes.append(ClusterOutcome(cluster_id=cid, outcome="error", details=str(exc)))

                if budget.remaining_units <= 0:
                    break
                with contextlib.suppress(CorteaCliError, OSError, ValueError):
                    mid_eval = cli.eval_score()
                    mid_total = int(mid_eval.get("culprits_total") or target_culprits)
                    mid_found = mid_eval.get("culprits_found")
                    if mid_found is not None and int(mid_found) >= mid_total:
                        logger.info("All %d/%d culprits found! Stopping Wave 2 early.", mid_found, mid_total)
                        break
        except (CorteaCliError, OSError, ValueError) as exc:
            logger.warning("Wave 2 suspect sweep failed: %s", exc)

    # Optional Tier 2 Dossier Submissions
    if cfg.allow_tier2:
        eval_data = cli.eval_score()
        current_valid = (
            eval_data.get("culprits_found")
            if eval_data.get("culprits_found") is not None
            else eval_data.get("standing_accusations", 0)
        )
        if current_valid < target_culprits:
            ready_tier2 = [o for o in outcomes if o.outcome == "ready_to_accuse" and o.slug]
            for o in ready_tier2[:cfg.max_tier2]:
                if o.culprit_id and budget.is_already_accused(o.culprit_id, o.culprit_name or ""):
                    continue
                try:
                    cli.accuse_submit(o.slug, confirm=True)
                    if o.culprit_id or o.culprit_name:
                        budget.mark_accused(o.culprit_id or "", o.culprit_name or "")
                    o.outcome = "accused"
                except (CorteaCliError, OSError, ValueError) as exc:
                    logger.warning("Failed submitting Tier-2 dossier %s: %s", o.slug, exc)

    # Stage 5 (final mode): Review all standing accusations and withdraw any unconfirmed ones
    review_results: list[dict[str, Any]] = []
    withdrawn_count = 0
    pre_review_eval = cli.eval_score()
    if cfg.review_standing and _is_final_mode(cfg.dataset, pre_review_eval):
        logger.info("Running post-run deep judge audit of standing accusations on %s...", cfg.dataset)
        review_results = review_standing_accusations(
            cli, llm, deep_model=cfg.review_model, max_workers=cfg.workers
        )
        withdrawn_count = sum(1 for r in review_results if r.get("action") == "withdrawn")
        final_eval = cli.eval_score()
    else:
        final_eval = pre_review_eval

    # Final scoring and telemetry
    wall_sec = time.perf_counter() - start_time
    final_wrong = int(final_eval.get("wrong_accusations") or 0)
    new_wrong = max(0, final_wrong - initial_wrong)

    return RunnerReport(
        dataset=cfg.dataset,
        wall_seconds=round(wall_sec, 2),
        units_spent=budget.spent_new_units,
        culprits_found=final_eval.get("culprits_found"),
        culprits_total=int(final_eval.get("culprits_total") or target_culprits),
        standing_accusations=int(final_eval.get("standing_accusations") or 0),
        wrong_accusations=final_wrong,
        outcomes=[dataclasses.asdict(o) for o in outcomes],
        eval_score=final_eval,
        discovery=discovery_data,
        new_wrong_accusations=new_wrong,
        review_results=review_results,
        withdrawn_accusations=withdrawn_count,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agents.runner",
        description="Autonomous Cortea multi-worker investigation pipeline.",
    )
    parser.add_argument(
        "--dataset",
        default="practice",
        help="Target dataset schema (e.g. practice or final).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Path to .env configuration file.",
    )
    parser.add_argument(
        "--max-units",
        type=int,
        default=None,
        help="Maximum metered PBC units allowed (default: 25 for practice, 110 for final).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=6,
        help="Concurrent worker pool size (default: 6).",
    )
    parser.add_argument(
        "--skip-detect",
        action="store_true",
        help="Skip Stage 2 baseline static rule detection (use existing DB findings).",
    )
    parser.add_argument(
        "--skip-discovery",
        action="store_true",
        help="Skip Stage 3 policy map-reduce and SQL synthesis.",
    )
    parser.add_argument(
        "--skip-wave1",
        action="store_true",
        help="Skip Stage 4 Wave 1 cluster investigation and jump straight to Wave 2.",
    )
    parser.add_argument(
        "--wave2-offset",
        type=int,
        default=0,
        help="Number of top suspects to skip in Wave 2 (default: 0).",
    )
    parser.add_argument(
        "--wave2-limit",
        type=int,
        default=30,
        help="Maximum number of suspects to consider in Wave 2 after offset (default: 30).",
    )
    parser.add_argument(
        "--no-tier2",
        action="store_true",
        help="Disable submitting verified TIER_2_CORROBORATED dossiers in Wave 2.",
    )
    parser.add_argument(
        "--max-tier2",
        type=int,
        default=4,
        help="Maximum number of TIER_2_CORROBORATED dossiers to submit (default: 4).",
    )
    parser.add_argument(
        "--review-only",
        action="store_true",
        help="Skip investigation waves and only audit/withdraw unconfirmed standing accusations.",
    )
    parser.add_argument(
        "--no-review",
        action="store_true",
        help="Disable the post-run standing accusation deep-judge review & withdrawal pass (final mode).",
    )
    parser.add_argument(
        "--export-dir",
        type=Path,
        default=Path("dossiers_out"),
        help="Directory to save exported Markdown dossiers.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit JSON summary to stdout.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    cfg = RunnerConfig(
        dataset=args.dataset,
        env_file=args.env_file,
        max_units=args.max_units,
        workers=args.workers,
        skip_detect=args.skip_detect,
        skip_discovery=args.skip_discovery,
        skip_wave1=args.skip_wave1,
        wave2_offset=args.wave2_offset,
        wave2_limit=args.wave2_limit,
        allow_tier2=not args.no_tier2,
        max_tier2=args.max_tier2,
        review_standing=not args.no_review,
        review_only=args.review_only,
        export_dir=args.export_dir,
        json_output=args.json_output,
    )

    cli = CorteaCliClient(dataset=cfg.dataset, env_file=cfg.env_file)
    report = run_pipeline(cli=cli, config=cfg)

    if cfg.json_output:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print("\n" + "=" * 60)
        print(f"CORTEA AUTONOMOUS RUNNER REPORT — {report.dataset.upper()}")
        print("=" * 60)
        print(f"Wall Time:             {report.wall_seconds:.1f}s")
        print(f"Metered Units Spent:   {report.units_spent} units")
        if report.culprits_found is not None:
            print(f"Culprits Found:        {report.culprits_found} / {report.culprits_total}")
        print(f"Standing Accusations:  {report.standing_accusations}")
        if report.review_results:
            confirmed = sum(1 for r in report.review_results if r.get("action") == "confirmed")
            print(
                f"Review Audit:          {confirmed} confirmed, {report.withdrawn_accusations} withdrawn "
                f"(out of {len(report.review_results)} reviewed)"
            )
        print(f"New Wrong Accusations: {report.new_wrong_accusations} (Total: {report.wrong_accusations})")
        print("=" * 60)

    return 0 if report.new_wrong_accusations == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
