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
    skip_discovery: bool = False
    allow_tier2: bool = True
    max_tier2: int = 4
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

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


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

    # Stage 1: Check status and ingest if needed
    status = cli.status()
    if not status.get("schema_exists") or int(status.get("journal_entries_count") or 0) == 0:
        logger.info("Dataset %s not ingested. Ingesting...", cfg.dataset)
        cli.ingest()
        status = cli.status()

    # Stage 2: Run baseline static rule detection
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

    target_hint = 6 if ("practice" in cfg.dataset or cfg.dataset.startswith("bench_")) else 20
    max_wave1 = max(16, target_hint * 2 + 4)
    prioritized_clusters = [item[2] for item in stratified_pairs[:max_wave1]]

    outcomes: list[ClusterOutcome] = []
    inv_cfg = InvestigatorConfig()

    batch_size = max(1, cfg.workers)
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

    # Stage 4 Wave 2: Residual Recall Sweep
    eval_data = cli.eval_score()
    target_culprits = int(eval_data.get("culprits_total") or (6 if "practice" in cfg.dataset else 20))
    current_valid = (
        eval_data.get("culprits_found")
        if eval_data.get("culprits_found") is not None
        else eval_data.get("standing_accusations", 0)
    )

    if current_valid < target_culprits and budget.remaining_units > 0:
        logger.info(
            "Wave 2 sweep: found %s/%s culprits, remaining units: %d",
            current_valid,
            target_culprits,
            budget.remaining_units,
        )
        try:
            suspects = cli.suspects(limit=30)
            suspect_samples_map: dict[str, list[str]] = {}
            with_samples = cli.query(
                "SELECT actor_id, sample_entries FROM actor_suspects ORDER BY score DESC LIMIT 40",
                limit=40,
            )
            for sr in with_samples:
                if sr.get("actor_id") and sr.get("sample_entries"):
                    suspect_samples_map[str(sr["actor_id"])] = list(sr["sample_entries"])

            wave2_clusters: list[dict[str, Any]] = []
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
                wave2_clusters.append({
                    "cluster_id": aid,
                    "score": s_score,
                    "buckets_hit": s.get("buckets_hit", ["B2_CONCEALMENT"]),
                    "actor_id": aid,
                    "sample_entries": suspect_samples_map.get(aid, []),
                })
                if len(wave2_clusters) >= 10:
                    break

            if wave2_clusters:
                with ThreadPoolExecutor(max_workers=min(batch_size, len(wave2_clusters))) as pool:
                    f_to_c = {
                        pool.submit(
                            investigate_cluster,
                            sc,
                            cli,
                            llm,
                            budget,
                            inv_cfg,
                            export_dir=export_dataset_dir,
                        ): sc
                        for sc in wave2_clusters
                    }
                    for f in as_completed(f_to_c):
                        try:
                            res = f.result()
                            outcomes.append(res)
                            logger.info(
                                "[Wave2 %s] outcome=%s culprit=%s tier=%s units=%d",
                                res.cluster_id,
                                res.outcome,
                                res.culprit_name or res.culprit_id or "-",
                                res.confidence_tier or "-",
                                res.units_spent,
                            )
                        except (CorteaCliError, OSError, ValueError, RuntimeError) as exc:
                            cid = f_to_c[f].get("cluster_id", "unknown")
                            logger.error("Wave 2 suspect %s raised exception: %s", cid, exc)
                            outcomes.append(ClusterOutcome(cluster_id=cid, outcome="error", details=str(exc)))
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

    # Final scoring and telemetry
    final_eval = cli.eval_score()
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
        "--skip-discovery",
        action="store_true",
        help="Skip Stage 3 policy map-reduce and SQL synthesis.",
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
        skip_discovery=args.skip_discovery,
        allow_tier2=not args.no_tier2,
        max_tier2=args.max_tier2,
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
        print(f"New Wrong Accusations: {report.new_wrong_accusations} (Total: {report.wrong_accusations})")
        print("=" * 60)

    return 0 if report.new_wrong_accusations == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
