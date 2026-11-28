"""Self-discoverable CLI over InvestigationEngine for the Chat Agent and Discovery Agent."""

from __future__ import annotations

import argparse
import dataclasses
import json
import zipfile
from collections.abc import Sequence
from enum import Enum
from pathlib import Path
from typing import Any

import httpx
import psycopg
from rich.console import Console

from cortea.config import load_config
from cortea.engine import InvestigationEngine
from cortea.models import DossierState, RuleBucket, Severity

CLI_EPILOG = """\
Four-Stage Workflow (zero code changes across datasets):
  Stage 1 - Ingest (Chat Agent):
    cortea --dataset practice --ingest --json
    cortea --dataset practice sanity --json

  Stage 2 - Static Rules (Chat Agent):
    cortea --dataset practice detect --json
    cortea --dataset practice findings --json

  Stage 3 - Agent Discovery (Discovery Agent):
    cortea --dataset practice schema --json
    cortea --dataset practice docs list --json
    cortea --dataset practice docs search "approval limit" --json
    cortea --dataset practice query "SELECT source, COUNT(*) FROM journal_entries GROUP BY 1" --json
    cortea --dataset practice rules set-config expense_receipt_cap_cents 7500 --json
    cortea --dataset practice rules add-sql --code CUSTOM_CAP --bucket B1_CONTROL --points 35 --severity HIGH --sql "SELECT ..." --json

  Stage 4 - Blaming, Guarded PBC API & Score Evaluation (Chat Agent):
    cortea --dataset practice clusters --json
    cortea --dataset practice suspects --json
    cortea --dataset practice sample --json
    cortea --dataset practice pbc GJ-2025-0000100 --dry-run --json
    cortea --dataset practice dossier create case-01 --name "Jane Doe" --employee-id p-00101 --json
    cortea --dataset practice accuse submit case-01 --confirm --json
    cortea --dataset practice eval --json
"""


def _parse_config_value(raw: str) -> Any:
    """Parse JSON scalars/lists/objects when possible, falling back to plain string."""
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _to_jsonable(value: Any) -> Any:
    """Recursively convert dataclasses, Paths, Enums, and tuples into JSON-safe structures."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _to_jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_jsonable(item) for item in value]
    return value


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level CLI argument parser and all 4-stage subcommands."""
    parser = argparse.ArgumentParser(
        prog="cortea",
        description=(
            "Cortea Audit Clue Investigation CLI — PostgreSQL engine operated by the "
            "Chat Agent and Discovery Agent across 4 stages (Ingest, Static Rules, "
            "Agent Discovery, and Blaming/PBC/Score Evaluation)."
        ),
        epilog=CLI_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--dataset",
        default=None,
        help="Target dataset schema (e.g., practice or final; defaults to DATASET in .env or practice).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Path to .env configuration file (defaults to repo-root .env).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit deterministic machine-readable JSON envelope on stdout.",
    )
    parser.add_argument(
        "--ingest",
        action="store_true",
        help="Stage 1 mode: load data/<dataset>/ledger.csv and data/<dataset>/records/ into PostgreSQL.",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="With --ingest: drop and recreate the target dataset schema before loading.",
    )
    parser.add_argument(
        "--remote",
        action="store_true",
        help="With --ingest: download free dataset files from the Audit Clue server before loading.",
    )

    subparsers = parser.add_subparsers(dest="command", required=False)

    # status
    subparsers.add_parser(
        "status",
        help="Show PostgreSQL dataset schema counts, active rules, and vault status.",
    )

    # Stage 1: ingest & sanity
    ingest_parser = subparsers.add_parser(
        "ingest",
        help="Stage 1: Bulk-ingest General Ledger and Company Records into PostgreSQL.",
    )
    ingest_parser.add_argument("--ledger", type=Path, default=None, help="Override path to ledger.csv.")
    ingest_parser.add_argument("--records", type=Path, default=None, help="Override path to records/ dir.")
    ingest_parser.add_argument(
        "--remote",
        action="store_true",
        help="Download free dataset files from the Audit Clue server.",
    )
    ingest_parser.add_argument(
        "--reset",
        action="store_true",
        help="Drop and recreate the target dataset schema before loading.",
    )

    subparsers.add_parser(
        "sanity",
        help="Stage 1: Run structural, double-entry balance, sequence, and cutoff sanity checks.",
    )

    # Stage 2: Static Rules
    detect_parser = subparsers.add_parser(
        "detect",
        help="Stage 2: Run offline Static Rules and store findings.",
    )
    findings_parser = subparsers.add_parser(
        "findings",
        help="Stage 2: List persisted findings, optionally filtered by severity.",
    )
    findings_parser.add_argument(
        "--severity",
        choices=[s.value for s in Severity],
        default=None,
        help="Filter findings by severity.",
    )

    # Stage 3: agent discovery surface (Discovery Agent)
    schema_parser = subparsers.add_parser(
        "schema",
        help="Stage 3 (Discovery Agent): List fixed and dynamic rec_* PostgreSQL tables and columns.",
    )
    schema_parser.add_argument(
        "--table",
        default=None,
        help="Inspect columns, preamble metadata, and sample rows for a specific table.",
    )

    docs_parser = subparsers.add_parser(
        "docs",
        help="Stage 3 (Discovery Agent): List, search, or read extracted HTML/PDF Company Records.",
    )
    docs_sub = docs_parser.add_subparsers(dest="docs_command", required=True)

    docs_list = docs_sub.add_parser("list", help="List extracted Company Records.")
    docs_list.add_argument("--kind", default=None, help="Filter by document kind (e.g., policy).")

    docs_search = docs_sub.add_parser("search", help="Full-text search Company Records.")
    docs_search.add_argument("query", help="Full-text search query.")
    docs_search.add_argument("--limit", type=int, default=20, help="Maximum matches (default: 20).")

    docs_show = docs_sub.add_parser("show", help="Read full extracted text and tables of a Company Record.")
    docs_show.add_argument("doc_path", help="Relative records/ path (e.g., policy/POL-EXP.html).")

    query_parser = subparsers.add_parser(
        "query",
        help="Stage 3 (Discovery Agent): Run a safe READ ONLY SQL SELECT query on PostgreSQL.",
    )
    query_parser.add_argument("sql", help="Read-only SELECT or WITH SQL statement.")
    query_parser.add_argument("--limit", type=int, default=200, help="Maximum rows returned (default: 200).")

    for discovery_parser in (schema_parser, docs_list, docs_search, docs_show, query_parser):
        discovery_parser.add_argument(
            "--json",
            action="store_true",
            dest="json_output",
            default=argparse.SUPPRESS,
            help="Emit deterministic machine-readable JSON envelope on stdout.",
        )

    rules_parser = subparsers.add_parser(
        "rules",
        help="Stage 3 (Discovery Agent): View or register live rule_config parameters and SQL Dynamic Rules.",
    )
    rules_sub = rules_parser.add_subparsers(dest="rules_command", required=True)

    rules_list = rules_sub.add_parser("list", help="List active rule_config overrides and Dynamic Rules.")

    rules_set_cfg = rules_sub.add_parser(
        "set-config",
        help="Set a live policy parameter override in PostgreSQL rule_config.",
    )
    rules_set_cfg.add_argument("key", help="Configuration parameter name.")
    rules_set_cfg.add_argument("value", help="Parameter value (JSON literal or string).")

    rules_add_sql = rules_sub.add_parser(
        "add-sql",
        help="Register or update a live read-only SQL Dynamic Rule in PostgreSQL.",
    )
    rules_add_sql.add_argument("--code", required=True, help="Unique rule identifier (e.g., POLICY_CAP_BREACH).")
    rules_add_sql.add_argument(
        "--bucket",
        required=True,
        choices=[b.value for b in RuleBucket],
        help="Scoring bucket for cross-bucket synergy.",
    )
    rules_add_sql.add_argument("--points", required=True, type=float, help="Base risk points.")
    rules_add_sql.add_argument(
        "--severity",
        required=True,
        choices=[s.value for s in Severity],
        help="Finding severity.",
    )
    rules_add_sql.add_argument(
        "--sql",
        required=True,
        help="Read-only SELECT returning entry_number, actor_id, summary.",
    )
    rules_add_sql.add_argument("--description", default="", help="Human/agent rule description.")

    rules_disable = rules_sub.add_parser("disable", help="Disable a Dynamic Rule by code.")
    rules_disable.add_argument("code", help="Dynamic Rule code to disable.")

    for rules_cmd_parser in (rules_list, rules_set_cfg, rules_add_sql, rules_disable):
        rules_cmd_parser.add_argument(
            "--json",
            action="store_true",
            dest="json_output",
            default=argparse.SUPPRESS,
            help="Emit deterministic machine-readable JSON envelope on stdout.",
        )

    # Stage 4: blaming, guarded PBC API & score evaluation (Chat Agent)
    clusters_parser = subparsers.add_parser(
        "clusters",
        help="Stage 4 (Chat Agent): List ranked Hypothesis Clusters.",
    )

    sample_parser = subparsers.add_parser(
        "sample",
        help="Stage 4 (Chat Agent): Propose 1-3 decisive Journal Entries per Hypothesis Cluster.",
    )
    sample_parser.add_argument(
        "--max-per-cluster",
        type=int,
        default=3,
        help="Maximum Entry numbers proposed per cluster (default: 3).",
    )

    suspects_parser = subparsers.add_parser(
        "suspects",
        help="Stage 4 (Chat Agent): List ranked suspect Actors with Preparer Trap and Confidence Tier tags.",
    )
    suspects_parser.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum number of actors to display (default: 25).",
    )

    pbc_parser = subparsers.add_parser(
        "pbc",
        help="Stage 4 (Chat Agent): Preview or fetch metered PBC Documents through the cached vault.",
    )
    pbc_parser.add_argument(
        "entry_numbers",
        nargs="+",
        help="Journal Entry numbers to request (JEL-* Journal Line IDs are rejected locally).",
    )
    pbc_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview net new Metered Unit cost without making network requests.",
    )

    usage_parser = subparsers.add_parser(
        "usage",
        help="Stage 4 (Chat Agent): Show Metered Unit usage and local PBC vault cache counts.",
    )
    inspect_parser = subparsers.add_parser(
        "inspect",
        help="Stage 4 (Chat Agent): Inspect an Actor, Counterparty, Cluster, Entry, Record, or PBC Document.",
    )
    inspect_parser.add_argument("target", help="Identifier or path to inspect.")

    for json_parser in (
        detect_parser,
        findings_parser,
        clusters_parser,
        sample_parser,
        suspects_parser,
        pbc_parser,
        usage_parser,
        inspect_parser,
    ):
        json_parser.add_argument(
            "--json", action="store_true", dest="json_output", default=argparse.SUPPRESS,
            help="Emit deterministic machine-readable JSON envelope on stdout.",
        )

    dossier_parser = subparsers.add_parser(
        "dossier",
        help="Stage 4 (Chat Agent): Create, update, exonerate, inspect, and export Case Dossiers.",
    )
    dossier_sub = dossier_parser.add_subparsers(dest="dossier_command", required=True)

    dossier_create = dossier_sub.add_parser("create", help="Create a new Case Dossier.")
    dossier_create.add_argument("slug", help="Unique dossier slug.")
    dossier_create.add_argument("--name", required=True, help="Suspect full name.")
    dossier_create.add_argument("--employee-id", required=True, help="Suspect employee or person ID.")

    dossier_update = dossier_sub.add_parser("update", help="Update an existing Case Dossier.")
    dossier_update.add_argument("slug", help="Dossier slug.")
    dossier_update.add_argument(
        "--state",
        choices=[s.value for s in DossierState],
        default=None,
        help="Updated lifecycle state.",
    )
    dossier_update.add_argument("--entry", action="append", default=[], help="Add Journal Entry number.")
    dossier_update.add_argument("--doc", action="append", default=[], help="Add granted PBC document_id.")
    dossier_update.add_argument("--record", action="append", default=[], help="Add Company Record path.")
    dossier_update.add_argument("--reasoning", default=None, help="Set plain-text reasoning (50..4000 chars).")

    dossier_exonerate = dossier_sub.add_parser(
        "exonerate",
        help="Record an exonerated Preparer Trap or Declared Look-Alike on a Case Dossier.",
    )
    dossier_exonerate.add_argument("slug", help="Dossier slug.")
    dossier_exonerate.add_argument("--actor-id", required=True, help="Actor ID to exonerate.")
    dossier_exonerate.add_argument("--reason", required=True, help="Exoneration rationale.")

    dossier_draft = dossier_sub.add_parser(
        "draft-reasoning",
        help="Draft plain-text reasoning from local Case Dossier citations.",
    )
    dossier_draft.add_argument("slug", help="Dossier slug.")

    dossier_show = dossier_sub.add_parser("show", help="Display a Case Dossier.")
    dossier_show.add_argument("slug", help="Dossier slug.")

    dossier_export = dossier_sub.add_parser(
        "export",
        help="Export a self-contained Markdown judge walkthrough report.",
    )
    dossier_export.add_argument("slug", help="Dossier slug.")
    dossier_export.add_argument("--output", type=Path, default=None, help="Output Markdown path.")

    for dossier_cmd_parser in (
        dossier_create,
        dossier_update,
        dossier_exonerate,
        dossier_draft,
        dossier_show,
        dossier_export,
    ):
        dossier_cmd_parser.add_argument(
            "--json",
            action="store_true",
            dest="json_output",
            default=argparse.SUPPRESS,
            help="Emit deterministic machine-readable JSON envelope on stdout.",
        )

    accuse_parser = subparsers.add_parser(
        "accuse",
        help="Stage 4 (Chat Agent): Submit, list, or withdraw formal Accusations.",
    )
    accuse_sub = accuse_parser.add_subparsers(dest="accuse_command", required=True)

    accuse_submit = accuse_sub.add_parser("submit", help="Submit an Accusation from a Case Dossier.")
    accuse_submit.add_argument("slug", help="Dossier slug to submit.")
    accuse_submit.add_argument(
        "--confirm",
        action="store_true",
        help="Explicitly confirm outbound accusation submission.",
    )

    accuse_list = accuse_sub.add_parser("list", help="List submitted or standing Accusations.")

    accuse_withdraw = accuse_sub.add_parser(
        "withdraw",
        help="Withdraw a standing Accusation in final mode.",
    )
    accuse_withdraw.add_argument("accusation_id", help="Standing accusation_id to withdraw.")

    eval_parser = subparsers.add_parser(
        "eval",
        help="Stage 4 (Chat Agent): Evaluate Accusation score, confidence tiers, and Metered Unit efficiency.",
    )

    for accuse_eval_parser in (accuse_submit, accuse_list, accuse_withdraw, eval_parser):
        accuse_eval_parser.add_argument(
            "--json",
            action="store_true",
            dest="json_output",
            default=argparse.SUPPRESS,
            help="Emit deterministic machine-readable JSON envelope on stdout.",
        )

    return parser


def _dispatch(args: argparse.Namespace, engine: InvestigationEngine) -> tuple[str, object]:
    """Route parsed CLI arguments to the corresponding InvestigationEngine method."""
    if args.ingest and args.command is None:
        return (
            "ingest",
            engine.ingest(
                from_remote=args.remote,
                reset_schema=args.reset,
            ),
        )

    match args.command:
        case "status":
            return "status", engine.get_status()
        case "ingest":
            return (
                "ingest",
                engine.ingest(
                    ledger_path=args.ledger,
                    records_dir=args.records,
                    from_remote=args.remote,
                    reset_schema=args.reset,
                ),
            )
        case "sanity":
            return "sanity", engine.run_sanity()
        case "detect":
            return "detect", engine.run_detection()
        case "findings":
            sev = Severity(args.severity) if args.severity else None
            return "findings", engine.list_findings(severity=sev)
        case "schema":
            return "schema", engine.list_schema(table_name=args.table)
        case "docs":
            match args.docs_command:
                case "list":
                    return "docs.list", engine.list_company_docs(kind=args.kind)
                case "search":
                    return "docs.search", engine.search_company_docs(args.query, limit=args.limit)
                case "show":
                    return "docs.show", engine.get_company_doc(args.doc_path)
        case "query":
            return "query", engine.run_readonly_query(args.sql, limit=args.limit)
        case "rules":
            match args.rules_command:
                case "list":
                    return "rules.list", engine.list_rules()
                case "set-config":
                    return (
                        "rules.set-config",
                        engine.set_rule_config(args.key, _parse_config_value(args.value)),
                    )
                case "add-sql":
                    return (
                        "rules.add-sql",
                        engine.add_sql_rule(
                            code=args.code,
                            bucket=RuleBucket(args.bucket),
                            points=args.points,
                            severity=Severity(args.severity),
                            sql=args.sql,
                            description=args.description,
                        ),
                    )
                case "disable":
                    return "rules.disable", engine.disable_rule(args.code)
        case "clusters":
            return "clusters", engine.list_clusters()
        case "sample":
            return "sample", engine.propose_sample(max_per_cluster=args.max_per_cluster)
        case "suspects":
            return "suspects", engine.list_suspects(limit=args.limit)
        case "pbc":
            return "pbc", engine.request_pbc(args.entry_numbers, dry_run=args.dry_run)
        case "usage":
            return "usage", engine.get_usage()
        case "inspect":
            return "inspect", engine.inspect(args.target)
        case "dossier":
            match args.dossier_command:
                case "create":
                    return (
                        "dossier.create",
                        engine.create_dossier(
                            slug=args.slug,
                            actor_name=args.name,
                            employee_id=args.employee_id,
                        ),
                    )
                case "update":
                    state = DossierState(args.state) if args.state else None
                    return (
                        "dossier.update",
                        engine.update_dossier(
                            args.slug,
                            state=state,
                            add_entries=args.entry,
                            add_documents=args.doc,
                            add_records=args.record,
                            reasoning=args.reasoning,
                        ),
                    )
                case "exonerate":
                    return (
                        "dossier.exonerate",
                        engine.exonerate_actor(
                            args.slug,
                            actor_id=args.actor_id,
                            reason=args.reason,
                        ),
                    )
                case "draft-reasoning":
                    return "dossier.draft-reasoning", engine.draft_dossier_reasoning(args.slug)
                case "show":
                    return "dossier.show", engine.get_dossier(args.slug)
                case "export":
                    return "dossier.export", engine.export_dossier(args.slug, output_path=args.output)
        case "accuse":
            match args.accuse_command:
                case "submit":
                    return "accuse.submit", engine.submit_accusation(args.slug, confirm=args.confirm)
                case "list":
                    return "accuse.list", engine.list_accusations()
                case "withdraw":
                    return "accuse.withdraw", engine.withdraw_accusation(args.accusation_id)
        case "eval":
            return "eval", engine.evaluate_score()

    raise AssertionError(f"Unhandled command: {args.command}")


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.ingest and args.command is None:
        parser.error("one of --ingest or a subcommand is required (run 'cortea --help' to discover commands)")

    config = load_config(args.env_file, dataset=args.dataset)
    engine = InvestigationEngine(config)

    out_console = Console()
    err_console = Console(stderr=True)
    try:
        cmd_name, result = _dispatch(args, engine)
    except NotImplementedError as exc:
        msg = config.redact_secrets(str(exc))
        if args.json_output:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "dataset": config.dataset,
                        "error": {"type": "NotImplementedError", "message": msg},
                    }
                ),
                file=err_console.file,
            )
        else:
            err_console.print(f"[yellow]Not implemented:[/yellow] {msg}")
        return 2
    except (
        ValueError,
        KeyError,
        OSError,
        RuntimeError,
        zipfile.BadZipFile,
        httpx.HTTPError,
        psycopg.Error,
    ) as exc:
        msg = config.redact_secrets(str(exc))
        err_type = type(exc).__name__
        if args.json_output:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "dataset": config.dataset,
                        "error": {"type": err_type, "message": msg},
                    }
                ),
                file=err_console.file,
            )
        else:
            err_console.print(f"[red]Error ({err_type}):[/red] {msg}")
        return 1

    if args.json_output:
        print(
            json.dumps(
                {
                    "ok": True,
                    "dataset": config.dataset,
                    "command": cmd_name,
                    "data": _to_jsonable(result),
                },
                indent=2,
            )
        )
    else:
        out_console.print(_to_jsonable(result))
    return 0
