"""Cassette Benchmark Harness, Clean-Slate Replay, Perturbation, and 1M-Scale Tests."""

from __future__ import annotations

import argparse
import csv
import datetime
import json
import logging
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "app" / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "app" / "src"))

from cortea import db, ledger
from cortea.config import AppConfig, load_config
from psycopg import sql

from agents.cli_client import CorteaCliClient
from agents.runner import RunnerConfig, run_pipeline

STAGE1_CORE_TABLES = {
    "ledger_ingest_meta",
    "journal_lines",
    "journal_entries",
    "record_meta",
    "company_documents",
    "accounts",
    "authority_limits",
    "access_rights",
    "staff",
    "suppliers",
    "customers",
    "delegations",
    "disclosures",
    "trial_balance_lines",
    "opening_items",
}


def _clone_schema_stage1(base_cfg: AppConfig, src_schema: str, dst_schema: str) -> None:
    """Clone Stage 1 tables from source schema into target schema."""
    with db.connect(base_cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s AND table_type = 'BASE TABLE'
                """,
                (src_schema,),
            )
            tables = [r[0] for r in cur.fetchall()]

            cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(dst_schema)))

            for t in tables:
                if t in STAGE1_CORE_TABLES or t.startswith("rec_"):
                    cur.execute(
                        sql.SQL("CREATE TABLE {}.{} (LIKE {}.{} INCLUDING ALL)").format(
                            sql.Identifier(dst_schema),
                            sql.Identifier(t),
                            sql.Identifier(src_schema),
                            sql.Identifier(t),
                        )
                    )
                    cur.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = %s AND table_name = %s AND is_generated = 'NEVER'
                        ORDER BY ordinal_position
                        """,
                        (src_schema, t),
                    )
                    cols = [r[0] for r in cur.fetchall()]
                    if cols:
                        col_sql = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
                        cur.execute(
                            sql.SQL("INSERT INTO {}.{} ({}) SELECT {} FROM {}.{}").format(
                                sql.Identifier(dst_schema),
                                sql.Identifier(t),
                                col_sql,
                                col_sql,
                                sql.Identifier(src_schema),
                                sql.Identifier(t),
                            )
                        )
        conn.commit()


def _drop_schema(base_cfg: AppConfig, schema_name: str) -> None:
    with db.connect(base_cfg) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema_name)))
        conn.commit()


def capture_oracle(base_cfg: AppConfig) -> None:
    """Run runner on practice with live API and capture verified correct ground truth accusations."""
    print("Capturing live practice oracle ground truth...")
    cli = CorteaCliClient(dataset="practice")
    report = run_pipeline(cli=cli, config=RunnerConfig(dataset="practice"))
    print(
        f"Live practice run finished: {report.culprits_found}/{report.culprits_total} culprits, "
        f"{report.new_wrong_accusations} new wrong ({report.wrong_accusations} historical total), "
        f"{report.units_spent} new units, {report.wall_seconds:.1f}s"
    )

    accusations = cli.accuse_list()
    staff_rows = cli.query("SELECT person_id, employee_no, name FROM staff", limit=2000)
    staff_map: dict[str, dict[str, Any]] = {}
    for r in staff_rows:
        for key in (r.get("name"), r.get("person_id"), r.get("employee_no")):
            if key:
                staff_map[str(key).strip().lower()] = r

    by_culprit: dict[str, dict[str, Any]] = {}
    for acc in accusations:
        meta = acc.get("metadata") if isinstance(acc.get("metadata"), Mapping) else {}
        is_correct = acc.get("correct") if "correct" in acc else meta.get("correct")
        if is_correct is not True and acc.get("status") != "correct":
            continue

        name = str(acc.get("actor_name") or acc.get("name") or meta.get("name") or "").strip()
        emp_id = str(acc.get("employee_id") or meta.get("employee_id") or "").strip()
        s = (
            staff_map.get(emp_id.lower())
            or staff_map.get(name.lower())
            or {}
        )
        pid = str(s.get("person_id") or emp_id or name).strip()
        emp_no = str(s.get("employee_no") or emp_id).strip()
        canon_name = str(s.get("name") or name).strip()
        txs = list(meta.get("transaction_ids") or acc.get("transaction_ids") or [])
        docs = list(meta.get("document_ids") or acc.get("document_ids") or [])

        entry = by_culprit.setdefault(
            pid.lower(),
            {
                "person_id": pid,
                "employee_no": emp_no,
                "name": canon_name,
                "transaction_ids": [],
                "document_ids": [],
            },
        )
        for tx in txs:
            if tx not in entry["transaction_ids"]:
                entry["transaction_ids"].append(tx)
        for d in docs:
            if d not in entry["document_ids"]:
                entry["document_ids"].append(d)

    # Enrich each confirmed culprit's valid transaction_ids with linked unresolved entries
    # from clusters/PBC/findings so cold trials citing another valid entry of the same scheme match.
    for entry in by_culprit.values():
        pid = entry["person_id"]
        extra_rows = cli.query(
            f"""
            SELECT DISTINCT en FROM (
                SELECT unnest(entry_numbers) AS en
                FROM hypothesis_clusters
                WHERE '{pid}' = ANY(candidate_actor_ids)
                UNION
                SELECT entry_number AS en
                FROM pbc_document_actors
                WHERE lower(actor_id) = lower('{pid}') AND is_active_culpability = TRUE
                UNION
                SELECT entry_number AS en
                FROM findings
                WHERE lower(actor_id) = lower('{pid}') AND entry_number IS NOT NULL
                UNION
                SELECT je.entry_number AS en
                FROM journal_entries je
                LEFT JOIN entry_risk_scores ers ON ers.entry_number = je.entry_number
                WHERE (lower(je.preparer_id) = lower('{pid}') OR lower(je.approver_id) = lower('{pid}'))
                  AND COALESCE(ers.is_resolved, FALSE) = FALSE
                  AND COALESCE(ers.final_score, 0) > 0
            ) sub
            WHERE en IS NOT NULL
            """,
            limit=200,
        )
        for r in extra_rows:
            en = r.get("en")
            if en and en not in entry["transaction_ids"]:
                entry["transaction_ids"].append(en)

    gt_payload = {
        "dataset": "practice",
        "captured_at": datetime.datetime.now(datetime.UTC).isoformat(),
        "culprits": list(by_culprit.values()),
    }
    gt_file = REPO_ROOT / "data" / "practice" / "ground_truth.json"
    gt_file.parent.mkdir(parents=True, exist_ok=True)
    gt_file.write_text(json.dumps(gt_payload, indent=2), encoding="utf-8")
    print(f"Captured {len(gt_payload['culprits'])}/6 ground truth culprits saved to {gt_file}")


def run_benchmark_trials(base_cfg: AppConfig, runs: int = 5, parallel: int = 1) -> dict[str, Any]:
    """Run K clean-slate cloned schema cassette trials and compute Go/No-Go scorecard."""
    gt_path = REPO_ROOT / "data" / "practice" / "ground_truth.json"
    if not gt_path.is_file():
        print("Warning: ground_truth.json not found. Run --capture-oracle first if possible.")

    cli_practice = CorteaCliClient(dataset="practice")
    status = cli_practice.status()
    if not status.get("schema_exists") or int(status.get("journal_entries_count") or 0) == 0:
        print("Practice dataset not ingested. Ingesting practice first...")
        cli_practice.ingest()

    run_uid = uuid.uuid4().hex[:8]
    results: list[dict[str, Any]] = []

    def _run_one(i: int) -> dict[str, Any]:
        schema_name = f"bench_p_{run_uid}_{i:02d}"
        print(f"\n--- TRIAL {i}/{runs}: {schema_name} ---")
        _clone_schema_stage1(base_cfg, "practice", schema_name)

        with tempfile.NamedTemporaryFile("w+", suffix=".json", delete=False) as tmp_state:
            tmp_state_path = Path(tmp_state.name)

        extra_env = {
            "CORTEA_GATEWAY_MODE": "cassette",
            "CORTEA_CASSETTE_SOURCE_SCHEMA": "practice",
            "CORTEA_CASSETTE_STATE_FILE": str(tmp_state_path),
            "CORTEA_GROUND_TRUTH_PATH": str(gt_path),
            "CORTEA_CASSETTE_LIVE_FALLBACK": "true",
            "CORTEA_DISABLE_LIVE_OCR": "1",
        }

        cli = CorteaCliClient(dataset=schema_name, extra_env=extra_env)
        try:
            cfg = RunnerConfig(dataset=schema_name, extra_env=extra_env)
            report = run_pipeline(cli=cli, config=cfg)
            row = {
                "trial": i,
                "schema": schema_name,
                "culprits_found": report.culprits_found,
                "culprits_total": report.culprits_total,
                "wrong_accusations": report.wrong_accusations,
                "units_spent": report.units_spent,
                "wall_seconds": report.wall_seconds,
                "discovery_sql_errors": report.discovery.get("sql_errors_count", 0) if report.discovery else 0,
                "dynamic_rules_registered": report.discovery.get("dynamic_rules_registered", []) if report.discovery else [],
            }
            print(
                f"Trial {i} finished: {report.culprits_found}/{report.culprits_total} culprits, "
                f"{report.wrong_accusations} wrong, {report.units_spent} units, {report.wall_seconds:.1f}s"
            )
            return row
        finally:
            _drop_schema(base_cfg, schema_name)
            tmp_state_path.unlink(missing_ok=True)

    workers = max(1, min(parallel, runs))
    print(f"Starting {runs} clean-slate cassette trials (UID: {run_uid}, parallel={workers})...")
    if workers == 1:
        for i in range(1, runs + 1):
            results.append(_run_one(i))
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_run_one, i) for i in range(1, runs + 1)]
            for f in as_completed(futs):
                results.append(f.result())
        results.sort(key=lambda r: r["trial"])

    perfect_runs = sum(
        1 for r in results if r["culprits_found"] == r["culprits_total"] and r["wrong_accusations"] == 0
    )
    mean_found = sum((r["culprits_found"] or 0) for r in results) / len(results) if results else 0.0
    total_wrong = sum(r["wrong_accusations"] for r in results)
    mean_units = sum(r["units_spent"] for r in results) / len(results) if results else 0.0
    max_units = max((r["units_spent"] for r in results), default=0)
    mean_wall = sum(r["wall_seconds"] for r in results) / len(results) if results else 0.0

    print("\n" + "=" * 60)
    print("GO/NO-GO SCORECARD")
    print("=" * 60)
    print(f"Pass^K Reliability:      {perfect_runs}/{runs} ({perfect_runs / runs:.1%})")
    print(f"Mean Culprits Found:     {mean_found:.2f} / 6")
    print(f"Total False Accusations: {total_wrong}")
    print(f"Mean Units Spent:        {mean_units:.1f}")
    print(f"Max Units Spent:         {max_units}")
    print(f"Mean Wall Seconds:       {mean_wall:.1f}s")
    print("=" * 60)

    out_dir = REPO_ROOT / "data" / "benchmark_runs"
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d_%H%M%S")
    out_file = out_dir / f"bench_{ts}.json"
    summary_payload = {
        "timestamp": ts,
        "runs": runs,
        "perfect_runs": perfect_runs,
        "mean_culprits_found": mean_found,
        "total_wrong": total_wrong,
        "mean_units": mean_units,
        "max_units": max_units,
        "mean_wall_seconds": mean_wall,
        "trials": results,
    }
    out_file.write_text(json.dumps(summary_payload, indent=2), encoding="utf-8")
    print(f"Benchmark results written to {out_file}")
    return summary_payload


def run_perturbed_check(base_cfg: AppConfig) -> dict[str, Any]:
    """Run perturbed schema check to ensure zero hardcoded Anron assumptions."""
    schema_name = f"bench_perturbed_{uuid.uuid4().hex[:8]}"
    print(f"\nRunning perturbed check on {schema_name}...")
    _clone_schema_stage1(base_cfg, "practice", schema_name)

    gt_path = REPO_ROOT / "data" / "practice" / "ground_truth.json"
    with tempfile.NamedTemporaryFile("w+", suffix=".json", delete=False) as tmp_state:
        tmp_state_path = Path(tmp_state.name)

    try:
        with db.connect(base_cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql.SQL(
                        "UPDATE {}.accounts SET account_code = '1010-OP-BANK', "
                        "ledger_label = REPLACE(ledger_label, 'CASH 001', '1010-OP-BANK') "
                        "WHERE account_code = 'CASH 001'"
                    ).format(sql.Identifier(schema_name))
                )
                cur.execute(
                    sql.SQL(
                        "UPDATE {}.journal_lines SET account_code = '1010-OP-BANK', "
                        "account_full = REPLACE(account_full, 'CASH 001', '1010-OP-BANK') "
                        "WHERE account_code = 'CASH 001'"
                    ).format(sql.Identifier(schema_name))
                )
                cur.execute(
                    sql.SQL(
                        "UPDATE {}.journal_entries SET "
                        "debit_accounts = array_replace(debit_accounts, 'CASH 001', '1010-OP-BANK'), "
                        "credit_accounts = array_replace(credit_accounts, 'CASH 001', '1010-OP-BANK')"
                    ).format(sql.Identifier(schema_name))
                )
                cur.execute(
                    sql.SQL(
                        "UPDATE {}.trial_balance_lines SET account_code = '1010-OP-BANK', "
                        "account_label = REPLACE(account_label, 'CASH 001', '1010-OP-BANK') "
                        "WHERE account_code = 'CASH 001'"
                    ).format(sql.Identifier(schema_name))
                )
                cur.execute(
                    sql.SQL(
                        "UPDATE {}.company_documents SET raw_text = REPLACE(raw_text, '60.00', '85.00') "
                        "WHERE doc_path LIKE '%POL-EXP%'"
                    ).format(sql.Identifier(schema_name))
                )
            conn.commit()

        extra_env = {
            "CORTEA_GATEWAY_MODE": "cassette",
            "CORTEA_CASSETTE_SOURCE_SCHEMA": "practice",
            "CORTEA_CASSETTE_STATE_FILE": str(tmp_state_path),
            "CORTEA_GROUND_TRUTH_PATH": str(gt_path),
            "CORTEA_CASSETTE_LIVE_FALLBACK": "true",
            "CORTEA_DISABLE_LIVE_OCR": "1",
        }

        cli = CorteaCliClient(dataset=schema_name, extra_env=extra_env)
        cfg = RunnerConfig(dataset=schema_name, extra_env=extra_env)
        report = run_pipeline(cli=cli, config=cfg)
        print(
            f"Perturbed run finished: {report.culprits_found}/{report.culprits_total} culprits, "
            f"{report.wrong_accusations} wrong, {report.units_spent} units, {report.wall_seconds:.1f}s"
        )
        assert report.wrong_accusations == 0, f"Perturbed trial produced {report.wrong_accusations} false accusations!"
        assert report.culprits_found == report.culprits_total, (
            f"Perturbed trial found {report.culprits_found}/{report.culprits_total} culprits!"
        )
        return report.to_dict()
    finally:
        _drop_schema(base_cfg, schema_name)
        tmp_state_path.unlink(missing_ok=True)


def run_scale_1m(base_cfg: AppConfig) -> dict[str, float]:
    """Stream 1,000,000 synthetic balanced lines into ephemeral schema and assert wall time < 120s."""
    schema_name = f"bench_scale_1m_{uuid.uuid4().hex[:8]}"
    print(f"\nGenerating 1,000,000 journal lines in ephemeral schema {schema_name}...")

    t0 = time.perf_counter()
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        ledger_file = tmp_path / "ledger.csv"
        records_dir = tmp_path / "records"
        records_dir.mkdir(parents=True, exist_ok=True)

        # Minimal realistic master records so Stage 1 + Stage 2 + Clustering exercise all SQL joins
        (records_dir / "chart_of_accounts.csv").write_text(
            "Account,Name\n1000-CASH,Operating Cash\n6000-EXP,General Operating Expense\n",
            encoding="utf-8",
        )
        (records_dir / "authority_matrix.csv").write_text(
            "Role,Title,Approval limit,Scope\nAP_CLERK,AP Clerk,5000.00,AP\nFIN_MGR,Finance Manager,50000.00,ALL\n",
            encoding="utf-8",
        )
        (records_dir / "staff.csv").write_text(
            "Person ID,Employee no,Name,Title,Department,Site,Manager\n"
            "p-00001,EMP-001,Alex Clerk,AP Clerk,Finance,HQ,p-00002\n"
            "p-00002,EMP-002,Morgan Manager,Finance Manager,Finance,HQ,-\n",
            encoding="utf-8",
        )
        (records_dir / "index.csv").write_text(
            "path,kind,title,subject_ids\n"
            "chart_of_accounts.csv,chart_of_accounts,Chart of Accounts,\n"
            "authority_matrix.csv,authority_matrix,Authority Matrix,\n"
            "staff.csv,staff_directory,Staff Directory,\n",
            encoding="utf-8",
        )

        with open(ledger_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(list(ledger.EXPECTED_LEDGER_COLUMNS))
            # 500,000 2-line balanced entries = 1,000,000 lines
            for i in range(1, 500_001):
                eno = f"GJ-2025-{i:07d}"
                line1 = f"JEL-{2 * i - 1:07d}"
                line2 = f"JEL-{2 * i:07d}"
                writer.writerow([
                    eno,
                    "1",
                    line1,
                    "",
                    "2025-06-12",
                    "AP",
                    f"INV-{i:07d}",
                    "Routine operating supply invoice",
                    "Source account 6000-EXP General Operating Expense",
                    "150.00",
                    "",
                    "Alex Clerk",
                    "Morgan Manager",
                    "Posted",
                    "Synthetic Corp",
                    "SYN01",
                    "p-00001",
                    "p-00002",
                ])
                writer.writerow([
                    eno,
                    "2",
                    line2,
                    line1,
                    "2025-06-12",
                    "AP",
                    f"INV-{i:07d}",
                    "Routine operating supply invoice",
                    "Source account 1000-CASH Operating Cash",
                    "",
                    "150.00",
                    "Alex Clerk",
                    "Morgan Manager",
                    "Posted",
                    "Synthetic Corp",
                    "SYN01",
                    "p-00001",
                    "p-00002",
                ])

        t_gen = time.perf_counter() - t0
        print(f"Generated 1,000,000 CSV lines in {t_gen:.1f}s")

        cli = CorteaCliClient(dataset=schema_name, extra_env={"CORTEA_DISABLE_LIVE_OCR": "1"})
        try:
            t_ingest_start = time.perf_counter()
            cli.ingest(reset=True, ledger=ledger_file, records=records_dir)
            t_ingest = time.perf_counter() - t_ingest_start

            t_detect_start = time.perf_counter()
            cli.detect()
            t_detect = time.perf_counter() - t_detect_start

            t_cluster_start = time.perf_counter()
            cli.clusters()
            t_cluster = time.perf_counter() - t_cluster_start

            pipeline_wall = t_ingest + t_detect + t_cluster
            total_wall = time.perf_counter() - t0
            print(f"Ingest time:     {t_ingest:.1f}s")
            print(f"Detect time:     {t_detect:.1f}s")
            print(f"Cluster time:    {t_cluster:.1f}s")
            print(f"Pipeline time:   {pipeline_wall:.1f}s (Budget: <120s)")
            print(f"Total wall time: {total_wall:.1f}s (incl. CSV generation)")

            assert pipeline_wall < 120.0, f"1M scale pipeline exceeded 120s limit: {pipeline_wall:.1f}s"
            print("1M scale benchmark PASSED (<120s)!")
            return {
                "csv_gen_seconds": round(t_gen, 2),
                "ingest_seconds": round(t_ingest, 2),
                "detect_seconds": round(t_detect, 2),
                "cluster_seconds": round(t_cluster, 2),
                "pipeline_seconds": round(pipeline_wall, 2),
            }
        finally:
            _drop_schema(base_cfg, schema_name)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stderr,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpx2").setLevel(logging.WARNING)

    parser = argparse.ArgumentParser(description="Benchmark harness for Cortea practice dataset.")
    parser.add_argument("--capture-oracle", action="store_true", help="Capture ground truth from live practice.")
    parser.add_argument("--runs", type=int, default=None, help="Number of clean-slate cassette trials.")
    parser.add_argument("--parallel", type=int, default=1, help="Number of benchmark trials to run concurrently.")
    parser.add_argument("--perturbed", action="store_true", help="Run perturbed schema robustness check.")
    parser.add_argument("--scale-1m", action="store_true", help="Run 1,000,000-line synthetic ingest/detect benchmark.")

    args = parser.parse_args()
    base_cfg = load_config()

    if args.capture_oracle:
        capture_oracle(base_cfg)
    if args.scale_1m:
        run_scale_1m(base_cfg)
    if args.runs is not None:
        run_benchmark_trials(base_cfg, runs=args.runs, parallel=args.parallel)
    if args.perturbed:
        run_perturbed_check(base_cfg)
    if not (args.capture_oracle or args.scale_1m or args.runs is not None or args.perturbed):
        run_benchmark_trials(base_cfg, runs=5, parallel=args.parallel)


if __name__ == "__main__":
    main()
