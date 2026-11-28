"""Run offline Static Rules and manage the current PostgreSQL findings snapshot."""

from __future__ import annotations

from typing import Any

from psycopg import Connection
from psycopg.types.json import Jsonb

from cortea import clustering, db, dynamic_rules, reconcilers, scoring, static_controls
from cortea.models import DetectionReport, Finding, Severity

_STORAGE_DDL = """
CREATE TABLE IF NOT EXISTS rule_config (
    key TEXT PRIMARY KEY,
    value_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS findings (
    code TEXT NOT NULL,
    severity TEXT NOT NULL,
    summary TEXT NOT NULL,
    entry_number TEXT,
    actor_id TEXT,
    record_ref TEXT
);
"""

_DEFAULTS = {
    "reconciliation_tolerance_cents": 0,
    **static_controls.DEFAULT_CONFIG,
    **scoring.DEFAULT_CONFIG,
}
_FINDING_COLUMNS = ("code", "severity", "summary", "entry_number", "actor_id", "record_ref")
_SEVERITY_ORDER = [severity.value for severity in Severity]


def ensure_storage(conn: Connection[Any]) -> None:
    """Create per-Dataset storage and seed missing policy parameters, not overrides."""
    conn.execute(_STORAGE_DDL)
    dynamic_rules.ensure_storage(conn)
    scoring.ensure_storage(conn)
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO rule_config (key, value_json) VALUES (%s, %s) ON CONFLICT DO NOTHING",
            ((key, Jsonb(value)) for key, value in _DEFAULTS.items()),
        )


def clear_findings(conn: Connection[Any]) -> None:
    """Invalidate the detection snapshot when the input Dataset changes."""
    conn.execute("DELETE FROM findings")
    scoring.clear_storage(conn)


def _ledger_tables(conn: Connection[Any], schema_name: str) -> set[str]:
    tables = db.existing_tables(conn, schema_name)
    if "journal_entries" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    db.set_search_path(conn, schema_name)
    return tables


def detect(conn: Connection[Any], schema_name: str) -> DetectionReport:
    """Evaluate all deterministic rule families and atomically replace their findings."""
    tables = _ledger_tables(conn, schema_name)
    if "record_meta" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} is missing the Company Records schema. "
            f"Re-ingest with 'cortea --dataset {schema_name} --ingest'."
        )
    ensure_storage(conn)
    conn.commit()
    dynamic_hits = dynamic_rules.execute_enabled_rules(conn, schema_name)
    db.set_search_path(conn, schema_name)

    # Serialize runs without blocking readers of the previous committed snapshot.
    conn.execute("LOCK TABLE findings IN SHARE ROW EXCLUSIVE MODE")
    config = dict(conn.execute("SELECT key, value_json FROM rule_config"))
    tolerance = config["reconciliation_tolerance_cents"]
    if not isinstance(tolerance, int) or isinstance(tolerance, bool) or tolerance < 0:
        raise ValueError("reconciliation_tolerance_cents must be a non-negative integer")

    static_findings = static_controls.run_controls(conn, config)
    reconciliation_findings, reconciliations = reconcilers.reconcile(conn, tolerance)
    static_findings.extend(reconciliation_findings)
    dynamic_findings = dynamic_rules.hits_to_findings(dynamic_hits)
    all_findings = [*static_findings, *dynamic_findings]
    dynamic_signals = [
        scoring.RiskSignal(
            entry_number=hit.entry_number,
            bucket=hit.rule.bucket,
            rule_code=hit.rule.code,
            points=hit.rule.points,
            explanation=hit.summary,
            actor_id=hit.actor_id,
        )
        for hit in dynamic_hits
        if hit.entry_number is not None
    ]

    clear_findings(conn)
    with conn.cursor() as cur:
        db.stream_copy_rows(
            cur,
            "findings",
            _FINDING_COLUMNS,
            (
                (f.code, f.severity, f.summary, f.entry_number, f.actor_id, f.record_ref)
                for f in all_findings
            ),
        )
    risk_results, entry_map = scoring.score_entries(
        conn, config, all_findings, dynamic_signals=dynamic_signals
    )
    suspects, clusters = clustering.rollup_and_cluster(
        conn,
        schema_name,
        config,
        all_findings,
        risk_results,
        entry_map,
        dynamic_hits=dynamic_hits,
    )
    return DetectionReport(
        dataset=schema_name,
        static_findings_count=len(static_findings),
        dynamic_hits_count=len(dynamic_hits),
        scored_entries_count=len(risk_results),
        clusters_count=len(clusters),
        suspects_count=len(suspects),
        reconciliations=tuple(reconciliations),
    )


def list_findings(
    conn: Connection[Any], schema_name: str, severity: Severity | None
) -> list[Finding]:
    """Read the persisted snapshot in descending severity and stable evidence order."""
    if "findings" not in _ledger_tables(conn, schema_name):
        return []
    rows = conn.execute(
        """
        SELECT code, severity, summary, entry_number, actor_id, record_ref
        FROM findings
        WHERE (%s::text IS NULL OR severity = %s)
        ORDER BY array_position(%s::text[], severity) DESC,
                 code, entry_number, actor_id, record_ref, summary
        """,
        (severity, severity, _SEVERITY_ORDER),
    )
    return [
        Finding(code, Severity(level), summary, entry, actor, ref)
        for code, level, summary, entry, actor, ref in rows
    ]
