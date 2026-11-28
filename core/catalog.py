"""The catalog: the database's own map, written by the ingestion agent.

Other agents (audit, reporting) read these tables to find data without guessing
column names, e.g. "which column is the approver in the ledger?":

    SELECT table_name, column_name FROM catalog_columns FINAL WHERE role = 'approver'

Tables (all ReplacingMergeTree: re-ingesting a table replaces its catalog rows):
- catalog_tables   one row per loaded table: source file, rows, ORDER BY, design, reasons
- catalog_columns  one row per column: type, role, description, reason, stats, link
- documents        text of PDFs / HTML / other documents, with their file path
- schema_cache     approved designs by file fingerprint (same columns -> no AI call)
- ingest_log       every step of every upload (the audit trail of the audit tool)
"""
from __future__ import annotations

import json
from datetime import datetime

from core import config, db

RESERVED = {"catalog_tables", "catalog_columns", "documents", "schema_cache", "ingest_log"}

_DDL = {
    "catalog_tables": """
        CREATE TABLE IF NOT EXISTS `{db}`.catalog_tables
        (
            table_name LowCardinality(String),
            upload_id String,
            source_file String,
            file_format LowCardinality(String),
            fingerprint String,
            row_count UInt64,
            description String,
            order_by String,
            reason String,
            design_json String,
            file_metadata String,
            ingested_at DateTime64(3)
        )
        ENGINE = ReplacingMergeTree(ingested_at)
        ORDER BY table_name
        COMMENT 'One row per table loaded by the ingestion agent'""",
    "catalog_columns": """
        CREATE TABLE IF NOT EXISTS `{db}`.catalog_columns
        (
            table_name LowCardinality(String),
            column_name String,
            position UInt16,
            source_column String,
            type String,
            role LowCardinality(String),
            description String,
            reason String,
            distinct_count UInt64,
            empty_count UInt64,
            top_values String,
            links_to String,
            ingested_at DateTime64(3)
        )
        ENGINE = ReplacingMergeTree(ingested_at)
        ORDER BY (table_name, column_name)
        COMMENT 'One row per column: meaning (role), type, reason, stats, links'""",
    "documents": """
        CREATE TABLE IF NOT EXISTS `{db}`.documents
        (
            path String,
            upload_id String,
            kind LowCardinality(String),
            file_format LowCardinality(String),
            pages UInt16,
            needs_vision Bool,
            text String,
            ingested_at DateTime64(3)
        )
        ENGINE = ReplacingMergeTree(ingested_at)
        ORDER BY path
        COMMENT 'Plain text of non-tabular files (policies, contracts, minutes, ...)'""",
    "schema_cache": """
        CREATE TABLE IF NOT EXISTS `{db}`.schema_cache
        (
            fingerprint String,
            table_name String,
            design_json String,
            read_options String,
            approved_by LowCardinality(String),
            created_at DateTime64(3)
        )
        ENGINE = ReplacingMergeTree(created_at)
        ORDER BY fingerprint
        COMMENT 'Approved designs by file fingerprint, reused without calling the AI'""",
    "ingest_log": """
        CREATE TABLE IF NOT EXISTS `{db}`.ingest_log
        (
            upload_id String,
            ts DateTime64(3),
            step LowCardinality(String),
            status LowCardinality(String),
            detail String
        )
        ENGINE = MergeTree
        ORDER BY (upload_id, ts)
        COMMENT 'Every ingestion step and agent decision'""",
}


def now() -> datetime:
    return datetime.now()


_ensured: set = set()


def ensure_catalog() -> None:
    """Create the catalog tables if they do not exist yet (once per database per process)."""
    if config.CLICKHOUSE_DB in _ensured and db._client is not None:
        return
    for ddl in _DDL.values():
        db.command(ddl.format(db=config.CLICKHOUSE_DB))
    _ensured.add(config.CLICKHOUSE_DB)


def log(upload_id: str, step: str, detail: str, status: str = "ok") -> None:
    ensure_catalog()
    db.get_client().insert(
        "ingest_log", [[upload_id, now(), step, status, detail[:10_000]]],
        column_names=["upload_id", "ts", "step", "status", "detail"],
    )


def record_table(upload_id: str, design: dict, profile, source_file: str, file_format: str,
                 row_count: int) -> None:
    """Write the catalog rows for one loaded table and its columns."""
    ts = now()
    prof = {c.name: c for c in profile.columns}
    links = {l["column"]: f"{l['to_table']}.{l['to_column']}" for l in design.get("links", [])}
    db.get_client().insert("catalog_tables", [[
        design["table"], upload_id, source_file, file_format, profile.fingerprint, row_count,
        design.get("description", ""), ", ".join(design["order_by"]), design.get("reason", ""),
        json.dumps(design), json.dumps(profile.metadata), ts,
    ]], column_names=["table_name", "upload_id", "source_file", "file_format", "fingerprint",
                      "row_count", "description", "order_by", "reason", "design_json",
                      "file_metadata", "ingested_at"])
    rows = []
    for pos, col in enumerate(c for c in design["columns"] if not c.get("skip")):
        p = prof[col["source"]]
        rows.append([
            design["table"], col["name"], pos, col["source"], col["type"], col.get("role", "other"),
            col.get("description", ""), col.get("reason", ""), p.distinct, p.empty,
            json.dumps(p.top_values[:5]), links.get(col["name"], ""), ts,
        ])
    db.get_client().insert("catalog_columns", rows, column_names=[
        "table_name", "column_name", "position", "source_column", "type", "role", "description",
        "reason", "distinct_count", "empty_count", "top_values", "links_to", "ingested_at"])


def record_document(upload_id: str, path: str, kind: str, extracted: dict) -> None:
    db.get_client().insert("documents", [[
        path, upload_id, kind, extracted["format"], extracted.get("pages", 1),
        bool(extracted.get("needs_vision")), extracted.get("text", ""), now(),
    ]], column_names=["path", "upload_id", "kind", "file_format", "pages", "needs_vision",
                      "text", "ingested_at"])


def cache_design(fingerprint: str, design: dict, read_options: dict, approved_by: str) -> None:
    db.get_client().insert("schema_cache", [[
        fingerprint, design["table"], json.dumps(design), json.dumps(read_options), approved_by, now(),
    ]], column_names=["fingerprint", "table_name", "design_json", "read_options", "approved_by",
                      "created_at"])


def cached_design(fingerprint: str) -> dict | None:
    """The approved design for files with these columns, or None."""
    ensure_catalog()
    df = db.query_df(
        "SELECT design_json, read_options FROM schema_cache FINAL WHERE fingerprint = {fp:String}",
        {"fp": fingerprint},
    )
    if df.empty:
        return None
    return {"design": json.loads(df.iloc[0]["design_json"]),
            "read_options": json.loads(df.iloc[0]["read_options"])}


def describe() -> str:
    """Text overview of every loaded table and its columns (for agents and the chat)."""
    tables = db.query_df("SELECT table_name, row_count, description, order_by, source_file "
                         "FROM catalog_tables FINAL ORDER BY table_name")
    cols = db.query_df("SELECT table_name, column_name, type, role, links_to "
                       "FROM catalog_columns FINAL ORDER BY table_name, position")
    lines = []
    for _, t in tables.iterrows():
        lines.append(f"{t.table_name} ({t.row_count} rows, from {t.source_file}): {t.description}")
        lines.append(f"  ORDER BY {t.order_by}")
        for _, c in cols[cols.table_name == t.table_name].iterrows():
            link = f" -> {c.links_to}" if c.links_to else ""
            lines.append(f"  - {c.column_name}: {c.type} [{c.role}]{link}")
    return "\n".join(lines) or "catalog is empty"
