"""PostgreSQL connection, dataset schema isolation, and streaming COPY helpers."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Iterable, Sequence
from typing import Any

import psycopg
from psycopg import sql

from cortea.config import AppConfig

_VALID_SCHEMA_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_PBC_RESET_SCHEMA = "cortea_pbc_reset"
_RESERVED_SCHEMAS = frozenset({
    "public", "pg_catalog", "information_schema", "pg_toast",
    "cortea_pbc_protocol", _PBC_RESET_SCHEMA,
})
_PBC_TABLES = {"pbc_entry_cache", "pbc_documents", "pbc_pending_batches"}
_DURABLE_TABLES = _PBC_TABLES | {
    "pbc_document_actors",
    "dossiers",
    "accusations",
    "dynamic_rules",
    "rule_config",
}


def validate_schema_name(dataset: str) -> str:
    """Validate and return a safe PostgreSQL schema identifier for a dataset."""
    cleaned = dataset.strip()
    lowered = cleaned.lower()
    if (
        not _VALID_SCHEMA_RE.match(cleaned)
        or lowered in _RESERVED_SCHEMAS
        or lowered.startswith("pg_")
    ):
        raise ValueError(
            f"Invalid dataset schema name {dataset!r}: must match ^[A-Za-z_][A-Za-z0-9_]{{0,62}}$ "
            "and must not be a reserved PostgreSQL schema."
        )
    return cleaned


def connect(config: AppConfig) -> psycopg.Connection[tuple[Any, ...]]:
    """Open a PostgreSQL connection using DATABASE_URL or standard libpq PG* settings."""
    if config.database_url:
        return psycopg.connect(config.database_url)

    kwargs: dict[str, Any] = {}
    if config.pghost is not None:
        kwargs["host"] = config.pghost
    if config.pgport is not None:
        kwargs["port"] = config.pgport
    if config.pguser is not None:
        kwargs["user"] = config.pguser
    if config.pgpassword is not None:
        kwargs["password"] = config.pgpassword
    if config.pgdatabase is not None:
        kwargs["dbname"] = config.pgdatabase
    return psycopg.connect(**kwargs)


def schema_exists(conn: psycopg.Connection[Any], schema_name: str) -> bool:
    """Return True if the dataset schema currently exists in PostgreSQL."""
    row = conn.execute(
        "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
        (schema_name,),
    ).fetchone()
    return row is not None


def lock_pbc(conn: psycopg.Connection[Any], *, transaction_only: bool = False) -> None:
    """Coordinate metered calls and schema resets on all Cortea database sessions."""
    if transaction_only:
        conn.execute("SELECT pg_advisory_xact_lock(1733285921, 7007)")
    else:
        conn.execute("SELECT pg_advisory_lock(1733285921, 7007)")


def _reset_schema(conn: psycopg.Connection[Any], schema_name: str, ident: sql.Identifier) -> None:
    lock_pbc(conn, transaction_only=True)
    durable_tables = sorted(_DURABLE_TABLES & existing_tables(conn, schema_name))
    if not durable_tables:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(ident))
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(ident))
        return
    # Move (don't copy) durable vault, dossiers, accusations, and rules before dropping ingest data.
    previous = sql.Identifier(_PBC_RESET_SCHEMA)
    conn.execute(sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(ident, previous))
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(ident))
    for table in durable_tables:
        conn.execute(sql.SQL("ALTER TABLE {} SET SCHEMA {}").format(
            sql.Identifier(_PBC_RESET_SCHEMA, table), ident,
        ))
    conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(previous))


def ensure_schema(
    conn: psycopg.Connection[Any],
    schema_name: str,
    *,
    reset: bool = False,
) -> None:
    """Create the isolated dataset schema, optionally dropping and recreating only that schema."""
    ident = sql.Identifier(schema_name)
    if reset:
        _reset_schema(conn, schema_name, ident)
    else:
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(ident))
    set_search_path(conn, schema_name)


def set_search_path(conn: psycopg.Connection[Any], schema_name: str) -> None:
    """Scope the current session search_path strictly to the active dataset schema + public."""
    conn.execute(
        sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema_name))
    )


def existing_tables(conn: psycopg.Connection[Any], schema_name: str) -> set[str]:
    """Return the set of base table names currently present in the dataset schema."""
    rows = conn.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s AND table_type = 'BASE TABLE'
        """,
        (schema_name,),
    ).fetchall()
    return {str(r[0]) for r in rows}


def table_row_count(
    conn: psycopg.Connection[Any],
    schema_name: str,
    table_name: str,
) -> int:
    """Return exact row count for a table inside the active dataset schema."""
    row = conn.execute(
        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
            sql.Identifier(schema_name),
            sql.Identifier(table_name),
        )
    ).fetchone()
    return int(row[0]) if row is not None else 0


def stream_copy_rows(
    cur: psycopg.Cursor[Any],
    table_name: str,
    columns: Sequence[str],
    rows: Iterable[Sequence[Any]],
    *,
    chunk_size: int = 25_000,
) -> int:
    """Stream rows into PostgreSQL via COPY ... FROM STDIN in bounded memory chunks."""
    col_sql = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, NULL '')").format(
        sql.Identifier(table_name),
        col_sql,
    )
    total = 0
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n", quoting=csv.QUOTE_NOTNULL)
    buffered = 0

    with cur.copy(copy_stmt) as copy:
        for row in rows:
            writer.writerow(row)
            buffered += 1
            total += 1
            if buffered >= chunk_size:
                copy.write(buf.getvalue())
                buf.seek(0)
                buf.truncate(0)
                buffered = 0
        if buffered > 0:
            copy.write(buf.getvalue())

    return total
