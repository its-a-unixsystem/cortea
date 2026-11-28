"""Stage 3 Discovery Agent read-only surface: schema inspection, Company Records search & SQL."""

from __future__ import annotations

import datetime
import decimal
import re
import uuid
from typing import Any

import psycopg
from psycopg import sql

from cortea import db
from cortea.models import (
    CompanyDocumentDetail,
    CompanyDocumentSummary,
    QueryResult,
    TableSchemaInfo,
)

_SAMPLE_ROWS_LIMIT = 5
DEFAULT_STATEMENT_TIMEOUT_MS = 10_000

_DOLLAR_TAG_RE = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$")

_ALLOWED_LEADING_KEYWORDS = frozenset({"SELECT", "WITH"})

_FORBIDDEN_SQL_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "TRUNCATE",
        "CREATE",
        "COPY",
        "GRANT",
        "REVOKE",
        "SET",
        "DO",
        "CALL",
        "EXECUTE",
        "PREPARE",
        "DEALLOCATE",
        "LOCK",
        "VACUUM",
        "REINDEX",
        "REFRESH",
        "RESET",
        "DISCARD",
        "LISTEN",
        "UNLISTEN",
        "NOTIFY",
        "IMPORT",
        "MERGE",
        "INTO",
    }
)


def _serialize_pg_value(value: Any) -> Any:
    """Convert PostgreSQL driver return values into JSON-safe Python primitives."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        if value.is_nan() or value.is_infinite():
            return str(value)
        if value == value.to_integral_value():
            return int(value)
        return float(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, memoryview):
        value = value.tobytes()
    if isinstance(value, (bytes, bytearray)):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()
    if isinstance(value, dict):
        return {str(k): _serialize_pg_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_serialize_pg_value(item) for item in value]
    return str(value)


def _require_ingested_schema(conn: psycopg.Connection[Any], schema_name: str) -> None:
    if not db.schema_exists(conn, schema_name):
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )


def _batch_table_row_counts(
    conn: psycopg.Connection[Any],
    schema_name: str,
    table_names: list[str],
) -> dict[str, int]:
    """Fetch exact COUNT(*) for all tables in a single PostgreSQL round-trip."""
    if not table_names:
        return {}
    selects = [
        sql.SQL("SELECT {}::text AS tbl, COUNT(*)::bigint AS cnt FROM {}.{}").format(
            sql.Literal(tbl),
            sql.Identifier(schema_name),
            sql.Identifier(tbl),
        )
        for tbl in table_names
    ]
    rows = conn.execute(sql.SQL(" UNION ALL ").join(selects)).fetchall()
    return {str(tbl): int(cnt) for tbl, cnt in rows}


def _dedupe_column_names(raw_names: list[str]) -> tuple[str, ...]:
    """Ensure every column name in a result row dictionary is unique."""
    seen: dict[str, int] = {}
    unique: list[str] = []
    for name in raw_names:
        count = seen.get(name, 0) + 1
        seen[name] = count
        unique.append(name if count == 1 else f"{name}_{count}")
    return tuple(unique)


def list_schema(
    conn: psycopg.Connection[Any],
    schema_name: str,
    *,
    table_name: str | None = None,
    sample_limit: int = _SAMPLE_ROWS_LIMIT,
) -> list[TableSchemaInfo]:
    """Inspect core and dynamically created `rec_*` tables in the active dataset schema."""
    _require_ingested_schema(conn, schema_name)
    all_tables = sorted(db.existing_tables(conn, schema_name))

    if table_name is not None:
        cleaned_table = table_name.strip()
        if cleaned_table not in all_tables:
            raise ValueError(
                f"Table {table_name!r} does not exist in dataset schema {schema_name!r}."
            )
        target_tables = [cleaned_table]
    else:
        target_tables = all_tables

    if not target_tables:
        return []

    # Load column names & readable PostgreSQL types for target tables
    col_rows = conn.execute(
        """
        SELECT
            table_name,
            column_name,
            CASE
                WHEN data_type = 'ARRAY' THEN ltrim(udt_name, '_') || '[]'
                ELSE data_type
            END AS col_type
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = ANY(%s)
        ORDER BY table_name, ordinal_position
        """,
        (schema_name, target_tables),
    ).fetchall()
    cols_by_table: dict[str, list[tuple[str, str]]] = {t: [] for t in target_tables}
    for tbl, col_name, col_type in col_rows:
        cols_by_table[str(tbl)].append((str(col_name), str(col_type)))

    # Load record_meta when available
    meta_by_table: dict[str, tuple[str, str | None, dict[str, Any]]] = {}
    if "record_meta" in all_tables:
        meta_rows = conn.execute(
            sql.SQL(
                "SELECT table_name, kind, source_path, preamble_json "
                "FROM {}.record_meta WHERE table_name = ANY(%s)"
            ).format(sql.Identifier(schema_name)),
            (target_tables,),
        ).fetchall()
        for tbl, kind, source_path, preamble in meta_rows:
            meta_by_table[str(tbl)] = (
                str(kind),
                str(source_path) if source_path is not None else None,
                dict(preamble) if isinstance(preamble, dict) else {},
            )

    counts = _batch_table_row_counts(conn, schema_name, target_tables)

    results: list[TableSchemaInfo] = []
    for tbl in target_tables:
        if tbl in meta_by_table:
            kind, source_path, preamble = meta_by_table[tbl]
        else:
            kind = "dynamic" if tbl.startswith("rec_") else "core"
            source_path = None
            preamble = {}

        sample_rows: tuple[dict[str, Any], ...] = ()
        if table_name is not None:
            with conn.cursor() as cur:
                cur.execute(
                    sql.SQL("SELECT * FROM {}.{} LIMIT %s").format(
                        sql.Identifier(schema_name),
                        sql.Identifier(tbl),
                    ),
                    (sample_limit,),
                )
                desc = cur.description or ()
                col_names = _dedupe_column_names([str(d.name) for d in desc])
                fetched = cur.fetchall()
                sample_rows = tuple(
                    {
                        col_names[i]: _serialize_pg_value(val)
                        for i, val in enumerate(row)
                    }
                    for row in fetched
                )

        results.append(
            TableSchemaInfo(
                table_name=tbl,
                kind=kind,
                row_count=counts.get(tbl, 0),
                columns=tuple(cols_by_table.get(tbl, ())),
                source_path=source_path,
                preamble=preamble,
                sample_rows=sample_rows,
            )
        )

    return results


def _split_subject_ids(raw: str | None) -> tuple[str, ...]:
    if not raw:
        return ()
    return tuple(part.strip() for part in raw.split("|") if part.strip())


def list_company_docs(
    conn: psycopg.Connection[Any],
    schema_name: str,
    *,
    kind: str | None = None,
) -> list[CompanyDocumentSummary]:
    """List extracted HTML and PDF Company Records in the active dataset schema."""
    _require_ingested_schema(conn, schema_name)
    if "company_documents" not in db.existing_tables(conn, schema_name):
        return []

    table_ref = sql.Identifier(schema_name, "company_documents")
    if kind is not None and kind.strip():
        rows = conn.execute(
            sql.SQL(
                "SELECT doc_path, doc_kind, title, subject_ids "
                "FROM {} WHERE doc_kind = %s ORDER BY doc_kind, doc_path"
            ).format(table_ref),
            (kind.strip(),),
        ).fetchall()
    else:
        rows = conn.execute(
            sql.SQL(
                "SELECT doc_path, doc_kind, title, subject_ids "
                "FROM {} ORDER BY doc_kind, doc_path"
            ).format(table_ref)
        ).fetchall()

    return [
        CompanyDocumentSummary(
            doc_path=str(doc_path),
            doc_kind=str(doc_kind),
            title=str(title),
            snippet="",
            subject_ids=_split_subject_ids(subject_ids),
        )
        for doc_path, doc_kind, title, subject_ids in rows
    ]


def search_company_docs(
    conn: psycopg.Connection[Any],
    schema_name: str,
    query: str,
    *,
    limit: int = 20,
) -> list[CompanyDocumentSummary]:
    """Full-text search extracted HTML and PDF Company Records via search_tsv + GIN."""
    cleaned_query = query.strip()
    if not cleaned_query:
        raise ValueError("Search query must not be empty.")
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}.")
    _require_ingested_schema(conn, schema_name)
    if "company_documents" not in db.existing_tables(conn, schema_name):
        return []

    table_ref = sql.Identifier(schema_name, "company_documents")
    rows = conn.execute(
        sql.SQL(
            """
            WITH q AS (
                SELECT websearch_to_tsquery('english', %s) AS tsq
            )
            SELECT
                d.doc_path,
                d.doc_kind,
                d.title,
                ts_headline(
                    'english',
                    CASE
                        WHEN coalesce(d.raw_text, '') <> '' THEN d.raw_text
                        ELSE coalesce(d.title, '')
                    END,
                    q.tsq,
                    'MaxFragments=2, MaxWords=25'
                ) AS snippet,
                d.subject_ids
            FROM {} d, q
            WHERE d.search_tsv @@ q.tsq
            ORDER BY ts_rank_cd(d.search_tsv, q.tsq) DESC, d.doc_path ASC
            LIMIT %s
            """
        ).format(table_ref),
        (cleaned_query, limit),
    ).fetchall()

    return [
        CompanyDocumentSummary(
            doc_path=str(doc_path),
            doc_kind=str(doc_kind),
            title=str(title),
            snippet=str(snippet) if snippet is not None else "",
            subject_ids=_split_subject_ids(subject_ids),
        )
        for doc_path, doc_kind, title, snippet, subject_ids in rows
    ]


def get_company_doc(
    conn: psycopg.Connection[Any],
    schema_name: str,
    doc_path: str,
) -> CompanyDocumentDetail:
    """Retrieve full extracted text, key-values, and tables for one Company Record."""
    cleaned = doc_path.strip()
    if not cleaned:
        raise ValueError("doc_path must not be empty.")
    _require_ingested_schema(conn, schema_name)
    if "company_documents" not in db.existing_tables(conn, schema_name):
        raise ValueError(f"Company document not found: {doc_path!r}")

    row = conn.execute(
        sql.SQL(
            "SELECT doc_path, doc_kind, title, raw_text, kv_json, tables_json, subject_ids "
            "FROM {} WHERE doc_path = %s"
        ).format(sql.Identifier(schema_name, "company_documents")),
        (cleaned,),
    ).fetchone()
    if row is None:
        raise ValueError(f"Company document not found: {doc_path!r}")

    path_val, kind_val, title_val, raw_text, kv_json, tables_json, subject_ids = row
    return CompanyDocumentDetail(
        doc_path=str(path_val),
        doc_kind=str(kind_val),
        title=str(title_val),
        raw_text=str(raw_text) if raw_text is not None else "",
        kv=dict(kv_json) if isinstance(kv_json, dict) else {},
        tables=tuple(tables_json) if isinstance(tables_json, list) else (),
        subject_ids=_split_subject_ids(subject_ids),
    )


def _tokenize_sql(raw_sql: str) -> list[tuple[str, str, int]]:
    """Lex PostgreSQL SQL into (kind, text, start_pos), skipping whitespace and comments.

    Handles single-quoted strings (including E'...' escapes), double-quoted identifiers,
    dollar-quoted strings ($tag$...$tag$), `--` line comments, and nested `/* ... */`
    block comments so keywords/semicolons inside literals are preserved safely while
    comment-obfuscated statements are exposed cleanly.
    """
    tokens: list[tuple[str, str, int]] = []
    n = len(raw_sql)
    i = 0

    while i < n:
        ch = raw_sql[i]

        # Whitespace
        if ch.isspace():
            i += 1
            continue

        # Line comment: -- ... \n
        if ch == "-" and i + 1 < n and raw_sql[i + 1] == "-":
            nl = raw_sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue

        # Nested block comment: /* ... */
        if ch == "/" and i + 1 < n and raw_sql[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if raw_sql[i] == "/" and i + 1 < n and raw_sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif raw_sql[i] == "*" and i + 1 < n and raw_sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth != 0:
                raise ValueError("Invalid SQL: unterminated block comment.")
            continue

        # PostgreSQL escape string literal: E'...' / e'...'
        if ch in ("E", "e") and i + 1 < n and raw_sql[i + 1] == "'":
            start = i
            i += 2
            closed = False
            while i < n:
                if raw_sql[i] == "\\" and i + 1 < n:
                    i += 2
                elif raw_sql[i] == "'":
                    if i + 1 < n and raw_sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise ValueError("Invalid SQL: unterminated escape string literal.")
            tokens.append(("LITERAL", raw_sql[start:i], start))
            continue

        # Standard single-quoted string literal: '...'
        if ch == "'":
            start = i
            i += 1
            closed = False
            while i < n:
                if raw_sql[i] == "'":
                    if i + 1 < n and raw_sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise ValueError("Invalid SQL: unterminated string literal.")
            tokens.append(("LITERAL", raw_sql[start:i], start))
            continue

        # Double-quoted identifier: "..."
        if ch == '"':
            start = i
            i += 1
            closed = False
            while i < n:
                if raw_sql[i] == '"':
                    if i + 1 < n and raw_sql[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    i += 1
            if not closed:
                raise ValueError("Invalid SQL: unterminated quoted identifier.")
            tokens.append(("IDENT", raw_sql[start:i], start))
            continue

        # Dollar-quoted string literal: $$...$$ or $tag$...$tag$
        if ch == "$":
            m = _DOLLAR_TAG_RE.match(raw_sql, i)
            if m:
                tag = m.group(0)
                start = i
                end = raw_sql.find(tag, m.end())
                if end == -1:
                    raise ValueError("Invalid SQL: unterminated dollar-quoted string.")
                i = end + len(tag)
                tokens.append(("LITERAL", raw_sql[start:i], start))
                continue

        # Statement terminator
        if ch == ";":
            tokens.append(("SEMI", ";", i))
            i += 1
            continue

        # Unquoted identifier / SQL keyword
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (raw_sql[i].isalnum() or raw_sql[i] in ("_", "$")):
                i += 1
            tokens.append(("WORD", raw_sql[start:i], start))
            continue

        # Punctuation / numbers / operators
        tokens.append(("OTHER", ch, i))
        i += 1

    return tokens


def validate_readonly_sql(raw_sql: str) -> str:
    """Validate that `raw_sql` is a single read-only SELECT or WITH statement.

    Rejects empty input, multi-statement `;` sequences, non-SELECT/WITH leading
    keywords, and any mutating/administrative SQL keywords (including inside CTEs).
    Returns the SQL trimmed of an optional single trailing semicolon.
    """
    if not raw_sql or not raw_sql.strip():
        raise ValueError("SQL query must not be empty.")

    tokens = _tokenize_sql(raw_sql)
    if not tokens:
        raise ValueError("SQL query must contain a SELECT or WITH statement.")

    # Allow at most one trailing semicolon; reject any internal or duplicate semicolons.
    trimmed_sql = raw_sql
    if tokens[-1][0] == "SEMI":
        semi_pos = tokens[-1][2]
        trimmed_sql = raw_sql[:semi_pos]
        tokens = tokens[:-1]

    if not tokens:
        raise ValueError("SQL query must contain a SELECT or WITH statement.")

    if any(kind == "SEMI" for kind, _, _ in tokens):
        raise ValueError(
            "Multi-statement SQL is not allowed; only a single SELECT or WITH query is permitted."
        )

    first_kind, first_text, _ = tokens[0]
    if first_kind != "WORD" or first_text.upper() not in _ALLOWED_LEADING_KEYWORDS:
        raise ValueError(
            f"Only read-only SELECT or WITH queries are permitted (got {first_text!r})."
        )

    for kind, text, _ in tokens:
        if kind == "WORD" and text.upper() in _FORBIDDEN_SQL_KEYWORDS:
            raise ValueError(
                f"Mutating or non-read-only SQL keyword {text.upper()!r} is not permitted."
            )

    return trimmed_sql.strip()


def run_readonly_query(
    conn: psycopg.Connection[Any],
    schema_name: str,
    query_sql: str,
    *,
    limit: int = 200,
    statement_timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS,
) -> QueryResult:
    """Execute a validated read-only SELECT/WITH SQL query inside a READ ONLY transaction."""
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}.")
    if statement_timeout_ms < 1:
        raise ValueError(f"statement_timeout_ms must be >= 1, got {statement_timeout_ms}.")

    cleaned_sql = validate_readonly_sql(query_sql)
    _require_ingested_schema(conn, schema_name)
    # Close the schema-check transaction cleanly before opening a strict READ ONLY transaction.
    conn.rollback()

    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(
                sql.SQL("SET LOCAL statement_timeout = {}").format(
                    sql.Literal(f"{statement_timeout_ms}ms")
                )
            )
            cur.execute(
                sql.SQL("SET LOCAL search_path TO {}, public").format(
                    sql.Identifier(schema_name)
                )
            )
            cur.execute(cleaned_sql)
            if cur.description is None:
                return QueryResult(
                    dataset=schema_name,
                    columns=(),
                    rows=(),
                    row_count=0,
                    truncated=False,
                )

            columns = _dedupe_column_names([str(d.name) for d in cur.description])
            fetched = cur.fetchmany(limit + 1)
            truncated = len(fetched) > limit
            if truncated:
                fetched = fetched[:limit]

            rows = tuple(
                {columns[i]: _serialize_pg_value(val) for i, val in enumerate(row)}
                for row in fetched
            )
            return QueryResult(
                dataset=schema_name,
                columns=columns,
                rows=rows,
                row_count=len(rows),
                truncated=truncated,
            )
    except psycopg.errors.ReadOnlySqlTransaction as exc:
        raise ValueError(f"Query rejected by PostgreSQL READ ONLY transaction: {exc}") from exc
    finally:
        conn.rollback()
