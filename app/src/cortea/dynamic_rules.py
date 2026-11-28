"""Stage 3 live Dynamic Rules & runtime rule_config override store."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import Connection, sql
from psycopg.types.json import Jsonb

from cortea import db, discovery, records
from cortea.models import DynamicRuleSpec, Finding, RuleBucket, RulesCatalog, Severity

REQUIRED_SQL_COLUMNS = frozenset({"entry_number", "actor_id", "summary"})


@dataclass(frozen=True, slots=True)
class DynamicRuleHit:
    """Single row produced by executing an enabled SQL Dynamic Rule."""

    rule: DynamicRuleSpec
    entry_number: str | None
    actor_id: str | None
    summary: str
    cluster_kind: str | None = None

_DYNAMIC_RULES_DDL = """
CREATE TABLE IF NOT EXISTS dynamic_rules (
    code TEXT PRIMARY KEY,
    bucket TEXT NOT NULL,
    points NUMERIC(10, 2) NOT NULL,
    severity TEXT NOT NULL,
    sql TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def ensure_storage(conn: Connection[Any]) -> None:
    """Create the per-Dataset dynamic_rules table if it does not already exist."""
    conn.execute(_DYNAMIC_RULES_DDL)


def count_enabled_rules(conn: Connection[Any], schema_name: str) -> int:
    """Return the count of currently enabled Dynamic Rules in the Dataset schema."""
    row = conn.execute(
        sql.SQL("SELECT COUNT(*) FROM {}.dynamic_rules WHERE enabled = TRUE").format(
            sql.Identifier(schema_name)
        )
    ).fetchone()
    return int(row[0]) if row is not None else 0


def _require_ingested_dataset(conn: Connection[Any], schema_name: str) -> set[str]:
    if not db.schema_exists(conn, schema_name):
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    tables = db.existing_tables(conn, schema_name)
    if "journal_entries" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    db.set_search_path(conn, schema_name)
    return tables


def _ensure_rules_tables(conn: Connection[Any], tables: set[str]) -> None:
    from cortea import static_rules

    if "rule_config" not in tables or "dynamic_rules" not in tables:
        static_rules.ensure_storage(conn)


def _validate_config_override(key: str, value: Any) -> Any:
    if key == "reconciliation_tolerance_cents":
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError("reconciliation_tolerance_cents must be a non-negative integer.")
    elif key == "payment_weekdays":
        if not isinstance(value, list) or any(
            not isinstance(day, int) or isinstance(day, bool) or not 1 <= day <= 7
            for day in value
        ):
            raise ValueError(
                "payment_weekdays must be a JSON list of ISO weekday integers (1=Mon..7=Sun)."
            )
    elif key == "role_title_overrides":
        if not isinstance(value, dict) or any(
            not isinstance(k, str) or not isinstance(v, str) for k, v in value.items()
        ):
            raise ValueError(
                "role_title_overrides must be a JSON object mapping job titles to role codes."
            )
    elif key == "account_archetype_overrides":
        if not isinstance(value, dict) or any(
            not isinstance(k, str) or not isinstance(v, str) for k, v in value.items()
        ):
            raise ValueError(
                "account_archetype_overrides must be a JSON object mapping account codes to archetypes."
            )
        normalized: dict[str, str] = {}
        for acct_code, archetype in value.items():
            code = acct_code.strip()
            arch = archetype.strip().upper()
            if not code or arch not in records.VALID_ARCHETYPES:
                raise ValueError(
                    f"Invalid account archetype override {acct_code!r}: {archetype!r}. "
                    f"Expected one of {sorted(records.VALID_ARCHETYPES)}."
                )
            normalized[code] = arch
        return normalized
    return value


def _read_catalog(conn: Connection[Any], schema_name: str) -> RulesCatalog:
    config_rows = conn.execute(
        "SELECT key, value_json FROM rule_config ORDER BY key"
    ).fetchall()
    config_overrides = {str(k): v for k, v in config_rows}

    rule_rows = conn.execute(
        """
        SELECT code, bucket, points, severity, sql, description, enabled
        FROM dynamic_rules
        ORDER BY code
        """
    ).fetchall()
    rules = tuple(
        DynamicRuleSpec(
            code=str(code),
            bucket=RuleBucket(str(bucket)),
            points=float(points),
            severity=Severity(str(severity)),
            sql=str(rule_sql),
            description=str(description or ""),
            enabled=bool(enabled),
        )
        for code, bucket, points, severity, rule_sql, description, enabled in rule_rows
    )
    return RulesCatalog(
        dataset=schema_name,
        config_overrides=config_overrides,
        dynamic_rules=rules,
    )


def list_rules(conn: Connection[Any], schema_name: str) -> RulesCatalog:
    """Return active rule_config entries and registered Dynamic Rules for a Dataset."""
    tables = _require_ingested_dataset(conn, schema_name)
    _ensure_rules_tables(conn, tables)
    return _read_catalog(conn, schema_name)


def set_rule_config(
    conn: Connection[Any],
    schema_name: str,
    key: str,
    value: Any,
) -> RulesCatalog:
    """Upsert a live policy parameter override into PostgreSQL rule_config."""
    cleaned_key = key.strip()
    if not cleaned_key:
        raise ValueError("Configuration key must not be empty.")
    validated_value = _validate_config_override(cleaned_key, value)

    tables = _require_ingested_dataset(conn, schema_name)
    _ensure_rules_tables(conn, tables)
    if cleaned_key == "role_title_overrides" and "authority_limits" in tables:
        known_roles = {
            str(role) for (role,) in conn.execute("SELECT role_code FROM authority_limits")
        }
        unknown = sorted({role.strip() for role in validated_value.values()} - known_roles)
        if unknown:
            raise ValueError(
                f"role_title_overrides maps to unknown role code(s) {unknown}; "
                f"expected one of {sorted(known_roles)}."
            )
    conn.execute(
        """
        INSERT INTO rule_config (key, value_json)
        VALUES (%s, %s)
        ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json
        """,
        (cleaned_key, Jsonb(validated_value)),
    )
    # Keep the canonical masters that ingest derived from these overrides in sync.
    if cleaned_key == "account_archetype_overrides":
        records.classify_account_archetypes(conn, schema_name)
    elif cleaned_key == "role_title_overrides":
        records.sync_staff_role_codes(conn, schema_name)
    return _read_catalog(conn, schema_name)


def _validate_rule_sql_in_readonly_tx(
    conn: Connection[Any],
    schema_name: str,
    rule_code: str,
    cleaned_sql: str,
    *,
    statement_timeout_ms: int = discovery.DEFAULT_STATEMENT_TIMEOUT_MS,
) -> None:
    """Trial-execute a Dynamic Rule SQL statement in a rolled-back READ ONLY transaction."""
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
            cur.execute(f"SELECT * FROM (\n{cleaned_sql}\n) AS _dyn_rule_validate LIMIT 1")
            if cur.description is None:
                raise ValueError(
                    f"Dynamic SQL rule {rule_code!r} did not return a result set."
                )
            col_names = {str(d.name).lower() for d in cur.description}
            missing = sorted(REQUIRED_SQL_COLUMNS - col_names)
            if missing:
                raise ValueError(
                    f"Dynamic SQL rule {rule_code!r} must return columns "
                    f"entry_number, actor_id, and summary (missing: {', '.join(missing)})."
                )
            cur.fetchmany(1)
    except psycopg.Error as exc:
        raise ValueError(f"Invalid Dynamic Rule SQL for {rule_code!r}: {exc}") from exc
    finally:
        conn.rollback()


def add_sql_rule(
    conn: Connection[Any],
    schema_name: str,
    *,
    code: str,
    bucket: RuleBucket,
    points: float,
    severity: Severity,
    rule_sql: str,
    description: str = "",
    statement_timeout_ms: int = discovery.DEFAULT_STATEMENT_TIMEOUT_MS,
) -> DynamicRuleSpec:
    """Validate a read-only SQL Dynamic Rule in PostgreSQL and persist it."""
    cleaned_code = code.strip()
    if not cleaned_code:
        raise ValueError("Dynamic Rule code must not be empty.")
    if not math.isfinite(points) or points < 0:
        raise ValueError(f"Dynamic Rule points must be a non-negative finite number, got {points!r}.")
    rule_bucket = RuleBucket(bucket)
    rule_severity = Severity(severity)
    cleaned_sql = discovery.validate_readonly_sql(rule_sql)

    tables = _require_ingested_dataset(conn, schema_name)
    _validate_rule_sql_in_readonly_tx(
        conn,
        schema_name,
        cleaned_code,
        cleaned_sql,
        statement_timeout_ms=statement_timeout_ms,
    )

    db.set_search_path(conn, schema_name)
    _ensure_rules_tables(conn, tables)
    cleaned_desc = description.strip()
    conn.execute(
        """
        INSERT INTO dynamic_rules (
            code, bucket, points, severity, sql, description, enabled, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, TRUE, now())
        ON CONFLICT (code) DO UPDATE SET
            bucket = EXCLUDED.bucket,
            points = EXCLUDED.points,
            severity = EXCLUDED.severity,
            sql = EXCLUDED.sql,
            description = EXCLUDED.description,
            enabled = TRUE,
            updated_at = now()
        """,
        (
            cleaned_code,
            rule_bucket.value,
            round(float(points), 2),
            rule_severity.value,
            cleaned_sql,
            cleaned_desc,
        ),
    )
    return DynamicRuleSpec(
        code=cleaned_code,
        bucket=rule_bucket,
        points=round(float(points), 2),
        severity=rule_severity,
        sql=cleaned_sql,
        description=cleaned_desc,
        enabled=True,
    )


def disable_rule(conn: Connection[Any], schema_name: str, code: str) -> RulesCatalog:
    """Disable a registered Dynamic Rule by code while preserving its audit trail."""
    cleaned_code = code.strip()
    if not cleaned_code:
        raise ValueError("Dynamic Rule code must not be empty.")

    tables = _require_ingested_dataset(conn, schema_name)
    _ensure_rules_tables(conn, tables)
    row = conn.execute(
        """
        UPDATE dynamic_rules
        SET enabled = FALSE, updated_at = now()
        WHERE code = %s
        RETURNING code
        """,
        (cleaned_code,),
    ).fetchone()
    if row is None:
        raise ValueError(
            f"Dynamic Rule {cleaned_code!r} does not exist in dataset {schema_name!r}."
        )
    return _read_catalog(conn, schema_name)


def _opt_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def execute_enabled_rules(
    conn: Connection[Any],
    schema_name: str,
    *,
    statement_timeout_ms: int = discovery.DEFAULT_STATEMENT_TIMEOUT_MS,
) -> list[DynamicRuleHit]:
    """Execute all enabled Dynamic Rules inside strict READ ONLY PostgreSQL transactions."""
    db.set_search_path(conn, schema_name)
    rule_rows = conn.execute(
        """
        SELECT code, bucket, points, severity, sql, description, enabled
        FROM dynamic_rules
        WHERE enabled = TRUE
        ORDER BY code
        """
    ).fetchall()
    enabled_rules = [
        DynamicRuleSpec(
            code=str(code),
            bucket=RuleBucket(str(bucket)),
            points=float(points),
            severity=Severity(str(severity)),
            sql=str(rule_sql),
            description=str(description or ""),
            enabled=bool(enabled),
        )
        for code, bucket, points, severity, rule_sql, description, enabled in rule_rows
    ]
    if not enabled_rules:
        return []

    hits: list[DynamicRuleHit] = []
    for rule in enabled_rules:
        cleaned_sql = discovery.validate_readonly_sql(rule.sql)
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
                    raise ValueError(
                        f"Dynamic SQL rule {rule.code!r} did not return a result set."
                    )
                col_index = {str(d.name).lower(): idx for idx, d in enumerate(cur.description)}
                missing = sorted(REQUIRED_SQL_COLUMNS - set(col_index))
                if missing:
                    raise ValueError(
                        f"Dynamic SQL rule {rule.code!r} missing required columns: "
                        f"{', '.join(missing)}."
                    )
                en_idx = col_index["entry_number"]
                actor_idx = col_index["actor_id"]
                summary_idx = col_index["summary"]
                kind_idx = col_index.get("cluster_kind")

                for row in cur.fetchall():
                    entry_number = _opt_str(row[en_idx])
                    actor_id = _opt_str(row[actor_idx])
                    summary = _opt_str(row[summary_idx]) or (
                        rule.description or f"Dynamic rule {rule.code} matched"
                    )
                    cluster_kind = _opt_str(row[kind_idx]) if kind_idx is not None else None
                    hits.append(
                        DynamicRuleHit(
                            rule=rule,
                            entry_number=entry_number,
                            actor_id=actor_id,
                            summary=summary,
                            cluster_kind=cluster_kind,
                        )
                    )
        except psycopg.Error as exc:
            raise ValueError(
                f"Failed executing Dynamic Rule {rule.code!r}: {exc}"
            ) from exc
        finally:
            conn.rollback()

    return hits


def hits_to_findings(hits: list[DynamicRuleHit]) -> list[Finding]:
    """Convert Dynamic Rule execution hits into persisted Finding records."""
    return [
        Finding(
            code=hit.rule.code,
            severity=hit.rule.severity,
            summary=hit.summary,
            entry_number=hit.entry_number,
            actor_id=hit.actor_id,
            record_ref=f"dynamic_rule:{hit.rule.code}",
        )
        for hit in hits
    ]
