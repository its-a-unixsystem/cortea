"""Stage 4 Accusation local pre-validation, submission, withdrawal, persistence & score evaluation."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from psycopg import Connection
from psycopg.types.json import Jsonb

from cortea import db, dossiers, pbc
from cortea.adapters.briefing import MAX_REASONING_CHARS, MIN_REASONING_CHARS
from cortea.adapters.gateway import AuditClueGateway, validate_accusation_id
from cortea.config import AppConfig
from cortea.models import (
    AccusationResult,
    ConfidenceTier,
    Dossier,
    DossierState,
    ScoreEvaluation,
)

MIN_NAME_CHARS = 2
MAX_NAME_CHARS = 120
MIN_ENTRY_COUNT = 1
MAX_ENTRY_COUNT = 100
MIN_DOCUMENT_COUNT = 1
MAX_DOCUMENT_COUNT = 20
DEFAULT_PRACTICE_CULPRITS = 6
DEFAULT_FINAL_CULPRITS = 20

_JOURNAL_LINE_ID_RE = re.compile(r"^JEL-\d+$", re.IGNORECASE)
_HTML_TAG_RE = re.compile(
    r"</?(?:html|head|body|script|style|iframe|div|span|p|br|table|tr|td|th|ul|ol|li|h[1-6])\b[^>]*>",
    re.IGNORECASE,
)

_ACCUSATIONS_DDL = """
CREATE TABLE IF NOT EXISTS accusations (
    accusation_id TEXT PRIMARY KEY,
    dossier_slug TEXT REFERENCES dossiers(slug),
    dataset TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    employee_id TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    response_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    submitted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    withdrawn_at TIMESTAMPTZ
);
"""


def ensure_accusations_table(conn: Connection[Any]) -> None:
    """Create dataset-local dossiers (if absent) and accusations tables."""
    dossiers.ensure_dossiers_table(conn)
    conn.execute(_ACCUSATIONS_DDL)


def _call_gateway[T](conn: Connection[Any], config: AppConfig, fn: Callable[[], T]) -> T:
    """Route an Audit Clue call through the shared request quota and 429/503 retries."""
    db.lock_pbc(conn)
    return pbc.quota_protocol(conn, config).call(fn)


def _dedupe_clean(values: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for raw in values:
        item = str(raw).strip()
        if item and item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


def _infer_status(response: Mapping[str, Any], *, default: str = "standing") -> str:
    raw_status = response.get("status")
    if isinstance(raw_status, str) and raw_status.strip():
        return raw_status.strip()
    correct = response.get("correct")
    if isinstance(correct, bool):
        return "correct" if correct else "incorrect"
    return default


def _find_unexonerated_adjacent_bystanders(
    conn: Connection[Any],
    tables: set[str],
    dossier: Dossier,
    entries: Sequence[str],
    docs: Sequence[str],
) -> list[tuple[str, str, tuple[str, ...]]]:
    """Return un-exonerated Preparer Trap / Declared Look-Alike actors linked to cited entries."""
    if "actor_suspects" not in tables:
        return []

    bystanders: dict[str, tuple[str, str, tuple[str, ...]]] = {}
    for aid, name, is_trap, is_declared in conn.execute(
        """
        SELECT actor_id, name, preparer_trap_likely, declared_interest
        FROM actor_suspects
        WHERE preparer_trap_likely = TRUE OR declared_interest = TRUE
        """
    ).fetchall():
        aid_str = str(aid or "").strip()
        if not aid_str:
            continue
        labels: list[str] = []
        if bool(is_trap):
            labels.append("Preparer Trap")
        if bool(is_declared):
            labels.append("Declared Look-Alike")
        bystanders[aid_str.lower()] = (aid_str, str(name or aid_str), tuple(labels))

    if not bystanders:
        return []

    alias_to_pid: dict[str, str] = {}
    if "staff" in tables:
        for pid, emp_no in conn.execute("SELECT person_id, employee_no FROM staff").fetchall():
            pid_low = str(pid or "").strip().lower()
            if not pid_low:
                continue
            alias_to_pid[pid_low] = pid_low
            emp_low = str(emp_no or "").strip().lower()
            if emp_low:
                alias_to_pid[emp_low] = pid_low

    def _canon(raw: str | None) -> str | None:
        cleaned = str(raw or "").strip().lower()
        if not cleaned or cleaned == "-":
            return None
        return alias_to_pid.get(cleaned, cleaned)

    accused_keys: set[str] = set()
    emp_key = _canon(dossier.employee_id)
    if emp_key:
        accused_keys.add(emp_key)
    accused_keys.add(dossier.employee_id.strip().lower())

    exonerated_keys: set[str] = set()
    for ex_id, _ in dossier.exonerated_actors:
        raw_low = str(ex_id or "").strip().lower()
        if raw_low:
            exonerated_keys.add(raw_low)
            mapped = _canon(raw_low)
            if mapped:
                exonerated_keys.add(mapped)

    linked_keys: set[str] = set()
    if entries and "journal_entries" in tables:
        for prep_id, appr_id, ext_emp, ext_sr in conn.execute(
            """
            SELECT preparer_id, approver_id, extracted_emp_no, extracted_sr_no
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (list(entries),),
        ).fetchall():
            for raw_actor in (prep_id, appr_id, ext_emp, ext_sr):
                key = _canon(raw_actor)
                if key:
                    linked_keys.add(key)

    if (entries or docs) and "pbc_document_actors" in tables:
        for (aid,) in conn.execute(
            """
            SELECT DISTINCT actor_id
            FROM pbc_document_actors
            WHERE actor_id IS NOT NULL
              AND (entry_number = ANY(%s) OR document_id = ANY(%s))
            """,
            (list(entries), list(docs)),
        ).fetchall():
            key = _canon(aid)
            if key:
                linked_keys.add(key)

    missing: list[tuple[str, str, tuple[str, ...]]] = []
    for key in sorted(linked_keys):
        if key in bystanders and key not in accused_keys and key not in exonerated_keys:
            missing.append(bystanders[key])
    return missing


def _validate_dossier_for_accusation(
    conn: Connection[Any],
    schema_name: str,
    tables: set[str],
    dossier: Dossier,
) -> dict[str, Any]:
    """Enforce all server rules and 3-gate safety checks locally before any network call."""
    if dossier.state == DossierState.CLEARED_INNOCENT:
        raise ValueError(
            f"Blocked from submitting Accusation for Case Dossier {dossier.slug!r}: "
            "dossier is marked cleared_innocent."
        )

    name = dossier.actor_name.strip()
    if len(name) < MIN_NAME_CHARS or len(name) > MAX_NAME_CHARS:
        raise ValueError(
            f"Invalid suspect name length ({len(name)}): must be between "
            f"{MIN_NAME_CHARS} and {MAX_NAME_CHARS} characters."
        )

    employee_id = dossier.employee_id.strip()
    if not employee_id:
        raise ValueError("Invalid Case Dossier: employee_id must be non-empty.")

    entries = _dedupe_clean(dossier.entry_numbers)
    if len(entries) < MIN_ENTRY_COUNT or len(entries) > MAX_ENTRY_COUNT:
        raise ValueError(
            f"Invalid Journal Entries count ({len(entries)}): must cite between "
            f"{MIN_ENTRY_COUNT} and {MAX_ENTRY_COUNT} Journal Entries."
        )
    for entry in entries:
        if _JOURNAL_LINE_ID_RE.match(entry):
            raise ValueError(
                f"Journal Line ID {entry!r} cannot be cited in an Accusation; "
                "cite Journal Entry numbers instead."
            )
    if "journal_entries" not in tables:
        raise ValueError(
            f"Cannot validate Journal Entries: ledger has not been ingested for {schema_name!r}."
        )
    existing_entries = {
        str(row[0])
        for row in conn.execute(
            "SELECT entry_number FROM journal_entries WHERE entry_number = ANY(%s)",
            (entries,),
        ).fetchall()
    }
    missing_entries = [e for e in entries if e not in existing_entries]
    if missing_entries:
        raise ValueError(
            f"Unknown Journal Entry number(s) not in dataset {schema_name!r}: "
            f"{', '.join(missing_entries)}"
        )

    docs = _dedupe_clean(dossier.document_ids)
    if len(docs) < MIN_DOCUMENT_COUNT or len(docs) > MAX_DOCUMENT_COUNT:
        raise ValueError(
            f"Invalid PBC Document count ({len(docs)}): must cite between "
            f"{MIN_DOCUMENT_COUNT} and {MAX_DOCUMENT_COUNT} granted document_id(s)."
        )
    if "pbc_documents" not in tables:
        raise ValueError(
            f"Cannot validate PBC Documents: no granted PBC Documents exist in vault for "
            f"{schema_name!r}."
        )
    existing_docs = {
        str(row[0])
        for row in conn.execute(
            "SELECT document_id FROM pbc_documents WHERE document_id = ANY(%s)",
            (docs,),
        ).fetchall()
    }
    missing_docs = [d for d in docs if d not in existing_docs]
    if missing_docs:
        raise ValueError(
            f"Ungranted or unknown PBC document_id(s) not in active vault for {schema_name!r}: "
            f"{', '.join(missing_docs)}"
        )

    reasoning = dossier.reasoning.strip()
    if len(reasoning) < MIN_REASONING_CHARS or len(reasoning) > MAX_REASONING_CHARS:
        raise ValueError(
            f"Invalid reasoning length ({len(reasoning)}): must be between "
            f"{MIN_REASONING_CHARS} and {MAX_REASONING_CHARS} characters of plain text."
        )
    if "\x00" in reasoning or _HTML_TAG_RE.search(reasoning):
        raise ValueError(
            "Invalid reasoning: Accusation reasoning must be plain-text without HTML markup."
        )

    if dossier.confidence_tier == ConfidenceTier.TIER_3_CIRCUMSTANTIAL:
        raise ValueError(
            f"Blocked from submitting Accusation for {dossier.slug!r}: Confidence Tier is "
            "TIER_3_CIRCUMSTANTIAL (requires TIER_1_PROVEN or TIER_2_CORROBORATED with "
            "passing 3-gate verification)."
        )
    if not dossier.gate_active_proof:
        raise ValueError(
            f"Blocked from submitting Accusation for {dossier.slug!r}: "
            "failed Gate 1 (gate_active_proof is False)."
        )
    if not dossier.gate_exoneration_checked:
        raise ValueError(
            f"Blocked from submitting Accusation for {dossier.slug!r}: "
            "failed Gate 2 (gate_exoneration_checked is False)."
        )

    unexonerated = _find_unexonerated_adjacent_bystanders(conn, tables, dossier, entries, docs)
    if unexonerated:
        summary = ", ".join(
            f"{aid} ({aname}: {'/'.join(labels)})" for aid, aname, labels in unexonerated
        )
        first_aid = unexonerated[0][0]
        raise ValueError(
            f"Blocked from submitting Accusation for {dossier.slug!r}: failed Gate 3 "
            f"(adjacent innocent bystander(s) linked to cited Journal Entries have not been "
            f"exonerated: {summary}). Run "
            f"'cortea dossier exonerate {dossier.slug} --actor-id {first_aid} --reason \"...\"' "
            "before submitting."
        )

    return {
        "name": name,
        "employee_id": employee_id,
        "transaction_ids": entries,
        "document_ids": docs,
        "reasoning": reasoning,
    }


def submit_accusation(
    conn: Connection[Any],
    schema_name: str,
    slug: str,
    *,
    confirm: bool,
    gateway: AuditClueGateway,
    config: AppConfig,
) -> AccusationResult:
    """Validate all local pre-submission gates, POST accusation, persist response & update state."""
    if not confirm:
        raise ValueError(
            "Refusing to submit Accusation without explicit confirmation. "
            "Re-run with --confirm (confirm=True)."
        )

    dossier = dossiers.refresh_dossier_gates(conn, schema_name, slug)
    tables = db.existing_tables(conn, schema_name)
    payload = _validate_dossier_for_accusation(conn, schema_name, tables, dossier)

    ensure_accusations_table(conn)
    conn.commit()

    response = dict(
        _call_gateway(conn, config, lambda: gateway.submit_accusation(schema_name, payload))
    )
    raw_id = response.get("accusation_id") or response.get("id")
    accusation_id = str(raw_id).strip() if raw_id else f"acc-local-{uuid.uuid4().hex[:12]}"
    status = _infer_status(response, default="standing")

    metadata: dict[str, Any] = dict(response)
    metadata["dossier_slug"] = dossier.slug
    metadata["confidence_tier"] = dossier.confidence_tier.value
    metadata.setdefault("entries_cited", len(payload["transaction_ids"]))

    conn.execute(
        """
        INSERT INTO accusations (
            accusation_id, dossier_slug, dataset, actor_name, employee_id,
            status, payload_json, response_json
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (accusation_id) DO UPDATE SET
            dossier_slug = EXCLUDED.dossier_slug,
            actor_name = EXCLUDED.actor_name,
            employee_id = EXCLUDED.employee_id,
            status = EXCLUDED.status,
            payload_json = EXCLUDED.payload_json,
            response_json = EXCLUDED.response_json,
            submitted_at = now(),
            withdrawn_at = NULL
        """,
        (
            accusation_id,
            dossier.slug,
            schema_name,
            payload["name"],
            payload["employee_id"],
            status,
            Jsonb(payload),
            Jsonb(metadata),
        ),
    )
    conn.execute(
        "UPDATE dossiers SET state = %s, updated_at = now() WHERE slug = %s",
        (DossierState.ACCUSED.value, dossier.slug),
    )
    conn.commit()

    return AccusationResult(
        dataset=schema_name,
        accusation_id=accusation_id,
        actor_name=payload["name"],
        employee_id=payload["employee_id"],
        status=status,
        metadata=metadata,
    )


def _load_local_accusations(
    conn: Connection[Any],
    schema_name: str,
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """Return local accusations keyed by accusation_id and dossier tiers keyed by slug."""
    local_accs: dict[str, dict[str, Any]] = {}
    dossier_tiers: dict[str, str] = {}
    if not db.schema_exists(conn, schema_name):
        return local_accs, dossier_tiers
    db.set_search_path(conn, schema_name)
    tables = db.existing_tables(conn, schema_name)
    if "dossiers" in tables:
        for slug, tier in conn.execute("SELECT slug, confidence_tier FROM dossiers").fetchall():
            dossier_tiers[str(slug)] = str(tier)
    if "accusations" in tables:
        rows = conn.execute(
            """
            SELECT accusation_id, dossier_slug, actor_name, employee_id,
                   status, payload_json, response_json, withdrawn_at
            FROM accusations
            ORDER BY submitted_at ASC, accusation_id ASC
            """
        ).fetchall()
        for acc_id, slug, actor_name, emp_id, status, payload_json, resp_json, wd_at in rows:
            local_accs[str(acc_id)] = {
                "accusation_id": str(acc_id),
                "dossier_slug": str(slug) if slug is not None else None,
                "actor_name": str(actor_name),
                "employee_id": str(emp_id),
                "status": str(status),
                "payload_json": dict(payload_json or {}),
                "response_json": dict(resp_json or {}),
                "withdrawn_at": wd_at.isoformat() if wd_at is not None else None,
            }
    return local_accs, dossier_tiers


def _read_eval_rule_config(conn: Connection[Any], schema_name: str) -> dict[str, Any]:
    if not db.schema_exists(conn, schema_name):
        return {}
    db.set_search_path(conn, schema_name)
    tables = db.existing_tables(conn, schema_name)
    if "rule_config" not in tables:
        return {}
    rows = conn.execute(
        "SELECT key, value_json FROM rule_config WHERE key IN ('eval_mode', 'culprits_total')"
    ).fetchall()
    return {str(k): v for k, v in rows}


def list_accusations(
    conn: Connection[Any],
    schema_name: str,
    *,
    gateway: AuditClueGateway,
    config: AppConfig,
) -> list[AccusationResult]:
    """List submitted or standing Accusations enriched with local Case Dossier metadata."""
    remote_items = _call_gateway(conn, config, lambda: gateway.list_accusations(schema_name))
    local_accs, dossier_tiers = _load_local_accusations(conn, schema_name)

    results: list[AccusationResult] = []
    for raw in remote_items:
        item = dict(raw)
        raw_id = item.get("accusation_id") or item.get("id")
        acc_id = str(raw_id).strip() if raw_id else None
        local = local_accs.get(acc_id) if acc_id else None

        actor_name = str(
            item.get("name")
            or item.get("actor_name")
            or (local["actor_name"] if local else "")
        )
        employee_id = str(
            item.get("employee_id")
            or (local["employee_id"] if local else "")
        )
        status = _infer_status(item, default=(local["status"] if local else "standing"))

        metadata: dict[str, Any] = dict(item)
        if local is not None:
            slug = local["dossier_slug"]
            if slug is not None:
                metadata.setdefault("dossier_slug", slug)
                if slug in dossier_tiers:
                    metadata.setdefault("confidence_tier", dossier_tiers[slug])
            resp_tier = local["response_json"].get("confidence_tier")
            if resp_tier:
                metadata.setdefault("confidence_tier", str(resp_tier))

        results.append(
            AccusationResult(
                dataset=schema_name,
                accusation_id=acc_id,
                actor_name=actor_name,
                employee_id=employee_id,
                status=status,
                metadata=metadata,
            )
        )
    return results


def withdraw_accusation(
    conn: Connection[Any],
    schema_name: str,
    accusation_id: str,
    *,
    gateway: AuditClueGateway,
    config: AppConfig,
) -> AccusationResult:
    """Withdraw a standing final-mode Accusation and transition linked Case Dossier to withdrawn."""
    safe_id = validate_accusation_id(accusation_id)
    response = dict(
        _call_gateway(conn, config, lambda: gateway.withdraw_accusation(schema_name, safe_id))
    )
    status = str(response.get("status") or "withdrawn")

    actor_name = str(response.get("name") or response.get("actor_name") or "")
    employee_id = str(response.get("employee_id") or "")
    dossier_slug: str | None = None

    if db.schema_exists(conn, schema_name):
        db.set_search_path(conn, schema_name)
        ensure_accusations_table(conn)
        tables = db.existing_tables(conn, schema_name)
        row = conn.execute(
            """
            SELECT dossier_slug, actor_name, employee_id, response_json
            FROM accusations
            WHERE accusation_id = %s
            """,
            (safe_id,),
        ).fetchone()
        if row is not None:
            dossier_slug = str(row[0]) if row[0] is not None else None
            if not actor_name:
                actor_name = str(row[1] or "")
            if not employee_id:
                employee_id = str(row[2] or "")
            merged_resp = dict(row[3] or {})
            merged_resp.update(response)
            merged_resp["status"] = status
            conn.execute(
                """
                UPDATE accusations
                SET status = %s,
                    response_json = %s,
                    withdrawn_at = now()
                WHERE accusation_id = %s
                """,
                (status, Jsonb(merged_resp), safe_id),
            )
        else:
            conn.execute(
                """
                INSERT INTO accusations (
                    accusation_id, dossier_slug, dataset, actor_name, employee_id,
                    status, payload_json, response_json, withdrawn_at
                )
                VALUES (%s, NULL, %s, %s, %s, %s, '{}'::jsonb, %s, now())
                """,
                (safe_id, schema_name, actor_name, employee_id, status, Jsonb(response)),
            )
        if dossier_slug is not None and "dossiers" in tables:
            conn.execute(
                "UPDATE dossiers SET state = %s, updated_at = now() WHERE slug = %s",
                (DossierState.WITHDRAWN.value, dossier_slug),
            )
        conn.commit()

    metadata: dict[str, Any] = dict(response)
    if dossier_slug is not None:
        metadata["dossier_slug"] = dossier_slug

    return AccusationResult(
        dataset=schema_name,
        accusation_id=safe_id,
        actor_name=actor_name,
        employee_id=employee_id,
        status=status,
        metadata=metadata,
    )


def _detect_eval_mode(
    schema_name: str,
    records: Sequence[Mapping[str, Any]],
    rule_cfg: Mapping[str, Any],
) -> str:
    cfg_mode = rule_cfg.get("eval_mode")
    if isinstance(cfg_mode, str) and cfg_mode.strip().lower() in {"practice", "final"}:
        return cfg_mode.strip().lower()

    for rec in records:
        mode_hint = rec.get("mode")
        if mode_hint in {"practice", "final"}:
            return str(mode_hint)
        if rec.get("status") in {"standing", "withdrawn"}:
            return "final"
        if "remaining" in rec and rec["remaining"] is not None:
            return "final"
        if "correct" in rec and rec["correct"] is None:
            return "final"
        if isinstance(rec.get("correct"), bool):
            return "practice"

    if schema_name == "final" or "final" in schema_name.lower():
        return "final"
    return "practice"


def evaluate_score(
    conn: Connection[Any],
    schema_name: str,
    *,
    gateway: AuditClueGateway,
    config: AppConfig,
) -> ScoreEvaluation:
    """Compute overall Accusation performance, confidence-tier coverage, and Metered Unit usage."""
    remote_items = [
        dict(item)
        for item in _call_gateway(conn, config, lambda: gateway.list_accusations(schema_name))
    ]
    local_accs, dossier_tiers = _load_local_accusations(conn, schema_name)
    rule_cfg = _read_eval_rule_config(conn, schema_name)
    usage = pbc.get_usage_summary(conn, schema_name=schema_name, gateway=gateway, config=config)

    # Merge remote authoritative records with local persistence (retaining withdrawn audit history).
    merged_records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for item in remote_items:
        raw_id = item.get("accusation_id") or item.get("id")
        acc_id = str(raw_id).strip() if raw_id else None
        local = local_accs.get(acc_id) if acc_id else None
        if acc_id:
            seen_ids.add(acc_id)

        slug = local["dossier_slug"] if local else item.get("dossier_slug")
        tier: str | None = None
        if slug and slug in dossier_tiers:
            tier = dossier_tiers[slug]
        elif local and local["response_json"].get("confidence_tier"):
            tier = str(local["response_json"]["confidence_tier"])
        elif item.get("confidence_tier"):
            tier = str(item["confidence_tier"])

        payload_entries = (
            local["payload_json"].get("transaction_ids", [])
            if local
            else item.get("transaction_ids", [])
        )
        payload_docs = (
            local["payload_json"].get("document_ids", []) if local else item.get("document_ids", [])
        )
        entries_cited = item.get("entries_cited")
        if entries_cited is None:
            entries_cited = len(payload_entries) if isinstance(payload_entries, list) else 0

        merged: dict[str, Any] = {
            "accusation_id": acc_id,
            "dossier_slug": slug,
            "actor_name": str(
                item.get("name")
                or item.get("actor_name")
                or (local["actor_name"] if local else "")
            ),
            "employee_id": str(
                item.get("employee_id") or (local["employee_id"] if local else "")
            ),
            "status": _infer_status(item, default=(local["status"] if local else "standing")),
            "confidence_tier": tier,
            "mode": item.get("mode") or (local["response_json"].get("mode") if local else None),
            "correct": item["correct"] if "correct" in item else (
                local["response_json"].get("correct") if local else None
            ),
            "entries_matched": item.get(
                "entries_matched",
                local["response_json"].get("entries_matched") if local else None,
            ),
            "entries_cited": int(entries_cited),
            "document_ids_count": len(payload_docs) if isinstance(payload_docs, list) else 0,
        }
        if "remaining" in item:
            merged["remaining"] = item["remaining"]
        merged_records.append(merged)

    for acc_id, local in local_accs.items():
        if acc_id in seen_ids:
            continue
        resp = local["response_json"]
        slug = local["dossier_slug"]
        tier = None
        if slug and slug in dossier_tiers:
            tier = dossier_tiers[slug]
        elif resp.get("confidence_tier"):
            tier = str(resp["confidence_tier"])
        payload_entries = local["payload_json"].get("transaction_ids", [])
        payload_docs = local["payload_json"].get("document_ids", [])
        # Local rows absent from a final-mode remote standing list are treated as withdrawn.
        local_status = local["status"]
        if local_status == "standing":
            local_status = "withdrawn"
        merged = {
            "accusation_id": acc_id,
            "dossier_slug": slug,
            "actor_name": local["actor_name"],
            "employee_id": local["employee_id"],
            "status": local_status,
            "confidence_tier": tier,
            "mode": resp.get("mode"),
            "correct": resp.get("correct"),
            "entries_matched": resp.get("entries_matched"),
            "entries_cited": int(
                resp.get("entries_cited")
                if resp.get("entries_cited") is not None
                else len(payload_entries)
            ),
            "document_ids_count": len(payload_docs) if isinstance(payload_docs, list) else 0,
        }
        if "remaining" in resp:
            merged["remaining"] = resp["remaining"]
        merged_records.append(merged)

    mode = _detect_eval_mode(schema_name, merged_records, rule_cfg)
    raw_total = rule_cfg.get("culprits_total")
    if isinstance(raw_total, int) and raw_total > 0:
        culprits_total = raw_total
    else:
        culprits_total = DEFAULT_FINAL_CULPRITS if mode == "final" else DEFAULT_PRACTICE_CULPRITS

    tier_counts: dict[str, int] = {
        ConfidenceTier.TIER_1_PROVEN.value: 0,
        ConfidenceTier.TIER_2_CORROBORATED.value: 0,
        ConfidenceTier.TIER_3_CIRCUMSTANTIAL.value: 0,
    }
    active_records = [rec for rec in merged_records if rec["status"] != "withdrawn"]
    for rec in active_records:
        tier = rec.get("confidence_tier")
        if tier:
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

    standing_accusations = len(active_records)
    accusations_submitted = len(merged_records)

    if mode == "final":
        culprits_found: int | None = None
        wrong_accusations: int | None = None
        remaining_slots: int | None = max(0, culprits_total - standing_accusations)
        details = tuple(
            {
                "accusation_id": rec["accusation_id"],
                "dossier_slug": rec["dossier_slug"],
                "actor_name": rec["actor_name"],
                "employee_id": rec["employee_id"],
                "status": rec["status"],
                "confidence_tier": rec["confidence_tier"],
                "correct": None,
                "entries_cited": rec["entries_cited"],
                "document_ids_count": rec["document_ids_count"],
            }
            for rec in merged_records
        )
    else:
        culprits_found = sum(1 for rec in merged_records if rec.get("correct") is True)
        wrong_accusations = sum(1 for rec in merged_records if rec.get("correct") is False)
        remaining_slots = None
        details = tuple(
            {
                "accusation_id": rec["accusation_id"],
                "dossier_slug": rec["dossier_slug"],
                "actor_name": rec["actor_name"],
                "employee_id": rec["employee_id"],
                "status": rec["status"],
                "confidence_tier": rec["confidence_tier"],
                "correct": rec.get("correct"),
                "entries_matched": rec.get("entries_matched"),
                "entries_cited": rec["entries_cited"],
            }
            for rec in merged_records
        )

    return ScoreEvaluation(
        dataset=schema_name,
        accusations_submitted=accusations_submitted,
        culprits_found=culprits_found,
        culprits_total=culprits_total,
        wrong_accusations=wrong_accusations,
        standing_accusations=standing_accusations,
        remaining_slots=remaining_slots,
        metered_units_used=usage.units_used,
        tier_counts=tier_counts,
        details=details,
    )
