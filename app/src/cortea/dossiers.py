"""Stage 4 Case Dossier persistence, citation validation, 3-gate blaming & Markdown export."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from psycopg import Connection
from psycopg.types.json import Jsonb

from cortea import db
from cortea.adapters.briefing import (
    MAX_REASONING_CHARS,
    MIN_REASONING_CHARS,
    LlmBriefingAdapter,
)
from cortea.ledger import norm_entity_name
from cortea.models import ConfidenceTier, Dossier, DossierState

_VALID_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")
_JOURNAL_LINE_ID_RE = re.compile(r"^JEL-\d+$", re.IGNORECASE)
_WORDS_RE = re.compile(r"[^a-z0-9]+")
_WHITESPACE_RE = re.compile(r"\s+")
_EVIDENCE_EXCERPT_CHARS = 1500
_BOARD_AUTH_RE = re.compile(
    r"\b(approved|approves|authorized|authorizes|authorised|authorises|ratified|ratifies|sanctioned)\b",
    re.IGNORECASE,
)
_BOARD_DENY_RE = re.compile(
    r"\b(revoked|rejected|denied|prohibited|unauthorized|unauthorised)\b",
    re.IGNORECASE,
)
_REVERSAL_PREFIXES: tuple[str, ...] = (
    "void duplicate entry - ",
    "correction of keying error - ",
    "repayment of overclaimed amount ",
    "refund - ",
)
_DISCLOSURE_COVERED_ROLES: frozenset[str] = frozenset(
    {
        "registry_owner_or_director",
        "requester",
        "supplier_onboarder",
        "payment_terms_setter",
        "correspondence_author",
    }
)
_NON_DELEGABLE_ROLES: frozenset[str] = frozenset(
    {
        "bank_beneficiary",
        "override_user",
        "registry_owner_or_director",
        "goods_receipt_signer",
    }
)
_ACTIVE_CONTROL_BREACH_CODES: frozenset[str] = frozenset(
    {
        "SELF_APPROVAL",
        "A_SELF_APPROVAL",
        "AUTHORITY_LIMIT_EXCEEDED",
        "A_AUTHORITY_LIMIT_EXCEEDED",
        "AUTHORITY_SCOPE_MISMATCH",
        "A_AUTHORITY_SCOPE_MISMATCH",
        "DELEGATION_SCOPE_MISMATCH",
        "A_DELEGATION_SCOPE_MISMATCH",
        "DELEGATION_OUT_OF_WINDOW",
        "A_DELEGATION_OUT_OF_WINDOW",
        "ACCESS_RIGHT_MISMATCH",
        "A_ACCESS_RIGHT_MISMATCH",
        "B1_EXPENSE_CLAIMANT_SELF_APPROVED",
        "B1_UNAPPROVED_MANUAL_SALE",
    }
)
_DELEGATION_DISQUALIFYING_CODES: frozenset[str] = frozenset(
    {
        "SELF_APPROVAL",
        "A_SELF_APPROVAL",
        "B1_EXPENSE_CLAIMANT_SELF_APPROVED",
        "AUTHORITY_LIMIT_EXCEEDED",
        "A_AUTHORITY_LIMIT_EXCEEDED",
        "AUTHORITY_SCOPE_MISMATCH",
        "A_AUTHORITY_SCOPE_MISMATCH",
        "DELEGATION_SCOPE_MISMATCH",
        "A_DELEGATION_SCOPE_MISMATCH",
        "DELEGATION_OUT_OF_WINDOW",
        "A_DELEGATION_OUT_OF_WINDOW",
        "OFF_MASTER_COUNTERPARTY",
        "A_OFF_MASTER_COUNTERPARTY",
    }
)

_DOSSIERS_DDL = """
CREATE TABLE IF NOT EXISTS dossiers (
    slug TEXT PRIMARY KEY,
    dataset TEXT NOT NULL,
    state TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    employee_id TEXT NOT NULL,
    confidence_tier TEXT NOT NULL DEFAULT 'TIER_3_CIRCUMSTANTIAL',
    gate_active_proof BOOLEAN NOT NULL DEFAULT FALSE,
    gate_exoneration_checked BOOLEAN NOT NULL DEFAULT FALSE,
    entry_numbers JSONB NOT NULL DEFAULT '[]'::jsonb,
    document_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    record_paths JSONB NOT NULL DEFAULT '[]'::jsonb,
    exonerated_actors JSONB NOT NULL DEFAULT '[]'::jsonb,
    reasoning TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


@dataclass(frozen=True, slots=True)
class _DisclosureRec:
    supplier_id: str | None
    supplier_norm: str
    nature_norm: str


@dataclass(frozen=True, slots=True)
class _DelegationRec:
    from_person_id: str | None
    from_name: str
    valid_from: date | None
    valid_to: date | None
    scope: str
    grantor_unlimited: bool
    grantor_limit_cents: int | None


@dataclass(frozen=True, slots=True)
class _GateEvaluation:
    gate_active_proof: bool
    gate_exoneration_checked: bool
    confidence_tier: ConfidenceTier
    gate_1_summary: str
    gate_2_summary: str
    exoneration_blockers: tuple[str, ...] = ()
    active_pbc_roles: tuple[str, ...] = ()


def _words(value: str | None) -> str:
    return _WORDS_RE.sub(" ", (value or "").lower()).strip()


def ensure_dossiers_table(conn: Connection[Any]) -> None:
    """Create the dataset-local dossiers table if absent."""
    conn.execute(_DOSSIERS_DDL)


def _require_ingested_schema(conn: Connection[Any], schema_name: str) -> set[str]:
    if not db.schema_exists(conn, schema_name):
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    db.set_search_path(conn, schema_name)
    return db.existing_tables(conn, schema_name)


def _normalize_slug(slug: str) -> str:
    cleaned = slug.strip()
    if not _VALID_SLUG_RE.match(cleaned):
        raise ValueError(
            f"Invalid dossier slug {slug!r}: must match ^[A-Za-z0-9][A-Za-z0-9._-]{{0,119}}$."
        )
    return cleaned


def _dedupe_ordered(existing: Sequence[str], additions: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for item in (*existing, *additions):
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return tuple(ordered)


def _row_to_dossier(row: tuple[Any, ...]) -> Dossier:
    (
        slug,
        dataset,
        state,
        actor_name,
        employee_id,
        confidence_tier,
        gate_active_proof,
        gate_exoneration_checked,
        entry_numbers,
        document_ids,
        record_paths,
        exonerated_actors,
        reasoning,
    ) = row
    exonerated: list[tuple[str, str]] = []
    for item in exonerated_actors or ():
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            exonerated.append((str(item[0]), str(item[1])))
        elif isinstance(item, dict) and "actor_id" in item:
            exonerated.append((str(item["actor_id"]), str(item.get("reason", ""))))
    return Dossier(
        slug=str(slug),
        dataset=str(dataset),
        state=DossierState(str(state)),
        actor_name=str(actor_name),
        employee_id=str(employee_id),
        confidence_tier=ConfidenceTier(str(confidence_tier)),
        gate_active_proof=bool(gate_active_proof),
        gate_exoneration_checked=bool(gate_exoneration_checked),
        entry_numbers=tuple(str(e) for e in (entry_numbers or ())),
        document_ids=tuple(str(d) for d in (document_ids or ())),
        record_paths=tuple(str(r) for r in (record_paths or ())),
        exonerated_actors=tuple(exonerated),
        reasoning=str(reasoning or ""),
    )


def _fetch_dossier_row(conn: Connection[Any], slug: str) -> Dossier:
    row = conn.execute(
        """
        SELECT slug, dataset, state, actor_name, employee_id, confidence_tier,
               gate_active_proof, gate_exoneration_checked, entry_numbers,
               document_ids, record_paths, exonerated_actors, reasoning
        FROM dossiers
        WHERE slug = %s
        """,
        (slug,),
    ).fetchone()
    if row is None:
        raise ValueError(f"Case Dossier {slug!r} not found.")
    return _row_to_dossier(row)


def _validate_entries(
    conn: Connection[Any],
    tables: set[str],
    entries: Sequence[str],
) -> list[str]:
    cleaned: list[str] = []
    for raw in entries:
        val = str(raw).strip()
        if not val:
            raise ValueError("Journal Entry citation cannot be empty.")
        if _JOURNAL_LINE_ID_RE.match(val):
            raise ValueError(
                f"Journal Line ID {val!r} cannot be cited on a Case Dossier; "
                "provide a Journal Entry number (e.g., GJ-2025-0000001)."
            )
        cleaned.append(val)
    if not cleaned:
        return []
    if "journal_entries" not in tables:
        raise ValueError("Cannot validate Journal Entries: ledger has not been ingested.")
    unique = list(dict.fromkeys(cleaned))
    found = {
        str(r[0])
        for r in conn.execute(
            "SELECT entry_number FROM journal_entries WHERE entry_number = ANY(%s)",
            (unique,),
        )
    }
    missing = [e for e in unique if e not in found]
    if missing:
        raise ValueError(f"Unknown Journal Entries in active dataset: {', '.join(missing)}.")
    return cleaned


def _validate_documents(
    conn: Connection[Any],
    tables: set[str],
    document_ids: Sequence[str],
) -> list[str]:
    cleaned: list[str] = []
    for raw in document_ids:
        val = str(raw).strip()
        if not val:
            raise ValueError("PBC Document citation cannot be empty.")
        cleaned.append(val)
    if not cleaned:
        return []
    unique = list(dict.fromkeys(cleaned))
    if "pbc_documents" not in tables:
        raise ValueError(
            f"PBC Document(s) not granted in active dataset vault: {', '.join(unique)}."
        )
    found = {
        str(r[0])
        for r in conn.execute(
            "SELECT document_id FROM pbc_documents WHERE document_id = ANY(%s)",
            (unique,),
        )
    }
    missing = [d for d in unique if d not in found]
    if missing:
        raise ValueError(
            f"PBC Document(s) not found in active dataset granted vault: {', '.join(missing)}."
        )
    return cleaned


def _validate_records(
    conn: Connection[Any],
    tables: set[str],
    record_paths: Sequence[str],
) -> list[str]:
    cleaned: list[str] = []
    for raw in record_paths:
        val = str(raw).strip().lstrip("./")
        if val.startswith("records/"):
            val = val.removeprefix("records/")
        if not val:
            raise ValueError("Company Record path cannot be empty.")
        cleaned.append(val)
    if not cleaned:
        return []
    unique = list(dict.fromkeys(cleaned))
    found: set[str] = set()
    if "company_documents" in tables:
        found.update(
            str(r[0])
            for r in conn.execute(
                "SELECT doc_path FROM company_documents WHERE doc_path = ANY(%s)",
                (unique,),
            )
        )
    if "record_meta" in tables:
        found.update(
            str(r[0])
            for r in conn.execute(
                "SELECT source_path FROM record_meta WHERE source_path = ANY(%s)",
                (unique,),
            )
        )
    missing = [p for p in unique if p not in found]
    if missing:
        raise ValueError(
            f"Company Record path(s) not found in active dataset: {', '.join(missing)}."
        )
    return cleaned


def _resolve_suspect_staff(
    conn: Connection[Any],
    tables: set[str],
    *,
    employee_id: str,
    actor_name: str,
) -> tuple[str | None, str, str | None]:
    """Return (person_id, resolved_name, employee_no) from staff if matched."""
    if "staff" not in tables:
        return None, actor_name, None
    row = conn.execute(
        """
        SELECT person_id, name, employee_no
        FROM staff
        WHERE lower(person_id) = lower(%s) OR lower(employee_no) = lower(%s)
        LIMIT 1
        """,
        (employee_id, employee_id),
    ).fetchone()
    if row is not None:
        return str(row[0]), str(row[1]), str(row[2])
    norm = _words(actor_name)
    if norm:
        row2 = conn.execute(
            "SELECT person_id, name, employee_no FROM staff WHERE lower(norm_name) = %s LIMIT 1",
            (norm,),
        ).fetchone()
        if row2 is not None:
            return str(row2[0]), str(row2[1]), str(row2[2])
    return None, actor_name, None


def _load_actor_disclosures(
    conn: Connection[Any],
    tables: set[str],
    *,
    suspect_pid: str | None,
    suspect_name: str,
) -> list[_DisclosureRec]:
    if "disclosures" not in tables:
        return []
    name_norm = _words(suspect_name)
    out: list[_DisclosureRec] = []
    for pid, emp_name, sup_name, sup_id, nature in conn.execute(
        "SELECT person_id, employee_name, supplier_name, supplier_id, nature FROM disclosures"
    ):
        pid_str = str(pid or "").strip()
        matches = (suspect_pid and pid_str.lower() == suspect_pid.lower()) or (
            name_norm and _words(str(emp_name or "")) == name_norm
        )
        if not matches:
            continue
        sid = str(sup_id).strip() if sup_id and str(sup_id).strip() not in {"", "-"} else None
        out.append(
            _DisclosureRec(
                supplier_id=sid,
                supplier_norm=norm_entity_name(str(sup_name or "")),
                nature_norm=norm_entity_name(str(nature or "")),
            )
        )
    return out


def _disclosure_covers_party(
    disclosures: Sequence[_DisclosureRec],
    counterparty_id: str | None,
    counterparty_name: str | None,
) -> bool:
    if not disclosures:
        return False
    cp_norm = norm_entity_name(counterparty_name or "")
    for disc in disclosures:
        if counterparty_id and disc.supplier_id and counterparty_id == disc.supplier_id:
            return True
        if cp_norm and disc.supplier_norm and cp_norm == disc.supplier_norm:
            return True
        if cp_norm and len(cp_norm) >= 4 and cp_norm in disc.nature_norm:
            return True
    return False


def _load_actor_delegations(
    conn: Connection[Any],
    tables: set[str],
    *,
    suspect_pid: str | None,
    suspect_name: str,
) -> list[_DelegationRec]:
    if "delegations" not in tables:
        return []
    authority_by_role: dict[str, tuple[bool, int | None]] = {}
    if "authority_limits" in tables:
        for role_code, limit_cents, is_unlimited in conn.execute(
            "SELECT role_code, approval_limit_cents, is_unlimited FROM authority_limits"
        ):
            authority_by_role[str(role_code).lower()] = (
                bool(is_unlimited),
                int(limit_cents) if limit_cents is not None else None,
            )
    staff_role_by_pid: dict[str, str] = {}
    staff_role_by_name: dict[str, str] = {}
    if "staff" in tables:
        for pid, sname, role_code in conn.execute("SELECT person_id, name, role_code FROM staff"):
            role_low = str(role_code or "").lower()
            staff_role_by_pid[str(pid).lower()] = role_low
            staff_role_by_name[_words(str(sname or ""))] = role_low

    name_norm = _words(suspect_name)
    out: list[_DelegationRec] = []
    for from_pid, from_name, to_pid, to_name, v_from, v_to, scope in conn.execute(
        """
        SELECT from_person_id, from_name, to_person_id, to_name, valid_from, valid_to, scope
        FROM delegations
        """
    ):
        to_pid_str = str(to_pid or "").strip()
        matches = (suspect_pid and to_pid_str.lower() == suspect_pid.lower()) or (
            name_norm and _words(str(to_name or "")) == name_norm
        )
        if not matches:
            continue
        from_pid_str = str(from_pid or "").strip() or None
        grantor_role = staff_role_by_pid.get((from_pid_str or "").lower()) or staff_role_by_name.get(
            _words(str(from_name or "")), ""
        )
        unlimited, limit_cents = authority_by_role.get(grantor_role, (False, None))
        out.append(
            _DelegationRec(
                from_person_id=from_pid_str,
                from_name=str(from_name or ""),
                valid_from=v_from,
                valid_to=v_to,
                scope=str(scope or ""),
                grantor_unlimited=unlimited,
                grantor_limit_cents=limit_cents,
            )
        )
    return out


def _delegation_scope_covers_entry(scope: str, source: str, memo: str) -> bool:
    scope_w = _words(scope)
    source_w = _words(source)
    memo_w = _words(memo)
    if scope_w in {"all", "all functions", "all transactions", "general approval"}:
        return True
    if "period end close" in scope_w or "close" in scope_w:
        if "wire" in memo_w or source_w in {"cash disbursements", "bank", "accounts payable"}:
            return False
        return source_w == "general"
    if "journal" in scope_w:
        if "wire" in memo_w and source_w in {"cash disbursements", "bank"}:
            return False
        return source_w in {"general", "accounts payable", "expense claims", "sales", "inventory"}
    if "payment" in scope_w or "disbursement" in scope_w:
        return source_w in {"cash disbursements", "accounts payable", "bank"}
    return bool(scope_w) and source_w in scope_w


def _delegation_covers_entry(
    delegations: Sequence[_DelegationRec],
    *,
    posting_date: date | None,
    amount_cents: int,
    source: str,
    memo: str,
) -> _DelegationRec | None:
    for d in delegations:
        if posting_date is not None:
            if d.valid_from is not None and posting_date < d.valid_from:
                continue
            if d.valid_to is not None and posting_date > d.valid_to:
                continue
        if not d.grantor_unlimited and (
            d.grantor_limit_cents is None or amount_cents > d.grantor_limit_cents
        ):
            continue
        if not _delegation_scope_covers_entry(d.scope, source, memo):
            continue
        return d
    return None


def _load_board_resolutions(
    conn: Connection[Any], tables: set[str]
) -> list[tuple[str, str, str, str]]:
    if "company_documents" not in tables:
        return []
    return [
        (str(path), str(title or ""), str(subj or ""), str(raw_text or ""))
        for path, title, subj, raw_text in conn.execute(
            """
            SELECT doc_path, title, subject_ids, raw_text
            FROM company_documents
            WHERE doc_kind = 'board_resolution'
            """
        )
    ]


def _board_resolution_covers(
    resolutions: Sequence[tuple[str, str, str, str]],
    *,
    entry_number: str | None,
    counterparty_name: str | None,
    suspect_name: str,
    suspect_pid: str | None,
) -> str | None:
    cp_low = (counterparty_name or "").strip().lower()
    cp_norm = norm_entity_name(counterparty_name or "")
    actor_low = suspect_name.strip().lower()
    pid_low = (suspect_pid or "").strip().lower()
    en_low = (entry_number or "").strip().lower()

    for doc_path, title, subj_ids, raw_text in resolutions:
        combined = f"{title}\n{raw_text}"
        combined_low = combined.lower()
        if not _BOARD_AUTH_RE.search(combined) or _BOARD_DENY_RE.search(combined):
            continue
        if en_low and en_low in combined_low:
            return doc_path
        actor_match = (
            (actor_low and actor_low in combined_low)
            or (pid_low and pid_low in combined_low)
            or (pid_low and pid_low in subj_ids.lower())
        )
        cp_match = (cp_low and len(cp_low) >= 4 and cp_low in combined_low) or (
            cp_norm and len(cp_norm) >= 4 and cp_norm in norm_entity_name(combined)
        )
        if actor_match and cp_match:
            return doc_path
    return None


def _evaluate_three_gates(
    conn: Connection[Any],
    tables: set[str],
    dossier: Dossier,
) -> _GateEvaluation:
    """Automatically evaluate Gate 1, Gate 2, and Evidentiary Confidence Tier for a Case Dossier."""
    suspect_pid, suspect_name, _ = _resolve_suspect_staff(
        conn,
        tables,
        employee_id=dossier.employee_id,
        actor_name=dossier.actor_name,
    )

    if not dossier.entry_numbers and not dossier.document_ids:
        return _GateEvaluation(
            gate_active_proof=False,
            gate_exoneration_checked=False,
            confidence_tier=ConfidenceTier.TIER_3_CIRCUMSTANTIAL,
            gate_1_summary="No granted PBC Documents or Journal Entries cited yet.",
            gate_2_summary="No cited Journal Entries or PBC Documents to verify against exoneration records.",
        )

    # Load cited PBC document metadata and extracted actor links.
    pbc_doc_entries: dict[str, str] = {}
    if dossier.document_ids and "pbc_documents" in tables:
        for doc_id, en in conn.execute(
            "SELECT document_id, entry_number FROM pbc_documents WHERE document_id = ANY(%s)",
            (list(dossier.document_ids),),
        ):
            pbc_doc_entries[str(doc_id)] = str(en or "")

    suspect_active_pbc: list[dict[str, Any]] = []
    other_active_pbc_entries: set[str] = set()
    if dossier.document_ids and "pbc_document_actors" in tables:
        for doc_id, en, aid, role, is_active, cp_id, cp_name in conn.execute(
            """
            SELECT document_id, entry_number, actor_id, evidentiary_role,
                   is_active_culpability, counterparty_id, counterparty_name
            FROM pbc_document_actors
            WHERE document_id = ANY(%s) AND actor_id IS NOT NULL
            """,
            (list(dossier.document_ids),),
        ):
            aid_str = str(aid)
            en_str = str(en or pbc_doc_entries.get(str(doc_id), ""))
            if not bool(is_active):
                continue
            if suspect_pid and aid_str.lower() == suspect_pid.lower():
                suspect_active_pbc.append(
                    {
                        "document_id": str(doc_id),
                        "entry_number": en_str,
                        "evidentiary_role": str(role),
                        "counterparty_id": str(cp_id) if cp_id else None,
                        "counterparty_name": str(cp_name) if cp_name else None,
                    }
                )
            elif en_str:
                other_active_pbc_entries.add(en_str)

    # Target entries: explicitly cited entries, falling back to cited PBC docs' entries.
    target_entries: list[str] = list(dossier.entry_numbers)
    if not target_entries:
        target_entries = list(
            dict.fromkeys(en for en in pbc_doc_entries.values() if en)
        )

    entry_meta: dict[str, dict[str, Any]] = {}
    if target_entries and "journal_entries" in tables:
        for (
            en,
            posting_date,
            source,
            total_debit_cents,
            memo,
            prep_id,
            app_id,
            sup_id,
            cust_id,
            ext_party,
        ) in conn.execute(
            """
            SELECT entry_number, posting_date, source, total_debit_cents, memo,
                   preparer_id, approver_id, matched_supplier_id, matched_customer_id,
                   extracted_party
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (target_entries,),
        ):
            entry_meta[str(en)] = {
                "posting_date": posting_date,
                "source": str(source or ""),
                "amount_cents": int(total_debit_cents or 0),
                "memo": str(memo or ""),
                "preparer_id": str(prep_id) if prep_id else None,
                "approver_id": str(app_id) if app_id else None,
                "counterparty_id": str(sup_id or cust_id) if (sup_id or cust_id) else None,
                "counterparty_name": str(ext_party) if ext_party else None,
            }

    entry_resolved: dict[str, bool] = {}
    entry_rule_codes: dict[str, set[str]] = {}
    if target_entries and "entry_risk_scores" in tables:
        for en, is_resolved, rule_codes in conn.execute(
            """
            SELECT entry_number, is_resolved, rule_codes
            FROM entry_risk_scores
            WHERE entry_number = ANY(%s)
            """,
            (target_entries,),
        ):
            entry_resolved[str(en)] = bool(is_resolved)
            entry_rule_codes[str(en)] = {str(rc) for rc in (rule_codes or ())}

    # Load non-INFO findings relevant to cited entries or suspect.
    entry_finding_codes: dict[str, set[str]] = {en: set() for en in target_entries}
    corrob_sources: set[str] = {f"record:{p}" for p in dossier.record_paths}
    has_actor_active_control_breach = False
    if "findings" in tables:
        rows = conn.execute(
            "SELECT code, severity, entry_number, actor_id, record_ref FROM findings"
        ).fetchall()
        for code, severity, en, aid, rec_ref in rows:
            code_str = str(code)
            if str(severity) == "INFO" or code_str == "DECLARED_INTEREST":
                continue
            en_str = str(en) if en else None
            aid_str = str(aid) if aid else None
            if en_str and en_str in entry_finding_codes:
                entry_finding_codes[en_str].add(code_str)
            suspect_hit = bool(
                suspect_pid and aid_str and aid_str.lower() == suspect_pid.lower()
            )
            entry_hit = bool(en_str and en_str in entry_finding_codes)
            if suspect_hit or entry_hit:
                corrob_sources.add(str(rec_ref) if rec_ref else f"control:{code_str}")
            if suspect_hit and (entry_hit or en_str is None) and code_str in _ACTIVE_CONTROL_BREACH_CODES:
                has_actor_active_control_breach = True

    if target_entries and "entry_risk_signals" in tables:
        for en, rcode, aid in conn.execute(
            """
            SELECT entry_number, rule_code, actor_id
            FROM entry_risk_signals
            WHERE entry_number = ANY(%s)
            """,
            (target_entries,),
        ):
            en_str = str(en)
            code_str = str(rcode)
            aid_str = str(aid) if aid else None
            entry_finding_codes.setdefault(en_str, set()).add(code_str)
            if (
                suspect_pid
                and aid_str
                and aid_str.lower() == suspect_pid.lower()
                and code_str in _ACTIVE_CONTROL_BREACH_CODES
            ):
                has_actor_active_control_breach = True
                if not code_str.startswith("A_"):
                    corrob_sources.add(f"signal:{code_str}")

    if suspect_pid and "company_documents" in tables:
        cited_rec_set = {p.strip() for p in dossier.record_paths if p}
        name_low = suspect_name.strip().lower()
        for doc_path, doc_kind, subj_ids, raw_text in conn.execute(
            "SELECT doc_path, doc_kind, subject_ids, raw_text FROM company_documents"
        ):
            dk = str(doc_kind or "")
            if dk == "board_resolution":
                continue
            tokens = {t.strip().lower() for t in str(subj_ids or "").split("|") if t.strip()}
            if suspect_pid.lower() in tokens:
                corrob_sources.add(f"doc:{doc_path}")
            if (
                str(doc_path) in cited_rec_set
                and dk in ("covenant_certificate", "tax_filing", "financial_statement")
                and (
                    suspect_pid.lower() in tokens
                    or suspect_pid.lower() in str(raw_text or "").lower()
                    or (name_low and name_low in str(raw_text or "").lower())
                )
            ):
                corrob_sources.add(f"certified_doc:{doc_path}")
                has_actor_active_control_breach = True

    # Load Preparer Trap flag from actor_suspects when available.
    is_preparer_trap = False
    if suspect_pid and "actor_suspects" in tables:
        row = conn.execute(
            "SELECT preparer_trap_likely FROM actor_suspects WHERE lower(actor_id) = lower(%s)",
            (suspect_pid,),
        ).fetchone()
        if row is not None:
            is_preparer_trap = bool(row[0])

    # Load Gate 2 exoneration sources.
    disclosures = _load_actor_disclosures(
        conn, tables, suspect_pid=suspect_pid, suspect_name=suspect_name
    )
    delegations = _load_actor_delegations(
        conn, tables, suspect_pid=suspect_pid, suspect_name=suspect_name
    )
    board_resolutions = _load_board_resolutions(conn, tables)

    # Evaluate active PBC links against Gate 2 exoneration records.
    exoneration_blockers: list[str] = []
    unexonerated_active_pbc: list[dict[str, Any]] = []
    non_disclosure_active_entries: set[str] = set()
    non_delegable_active_entries: set[str] = set()

    for link in suspect_active_pbc:
        en = link["entry_number"]
        meta = entry_meta.get(en, {})
        cp_id = link["counterparty_id"] or meta.get("counterparty_id")
        cp_name = link["counterparty_name"] or meta.get("counterparty_name")
        role = link["evidentiary_role"]
        memo_low = str(meta.get("memo", "")).lower()
        is_rev = entry_resolved.get(en, False) or memo_low.startswith(_REVERSAL_PREFIXES)

        if role not in _DISCLOSURE_COVERED_ROLES and en:
            non_disclosure_active_entries.add(en)
        if role in _NON_DELEGABLE_ROLES and en:
            non_delegable_active_entries.add(en)

        blocked_reason: str | None = None
        if is_rev:
            blocked_reason = f"Ledger reversal/resolution covers {en} ({link['document_id']})."
        elif role in _DISCLOSURE_COVERED_ROLES and _disclosure_covers_party(
            disclosures, cp_id, cp_name
        ):
            blocked_reason = (
                f"Conflict-of-interest disclosure covers {cp_name or cp_id} "
                f"for {suspect_name} ({link['document_id']})."
            )
        else:
            br_path = _board_resolution_covers(
                board_resolutions,
                entry_number=en or None,
                counterparty_name=cp_name,
                suspect_name=suspect_name,
                suspect_pid=suspect_pid,
            )
            if br_path is not None:
                blocked_reason = (
                    f"Board resolution {br_path} authorizes {en or cp_name} ({link['document_id']})."
                )

        if blocked_reason is not None:
            exoneration_blockers.append(blocked_reason)
        else:
            unexonerated_active_pbc.append(link)

    # Evaluate each target Journal Entry against all 4 Gate 2 exoneration sources.
    unexonerated_entries: list[str] = []
    for en in target_entries:
        meta = entry_meta.get(en, {})
        memo = str(meta.get("memo", ""))
        is_rev = entry_resolved.get(en, False) or memo.lower().startswith(_REVERSAL_PREFIXES)
        cp_id = meta.get("counterparty_id")
        cp_name = meta.get("counterparty_name")
        codes = entry_finding_codes.get(en, set()) | entry_rule_codes.get(en, set())

        if is_rev:
            exoneration_blockers.append(f"Ledger reversal/resolution exonerates entry {en}.")
            continue

        if en not in non_disclosure_active_entries and _disclosure_covers_party(
            disclosures, cp_id, cp_name
        ):
            exoneration_blockers.append(
                f"Conflict-of-interest disclosure exonerates entry {en} ({cp_name or cp_id})."
            )
            continue

        br_path = _board_resolution_covers(
            board_resolutions,
            entry_number=en,
            counterparty_name=cp_name,
            suspect_name=suspect_name,
            suspect_pid=suspect_pid,
        )
        if br_path is not None:
            exoneration_blockers.append(f"Board resolution {br_path} authorizes entry {en}.")
            continue

        prep_id = meta.get("preparer_id")
        app_id = meta.get("approver_id")
        is_self_approved = bool(
            suspect_pid
            and prep_id
            and app_id
            and prep_id.lower() == app_id.lower() == suspect_pid.lower()
        )
        is_approver_only = bool(
            suspect_pid
            and app_id
            and app_id.lower() == suspect_pid.lower()
            and not is_self_approved
        )
        if (
            is_approver_only
            and en not in non_delegable_active_entries
            and not (codes & _DELEGATION_DISQUALIFYING_CODES)
        ):
            matched_deleg = _delegation_covers_entry(
                delegations,
                posting_date=meta.get("posting_date"),
                amount_cents=int(meta.get("amount_cents", 0)),
                source=str(meta.get("source", "")),
                memo=memo,
            )
            if matched_deleg is not None:
                exoneration_blockers.append(
                    f"Valid delegation from {matched_deleg.from_name} "
                    f"({matched_deleg.scope}) covers entry {en}."
                )
                continue

        unexonerated_entries.append(en)

    # Gate 2 passes iff there is unexonerated cited evidence (and unexonerated active PBC when active PBC is cited).
    gate_exoneration_checked = bool(unexonerated_entries) and (
        not suspect_active_pbc or bool(unexonerated_active_pbc)
    )

    # Gate 1: direct active PBC proof OR corroborated non-passive control breach + PBC + records.
    has_direct_active_pbc = bool(suspect_active_pbc)
    has_unexonerated_direct_pbc = bool(unexonerated_active_pbc)

    has_non_passive_entry_breach = has_actor_active_control_breach
    shifted_to_other_culprit = False
    for en in target_entries:
        meta = entry_meta.get(en, {})
        prep_id = meta.get("preparer_id")
        app_id = meta.get("approver_id")
        is_self_app = bool(
            suspect_pid
            and prep_id
            and app_id
            and prep_id.lower() == app_id.lower() == suspect_pid.lower()
        )
        if is_self_app:
            has_non_passive_entry_breach = True
        if (
            suspect_pid
            and prep_id
            and prep_id.lower() == suspect_pid.lower()
            and not is_self_app
            and en in other_active_pbc_entries
        ):
            shifted_to_other_culprit = True

    has_corroborated_proof = (
        bool(dossier.document_ids)
        and not is_preparer_trap
        and not shifted_to_other_culprit
        and has_non_passive_entry_breach
        and len(corrob_sources) >= 2
    )

    gate_active_proof = has_direct_active_pbc or has_corroborated_proof

    if gate_active_proof and gate_exoneration_checked and has_unexonerated_direct_pbc:
        tier = ConfidenceTier.TIER_1_PROVEN
    elif gate_active_proof and gate_exoneration_checked and has_corroborated_proof:
        tier = ConfidenceTier.TIER_2_CORROBORATED
    else:
        tier = ConfidenceTier.TIER_3_CIRCUMSTANTIAL

    active_roles = tuple(sorted({lnk["evidentiary_role"] for lnk in suspect_active_pbc}))
    if has_direct_active_pbc:
        gate_1_summary = (
            f"Direct active-culpability proof in granted PBC Document(s): {', '.join(active_roles)}."
        )
    elif has_corroborated_proof:
        gate_1_summary = (
            f"Corroborated active control breach backed by {len(dossier.document_ids)} PBC "
            f"Document(s) and {len(corrob_sources)} independent Company Record / control sources."
        )
    elif not dossier.document_ids:
        gate_1_summary = "No granted PBC Documents cited yet (ledger lead only)."
    elif shifted_to_other_culprit or is_preparer_trap:
        gate_1_summary = (
            "Blocked: suspect appears only as a passive clerical Preparer Trap without active "
            "culpability proof in cited PBC Documents."
        )
    else:
        gate_1_summary = (
            "Insufficient active culpability proof beyond passive clerical keying in cited PBC Documents."
        )

    unique_blockers = tuple(dict.fromkeys(exoneration_blockers))
    if gate_exoneration_checked:
        gate_2_summary = (
            "Verified clear against conflict-of-interest disclosures, active delegations, "
            "board resolutions, and ledger reversals."
        )
    else:
        gate_2_summary = (
            "Blocked by innocent explanation / exoneration record: " + " ".join(unique_blockers)
            if unique_blockers
            else "Exoneration check failed: no unexonerated cited entries."
        )

    return _GateEvaluation(
        gate_active_proof=gate_active_proof,
        gate_exoneration_checked=gate_exoneration_checked,
        confidence_tier=tier,
        gate_1_summary=gate_1_summary,
        gate_2_summary=gate_2_summary,
        exoneration_blockers=unique_blockers,
        active_pbc_roles=active_roles,
    )


def _persist_dossier_update(conn: Connection[Any], dossier: Dossier) -> None:
    conn.execute(
        """
        UPDATE dossiers
        SET state = %s,
            confidence_tier = %s,
            gate_active_proof = %s,
            gate_exoneration_checked = %s,
            entry_numbers = %s,
            document_ids = %s,
            record_paths = %s,
            exonerated_actors = %s,
            reasoning = %s,
            updated_at = now()
        WHERE slug = %s
        """,
        (
            dossier.state.value,
            dossier.confidence_tier.value,
            dossier.gate_active_proof,
            dossier.gate_exoneration_checked,
            Jsonb(list(dossier.entry_numbers)),
            Jsonb(list(dossier.document_ids)),
            Jsonb(list(dossier.record_paths)),
            Jsonb([[a, r] for a, r in dossier.exonerated_actors]),
            dossier.reasoning,
            dossier.slug,
        ),
    )


def create_dossier(
    conn: Connection[Any],
    schema_name: str,
    *,
    slug: str,
    actor_name: str,
    employee_id: str,
) -> Dossier:
    """Create and persist a new Case Dossier in PostgreSQL."""
    cleaned_slug = _normalize_slug(slug)
    cleaned_name = actor_name.strip()
    if len(cleaned_name) < 2:
        raise ValueError("Actor name must be at least 2 characters.")
    cleaned_emp = employee_id.strip()
    if not cleaned_emp:
        raise ValueError("Employee ID cannot be empty.")

    tables = _require_ingested_schema(conn, schema_name)
    ensure_dossiers_table(conn)

    existing = conn.execute("SELECT 1 FROM dossiers WHERE slug = %s", (cleaned_slug,)).fetchone()
    if existing is not None:
        raise ValueError(f"Case Dossier {cleaned_slug!r} already exists in dataset {schema_name!r}.")

    draft = Dossier(
        slug=cleaned_slug,
        dataset=schema_name,
        state=DossierState.LEAD,
        actor_name=cleaned_name,
        employee_id=cleaned_emp,
    )
    gates = _evaluate_three_gates(conn, tables, draft)
    dossier = Dossier(
        slug=draft.slug,
        dataset=draft.dataset,
        state=draft.state,
        actor_name=draft.actor_name,
        employee_id=draft.employee_id,
        confidence_tier=gates.confidence_tier,
        gate_active_proof=gates.gate_active_proof,
        gate_exoneration_checked=gates.gate_exoneration_checked,
    )
    conn.execute(
        """
        INSERT INTO dossiers (
            slug, dataset, state, actor_name, employee_id, confidence_tier,
            gate_active_proof, gate_exoneration_checked, entry_numbers,
            document_ids, record_paths, exonerated_actors, reasoning
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            dossier.slug,
            dossier.dataset,
            dossier.state.value,
            dossier.actor_name,
            dossier.employee_id,
            dossier.confidence_tier.value,
            dossier.gate_active_proof,
            dossier.gate_exoneration_checked,
            Jsonb(list(dossier.entry_numbers)),
            Jsonb(list(dossier.document_ids)),
            Jsonb(list(dossier.record_paths)),
            Jsonb([[a, r] for a, r in dossier.exonerated_actors]),
            dossier.reasoning,
        ),
    )
    conn.commit()
    return dossier


def get_dossier(conn: Connection[Any], schema_name: str, slug: str) -> Dossier:
    """Load an existing Case Dossier from PostgreSQL."""
    cleaned_slug = _normalize_slug(slug)
    tables = _require_ingested_schema(conn, schema_name)
    if "dossiers" not in tables:
        raise ValueError(f"Case Dossier {cleaned_slug!r} not found.")
    return _fetch_dossier_row(conn, cleaned_slug)


def refresh_dossier_gates(conn: Connection[Any], schema_name: str, slug: str) -> Dossier:
    """Re-evaluate 3-gate blame status fresh and persist any updated gate/tier values."""
    cleaned_slug = _normalize_slug(slug)
    tables = _require_ingested_schema(conn, schema_name)
    if "dossiers" not in tables:
        raise ValueError(f"Case Dossier {cleaned_slug!r} not found.")
    current = _fetch_dossier_row(conn, cleaned_slug)
    gates = _evaluate_three_gates(conn, tables, current)
    refreshed = Dossier(
        slug=current.slug,
        dataset=current.dataset,
        state=current.state,
        actor_name=current.actor_name,
        employee_id=current.employee_id,
        confidence_tier=gates.confidence_tier,
        gate_active_proof=gates.gate_active_proof,
        gate_exoneration_checked=gates.gate_exoneration_checked,
        entry_numbers=current.entry_numbers,
        document_ids=current.document_ids,
        record_paths=current.record_paths,
        exonerated_actors=current.exonerated_actors,
        reasoning=current.reasoning,
    )
    if (
        refreshed.confidence_tier != current.confidence_tier
        or refreshed.gate_active_proof != current.gate_active_proof
        or refreshed.gate_exoneration_checked != current.gate_exoneration_checked
    ):
        conn.execute(
            """
            UPDATE dossiers
            SET confidence_tier = %s,
                gate_active_proof = %s,
                gate_exoneration_checked = %s,
                updated_at = now()
            WHERE slug = %s
            """,
            (
                refreshed.confidence_tier.value,
                refreshed.gate_active_proof,
                refreshed.gate_exoneration_checked,
                refreshed.slug,
            ),
        )
        conn.commit()
    return refreshed


def update_dossier(
    conn: Connection[Any],
    schema_name: str,
    slug: str,
    *,
    state: DossierState | None = None,
    add_entries: Sequence[str] = (),
    add_documents: Sequence[str] = (),
    add_records: Sequence[str] = (),
    reasoning: str | None = None,
) -> Dossier:
    """Update citations, lifecycle state, or reasoning and re-evaluate 3-gate blame checks."""
    cleaned_slug = _normalize_slug(slug)
    tables = _require_ingested_schema(conn, schema_name)
    ensure_dossiers_table(conn)
    current = _fetch_dossier_row(conn, cleaned_slug)

    new_entries = _validate_entries(conn, tables, add_entries)
    new_docs = _validate_documents(conn, tables, add_documents)
    new_records = _validate_records(conn, tables, add_records)

    merged_entries = _dedupe_ordered(current.entry_numbers, new_entries)
    merged_docs = _dedupe_ordered(current.document_ids, new_docs)
    merged_records = _dedupe_ordered(current.record_paths, new_records)
    next_state = DossierState(state) if state is not None else current.state
    next_reasoning = reasoning.strip() if reasoning is not None else current.reasoning

    candidate = Dossier(
        slug=current.slug,
        dataset=current.dataset,
        state=next_state,
        actor_name=current.actor_name,
        employee_id=current.employee_id,
        entry_numbers=merged_entries,
        document_ids=merged_docs,
        record_paths=merged_records,
        exonerated_actors=current.exonerated_actors,
        reasoning=next_reasoning,
    )
    gates = _evaluate_three_gates(conn, tables, candidate)
    updated = Dossier(
        slug=candidate.slug,
        dataset=candidate.dataset,
        state=candidate.state,
        actor_name=candidate.actor_name,
        employee_id=candidate.employee_id,
        confidence_tier=gates.confidence_tier,
        gate_active_proof=gates.gate_active_proof,
        gate_exoneration_checked=gates.gate_exoneration_checked,
        entry_numbers=candidate.entry_numbers,
        document_ids=candidate.document_ids,
        record_paths=candidate.record_paths,
        exonerated_actors=candidate.exonerated_actors,
        reasoning=candidate.reasoning,
    )
    _persist_dossier_update(conn, updated)
    conn.commit()
    return updated


def exonerate_actor(
    conn: Connection[Any],
    schema_name: str,
    slug: str,
    *,
    actor_id: str,
    reason: str,
) -> Dossier:
    """Record or update an explicit Gate 3 exoneration note for an adjacent bystander actor."""
    cleaned_slug = _normalize_slug(slug)
    cleaned_actor_id = actor_id.strip()
    cleaned_reason = reason.strip()
    if not cleaned_actor_id:
        raise ValueError("Exonerated actor_id cannot be empty.")
    if not cleaned_reason:
        raise ValueError("Exoneration reason cannot be empty.")

    tables = _require_ingested_schema(conn, schema_name)
    ensure_dossiers_table(conn)
    current = _fetch_dossier_row(conn, cleaned_slug)

    updated_exonerations: list[tuple[str, str]] = []
    replaced = False
    for existing_id, existing_reason in current.exonerated_actors:
        if existing_id.lower() == cleaned_actor_id.lower():
            updated_exonerations.append((cleaned_actor_id, cleaned_reason))
            replaced = True
        else:
            updated_exonerations.append((existing_id, existing_reason))
    if not replaced:
        updated_exonerations.append((cleaned_actor_id, cleaned_reason))

    candidate = Dossier(
        slug=current.slug,
        dataset=current.dataset,
        state=current.state,
        actor_name=current.actor_name,
        employee_id=current.employee_id,
        entry_numbers=current.entry_numbers,
        document_ids=current.document_ids,
        record_paths=current.record_paths,
        exonerated_actors=tuple(updated_exonerations),
        reasoning=current.reasoning,
    )
    gates = _evaluate_three_gates(conn, tables, candidate)
    updated = Dossier(
        slug=candidate.slug,
        dataset=candidate.dataset,
        state=candidate.state,
        actor_name=candidate.actor_name,
        employee_id=candidate.employee_id,
        confidence_tier=gates.confidence_tier,
        gate_active_proof=gates.gate_active_proof,
        gate_exoneration_checked=gates.gate_exoneration_checked,
        entry_numbers=candidate.entry_numbers,
        document_ids=candidate.document_ids,
        record_paths=candidate.record_paths,
        exonerated_actors=candidate.exonerated_actors,
        reasoning=candidate.reasoning,
    )
    _persist_dossier_update(conn, updated)
    conn.commit()
    return updated


def _excerpt(text: str | None) -> str:
    return _WHITESPACE_RE.sub(" ", text or "").strip()[:_EVIDENCE_EXCERPT_CHARS]


def _collect_briefing_evidence(
    conn: Connection[Any], tables: set[str], dossier: Dossier,
) -> list[str]:
    """Gather the local ledger, PBC and Company Record facts a briefing may rely on."""
    evidence: list[str] = []
    if dossier.entry_numbers and "journal_entries" in tables:
        for (
            entry_no, posted, source, doc_no, memo, debit_cents,
            prep_name, prep_id, appr_name, appr_id, debit_accts, credit_accts,
        ) in conn.execute(
            """
            SELECT entry_number, posting_date, source, document_number, memo, total_debit_cents,
                   preparer_name, preparer_id, approver_name, approver_id,
                   debit_accounts, credit_accounts
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            ORDER BY entry_number
            """,
            (list(dossier.entry_numbers),),
        ):
            evidence.append(
                f"Journal Entry {entry_no}: posted {posted}, source {source}, document "
                f"{doc_no}, memo {memo!r}, amount {_format_dollars(int(debit_cents))}, prepared by "
                f"{prep_name} ({prep_id}), approved by {appr_name} ({appr_id}), debit accounts "
                f"{', '.join(debit_accts)}, credit accounts {', '.join(credit_accts)}."
            )
    if dossier.document_ids and "pbc_documents" in tables:
        for doc_id, entry_no, filename, raw_text in conn.execute(
            """
            SELECT document_id, entry_number, filename, raw_text
            FROM pbc_documents
            WHERE document_id = ANY(%s)
            ORDER BY document_id
            """,
            (list(dossier.document_ids),),
        ):
            evidence.append(
                f"PBC Document {doc_id} ({filename}, served for {entry_no}): {_excerpt(raw_text)}"
            )
    if dossier.record_paths and "company_documents" in tables:
        for doc_path, title, raw_text in conn.execute(
            """
            SELECT doc_path, title, raw_text
            FROM company_documents
            WHERE doc_path = ANY(%s)
            ORDER BY doc_path
            """,
            (list(dossier.record_paths),),
        ):
            evidence.append(f"Company Record {doc_path} ({title}): {_excerpt(raw_text)}")
    return evidence


def draft_dossier_reasoning(
    conn: Connection[Any],
    schema_name: str,
    slug: str,
    *,
    briefing: LlmBriefingAdapter,
) -> str:
    """Invoke the injected LlmBriefingAdapter to draft and persist 50..4000 char reasoning."""
    cleaned_slug = _normalize_slug(slug)
    tables = _require_ingested_schema(conn, schema_name)
    if "dossiers" not in tables:
        raise ValueError(f"Case Dossier {cleaned_slug!r} not found.")
    dossier = _fetch_dossier_row(conn, cleaned_slug)

    evidence = _collect_briefing_evidence(conn, tables, dossier)
    draft = str(briefing.draft_reasoning(dossier, evidence)).strip()
    if len(draft) < MIN_REASONING_CHARS or len(draft) > MAX_REASONING_CHARS:
        raise ValueError(
            f"Drafted reasoning length ({len(draft)}) must be between "
            f"{MIN_REASONING_CHARS} and {MAX_REASONING_CHARS} characters."
        )

    conn.execute(
        "UPDATE dossiers SET reasoning = %s, updated_at = now() WHERE slug = %s",
        (draft, cleaned_slug),
    )
    conn.commit()
    return draft


def _format_dollars(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    whole, frac = divmod(abs(cents), 100)
    return f"{sign}${whole:,}.{frac:02d}"


def _md_cell(text: str | None) -> str:
    return (text or "").replace("|", "\\|").replace("\n", " ").strip()


def export_dossier(
    conn: Connection[Any],
    schema_name: str,
    slug: str,
    *,
    output_path: Path | None = None,
) -> str:
    """Render a self-contained judge-ready Markdown walkthrough for a Case Dossier."""
    cleaned_slug = _normalize_slug(slug)
    tables = _require_ingested_schema(conn, schema_name)
    if "dossiers" not in tables:
        raise ValueError(f"Case Dossier {cleaned_slug!r} not found.")
    dossier = _fetch_dossier_row(conn, cleaned_slug)
    gates = _evaluate_three_gates(conn, tables, dossier)

    # Enrich Culprit staff profile.
    suspect_pid, _, _ = _resolve_suspect_staff(
        conn,
        tables,
        employee_id=dossier.employee_id,
        actor_name=dossier.actor_name,
    )
    staff_title = ""
    staff_dept = ""
    staff_role = ""
    if suspect_pid and "staff" in tables:
        row = conn.execute(
            "SELECT title, department, role_code FROM staff WHERE person_id = %s",
            (suspect_pid,),
        ).fetchone()
        if row is not None:
            staff_title = str(row[0] or "")
            staff_dept = str(row[1] or "")
            staff_role = str(row[2] or "")

    # Enrich cited Journal Entries.
    entry_details: dict[str, dict[str, Any]] = {}
    if dossier.entry_numbers and "journal_entries" in tables:
        for en, pdate, src, amt, party, memo in conn.execute(
            """
            SELECT entry_number, posting_date, source, total_debit_cents, extracted_party, memo
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (list(dossier.entry_numbers),),
        ):
            entry_details[str(en)] = {
                "posting_date": pdate.isoformat() if pdate else "",
                "source": str(src or ""),
                "amount": _format_dollars(int(amt or 0)),
                "party": str(party or ""),
                "memo": str(memo or ""),
            }
    score_details: dict[str, tuple[float, bool]] = {}
    if dossier.entry_numbers and "entry_risk_scores" in tables:
        for en, fscore, is_res in conn.execute(
            """
            SELECT entry_number, final_score, is_resolved
            FROM entry_risk_scores
            WHERE entry_number = ANY(%s)
            """,
            (list(dossier.entry_numbers),),
        ):
            score_details[str(en)] = (float(fscore or 0.0), bool(is_res))

    # Enrich granted PBC Documents and their extracted actor links.
    pbc_details: dict[str, dict[str, Any]] = {}
    pbc_actors_by_doc: dict[str, list[dict[str, Any]]] = {}
    if dossier.document_ids and "pbc_documents" in tables:
        for doc_id, en, fname, sha256 in conn.execute(
            """
            SELECT document_id, entry_number, filename, sha256
            FROM pbc_documents
            WHERE document_id = ANY(%s)
            """,
            (list(dossier.document_ids),),
        ):
            pbc_details[str(doc_id)] = {
                "entry_number": str(en or ""),
                "filename": str(fname or ""),
                "sha256": str(sha256 or ""),
            }
    if dossier.document_ids and "pbc_document_actors" in tables:
        for doc_id, aid, aname, role, active, excerpt in conn.execute(
            """
            SELECT document_id, actor_id, actor_name, evidentiary_role,
                   is_active_culpability, evidence_excerpt
            FROM pbc_document_actors
            WHERE document_id = ANY(%s)
            ORDER BY is_active_culpability DESC, evidentiary_role, actor_id
            """,
            (list(dossier.document_ids),),
        ):
            pbc_actors_by_doc.setdefault(str(doc_id), []).append(
                {
                    "actor_id": str(aid or ""),
                    "actor_name": str(aname or ""),
                    "role": str(role or ""),
                    "active": bool(active),
                    "excerpt": str(excerpt or ""),
                }
            )

    # Enrich cited Company Records.
    record_details: dict[str, tuple[str, str]] = {}
    if dossier.record_paths:
        if "company_documents" in tables:
            for dpath, dkind, title in conn.execute(
                """
                SELECT doc_path, doc_kind, title
                FROM company_documents
                WHERE doc_path = ANY(%s)
                """,
                (list(dossier.record_paths),),
            ):
                record_details[str(dpath)] = (str(dkind or ""), str(title or ""))
        if "record_meta" in tables:
            for spath, rkind, title in conn.execute(
                """
                SELECT source_path, kind, title
                FROM record_meta
                WHERE source_path = ANY(%s)
                """,
                (list(dossier.record_paths),),
            ):
                record_details.setdefault(str(spath), (str(rkind or ""), str(title or "")))

    # Enrich exonerated staff profiles.
    exonerated_staff: dict[str, tuple[str, str]] = {}
    if dossier.exonerated_actors and "staff" in tables:
        ex_ids = [aid for aid, _ in dossier.exonerated_actors]
        for pid, emp_no, name, title in conn.execute(
            """
            SELECT person_id, employee_no, name, title
            FROM staff
            WHERE person_id = ANY(%s) OR employee_no = ANY(%s)
            """,
            (ex_ids, ex_ids),
        ):
            exonerated_staff[str(pid).lower()] = (str(name or ""), str(title or ""))
            if emp_no:
                exonerated_staff[str(emp_no).lower()] = (str(name or ""), str(title or ""))

    # Build judge-ready self-contained Markdown report.
    lines: list[str] = [
        f"# Case Dossier Walkthrough: {dossier.slug}",
        "",
        "## Culprit Summary",
        "",
        f"- **Culprit:** {dossier.actor_name} (`{dossier.employee_id}`)",
    ]
    if staff_title or staff_dept or staff_role:
        role_parts = [p for p in (staff_title, staff_dept, f"role `{staff_role}`" if staff_role else "") if p]
        lines.append(f"- **Position:** {', '.join(role_parts)}")
    lines.extend(
        [
            f"- **Dataset:** `{dossier.dataset}`",
            f"- **Dossier State:** `{dossier.state.value}`",
            f"- **Evidentiary Confidence Tier:** `{gates.confidence_tier.value}`",
            "",
            "## 3-Gate Blame Verification",
            "",
            (
                f"- **Gate 1 — Active Culpability Proof (`gate_active_proof`):** "
                f"{'PASS' if gates.gate_active_proof else 'FAIL'} — {gates.gate_1_summary}"
            ),
            (
                f"- **Gate 2 — Exoneration Check (`gate_exoneration_checked`):** "
                f"{'PASS' if gates.gate_exoneration_checked else 'FAIL'} — {gates.gate_2_summary}"
            ),
            (
                f"- **Gate 3 — Adjacent Staff Exonerations:** "
                f"{len(dossier.exonerated_actors)} actor(s) explicitly documented."
            ),
            "",
            "## Cited Journal Entries",
            "",
        ]
    )

    if dossier.entry_numbers:
        lines.extend(
            [
                "| Entry Number | Posting Date | Source | Amount | Counterparty / Memo | Risk Score | Resolved |",
                "| --- | --- | --- | ---: | --- | ---: | --- |",
            ]
        )
        for en in dossier.entry_numbers:
            meta = entry_details.get(en, {})
            fscore, is_res = score_details.get(en, (0.0, False))
            party_memo = meta.get("party") or meta.get("memo") or ""
            if meta.get("party") and meta.get("memo") and meta["party"] not in meta["memo"]:
                party_memo = f"{meta['party']} — {meta['memo']}"
            lines.append(
                f"| `{_md_cell(en)}` | {_md_cell(meta.get('posting_date'))} | "
                f"{_md_cell(meta.get('source'))} | {_md_cell(meta.get('amount'))} | "
                f"{_md_cell(party_memo)} | {fscore:.2f} | {'Yes' if is_res else 'No'} |"
            )
    else:
        lines.append("_No Journal Entries cited._")

    lines.extend(["", "## Granted PBC Documents", ""])
    if dossier.document_ids:
        for doc_id in dossier.document_ids:
            pmeta = pbc_details.get(doc_id, {})
            fname = pmeta.get("filename") or "(unknown filename)"
            en_ref = pmeta.get("entry_number") or "N/A"
            sha = pmeta.get("sha256") or "N/A"
            lines.append(
                f"- **`{doc_id}`** (`{fname}`, entry `{en_ref}`, SHA-256 `{sha}`)"
            )
            actors = pbc_actors_by_doc.get(doc_id, [])
            for act in actors:
                tag = "ACTIVE" if act["active"] else "passive"
                excerpt_part = f" — \"{act['excerpt']}\"" if act["excerpt"] else ""
                lines.append(
                    f"  - [{tag}] `{act['role']}`: {act['actor_name']} (`{act['actor_id']}`){excerpt_part}"
                )
    else:
        lines.append("_No granted PBC Documents cited._")

    lines.extend(["", "## Cited Company Records", ""])
    if dossier.record_paths:
        for rpath in dossier.record_paths:
            rkind, rtitle = record_details.get(rpath, ("", ""))
            label_parts = [p for p in (rtitle, f"kind: `{rkind}`" if rkind else "") if p]
            suffix = f" — {', '.join(label_parts)}" if label_parts else ""
            lines.append(f"- `{rpath}`{suffix}")
    else:
        lines.append("_No Company Records cited._")

    lines.extend(["", "## Exonerated Staff (Preparer Traps & Declared Look-Alikes)", ""])
    if dossier.exonerated_actors:
        lines.extend(
            [
                "| Actor ID | Name & Title | Exoneration Rationale |",
                "| --- | --- | --- |",
            ]
        )
        for aid, reason in dossier.exonerated_actors:
            sname, stitle = exonerated_staff.get(aid.lower(), ("", ""))
            identity = f"{sname} ({stitle})" if (sname and stitle) else (sname or "N/A")
            lines.append(f"| `{_md_cell(aid)}` | {_md_cell(identity)} | {_md_cell(reason)} |")
    else:
        lines.append("_No exonerated bystanders recorded._")

    lines.extend(
        [
            "",
            "## Plain-Text Accusation Reasoning",
            "",
            dossier.reasoning if dossier.reasoning else "_Reasoning not drafted yet._",
            "",
        ]
    )

    markdown = "\n".join(lines)
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(markdown, encoding="utf-8")
    return markdown


