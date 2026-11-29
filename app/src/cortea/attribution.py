"""Stage 4 PBC Document actor extraction, blame re-attribution, and Evidentiary Confidence Tiers."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from psycopg import Connection

from cortea import db
from cortea.ledger import norm_entity_name
from cortea.models import ConfidenceTier
from cortea.scoring import DEFAULT_CONFIG

_WORDS_RE = re.compile(r"[^a-z0-9]+")
_PERSON_ID_RE = re.compile(r"\bp-\d+\b", re.IGNORECASE)

_ATTRIBUTION_DDL = """
CREATE TABLE IF NOT EXISTS pbc_document_actors (
    id SERIAL PRIMARY KEY,
    document_id TEXT NOT NULL,
    entry_number TEXT NOT NULL,
    actor_id TEXT,
    actor_name TEXT NOT NULL DEFAULT '',
    evidentiary_role TEXT NOT NULL,
    evidence_excerpt TEXT NOT NULL DEFAULT '',
    is_active_culpability BOOLEAN NOT NULL DEFAULT FALSE,
    counterparty_id TEXT,
    counterparty_name TEXT,
    details_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_pbc_doc_actors_doc ON pbc_document_actors (document_id);
CREATE INDEX IF NOT EXISTS idx_pbc_doc_actors_entry ON pbc_document_actors (entry_number);
CREATE INDEX IF NOT EXISTS idx_pbc_doc_actors_actor ON pbc_document_actors (actor_id);
"""

# Passive / clerical KV key cues — actors appearing solely in these fields are NOT active culprits.
_PASSIVE_KEY_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b(to|cc|bcc|recipient|attention|attn)\b", re.IGNORECASE),
    re.compile(
        r"\b(entered|keyed|processed|posted|paid|logged|recorded|filed|prepared|clerk|ap clerk|ar clerk)\b",
        re.IGNORECASE,
    ),
)

# Active evidentiary role rules ordered from most specific to most general.
_ROLE_KEY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "override_user",
        re.compile(
            r"\b(override|overridden|duplicate\s+override|hold\s+released|released\s+by|"
            r"exception\s+granted|bypass(?:ed)?\s+by|forced\s+by|waived\s+by)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "bank_beneficiary",
        re.compile(
            r"\b(bank\s+beneficiary|beneficiary|account\s+holder|iban\s+holder|"
            r"bank\s+(?:details|account)\s+(?:updated|changed|edited|owner|holder)|"
            r"bank[_ ]notice|remittance[_ ]account|remit\s+to|payee\s+account)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "registry_owner_or_director",
        re.compile(
            r"\b(beneficial\s+owner|sole\s+director|director|directors|shareholder|"
            r"registered\s+owner|managing\s+member|incorporator|owner|principal|ubo|officer)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "goods_receipt_signer",
        re.compile(
            r"\b(goods\s+receipt\s+signer|grn\s+signer|received\s+by|delivery\s+signed|"
            r"receipt\s+signed|signed\s+by|confirmed\s+receipt|stock\s+count\s+signed|"
            r"counted\s+by)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "payment_terms_setter",
        re.compile(
            r"\b(payment\s+terms\s+set|terms\s+set|terms\s+updated|terms\s+changed|"
            r"terms\s+approved|payment\s+terms\s+modified|expedited\s+terms)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "supplier_onboarder",
        re.compile(
            r"\b(supplier\s+onboard|vendor\s+onboard|onboarded\s+by|vendor\s+setup|"
            r"supplier\s+sponsor|sponsoring\s+manager|added\s+to\s+supplier\s+master)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "requester",
        re.compile(
            r"\b(requested\s+by|requester|requestor|requisitioner|initiated\s+by|"
            r"ordered\s+by|raised\s+by|purchaser|buyer)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "correspondence_author",
        re.compile(
            r"\b(from|author|sender|sent\s+by|written\s+by|memo\s+from|email\s+from)\b",
            re.IGNORECASE,
        ),
    ),
)

_ROLE_LINE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "override_user",
        re.compile(
            r"\b(override|overridden|duplicate\s+check|billing\s+hold|release(?:d)?\s+(?:the\s+)?hold|"
            r"control\s+exception|bypass(?:ed)?\s+(?:check|control|approval)|manual\s+release|"
            r"forced\s+posting)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "bank_beneficiary",
        re.compile(
            r"\b(bank\s+beneficiary|beneficiary|account\s+holder|bank\s+details\s+(?:changed|edited|updated|diverted)|"
            r"matches\s+employee\s+bank|employee\s+bank\s+account|divert(?:ed)?\s+to\s+account)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "registry_owner_or_director",
        re.compile(
            r"\b(beneficial\s+owner|company\s+registry|corporate\s+registry|sole\s+director|"
            r"director\s+of|shareholder|incorporator|controlling\s+interest|owns?\s+\d+%|\bubo\b)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "goods_receipt_signer",
        re.compile(
            r"\b(goods\s+receipt|grn\b|received\s+by|signed\s+(?:goods\s+)?receipt|"
            r"delivery\s+note\s+signed|stock\s+count\s+signed|signed\s+count\s+sheet)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "payment_terms_setter",
        re.compile(
            r"\b(payment\s+terms|set\s+terms|changed\s+terms|shortened\s+terms|"
            r"immediate\s+payment|net\s*[0-5]\b|same[- ]day\s+payment|expedite(?:d)?\s+payment)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "supplier_onboarder",
        re.compile(
            r"\b(supplier\s+onboard|vendor\s+onboard|onboarded\s+by|new\s+supplier\s+request|"
            r"added\s+(?:new\s+)?(?:supplier|vendor)|vendor\s+master\s+(?:setup|created))\b",
            re.IGNORECASE,
        ),
    ),
    (
        "requester",
        re.compile(
            r"\b(requested\s+by|requester|requestor|requisitioned\s+by|initiated\s+by|"
            r"ordered\s+by|raised\s+po\b|purchase\s+order\s+requested)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "correspondence_author",
        re.compile(
            r"^\s*(?:from|sender|author|memo\s+from|email\s+from)\s*:",
            re.IGNORECASE,
        ),
    ),
)

_STORES_LOG_CONFLICT_RE = re.compile(
    r"\b(no\s+stores\s+log|empty\s+stores\s+log|not\s+(?:found|recorded|logged)\s+in\s+stores|"
    r"stores\s+log\s*:\s*(?:none|empty|missing|no\s+entry)|no\s+delivery\s+record|"
    r"unmatched\s+to\s+stores|discrepancy\s+with\s+stores)\b",
    re.IGNORECASE,
)

_CORRESPONDENCE_DIRECTIVE_RE = re.compile(
    r"\b(bypass|override|skip\s+(?:the\s+)?check|immediately|same[- ]day|urgent\s+payment|"
    r"do\s+not\s+wait|release\s+(?:the\s+)?hold|go\s+ahead\s+and\s+pay|post\s+today|"
    r"expedite|waive)\b",
    re.IGNORECASE,
)

_ACTIVE_ROLES: frozenset[str] = frozenset(
    {
        "requester",
        "payment_terms_setter",
        "goods_receipt_signer",
        "registry_owner_or_director",
        "supplier_onboarder",
        "bank_beneficiary",
        "override_user",
        "correspondence_author",
    }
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


@dataclass(frozen=True, slots=True)
class _StaffRef:
    person_id: str
    employee_no: str
    name: str
    norm_name: str
    role_code: str
    short_name: str  # First + Last when name contains middle initial/name


@dataclass(frozen=True, slots=True)
class _PartyRef:
    party_id: str
    name: str
    norm_name: str
    kind: str  # "supplier" or "customer"


@dataclass(frozen=True, slots=True)
class _DisclosureRec:
    person_id: str | None
    employee_name: str
    supplier_id: str | None
    supplier_norm: str
    nature: str
    nature_norm: str


def _words(value: str | None) -> str:
    return _WORDS_RE.sub(" ", (value or "").lower()).strip()


def ensure_attribution_tables(conn: Connection[Any]) -> None:
    """Create dataset-local pbc_document_actors table and indexes if absent."""
    conn.execute(_ATTRIBUTION_DDL)


def _ensure_actor_suspects_base_columns(conn: Connection[Any]) -> None:
    """Add idempotent base-ledger tracking columns onto actor_suspects when absent."""
    conn.execute("ALTER TABLE actor_suspects ADD COLUMN IF NOT EXISTS base_score NUMERIC(10, 2)")
    conn.execute("ALTER TABLE actor_suspects ADD COLUMN IF NOT EXISTS base_preparer_trap BOOLEAN")
    conn.execute(
        """
        UPDATE actor_suspects
        SET base_score = COALESCE(base_score, score),
            base_preparer_trap = COALESCE(base_preparer_trap, preparer_trap_likely)
        WHERE base_score IS NULL OR base_preparer_trap IS NULL
        """
    )


def _load_staff_refs(conn: Connection[Any], tables: set[str]) -> list[_StaffRef]:
    if "staff" not in tables:
        return []
    rows = conn.execute(
        "SELECT person_id, employee_no, name, norm_name, role_code FROM staff ORDER BY person_id"
    ).fetchall()
    raw_refs: list[_StaffRef] = []
    short_counts: dict[str, int] = defaultdict(int)
    for pid, emp_no, name, norm_name, role_code in rows:
        name_str = str(name or "").strip()
        parts = _words(name_str).split()
        short = f"{parts[0]} {parts[-1]}" if len(parts) >= 3 else ""
        if short:
            short_counts[short] += 1
        raw_refs.append(
            _StaffRef(
                person_id=str(pid),
                employee_no=str(emp_no or "").strip(),
                name=name_str,
                norm_name=_words(str(norm_name or name_str)),
                role_code=str(role_code or "staff"),
                short_name=short,
            )
        )
    # Keep short_name only when unique across staff to prevent false matches.
    return [
        _StaffRef(
            person_id=r.person_id,
            employee_no=r.employee_no,
            name=r.name,
            norm_name=r.norm_name,
            role_code=r.role_code,
            short_name=r.short_name if (r.short_name and short_counts[r.short_name] == 1) else "",
        )
        for r in raw_refs
    ]


def _load_party_refs(conn: Connection[Any], tables: set[str]) -> list[_PartyRef]:
    parties: list[_PartyRef] = []
    if "suppliers" in tables:
        for sid, name, norm_name in conn.execute(
            "SELECT supplier_id, name, norm_name FROM suppliers ORDER BY supplier_id"
        ):
            parties.append(
                _PartyRef(
                    party_id=str(sid),
                    name=str(name or ""),
                    norm_name=str(norm_name or norm_entity_name(str(name or ""))),
                    kind="supplier",
                )
            )
    if "customers" in tables:
        for cid, name, norm_name in conn.execute(
            "SELECT customer_id, name, norm_name FROM customers ORDER BY customer_id"
        ):
            parties.append(
                _PartyRef(
                    party_id=str(cid),
                    name=str(name or ""),
                    norm_name=str(norm_name or norm_entity_name(str(name or ""))),
                    kind="customer",
                )
            )
    return parties


@dataclass(frozen=True, slots=True)
class _StaffMatcher:
    by_pid: dict[str, _StaffRef]
    by_name: dict[str, _StaffRef]
    by_emp: dict[str, _StaffRef]
    fast_norm_re: re.Pattern[str] | None
    emp_ctx_re: dict[str, tuple[re.Pattern[str], re.Pattern[str] | None]]


_MATCHER_CACHE: dict[int, _StaffMatcher] = {}


def _get_staff_matcher(staff_refs: Sequence[_StaffRef]) -> _StaffMatcher:
    cache_key = id(staff_refs)
    cached = _MATCHER_CACHE.get(cache_key)
    if cached is not None:
        return cached

    by_pid: dict[str, _StaffRef] = {}
    by_name: dict[str, _StaffRef] = {}
    by_emp: dict[str, _StaffRef] = {}
    emp_ctx_re: dict[str, tuple[re.Pattern[str], re.Pattern[str] | None]] = {}
    alternates: list[str] = [r"p\s+\d+"]

    for ref in staff_refs:
        pid_norm = _words(ref.person_id)
        if pid_norm:
            by_pid[pid_norm] = ref
        if ref.norm_name:
            by_name[ref.norm_name] = ref
            alternates.append(re.escape(ref.norm_name))
        if ref.short_name:
            by_name[ref.short_name] = ref
            alternates.append(re.escape(ref.short_name))
        if ref.employee_no:
            emp_low = ref.employee_no.lower()
            emp_norm = _words(emp_low)
            by_emp[emp_norm] = ref
            if emp_norm:
                alternates.append(re.escape(emp_norm))
            emp_esc = re.escape(emp_low)
            ctx_pat = re.compile(rf"(?:emp(?:loyee)?|staff|id|sr|#|\()\s*[:#-]?\s*{emp_esc}\b")
            bare_pat = (
                re.compile(rf"(?<![0-9$.\-/]){emp_esc}(?![0-9.])")
                if len(emp_low) >= 5
                else None
            )
            emp_ctx_re[ref.person_id] = (ctx_pat, bare_pat)

    # Sort longest phrases first so full norm_name matches before short_name
    dedup_alts = sorted(set(alternates), key=len, reverse=True)
    fast_norm_re = re.compile(rf"\b(?:{'|'.join(dedup_alts)})\b") if dedup_alts else None
    matcher = _StaffMatcher(
        by_pid=by_pid,
        by_name=by_name,
        by_emp=by_emp,
        fast_norm_re=fast_norm_re,
        emp_ctx_re=emp_ctx_re,
    )
    if len(_MATCHER_CACHE) > 16:
        _MATCHER_CACHE.clear()
    _MATCHER_CACHE[cache_key] = matcher
    return matcher


def _match_staff_in_text(
    text: str,
    staff_refs: Sequence[_StaffRef],
    *,
    allow_bare_emp_no: bool = False,
) -> list[_StaffRef]:
    """Find all known staff members referenced in a snippet by person_id, employee_no, or name."""
    if not text or not staff_refs:
        return []
    matcher = _get_staff_matcher(staff_refs)
    if matcher.fast_norm_re is None:
        return []

    norm = _words(text)
    if not norm:
        return []

    candidate_hits = {m.group(0) for m in matcher.fast_norm_re.finditer(norm)}
    if not candidate_hits:
        return []

    lower = text.lower()
    pid_hits = {_words(m.group(0)) for m in _PERSON_ID_RE.finditer(lower)}
    found_by_pid: dict[str, _StaffRef] = {}

    for tok in candidate_hits:
        if tok in pid_hits and tok in matcher.by_pid:
            ref = matcher.by_pid[tok]
            found_by_pid[ref.person_id] = ref
        if tok in matcher.by_name:
            ref = matcher.by_name[tok]
            found_by_pid[ref.person_id] = ref
        if tok in matcher.by_emp:
            ref = matcher.by_emp[tok]
            emp_low = ref.employee_no.lower()
            ctx_pat, bare_pat = matcher.emp_ctx_re[ref.person_id]
            if (
                (allow_bare_emp_no and lower.strip() == emp_low)
                or ctx_pat.search(lower)
                or (bare_pat is not None and bare_pat.search(lower))
            ):
                found_by_pid[ref.person_id] = ref

    if not found_by_pid:
        return []
    return [ref for ref in staff_refs if ref.person_id in found_by_pid]


def _match_parties_in_text(text: str, party_refs: Sequence[_PartyRef]) -> list[_PartyRef]:
    if not text or not party_refs:
        return []
    lower = text.lower()
    norm = f" {norm_entity_name(text)} "
    matched: list[_PartyRef] = []
    seen: set[str] = set()
    for pref in party_refs:
        if pref.party_id not in seen and (
            pref.party_id.lower() in lower
            or (pref.norm_name and len(pref.norm_name) >= 3 and f" {pref.norm_name} " in norm)
        ):
            seen.add(pref.party_id)
            matched.append(pref)
    return matched


def _classify_key_role(key: str) -> tuple[str | None, bool]:
    """Map a KV or table column label to (evidentiary_role, is_active_culpability)."""
    cleaned = key.strip()
    if not cleaned:
        return None, False
    for role, pattern in _ROLE_KEY_PATTERNS:
        if pattern.search(cleaned):
            return role, True
    for passive_pat in _PASSIVE_KEY_PATTERNS:
        if passive_pat.search(cleaned):
            return "clerical_mention", False
    return None, False


def _classify_line_roles(line: str, *, full_text: str) -> tuple[list[str], bool]:
    """Identify evidentiary roles for a line of text. Returns (roles, is_passive_line)."""
    stripped = line.strip()
    if not stripped:
        return [], False

    # Check structured `Key: Value` prefix first so `To: Evan Clerk` or `Entered by: Evan Clerk`
    # is never misattributed to a document-wide cue.
    if ":" in stripped:
        prefix, _ = stripped.split(":", 1)
        if len(prefix) <= 48:
            key_role, is_active = _classify_key_role(prefix)
            if key_role is not None:
                if is_active:
                    roles = [key_role]
                    if key_role == "correspondence_author" and _ROLE_LINE_PATTERNS[0][1].search(
                        full_text
                    ):
                        roles.append("override_user")
                    return roles, False
                return ["clerical_mention"], True

    matched_roles: list[str] = []
    for role, pattern in _ROLE_LINE_PATTERNS:
        if pattern.search(stripped):
            matched_roles.append(role)
    if matched_roles:
        return matched_roles, False

    for passive_pat in _PASSIVE_KEY_PATTERNS:
        if passive_pat.search(stripped):
            return ["clerical_mention"], True
    return [], False


def _truncate_excerpt(text: str, limit: int = 240) -> str:
    compact = " ".join(text.split())
    if len(compact) <= limit:
        return compact
    return compact[: limit - 3] + "..."


def _flatten_kv_entries(kv: Any) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    if not isinstance(kv, dict):
        return out
    for k, v in kv.items():
        key_str = str(k).strip()
        if isinstance(v, list):
            for item in v:
                if isinstance(item, dict):
                    parts = " ".join(str(iv) for iv in item.values() if iv)
                    if parts:
                        out.append((key_str, parts))
                elif item is not None:
                    out.append((key_str, str(item)))
        elif isinstance(v, dict):
            parts = " ".join(f"{sk}: {sv}" for sk, sv in v.items() if sv)
            if parts:
                out.append((key_str, parts))
        elif v is not None:
            out.append((key_str, str(v)))
    return out


def _extract_single_document_actors(
    *,
    filename: str,
    kv_json: Any,
    tables_json: Any,
    raw_text: str,
    staff_refs: Sequence[_StaffRef],
    party_refs: Sequence[_PartyRef],
    fallback_party: tuple[str | None, str | None],
) -> tuple[
    str | None,
    str | None,
    list[tuple[str, str, tuple[_StaffRef, bool, str, dict[str, Any]]]],
]:
    """Scan one PBC document and return (primary_cp_id, primary_cp_name, actor_role_items)."""
    fn_str = str(filename or "")
    text_str = str(raw_text or "")
    kv_pairs = _flatten_kv_entries(kv_json)
    table_list = tables_json if isinstance(tables_json, list) else []

    combined_text = "\n".join([fn_str, *(f"{k}: {v}" for k, v in kv_pairs), text_str])
    matched_parties = _match_parties_in_text(combined_text, party_refs)
    primary_cp_id: str | None = None
    primary_cp_name: str | None = None
    if matched_parties:
        primary_cp_id = matched_parties[0].party_id
        primary_cp_name = matched_parties[0].name
    else:
        primary_cp_id, primary_cp_name = fallback_party
    if not primary_cp_name:
        for k, v in kv_pairs:
            if (
                _words(k) in {"supplier", "vendor", "company", "counterparty", "customer", "payee"}
                and v.strip()
            ):
                primary_cp_name = v.strip()
                break

    stores_log_conflict = bool(_STORES_LOG_CONFLICT_RE.search(combined_text))
    correspondence_directive = bool(_CORRESPONDENCE_DIRECTIVE_RE.search(combined_text))

    extracted: dict[tuple[str, str], tuple[_StaffRef, bool, str, dict[str, Any]]] = {}

    def _record(
        ref: _StaffRef,
        role: str,
        is_active: bool,
        excerpt: str,
        extra: dict[str, Any] | None = None,
    ) -> None:
        key = (ref.person_id, role)
        details: dict[str, Any] = {
            "filename": fn_str,
            "counterparties": [
                {"id": p.party_id, "name": p.name, "kind": p.kind} for p in matched_parties
            ],
        }
        if role == "goods_receipt_signer" and stores_log_conflict:
            details["stores_log_conflict"] = True
        if role == "correspondence_author" and correspondence_directive:
            details["contains_override_directive"] = True
        if extra:
            details.update(extra)
        if key not in extracted or (is_active and not extracted[key][1]):
            extracted[key] = (ref, is_active, _truncate_excerpt(excerpt), details)

    # 1. Scan structured KV pairs (highest precision).
    for k, v in kv_pairs:
        staff_hits = _match_staff_in_text(v, staff_refs, allow_bare_emp_no=True)
        if not staff_hits:
            continue
        role, is_active = _classify_key_role(k)
        excerpt = f"{k}: {v}"
        if role is None:
            line_roles, is_passive = _classify_line_roles(excerpt, full_text=combined_text)
            if line_roles:
                for lr in line_roles:
                    for ref in staff_hits:
                        _record(ref, lr, (lr in _ACTIVE_ROLES) and not is_passive, excerpt)
            else:
                for ref in staff_hits:
                    _record(ref, "document_mention", False, excerpt)
        else:
            for ref in staff_hits:
                eff_active = is_active
                eff_role = role
                if (
                    role == "override_user"
                    and ref.role_code.lower() in {"ap", "ar"}
                    and re.search(r"duplicate\s+check|billing\s+release|release\s+hold", k, re.IGNORECASE)
                ):
                    eff_active = False
                    eff_role = "clerical_mention"
                _record(ref, eff_role, eff_active, excerpt)

    # 2. Scan structured tables (CSV / HTML / PDF tables).
    for tbl in table_list:
        if not isinstance(tbl, dict):
            continue
        rows = tbl.get("rows")
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            row_summary = " | ".join(f"{rk}={rv}" for rk, rv in row.items() if rv)
            row_cp_name = primary_cp_name
            for rk, rv in row.items():
                if (
                    _words(str(rk)) in {"company", "supplier", "vendor", "counterparty", "entity"}
                    and str(rv).strip()
                ):
                    row_cp_name = str(rv).strip()
                    break
            for rk, rv in row.items():
                cell = str(rv or "").strip()
                if not cell:
                    continue
                staff_hits = _match_staff_in_text(cell, staff_refs, allow_bare_emp_no=True)
                if not staff_hits:
                    continue
                role, is_active = _classify_key_role(str(rk))
                if role is None:
                    role_context = " ".join(
                        str(sv)
                        for sk, sv in row.items()
                        if _words(str(sk)) in {"role", "action", "event", "capacity", "position", "type", "field"}
                    )
                    if role_context:
                        rc_low = role_context.lower()
                        if any(k in rc_low for k in ("dup_check", "release_hold", "approval")):
                            role, is_active = "clerical_mention", False
                        elif "bank_notice" in rc_low:
                            role, is_active = "bank_beneficiary", True
                        elif "record" in rc_low and "created" in row_summary.lower():
                            role, is_active = "override_user", True
                        else:
                            role, is_active = _classify_key_role(role_context)
                if role is None:
                    role, is_active = "document_mention", False
                for ref in staff_hits:
                    _record(
                        ref,
                        role,
                        is_active,
                        f"{rk}: {cell} ({row_summary})",
                        extra={"table_counterparty": row_cp_name} if row_cp_name else None,
                    )

    # 3. Scan raw_text line by line.
    lines = [ln.strip() for ln in text_str.splitlines() if ln.strip()]
    for idx, line in enumerate(lines):
        staff_hits = _match_staff_in_text(line, staff_refs)
        if not staff_hits:
            continue
        line_roles, is_passive = _classify_line_roles(line, full_text=combined_text)
        if not line_roles and idx > 0 and len(lines[idx - 1]) <= 48:
            prev_role, prev_active = _classify_key_role(lines[idx - 1])
            if prev_role is not None:
                line_roles = [prev_role]
                is_passive = not prev_active
        if not line_roles:
            neighbor_text = " ".join(lines[max(0, idx - 1) : min(len(lines), idx + 2)])
            n_roles, n_passive = _classify_line_roles(neighbor_text, full_text=combined_text)
            if n_roles and not n_passive:
                line_roles = [r for r in n_roles if r != "correspondence_author"]
        if line_roles:
            for role in line_roles:
                is_active = (role in _ACTIVE_ROLES) and not is_passive
                for ref in staff_hits:
                    _record(ref, role, is_active, line)
        else:
            for ref in staff_hits:
                _record(ref, "document_mention", False, line)

    actors_with_specific = {aid for (aid, role) in extracted if role != "document_mention"}
    final_items = [
        (aid, role, val)
        for (aid, role), val in extracted.items()
        if not (role == "document_mention" and aid in actors_with_specific)
    ]
    return primary_cp_id, primary_cp_name, sorted(final_items)


def extract_pbc_document_actors(
    conn: Connection[Any],
    schema_name: str,
    *,
    document_ids: Sequence[str] | None = None,
) -> int:
    """Scan granted pbc_documents against staff, suppliers, customers & cues into pbc_document_actors."""
    tables = db.existing_tables(conn, schema_name)
    if "pbc_documents" not in tables:
        return 0
    db.set_search_path(conn, schema_name)
    ensure_attribution_tables(conn)

    # Clean up any orphaned actor links if pbc_documents rows were removed/truncated.
    conn.execute(
        """
        DELETE FROM pbc_document_actors
        WHERE document_id NOT IN (SELECT document_id FROM pbc_documents)
        """
    )

    staff_refs = _load_staff_refs(conn, tables)
    party_refs = _load_party_refs(conn, tables)

    if document_ids is not None:
        target_ids = [str(d) for d in document_ids if str(d).strip()]
        if not target_ids:
            return 0
        doc_rows = conn.execute(
            """
            SELECT document_id, entry_number, filename, kv_json, tables_json, raw_text
            FROM pbc_documents
            WHERE document_id = ANY(%s)
            ORDER BY document_id
            """,
            (target_ids,),
        ).fetchall()
    else:
        doc_rows = conn.execute(
            """
            SELECT document_id, entry_number, filename, kv_json, tables_json, raw_text
            FROM pbc_documents
            ORDER BY document_id
            """
        ).fetchall()

    if not doc_rows:
        return 0

    entry_nos = sorted({str(r[1]) for r in doc_rows if r[1]})
    entry_parties: dict[str, tuple[str | None, str | None]] = {}
    if entry_nos and "journal_entries" in tables:
        for en, sup_id, cust_id, ext_party in conn.execute(
            """
            SELECT entry_number, matched_supplier_id, matched_customer_id, extracted_party
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (entry_nos,),
        ):
            cp_id = sup_id or cust_id
            entry_parties[str(en)] = (
                str(cp_id) if cp_id else None,
                str(ext_party) if ext_party else None,
            )

    inserted = 0
    scanned_ids = [str(r[0]) for r in doc_rows]
    conn.execute(
        "DELETE FROM pbc_document_actors WHERE document_id = ANY(%s)",
        (scanned_ids,),
    )

    rows_to_copy: list[tuple[Any, ...]] = []
    for doc_id, entry_no, filename, kv_json, tables_json, raw_text in doc_rows:
        doc_id_str = str(doc_id)
        entry_str = str(entry_no or "")
        primary_cp_id, primary_cp_name, final_items = _extract_single_document_actors(
            filename=str(filename or ""),
            kv_json=kv_json,
            tables_json=tables_json,
            raw_text=str(raw_text or ""),
            staff_refs=staff_refs,
            party_refs=party_refs,
            fallback_party=entry_parties.get(entry_str, (None, None)),
        )
        for aid, role, (ref, is_active, excerpt, details) in final_items:
            cp_name = details.get("table_counterparty") or primary_cp_name
            rows_to_copy.append((
                doc_id_str,
                entry_str,
                aid,
                ref.name,
                role,
                excerpt,
                is_active,
                primary_cp_id,
                cp_name,
                json.dumps(details),
            ))

    # Cross-document forensic linkers across all granted PBC documents:
    # 1. Employee bank accounts (bank_change_history + personnel_file) & household contacts
    # 2. Expense receipt total vs claim_form total mismatch
    # 3. Phantom goods receipt (Category=goods/equipment with Stores log entry=None recorded) -> PO requester
    all_docs = conn.execute(
        "SELECT document_id, entry_number, filename, raw_text FROM pbc_documents ORDER BY document_id"
    ).fetchall()
    staff_by_pid = {s.person_id: s for s in staff_refs}
    acct_owners: dict[str, tuple[_StaffRef, str]] = {}
    household_to_staff: dict[str, tuple[_StaffRef, str]] = {}
    home_addr_to_staff: dict[str, tuple[_StaffRef, str]] = {}
    docs_by_entry: dict[str, list[tuple[str, str, str]]] = defaultdict(list)

    for did, en, fn, txt in all_docs:
        fn_s = str(fn or "")
        txt_s = str(txt or "")
        en_s = str(en or "")
        docs_by_entry[en_s].append((str(did), fn_s, txt_s))
        fn_low = fn_s.lower()
        if fn_low.startswith(("bank_change_history-", "personnel_file-")):
            m_pid = _PERSON_ID_RE.search(fn_s) or _PERSON_ID_RE.search(txt_s)
            owner = staff_by_pid.get(m_pid.group(0).lower()) if m_pid else None
            if owner is not None:
                for acct in set(re.findall(r"\bACCT-\d+\b", txt_s)):
                    acct_owners[acct] = (owner, fn_s)
                if fn_low.startswith("personnel_file-"):
                    m_home = re.search(r"Home\s+address\s*\n\s*([^\n]+)", txt_s, re.IGNORECASE)
                    if m_home:
                        h_norm = re.sub(r"\s+", " ", m_home.group(1)).strip().lower()
                        if len(h_norm) >= 10:
                            home_addr_to_staff[h_norm] = (owner, fn_s)
                    if "Emergency contacts and household" in txt_s:
                        hh_sec = txt_s.split("Emergency contacts and household", 1)[1].split("HR actions", 1)[0]
                        for nm in re.findall(r"\b([A-Z][a-z]+ [A-Z]\. [A-Z][a-z]+)\b", hh_sec):
                            if nm.lower() != owner.name.lower():
                                household_to_staff[nm.lower()] = (owner, fn_s)

    seen_cross: set[tuple[str, str, str, str]] = set()
    for en_s, edocs in docs_by_entry.items():
        if en_s not in entry_parties and document_ids is not None:
            continue
        cp_id, cp_name = entry_parties.get(en_s, (None, None))
        claim_doc_id: str | None = None
        claim_total: float | None = None
        claimant_ref: _StaffRef | None = None
        rcpt_sum = 0.0
        rcpt_cnt = 0

        for did, fn_s, txt_s in edocs:
            fn_low = fn_s.lower()
            # Check cross-document ACCT ownership on wires, payments, and payroll
            if fn_low.startswith(("wire_instruction", "payment_instruction", "payee_setup", "bank_statement")):
                for acct in set(re.findall(r"\bACCT-\d+\b", txt_s)):
                    if acct in acct_owners:
                        owner, src_fn = acct_owners[acct]
                        # Only flag when payment counterparty/employee differs from the account owner
                        if owner.person_id.lower() not in txt_s.lower() and owner.name.lower() not in txt_s.lower():
                            ckey = (did, en_s, owner.person_id, "bank_beneficiary")
                            if ckey not in seen_cross:
                                seen_cross.add(ckey)
                                rows_to_copy.append((
                                    did, en_s, owner.person_id, owner.name, "bank_beneficiary",
                                    f"Account {acct} belongs to {owner.name} ({src_fn}) but paid under {cp_name or en_s}.",
                                    True, cp_id, cp_name,
                                    json.dumps({"filename": fn_s, "matched_account": acct, "source_doc": src_fn}),
                                ))
            # Check household contact ownership on registry_extract or account_holder/payee_setup
            if fn_low.startswith(("registry_extract", "account_holder", "payee_setup")) and household_to_staff:
                for nm in set(re.findall(r"\b([A-Z][a-z]+ [A-Z]\. [A-Z][a-z]+)\b", txt_s)):
                    if nm.lower() in household_to_staff:
                        owner, src_fn = household_to_staff[nm.lower()]
                        if owner.person_id.lower() not in txt_s.lower() and owner.name.lower() not in txt_s.lower():
                            role = "registry_owner_or_director" if fn_low.startswith("registry_extract") else "bank_beneficiary"
                            ckey = (did, en_s, owner.person_id, role)
                            if ckey not in seen_cross:
                                seen_cross.add(ckey)
                                rows_to_copy.append((
                                    did, en_s, owner.person_id, owner.name, role,
                                    f"Household contact {nm} of {owner.name} ({src_fn}) appears on {fn_s}.",
                                    True, cp_id, cp_name,
                                    json.dumps({"filename": fn_s, "household_contact": nm, "source_doc": src_fn}),
                                ))
            # Check staff Home address keyed as Payee / Holder address on off-master wire or vendor
            if fn_low.startswith(("payee_setup", "account_holder")) and home_addr_to_staff:
                m_pa = re.search(r"(?:Address\s+as\s+keyed|Holder\s+address)\s*\n\s*([^\n]+)", txt_s, re.IGNORECASE)
                if m_pa:
                    pa_norm = re.sub(r"\s+", " ", m_pa.group(1)).strip().lower()
                    if pa_norm in home_addr_to_staff:
                        owner, src_fn = home_addr_to_staff[pa_norm]
                        ckey = (did, en_s, owner.person_id, "bank_beneficiary")
                        if ckey not in seen_cross:
                            seen_cross.add(ckey)
                            rows_to_copy.append((
                                did, en_s, owner.person_id, owner.name, "bank_beneficiary",
                                f"Payee address {m_pa.group(1).strip()!r} on {fn_s} matches Home address of {owner.name} ({src_fn}).",
                                True, cp_id, cp_name,
                                json.dumps({"filename": fn_s, "matched_home_address": m_pa.group(1).strip(), "source_doc": src_fn}),
                            ))
            # Check forged approval in entry_change_history (Changed by p-A | New value=approved as p-B where A != B)
            if fn_low.startswith("entry_change_history"):
                for line in txt_s.splitlines():
                    m_by = re.search(r"Changed\s+by=[^\(|]*\((p-\d+)\)", line, re.IGNORECASE)
                    m_as = re.search(r"approved\s+as\s+(p-\d+)", line, re.IGNORECASE)
                    if m_by and m_as and m_by.group(1).lower() != m_as.group(1).lower():
                        forger = staff_by_pid.get(m_by.group(1).lower())
                        if forger is not None:
                            ckey = (did, en_s, forger.person_id, "override_user")
                            if ckey not in seen_cross:
                                seen_cross.add(ckey)
                                rows_to_copy.append((
                                    did, en_s, forger.person_id, forger.name, "override_user",
                                    f"Forged approval: {forger.name} ({forger.person_id}) recorded 'approved as {m_as.group(1)}' on {en_s}.",
                                    True, cp_id, cp_name,
                                    json.dumps({"filename": fn_s, "forged_as": m_as.group(1)}),
                                ))
            # Track claim_form vs expense_receipts
            if fn_low.startswith("claim_form"):
                claim_doc_id = did
                m_tot = re.search(r"Total\s+claimed\s+USD\s+([0-9,]+\.[0-9]{2})", txt_s, re.IGNORECASE)
                if m_tot:
                    claim_total = float(m_tot.group(1).replace(",", ""))
                m_pid = _PERSON_ID_RE.search(txt_s)
                if m_pid:
                    claimant_ref = staff_by_pid.get(m_pid.group(0).lower())
            elif fn_low.startswith("expense_receipt"):
                m_rt = re.findall(r"Total\s+USD\s+([0-9,]+\.[0-9]{2})", txt_s, re.IGNORECASE)
                if m_rt:
                    rcpt_sum += float(m_rt[-1].replace(",", ""))
                    rcpt_cnt += 1

        if claim_doc_id and claim_total is not None and claimant_ref is not None and rcpt_cnt >= 1:
            diff = round(claim_total - rcpt_sum, 2)
            if diff > 1.0:
                ckey = (claim_doc_id, en_s, claimant_ref.person_id, "override_user")
                if ckey not in seen_cross:
                    seen_cross.add(ckey)
                    rows_to_copy.append((
                        claim_doc_id, en_s, claimant_ref.person_id, claimant_ref.name, "override_user",
                        f"Expense claim total USD {claim_total:,.2f} exceeds {rcpt_cnt} attached receipts (USD {rcpt_sum:,.2f}) by USD {diff:,.2f}.",
                        True, cp_id, cp_name,
                        json.dumps({"receipt_inflation_usd": diff, "claim_total": claim_total, "receipt_sum": rcpt_sum}),
                    ))

    if rows_to_copy:
        with conn.cursor() as cur:
            inserted = db.stream_copy_rows(
                cur,
                "pbc_document_actors",
                (
                    "document_id",
                    "entry_number",
                    "actor_id",
                    "actor_name",
                    "evidentiary_role",
                    "evidence_excerpt",
                    "is_active_culpability",
                    "counterparty_id",
                    "counterparty_name",
                    "details_json",
                ),
                rows_to_copy,
            )

    return inserted


def _load_disclosures(
    conn: Connection[Any],
    tables: set[str],
    staff_by_pid: dict[str, _StaffRef],
) -> dict[str, list[_DisclosureRec]]:
    out: dict[str, list[_DisclosureRec]] = defaultdict(list)
    if "disclosures" not in tables:
        return out
    name_to_pid = {s.norm_name: s.person_id for s in staff_by_pid.values() if s.norm_name}
    for pid, emp_name, sup_name, sup_id, nature in conn.execute(
        "SELECT person_id, employee_name, supplier_name, supplier_id, nature FROM disclosures"
    ):
        resolved_pid = str(pid).strip() if pid and str(pid).strip() in staff_by_pid else None
        if not resolved_pid and emp_name:
            resolved_pid = name_to_pid.get(_words(str(emp_name)))
        if not resolved_pid:
            continue
        sid = str(sup_id).strip() if sup_id and str(sup_id).strip() not in {"", "-"} else None
        snorm = norm_entity_name(str(sup_name or ""))
        nat = str(nature or "")
        out[resolved_pid].append(
            _DisclosureRec(
                person_id=resolved_pid,
                employee_name=str(emp_name or ""),
                supplier_id=sid,
                supplier_norm=snorm,
                nature=nat,
                nature_norm=norm_entity_name(nat),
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


def _load_board_resolutions(conn: Connection[Any], tables: set[str]) -> list[tuple[str, str, str]]:
    if "company_documents" not in tables:
        return []
    return [
        (str(path), str(title or ""), str(raw_text or "").lower())
        for path, title, raw_text in conn.execute(
            """
            SELECT doc_path, title, raw_text
            FROM company_documents
            WHERE doc_kind = 'board_resolution'
            """
        )
    ]


def _pg_text_array(values: Sequence[str]) -> str:
    escaped = [v.replace("\\", "\\\\").replace('"', '\\"') for v in values]
    return "{" + ",".join(f'"{v}"' for v in escaped) + "}"


def recompute_suspect_attribution(
    conn: Connection[Any],
    schema_name: str,
    *,
    config: dict[str, Any] | None = None,
) -> None:
    """Re-attribute blame and compute Evidentiary Confidence Tiers on actor_suspects idempotently."""
    tables = db.existing_tables(conn, schema_name)
    if "actor_suspects" not in tables or "staff" not in tables:
        return
    db.set_search_path(conn, schema_name)
    _ensure_actor_suspects_base_columns(conn)

    if config is None:
        config = dict(DEFAULT_CONFIG)
        if "rule_config" in tables:
            for k, v in conn.execute("SELECT key, value_json FROM rule_config"):
                config[str(k)] = v

    trap_damping = float(config.get("preparer_trap_damping", DEFAULT_CONFIG["preparer_trap_damping"]))
    staff_refs = _load_staff_refs(conn, tables)
    staff_by_pid = {s.person_id: s for s in staff_refs}
    disclosures_by_pid = _load_disclosures(conn, tables, staff_by_pid)
    board_resolutions = _load_board_resolutions(conn, tables)

    # Load granted PBC document links (only joining against existing pbc_documents!).
    pbc_links_by_actor: dict[str, list[dict[str, Any]]] = defaultdict(list)
    pbc_docs_by_entry: dict[str, set[str]] = defaultdict(set)
    if "pbc_documents" in tables:
        for doc_id, entry_no in conn.execute("SELECT document_id, entry_number FROM pbc_documents"):
            if entry_no:
                pbc_docs_by_entry[str(entry_no)].add(str(doc_id))

    if "pbc_document_actors" in tables and "pbc_documents" in tables:
        rows = conn.execute(
            """
            SELECT a.document_id, a.entry_number, a.actor_id, a.evidentiary_role,
                   a.is_active_culpability, a.counterparty_id, a.counterparty_name,
                   a.evidence_excerpt
            FROM pbc_document_actors a
            JOIN pbc_documents d ON d.document_id = a.document_id
            WHERE a.actor_id IS NOT NULL
            """
        ).fetchall()
        for doc_id, en, aid, role, is_active, cp_id, cp_name, excerpt in rows:
            pid = str(aid)
            if pid not in staff_by_pid:
                continue
            pbc_links_by_actor[pid].append(
                {
                    "document_id": str(doc_id),
                    "entry_number": str(en or ""),
                    "evidentiary_role": str(role),
                    "is_active_culpability": bool(is_active),
                    "counterparty_id": str(cp_id) if cp_id else None,
                    "counterparty_name": str(cp_name) if cp_name else None,
                    "evidence_excerpt": str(excerpt or ""),
                }
            )

    # If no granted PBC documents exist at all, keep pure Stage 2/Ticket 05 ledger scores untouched!
    if not pbc_docs_by_entry:
        return

    # Load entry risk info for entries involved in PBC or actor_suspects.
    entry_scores: dict[str, tuple[float, bool, tuple[str, ...]]] = {}
    if "entry_risk_scores" in tables:
        for en, final_score, is_resolved, rule_codes in conn.execute(
            "SELECT entry_number, final_score, is_resolved, rule_codes FROM entry_risk_scores"
        ):
            entry_scores[str(en)] = (
                float(final_score),
                bool(is_resolved),
                tuple(rule_codes or ()),
            )

    # Load entry metadata (preparer, approver, counterparty) for scored or PBC-linked entries.
    relevant_entries = sorted(set(entry_scores.keys()) | set(pbc_docs_by_entry.keys()))
    entry_meta: dict[str, dict[str, Any]] = {}
    if relevant_entries and "journal_entries" in tables:
        for en, prep_id, app_id, sup_id, cust_id, ext_party, emp_no, sr_no in conn.execute(
            """
            SELECT entry_number, preparer_id, approver_id,
                   matched_supplier_id, matched_customer_id, extracted_party,
                   extracted_emp_no, extracted_sr_no
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (relevant_entries,),
        ):
            entry_meta[str(en)] = {
                "preparer_id": str(prep_id) if prep_id else None,
                "approver_id": str(app_id) if app_id else None,
                "counterparty_id": str(sup_id or cust_id) if (sup_id or cust_id) else None,
                "counterparty_name": str(ext_party) if ext_party else None,
                "emp_no": str(emp_no) if emp_no else None,
                "sr_no": str(sr_no) if sr_no else None,
            }

    # Count independent Company Records / control findings per actor for TIER_2_CORROBORATED.
    company_record_sources_by_actor: dict[str, set[str]] = defaultdict(set)
    if "findings" in tables:
        for code, severity, en, aid, rec_ref in conn.execute(
            "SELECT code, severity, entry_number, actor_id, record_ref FROM findings"
        ):
            if str(severity) == "INFO" or str(code) == "DECLARED_INTEREST":
                continue
            target_pids: set[str] = set()
            if aid and str(aid) in staff_by_pid:
                target_pids.add(str(aid))
            elif en and str(en) in entry_meta:
                m = entry_meta[str(en)]
                if m["approver_id"] in staff_by_pid:
                    target_pids.add(m["approver_id"])
                if m["preparer_id"] in staff_by_pid:
                    target_pids.add(m["preparer_id"])
            for pid in target_pids:
                src = str(rec_ref) if rec_ref else f"control:{code}"
                company_record_sources_by_actor[pid].add(src)
    # Also note company_documents whose subject_ids explicitly reference an actor.
    if "company_documents" in tables:
        for doc_path, doc_kind, subj_ids in conn.execute(
            "SELECT doc_path, doc_kind, subject_ids FROM company_documents WHERE subject_ids IS NOT NULL"
        ):
            if str(doc_kind) == "board_resolution":
                continue
            for token in str(subj_ids).split("|"):
                t = token.strip()
                if t in staff_by_pid:
                    company_record_sources_by_actor[t].add(f"doc:{doc_path}")

    # Load existing actor_suspects rows.
    existing_suspects: dict[str, dict[str, Any]] = {}
    for row in conn.execute(
        """
        SELECT actor_id, name, role_code, base_score, base_preparer_trap,
               declared_interest, flagged_entries_count, total_ledger_entries,
               distinct_counterparties, top_counterparty, top_counterparty_share,
               distinct_rules, sample_entries
        FROM actor_suspects
        """
    ).fetchall():
        existing_suspects[str(row[0])] = {
            "actor_id": str(row[0]),
            "name": str(row[1]),
            "role_code": row[2],
            "base_score": float(row[3] or 0.0),
            "base_preparer_trap": bool(row[4]),
            "declared_interest": bool(row[5]),
            "flagged_entries_count": int(row[6] or 0),
            "total_ledger_entries": int(row[7] or 0),
            "distinct_counterparties": int(row[8] or 0),
            "top_counterparty": row[9],
            "top_counterparty_share": float(row[10] or 0.0),
            "distinct_rules": list(row[11] or ()),
            "sample_entries": list(row[12] or ()),
        }

    # Determine which active PBC links are unexonerated vs exonerated, and map re-attributed entries.
    unexonerated_active_by_actor: dict[str, list[dict[str, Any]]] = defaultdict(list)
    exonerated_active_by_actor: dict[str, list[dict[str, Any]]] = defaultdict(list)
    reattributed_entries: dict[str, set[str]] = defaultdict(set)

    for pid, links in pbc_links_by_actor.items():
        actor_discs = disclosures_by_pid.get(pid, ())
        for link in links:
            if not link["is_active_culpability"]:
                continue
            en = link["entry_number"]
            sc_info = entry_scores.get(en)
            is_resolved = sc_info[1] if sc_info else False
            cp_id = link["counterparty_id"] or (entry_meta.get(en, {}).get("counterparty_id"))
            cp_name = link["counterparty_name"] or (entry_meta.get(en, {}).get("counterparty_name"))
            role = link["evidentiary_role"]

            # Check blocking exonerations for this active link.
            blocked = False
            if is_resolved or role in _DISCLOSURE_COVERED_ROLES and _disclosure_covers_party(
                actor_discs, cp_id, cp_name
            ):
                blocked = True
            elif board_resolutions and cp_name:
                cp_low = cp_name.lower()
                act_low = staff_by_pid[pid].name.lower()
                for _, _, res_text in board_resolutions:
                    if (
                        cp_low in res_text
                        and act_low in res_text
                        and ("approved" in res_text or "authorized" in res_text)
                    ):
                        blocked = True
                        break

            if blocked:
                exonerated_active_by_actor[pid].append(link)
            else:
                unexonerated_active_by_actor[pid].append(link)
                if en:
                    reattributed_entries[en].add(pid)

    # Map unresolved flagged entries per actor to detect passive clerical preparers
    # whose entries were re-attributed to a different active Culprit.
    emp_to_pid = {s.employee_no.lower(): s.person_id for s in staff_refs if s.employee_no}
    actor_flagged_entries: dict[str, list[tuple[str, bool, bool]]] = defaultdict(list)
    # tuple: (entry_number, is_passive_preparer_only, has_self_approval)
    for en, (fscore, is_resolved, rcodes) in entry_scores.items():
        if is_resolved or fscore < 20.0:
            continue
        meta = entry_meta.get(en)
        if not meta:
            continue
        prep = meta["preparer_id"]
        app = meta["approver_id"]
        claimant = emp_to_pid.get((meta["emp_no"] or "").lower())
        srep = emp_to_pid.get((meta["sr_no"] or "").lower())
        has_self_app = (
            "A_SELF_APPROVAL" in rcodes
            or "B1_EXPENSE_CLAIMANT_SELF_APPROVED" in rcodes
            or (prep is not None and prep == app)
        )
        if prep and prep in staff_by_pid:
            is_passive_prep = prep != app and prep != claimant and not has_self_app
            actor_flagged_entries[prep].append((en, is_passive_prep, has_self_app))
        if app and app != prep and app in staff_by_pid:
            actor_flagged_entries[app].append((en, False, has_self_app))
        if claimant and claimant not in (prep, app) and claimant in staff_by_pid:
            actor_flagged_entries[claimant].append((en, False, has_self_app))
        if srep and srep not in (prep, app, claimant) and srep in staff_by_pid:
            actor_flagged_entries[srep].append((en, False, has_self_app))

    # Recompute every existing suspect + any newly discovered actor from pbc_document_actors.
    all_pids = sorted(set(existing_suspects.keys()) | set(pbc_links_by_actor.keys()))

    updates_batch: list[tuple[Any, ...]] = []
    inserts_batch: list[tuple[Any, ...]] = []

    for pid in all_pids:
        member = staff_by_pid.get(pid)
        if member is None:
            continue
        cur = existing_suspects.get(pid)
        base_score = cur["base_score"] if cur else 0.0
        base_prep_trap = cur["base_preparer_trap"] if cur else False
        is_declared = (cur["declared_interest"] if cur else False) or bool(
            disclosures_by_pid.get(pid)
        )

        actor_links = pbc_links_by_actor.get(pid, [])
        unex_active = unexonerated_active_by_actor.get(pid, [])
        ex_active = exonerated_active_by_actor.get(pid, [])

        # Distinct granted PBC documents directly linked to this actor (or via their non-reattributed entries).
        direct_doc_ids = {lnk["document_id"] for lnk in actor_links}
        entry_linked_doc_ids: set[str] = set()
        flagged = actor_flagged_entries.get(pid, [])
        for en, is_passive_prep, _ in flagged:
            if en in pbc_docs_by_entry:
                # Do not credit a passive clerk with PBC docs that shifted blame to a different Culprit.
                other_active = reattributed_entries.get(en, set()) - {pid}
                if not (is_passive_prep and other_active):
                    entry_linked_doc_ids.update(pbc_docs_by_entry[en])

        linked_doc_ids = direct_doc_ids | entry_linked_doc_ids
        pbc_docs_linked = len(linked_doc_ids)

        # Check if this actor is a passive clerical Preparer Trap whose flagged entries
        # were re-attributed to a different active Culprit via PBC documents.
        reattributed_away_count = 0
        has_any_self_app = any(sa for _, _, sa in flagged)
        for en, is_passive_prep, _ in flagged:
            other_active = reattributed_entries.get(en, set()) - {pid}
            if is_passive_prep and other_active:
                reattributed_away_count += 1
        # Also catch sibling entries for the same counterparty as a reattributed entry!
        reattributed_parties: set[str] = set()
        for r_en, r_pids in reattributed_entries.items():
            if pid not in r_pids:
                rmeta = entry_meta.get(r_en, {})
                rp = rmeta.get("counterparty_id") or norm_entity_name(
                    str(rmeta.get("counterparty_name") or "")
                )
                if rp:
                    reattributed_parties.add(rp)
        if reattributed_parties and not unex_active and not has_any_self_app:
            for en, is_passive_prep, _ in flagged:
                if en in reattributed_entries:
                    continue
                em = entry_meta.get(en, {})
                ep = em.get("counterparty_id") or norm_entity_name(
                    str(em.get("counterparty_name") or "")
                )
                if is_passive_prep and ep and ep in reattributed_parties:
                    reattributed_away_count += 1

        shifted_to_other_culprit = (
            not unex_active
            and not has_any_self_app
            and reattributed_away_count > 0
        )

        # Determine Evidentiary Confidence Tier.
        if unex_active:
            tier = ConfidenceTier.TIER_1_PROVEN
        elif (
            linked_doc_ids
            and not shifted_to_other_culprit
            and not ex_active
            and len(company_record_sources_by_actor.get(pid, set())) >= 2
            and (
                any(not is_resolved for en, (_, is_resolved, _) in entry_scores.items() if en in {f[0] for f in flagged})
                or any(lnk["entry_number"] for lnk in actor_links)
            )
        ):
            # Check that disclosures don't exonerate all of this actor's flagged entries.
            actor_discs = disclosures_by_pid.get(pid, ())
            all_flagged_disclosed = bool(flagged) and all(
                _disclosure_covers_party(
                    actor_discs,
                    entry_meta.get(en, {}).get("counterparty_id"),
                    entry_meta.get(en, {}).get("counterparty_name"),
                )
                for en, _, _ in flagged
            )
            tier = (
                ConfidenceTier.TIER_3_CIRCUMSTANTIAL
                if all_flagged_disclosed
                else ConfidenceTier.TIER_2_CORROBORATED
            )
        else:
            tier = ConfidenceTier.TIER_3_CIRCUMSTANTIAL

        # Compute re-attributed score idempotently from base_score + PBC evidence.
        prep_trap_likely = base_prep_trap
        if tier == ConfidenceTier.TIER_1_PROVEN:
            prep_trap_likely = False
            active_roles = {lnk["evidentiary_role"] for lnk in unex_active}
            active_docs = {lnk["document_id"] for lnk in unex_active}
            linked_entry_scores = [
                entry_scores[lnk["entry_number"]][0]
                for lnk in unex_active
                if lnk["entry_number"] in entry_scores
            ]
            max_linked_entry = max(linked_entry_scores, default=0.0)
            role_bonus = 25.0 * min(len(active_roles), 4)
            doc_bonus = 20.0 * min(len(active_docs), 5)
            new_score = round(
                max(base_score, max_linked_entry) + 160.0 + role_bonus + doc_bonus,
                2,
            )
        elif tier == ConfidenceTier.TIER_2_CORROBORATED:
            prep_trap_likely = False
            new_score = round(base_score + 45.0 + 10.0 * min(pbc_docs_linked, 4), 2)
        else:
            if shifted_to_other_culprit:
                prep_trap_likely = True
                # Damp passive clerk score cleanly (avoid double-damping if already ledger-damped).
                new_score = (
                    round(base_score * 0.70, 2)
                    if base_prep_trap
                    else round(base_score * trap_damping, 2)
                )
            elif ex_active and not unex_active:
                # Active PBC link was exonerated (e.g., Declared Look-Alike or resolved reversal).
                new_score = round(base_score * 0.50, 2)
            else:
                new_score = round(base_score, 2)

        # Merge rules & sample entries for newly discovered PBC actors.
        distinct_rules = list(cur["distinct_rules"]) if cur else []
        for lnk in unex_active:
            rc = f"PBC_{lnk['evidentiary_role'].upper()}"
            if rc not in distinct_rules:
                distinct_rules.append(rc)
        sample_entries = list(cur["sample_entries"]) if cur else []
        for lnk in actor_links:
            en = lnk["entry_number"]
            if en and en not in sample_entries:
                sample_entries.append(en)
        sample_entries = sample_entries[:5]

        if cur is not None:
            updates_batch.append((
                pid,
                new_score,
                tier.value,
                prep_trap_likely,
                is_declared,
                pbc_docs_linked,
                _pg_text_array(sorted(distinct_rules)),
                _pg_text_array(sample_entries),
            ))
        else:
            inserts_batch.append((
                pid,
                member.name,
                member.role_code,
                new_score,
                tier.value,
                prep_trap_likely,
                is_declared,
                pbc_docs_linked,
                len({lnk["entry_number"] for lnk in actor_links if lnk["entry_number"]}),
                0,
                len({lnk["counterparty_name"] for lnk in actor_links if lnk["counterparty_name"]}),
                next(
                    (lnk["counterparty_name"] for lnk in actor_links if lnk["counterparty_name"]),
                    None,
                ),
                1.0 if actor_links else 0.0,
                _pg_text_array(sorted(distinct_rules)),
                _pg_text_array(sample_entries),
                0.0,
                False,
            ))

    with conn.cursor() as db_cur:
        if updates_batch:
            conn.execute(
                """
                CREATE TEMP TABLE IF NOT EXISTS _tmp_suspect_updates (
                    actor_id TEXT,
                    score NUMERIC(10, 2),
                    confidence_tier TEXT,
                    preparer_trap_likely BOOLEAN,
                    declared_interest BOOLEAN,
                    pbc_documents_linked INTEGER,
                    distinct_rules TEXT[],
                    sample_entries TEXT[]
                ) ON COMMIT DROP
                """
            )
            conn.execute("TRUNCATE TABLE _tmp_suspect_updates")
            db.stream_copy_rows(
                db_cur,
                "_tmp_suspect_updates",
                (
                    "actor_id",
                    "score",
                    "confidence_tier",
                    "preparer_trap_likely",
                    "declared_interest",
                    "pbc_documents_linked",
                    "distinct_rules",
                    "sample_entries",
                ),
                updates_batch,
            )
            conn.execute(
                """
                UPDATE actor_suspects AS s
                SET score = u.score,
                    confidence_tier = u.confidence_tier,
                    preparer_trap_likely = u.preparer_trap_likely,
                    declared_interest = u.declared_interest,
                    pbc_documents_linked = u.pbc_documents_linked,
                    distinct_rules = u.distinct_rules,
                    sample_entries = u.sample_entries
                FROM _tmp_suspect_updates AS u
                WHERE s.actor_id = u.actor_id
                """
            )
        if inserts_batch:
            db.stream_copy_rows(
                db_cur,
                "actor_suspects",
                (
                    "actor_id",
                    "name",
                    "role_code",
                    "score",
                    "confidence_tier",
                    "preparer_trap_likely",
                    "declared_interest",
                    "pbc_documents_linked",
                    "flagged_entries_count",
                    "total_ledger_entries",
                    "distinct_counterparties",
                    "top_counterparty",
                    "top_counterparty_share",
                    "distinct_rules",
                    "sample_entries",
                    "base_score",
                    "base_preparer_trap",
                ),
                inserts_batch,
            )


def sync_pbc_attribution(
    conn: Connection[Any],
    schema_name: str,
    *,
    document_ids: Sequence[str] | None = None,
    config: dict[str, Any] | None = None,
    only_unindexed: bool = False,
) -> int:
    """Extract PBC document actor links and refresh actor_suspects confidence tiers and rankings."""
    if only_unindexed and document_ids is None:
        tables = db.existing_tables(conn, schema_name)
        if "pbc_documents" in tables and "pbc_document_actors" in tables:
            db.set_search_path(conn, schema_name)
            missing = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT pd.document_id
                    FROM pbc_documents pd
                    WHERE NOT EXISTS (
                        SELECT 1 FROM pbc_document_actors pda
                        WHERE pda.document_id = pd.document_id
                    )
                    """
                ).fetchall()
            ]
            extracted = (
                extract_pbc_document_actors(conn, schema_name, document_ids=missing)
                if missing
                else 0
            )
            recompute_suspect_attribution(conn, schema_name, config=config)
            return extracted
    extracted = extract_pbc_document_actors(conn, schema_name, document_ids=document_ids)
    recompute_suspect_attribution(conn, schema_name, config=config)
    return extracted
