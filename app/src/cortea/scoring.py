"""Stage 2/4 multi-factor 3-bucket risk scoring, synergy, and resolution discounting."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

from psycopg import Connection

from cortea import db
from cortea.models import Finding, RuleBucket
from cortea.records import normalize_archetype_overrides

DEFAULT_CONFIG: dict[str, Any] = {
    "ap_unapproved_threshold_cents": 2_500_000,
    "threshold_proximity_ratio": 0.95,
    "min_doa_proximity_limit_cents": 500_000,
    "split_window_days": 7,
    "split_ap_max_vendor_freq": 40,
    "split_ap_min_bill_cents": 800_000,
    "split_expense_min_count": 3,
    "split_expense_min_total_cents": 50_000,
    "outlier_expense_median_mult": 6.0,
    "outlier_expense_min_total_cents": 800_000,
    "outlier_expense_min_claim_cents": 100_000,
    "duplicate_close_days": 25,
    "duplicate_min_close_cents": 100_000,
    "rapid_payment_max_days": 7,
    "rapid_payment_zscore_min": 2.0,
    "rapid_payment_baseline_min_days": 14.0,
    "price_drift_ratio": 1.75,
    "price_drift_min_half_count": 4,
    "post_period_reversal_days": 45,
    "round_amount_min_cents": 500_000,
    "round_amount_multiple_cents": 100_000,
    "stock_shrinkage_min_cents": 500_000,
    "synergy_2_mult": 1.5,
    "synergy_3_mult": 2.0,
    "resolution_discount": 0.05,
    "min_actor_entry_score": 20.0,
    "preparer_trap_min_entries": 200,
    "preparer_trap_min_parties": 30,
    "preparer_trap_max_share": 0.25,
    "preparer_trap_damping": 0.30,
    "high_risk_rights": [
        "override duplicate check",
        "edit payment bank details",
        "release billing hold",
    ],
}

_SCORING_DDL = """
CREATE TABLE IF NOT EXISTS entry_risk_signals (
    signal_id SERIAL PRIMARY KEY,
    entry_number TEXT NOT NULL,
    bucket TEXT NOT NULL,
    rule_code TEXT NOT NULL,
    points NUMERIC(8, 2) NOT NULL,
    explanation TEXT NOT NULL,
    linked_entry TEXT,
    actor_id TEXT
);

CREATE TABLE IF NOT EXISTS entry_risk_scores (
    entry_number TEXT PRIMARY KEY,
    raw_points NUMERIC(10, 2) NOT NULL,
    buckets_hit INTEGER NOT NULL,
    synergy_mult NUMERIC(6, 2) NOT NULL,
    is_resolved BOOLEAN NOT NULL,
    resolved_by TEXT,
    final_score NUMERIC(10, 2) NOT NULL,
    amount_cents BIGINT NOT NULL,
    risk_weighted_dollars NUMERIC(18, 2) NOT NULL,
    rule_codes TEXT[] NOT NULL
);

CREATE TABLE IF NOT EXISTS actor_suspects (
    actor_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    role_code TEXT,
    score NUMERIC(10, 2) NOT NULL,
    confidence_tier TEXT NOT NULL DEFAULT 'TIER_3_CIRCUMSTANTIAL',
    preparer_trap_likely BOOLEAN NOT NULL DEFAULT FALSE,
    declared_interest BOOLEAN NOT NULL DEFAULT FALSE,
    pbc_documents_linked INTEGER NOT NULL DEFAULT 0,
    flagged_entries_count INTEGER NOT NULL DEFAULT 0,
    total_ledger_entries INTEGER NOT NULL DEFAULT 0,
    distinct_counterparties INTEGER NOT NULL DEFAULT 0,
    top_counterparty TEXT,
    top_counterparty_share NUMERIC(6, 4) NOT NULL DEFAULT 0,
    distinct_rules TEXT[] NOT NULL DEFAULT '{}'::text[],
    sample_entries TEXT[] NOT NULL DEFAULT '{}'::text[],
    base_score NUMERIC(10, 2),
    base_preparer_trap BOOLEAN
);

CREATE TABLE IF NOT EXISTS hypothesis_clusters (
    cluster_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    score NUMERIC(10, 2) NOT NULL,
    entry_numbers TEXT[] NOT NULL DEFAULT '{}'::text[],
    candidate_actor_ids TEXT[] NOT NULL DEFAULT '{}'::text[],
    sample_entry_numbers TEXT[] NOT NULL DEFAULT '{}'::text[],
    rationale TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS cluster_entries (
    cluster_id TEXT NOT NULL REFERENCES hypothesis_clusters(cluster_id) ON DELETE CASCADE,
    entry_number TEXT NOT NULL,
    entry_score NUMERIC(10, 2) NOT NULL DEFAULT 0,
    rank_in_cluster INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (cluster_id, entry_number)
);

CREATE INDEX IF NOT EXISTS idx_entry_risk_signals_entry ON entry_risk_signals (entry_number);
CREATE INDEX IF NOT EXISTS idx_entry_risk_scores_final ON entry_risk_scores (final_score DESC);
CREATE INDEX IF NOT EXISTS idx_actor_suspects_score ON actor_suspects (score DESC);
CREATE INDEX IF NOT EXISTS idx_hypothesis_clusters_score ON hypothesis_clusters (score DESC);
ALTER TABLE actor_suspects ADD COLUMN IF NOT EXISTS base_score NUMERIC(10, 2);
ALTER TABLE actor_suspects ADD COLUMN IF NOT EXISTS base_preparer_trap BOOLEAN;
"""

_FINDING_SIGNAL_MAP: dict[str, tuple[RuleBucket, float]] = {
    "OFF_MASTER_COUNTERPARTY": (RuleBucket.B1_CONTROL, 50.0),
    "SELF_APPROVAL": (RuleBucket.B1_CONTROL, 45.0),
    "DELEGATION_OUT_OF_WINDOW": (RuleBucket.B1_CONTROL, 45.0),
    "DELEGATION_SCOPE_MISMATCH": (RuleBucket.B1_CONTROL, 45.0),
    "SCHEDULE_MISMATCH": (RuleBucket.B1_CONTROL, 40.0),
    "SCHEDULE_MISSING_ENTRY": (RuleBucket.B1_CONTROL, 40.0),
    "OPENING_ITEM_MISMATCH": (RuleBucket.B1_CONTROL, 40.0),
    "OPENING_ITEM_MISSING_SETTLEMENT_ENTRY": (RuleBucket.B1_CONTROL, 40.0),
    "AUTHORITY_LIMIT_EXCEEDED": (RuleBucket.B1_CONTROL, 35.0),
    "AUTHORITY_SCOPE_MISMATCH": (RuleBucket.B1_CONTROL, 35.0),
    "ACCESS_RIGHT_MISMATCH": (RuleBucket.B1_CONTROL, 35.0),
    "UNKNOWN_PREPARER": (RuleBucket.B1_CONTROL, 35.0),
    "UNKNOWN_APPROVER": (RuleBucket.B1_CONTROL, 35.0),
    "OFF_SCHEDULE_PAYMENT": (RuleBucket.B3_TIMING, 15.0),
}

_DUP_INV_REF_RE = re.compile(r"duplicate\s+pymt\s+inv\s+(\S+)", re.IGNORECASE)
_INV_REF_RE = re.compile(r"\binv(?:oice)?\s+([A-Za-z0-9][A-Za-z0-9/_-]*)", re.IGNORECASE)
_FOR_INV_RE = re.compile(r"\bfor\s+([A-Za-z0-9][A-Za-z0-9/_-]*)", re.IGNORECASE)
_RESOLUTION_CUE_RE = re.compile(
    r"\b(void|reversal|reverse|reversed|correction|refund|repayment|overclaimed)\b",
    re.IGNORECASE,
)
_SHRINKAGE_ACCT_RE = re.compile(
    r"(?:inventory|stock).*(?:adj|shrink|variance|write|loss)"
    r"|(?:adj|shrink|variance).*(?:inventory|stock)",
    re.IGNORECASE,
)
_SHRINKAGE_MEMO_RE = re.compile(
    r"\b(stock[- ]count|shrinkage|inventory\s+adj|write[- ]?off|physical\s+count)\b",
    re.IGNORECASE,
)
_CREDIT_NOTE_RE = re.compile(r"\b(credit\s+note|sales\s+return|return\s+credit)\b", re.IGNORECASE)
_RECLASS_RE = re.compile(r"^\s*reclass\b", re.IGNORECASE)
_WIRE_EXCLUDED_RE = re.compile(
    r"(?:payroll\s+withholdings|sales\s+tax|property\s+tax)",
    re.IGNORECASE,
)
_INSURANCE_MEMO_RE = re.compile(r"\b(?:insurance|premium|policy)\b", re.IGNORECASE)
_INSURANCE_WIRE_RE = re.compile(
    r"(?:\binsurance\b.*\bpremium\b|\bpremium\b.*\bpolicy\b)",
    re.IGNORECASE,
)
_WORDS_RE = re.compile(r"[^a-z0-9]+")


@dataclass(frozen=True, slots=True)
class RiskSignal:
    """Single bucketed risk signal attached to a Journal Entry."""

    entry_number: str
    bucket: RuleBucket
    rule_code: str
    points: float
    explanation: str
    linked_entry: str | None = None
    actor_id: str | None = None


@dataclass(slots=True)
class EntryRiskResult:
    """Composite 3-bucket risk score for one Journal Entry."""

    entry_number: str
    raw_points: float
    buckets_hit: int
    synergy_mult: float
    is_resolved: bool
    resolved_by: str | None
    final_score: float
    amount_cents: int
    risk_weighted_dollars: float
    rule_codes: list[str]
    signals: list[RiskSignal] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class EntryRecord:
    """Lightweight in-memory view of one journal_entries row."""

    entry_number: str
    posting_date: date | None
    period: str
    fiscal_year: int | None
    source: str
    document_number: str
    memo: str
    total_debit_cents: int
    preparer_name: str
    preparer_id: str | None
    approver_name: str
    approver_id: str | None
    debit_accounts: tuple[str, ...]
    credit_accounts: tuple[str, ...]
    extracted_party: str | None
    extracted_party_norm: str
    matched_supplier_id: str | None
    matched_customer_id: str | None
    extracted_emp_no: str | None
    extracted_sr_no: str | None


def ensure_storage(conn: Connection[Any]) -> None:
    """Create Stage 2/4 scoring, suspect, and cluster tables if missing."""
    conn.execute(_SCORING_DDL)


def clear_storage(conn: Connection[Any]) -> None:
    """Clear prior scoring, suspect, and cluster snapshots without touching rule_config."""
    conn.execute("DELETE FROM cluster_entries")
    conn.execute("DELETE FROM hypothesis_clusters")
    conn.execute("DELETE FROM actor_suspects")
    conn.execute("DELETE FROM entry_risk_scores")
    conn.execute("DELETE FROM entry_risk_signals")


def canonical_inv_doc(doc: str | None) -> str:
    """Normalize common duplicate-evasion invoice prefixes/suffixes ('-1', 'R', '/2', etc.)."""
    if not doc:
        return ""
    cleaned = doc.strip().upper()
    cleaned = re.sub(r"^(?:R-|A-|CR-)", "", cleaned)
    cleaned = re.sub(r"(?:-1|-2|-A|-R|/1|/2|/A|R)$", "", cleaned)
    return cleaned


def is_fuzzy_duplicate_doc(doc_a: str | None, doc_b: str | None) -> bool:
    """Return True if two invoice numbers match canonically or within Damerau-Levenshtein <= 1."""
    if not doc_a or not doc_b:
        return False
    a = doc_a.strip().upper()
    b = doc_b.strip().upper()
    if not a or not b:
        return False
    if a == b:
        return True
    ca, cb = canonical_inv_doc(a), canonical_inv_doc(b)
    if ca and ca == cb:
        return True
    if min(len(a), len(b)) < 4:
        return False
    if abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        diffs = [i for i in range(len(a)) if a[i] != b[i]]
        if len(diffs) == 1:
            return True
        if len(diffs) == 2 and diffs[1] == diffs[0] + 1:
            i = diffs[0]
            return a[i] == b[i + 1] and a[i + 1] == b[i]
        return False
    # Check 1 insertion / 1 deletion.
    shorter, longer = (a, b) if len(a) < len(b) else (b, a)
    i = j = 0
    edits = 0
    while i < len(shorter) and j < len(longer):
        if shorter[i] == longer[j]:
            i += 1
            j += 1
        else:
            edits += 1
            if edits > 1:
                return False
            j += 1
    return True


def _words(value: str | None) -> str:
    return _WORDS_RE.sub(" ", (value or "").lower()).strip()


def _cfg(config: dict[str, Any], key: str) -> Any:
    return config.get(key, DEFAULT_CONFIG[key])


def _pg_text_array(values: list[str]) -> str:
    escaped = [v.replace("\\", "\\\\").replace('"', '\\"') for v in values]
    return "{" + ",".join(f'"{v}"' for v in escaped) + "}"


def _is_system_preparer(entry: EntryRecord, system_labels: set[str]) -> bool:
    if entry.preparer_id:
        return False
    return _words(entry.preparer_name) in system_labels or not _words(entry.preparer_name)


def _source_action(entry: EntryRecord, source_actions: dict[str, str]) -> str:
    return source_actions.get(_words(entry.source), _words(entry.source))


def _party_key(entry: EntryRecord) -> str | None:
    return entry.matched_supplier_id or entry.matched_customer_id or (entry.extracted_party_norm or None)


def _find_resolved_entries(
    entries: list[EntryRecord],
    source_actions: dict[str, str],
) -> dict[str, str]:
    """Identify paired void/correction/refund/repayment entries for 0.05x resolution discounting."""
    resolved: dict[str, str] = {}
    ap_by_doc: dict[str, list[EntryRecord]] = defaultdict(list)
    ap_by_canon_doc: dict[str, list[EntryRecord]] = defaultdict(list)
    ec_by_doc: dict[str, list[EntryRecord]] = defaultdict(list)
    by_party_amt: dict[tuple[str, int], list[EntryRecord]] = defaultdict(list)

    for entry in entries:
        action = _source_action(entry, source_actions)
        if action == "supplier_invoice" and entry.document_number:
            ap_by_doc[entry.document_number.upper()].append(entry)
            canon = canonical_inv_doc(entry.document_number)
            if canon:
                ap_by_canon_doc[canon].append(entry)
        elif action == "expense_claim" and entry.document_number:
            ec_by_doc[entry.document_number.upper()].append(entry)
        pkey = _party_key(entry)
        if pkey and entry.total_debit_cents > 0:
            by_party_amt[(pkey, entry.total_debit_cents)].append(entry)

    for entry in entries:
        memo_low = entry.memo.lower().strip()
        doc_up = entry.document_number.upper()
        if memo_low.startswith(("void duplicate entry - ", "correction of keying error - ")) and doc_up:
            resolved[entry.entry_number] = entry.entry_number
            for orig in ap_by_doc.get(doc_up, ()):
                resolved[orig.entry_number] = entry.entry_number
            continue

        if memo_low.startswith(("repayment of overclaimed amount ", "repayment - ")) and doc_up:
            resolved[entry.entry_number] = entry.entry_number
            for orig in ec_by_doc.get(doc_up, ()):
                resolved[orig.entry_number] = entry.entry_number
            continue

        dup_match = _DUP_INV_REF_RE.search(entry.memo)
        if dup_match or memo_low.startswith("refund - "):
            resolved[entry.entry_number] = entry.entry_number
            ref_doc = dup_match.group(1).upper() if dup_match else doc_up
            if ref_doc:
                for orig in ap_by_doc.get(ref_doc, ()):
                    resolved[orig.entry_number] = entry.entry_number
                canon = canonical_inv_doc(ref_doc)
                if canon:
                    for orig in ap_by_canon_doc.get(canon, ()):
                        resolved[orig.entry_number] = entry.entry_number
            continue

        # Generic offsetting reversal pair: resolution cue + mirrored accounts + equal amount <= 45d.
        if _RESOLUTION_CUE_RE.search(entry.memo) and entry.posting_date is not None:
            pkey = _party_key(entry)
            if pkey and entry.total_debit_cents > 0:
                deb_set = set(entry.debit_accounts)
                cred_set = set(entry.credit_accounts)
                for candidate in by_party_amt.get((pkey, entry.total_debit_cents), ()):
                    if candidate.entry_number == entry.entry_number:
                        continue
                    if candidate.posting_date is None:
                        continue
                    if abs((entry.posting_date - candidate.posting_date).days) > 45:
                        continue
                    if deb_set & set(candidate.credit_accounts) and cred_set & set(candidate.debit_accounts):
                        resolved[entry.entry_number] = entry.entry_number
                        resolved[candidate.entry_number] = entry.entry_number

    return resolved


def _load_account_sets(
    conn: Connection[Any], config: dict[str, Any]
) -> dict[str, set[str]]:
    overrides = normalize_archetype_overrides(config.get("account_archetype_overrides"))
    sets: dict[str, set[str]] = defaultdict(set)
    for code, name, archetype in conn.execute(
        "SELECT account_code, account_name, archetype FROM accounts"
    ):
        effective = overrides.get(code, archetype)
        sets[effective].add(code)
        if _SHRINKAGE_ACCT_RE.search(f"{code} {name}"):
            sets["SHRINKAGE"].add(code)
        if "insurance" in f"{code} {name}".lower():
            sets["INSURANCE"].add(code)
    return sets


def _load_insurance_policy_ids(conn: Connection[Any]) -> set[str]:
    """Load policy identifiers from insurance company_documents regardless of filename prefix."""
    row = conn.execute(
        "SELECT to_regclass(format('%I.company_documents', current_schema())) IS NOT NULL"
    ).fetchone()
    if row is None or not row[0]:
        return set()
    policy_ids: set[str] = set()
    for (subj_ids,) in conn.execute(
        """
        SELECT subject_ids
        FROM company_documents
        WHERE lower(coalesce(doc_kind, '')) LIKE '%%insurance%%'
          AND subject_ids IS NOT NULL
        """
    ):
        for token in str(subj_ids).split("|"):
            cleaned = token.strip().lower()
            if len(cleaned) >= 4:
                policy_ids.add(cleaned)
    return policy_ids


def _is_insurance_premium_entry(
    entry: EntryRecord,
    insurance_accounts: set[str],
    insurance_policy_ids: set[str],
) -> bool:
    """Return True when an entry matches an ingested insurance policy or insurance premium."""
    memo_low = entry.memo.lower()
    doc_low = entry.document_number.lower()
    if any(pid in memo_low or pid in doc_low for pid in insurance_policy_ids):
        return True
    if (
        insurance_accounts
        and bool(set(entry.debit_accounts) & insurance_accounts)
        and _INSURANCE_MEMO_RE.search(entry.memo)
    ):
        return True
    return bool(_INSURANCE_WIRE_RE.search(entry.memo))


def _load_staff_and_limits(
    conn: Connection[Any], config: dict[str, Any]
) -> tuple[dict[str, str], dict[str, tuple[int | None, bool]], dict[str, str]]:
    """Return (emp_no -> person_id, person_id -> (approval_limit_cents, is_unlimited), person_id -> role_code)."""
    authorities: dict[str, tuple[int | None, bool]] = {}
    roles_by_title: dict[str, list[str]] = defaultdict(list)
    for role, title, limit, unlimited, scope in conn.execute(
        "SELECT role_code, title, approval_limit_cents, is_unlimited, scope FROM authority_limits "
        "ORDER BY role_code"
    ):
        rkey = (role or "").strip().lower()
        tkey = (title or "").strip().lower()
        authorities[rkey] = (limit, bool(unlimited))
        if tkey and (rkey, tkey, limit, bool(unlimited), (scope or "").strip().lower()) != (
            "staff", "general operational staff", 0, False, "none",
        ):
            roles_by_title[tkey].append(rkey)

    role_overrides = {
        _words(title): str(role).strip().lower()
        for title, role in (config.get("role_title_overrides") or {}).items()
    }
    emp_to_pid: dict[str, str] = {}
    pid_limits: dict[str, tuple[int | None, bool]] = {}
    pid_roles: dict[str, str] = {}
    for pid, emp_no, title, role_code in conn.execute(
        "SELECT person_id, employee_no, title, role_code FROM staff"
    ):
        pid_key = pid.strip().lower()
        if emp_no:
            emp_to_pid[emp_no.strip().lower()] = pid
        effective_role = role_overrides.get(_words(title))
        if effective_role is None:
            mapped = roles_by_title.get((title or "").strip().lower(), ())
            rec = (role_code or "").strip().lower()
            effective_role = rec if rec in mapped else (mapped[0] if len(mapped) == 1 else rec)
        pid_roles[pid_key] = effective_role
        pid_limits[pid_key] = authorities.get(effective_role, (0, False))
    return emp_to_pid, pid_limits, pid_roles


def _compile_pg_regex(pattern: str) -> re.Pattern[str]:
    """Compile a regex that may use PostgreSQL word-boundary escape `\\y`."""
    return re.compile(pattern.replace(r"\y", r"\b"), re.IGNORECASE)


def score_entries(
    conn: Connection[Any],
    config: dict[str, Any],
    findings: list[Finding],
    *,
    dynamic_signals: Sequence[RiskSignal] = (),
) -> tuple[dict[str, EntryRiskResult], dict[str, EntryRecord]]:
    """Run all 3-bucket risk rules, apply synergy + resolution discounting, and persist scores."""
    source_actions = {
        _words(src): action
        for src, action in (config.get("source_actions") or {}).items()
    }
    system_labels = {
        _words(label) for label in (config.get("system_actor_labels") or ["system"])
    }
    wire_memo_re = _compile_pg_regex(
        (config.get("action_memo_patterns") or {}).get(
            "wire_payment", r"^\s*(?:(?:outbound|outgoing)\s+wire|wire\s+(?:payment|transfer))\b"
        )
    )
    wire_doc_re = _compile_pg_regex(
        (config.get("action_document_patterns") or {}).get(
            "wire_payment", r"^(?:(?:outbound|outgoing)[ -])?wire(?:[ -]|$)"
        )
    )

    entries: list[EntryRecord] = []
    entry_map: dict[str, EntryRecord] = {}
    for row in conn.execute(
        """
        SELECT entry_number, posting_date, period, fiscal_year, source, document_number,
               memo, total_debit_cents, preparer_name, preparer_id, approver_name, approver_id,
               debit_accounts, credit_accounts, extracted_party, extracted_party_norm,
               matched_supplier_id, matched_customer_id, extracted_emp_no, extracted_sr_no
        FROM journal_entries
        ORDER BY entry_number
        """
    ):
        rec = EntryRecord(
            entry_number=row[0],
            posting_date=row[1],
            period=row[2] or "",
            fiscal_year=row[3],
            source=row[4] or "",
            document_number=(row[5] or "").strip(),
            memo=row[6] or "",
            total_debit_cents=int(row[7] or 0),
            preparer_name=row[8] or "",
            preparer_id=(row[9] or "").strip() or None,
            approver_name=row[10] or "",
            approver_id=(row[11] or "").strip() or None,
            debit_accounts=tuple(row[12] or ()),
            credit_accounts=tuple(row[13] or ()),
            extracted_party=row[14],
            extracted_party_norm=row[15] or "",
            matched_supplier_id=row[16],
            matched_customer_id=row[17],
            extracted_emp_no=(row[18] or "").strip() or None,
            extracted_sr_no=(row[19] or "").strip() or None,
        )
        entries.append(rec)
        entry_map[rec.entry_number] = rec

    if not entries:
        return {}, entry_map

    account_sets = _load_account_sets(conn, config)
    cash_accounts = account_sets.get("CASH", set())
    ap_accounts = account_sets.get("AP", set())
    rev_accounts = account_sets.get("REVENUE", set())
    inv_accounts = account_sets.get("INVENTORY", set())
    shrinkage_accounts = account_sets.get("SHRINKAGE", set())
    insurance_accounts = account_sets.get("INSURANCE", set())
    insurance_policy_ids = _load_insurance_policy_ids(conn)
    emp_to_pid, pid_limits, pid_roles = _load_staff_and_limits(conn, config)
    has_staff = bool(pid_roles)

    signals_by_entry: dict[str, list[RiskSignal]] = defaultdict(list)

    def add_signal(
        entry_number: str,
        bucket: RuleBucket,
        rule_code: str,
        points: float,
        explanation: str,
        *,
        linked_entry: str | None = None,
        actor_id: str | None = None,
    ) -> None:
        for existing in signals_by_entry[entry_number]:
            if existing.rule_code == rule_code:
                return
        signals_by_entry[entry_number].append(
            RiskSignal(
                entry_number=entry_number,
                bucket=bucket,
                rule_code=rule_code,
                points=points,
                explanation=explanation,
                linked_entry=linked_entry,
                actor_id=actor_id,
            )
        )

    # ------------------------------------------------------------------
    # 0. Identify paired resolution entries (0.05x discount)
    # ------------------------------------------------------------------
    resolved_map = _find_resolved_entries(entries, source_actions)

    # ------------------------------------------------------------------
    # 1. Fold Stage 2 deterministic findings into Bucket 1 (and B3 timing)
    # ------------------------------------------------------------------
    for finding in findings:
        if not finding.entry_number or finding.entry_number not in entry_map:
            continue
        mapped = _FINDING_SIGNAL_MAP.get(finding.code)
        if mapped is None:
            continue
        bucket, pts = mapped
        # Lower weight for routine high-volume treasury batch approvals if limit exceeded.
        if finding.code == "AUTHORITY_LIMIT_EXCEEDED" and "treasury" in finding.summary.lower():
            pts = 15.0
        add_signal(
            finding.entry_number,
            bucket,
            f"A_{finding.code}",
            pts,
            finding.summary,
            actor_id=finding.actor_id,
        )

    # 1A. Fold Stage 3 live Dynamic Rule signals into their declared scoring bucket
    for sig in dynamic_signals:
        if sig.entry_number not in entry_map:
            continue
        add_signal(
            sig.entry_number,
            sig.bucket,
            sig.rule_code,
            sig.points,
            sig.explanation,
            linked_entry=sig.linked_entry,
            actor_id=sig.actor_id,
        )

    # 1B. Additional Bucket 1 checks: Claimant self-approval, ghost employee, unapproved manual sales.
    for entry in entries:
        action = _source_action(entry, source_actions)
        if action == "expense_claim" and entry.extracted_emp_no:
            claimant_pid = emp_to_pid.get(entry.extracted_emp_no.lower())
            if has_staff and claimant_pid is None:
                add_signal(
                    entry.entry_number,
                    RuleBucket.B1_CONTROL,
                    "B1_GHOST_EMPLOYEE_CLAIM",
                    50.0,
                    f"Expense claim cites employee {entry.extracted_emp_no!r} not found in staff.",
                )
            elif (
                claimant_pid is not None
                and entry.approver_id is not None
                and claimant_pid.lower() == entry.approver_id.lower()
            ):
                add_signal(
                    entry.entry_number,
                    RuleBucket.B1_CONTROL,
                    "B1_EXPENSE_CLAIMANT_SELF_APPROVED",
                    50.0,
                    f"Expense claimant {claimant_pid} approved their own claim {entry.document_number}.",
                    actor_id=claimant_pid,
                )

        if (
            action == "sales"
            and not _is_system_preparer(entry, system_labels)
            and not entry.approver_id
            and entry.entry_number not in resolved_map
        ):
            add_signal(
                entry.entry_number,
                RuleBucket.B1_CONTROL,
                "B1_UNAPPROVED_MANUAL_SALE",
                35.0,
                f"Manual sales entry ({entry.document_number or entry.entry_number}) posted without approver.",
                actor_id=entry.preparer_id,
            )

    # ------------------------------------------------------------------
    # 2. Bucket 2: Concealment & Evasion rules (all rule_config parameterized)
    # ------------------------------------------------------------------
    # 2A. Direct GL cash wires bypassing AP.
    for entry in entries:
        action = _source_action(entry, source_actions)
        if action not in {"manual_journal", "wire_payment"}:
            continue
        credits_cash = bool(set(entry.credit_accounts) & cash_accounts) if cash_accounts else False
        is_wire = bool(wire_memo_re.search(entry.memo) or wire_doc_re.search(entry.document_number))
        if (
            credits_cash
            and is_wire
            and not _WIRE_EXCLUDED_RE.search(entry.memo)
            and not _is_insurance_premium_entry(entry, insurance_accounts, insurance_policy_ids)
        ):
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_DIRECT_GL_WIRE_BYPASS",
                25.0,
                f"Direct GL wire (${entry.total_debit_cents / 100:,.2f}) crediting cash and bypassing AP.",
                actor_id=entry.preparer_id,
            )

    # 2B. Unshipped manual product sales (only when dataset uses Inventory COGS relief entries).
    shipped_inv_docs: set[str] = set()
    has_inventory_relief = False
    for entry in entries:
        if _source_action(entry, source_actions) == "inventory":
            has_inventory_relief = True
            for regex in (_FOR_INV_RE, _INV_REF_RE):
                for m in regex.finditer(entry.memo):
                    shipped_inv_docs.add(m.group(1).upper())
            if entry.document_number:
                shipped_inv_docs.add(entry.document_number.upper())

    if has_inventory_relief:
        for entry in entries:
            if (
                _source_action(entry, source_actions) == "sales"
                and not _is_system_preparer(entry, system_labels)
                and not _CREDIT_NOTE_RE.search(entry.memo)
                and entry.document_number
                and (not rev_accounts or bool(set(entry.credit_accounts) & rev_accounts))
                and entry.document_number.upper() not in shipped_inv_docs
            ):
                add_signal(
                    entry.entry_number,
                    RuleBucket.B2_CONCEALMENT,
                    "B2_UNSHIPPED_MANUAL_PRODUCT_SALE",
                    35.0,
                    f"Manual product sale {entry.document_number} has no matching Inventory COGS relief.",
                    actor_id=entry.preparer_id,
                )

    # 2C. Threshold proximity [95%, 100%) against configured limits & approver DoA.
    prox_ratio = float(_cfg(config, "threshold_proximity_ratio"))
    ap_thresh = int(_cfg(config, "ap_unapproved_threshold_cents"))
    exp_thresh = int(config.get("expense_second_approval_threshold_cents", 100_000))
    min_doa_lim = int(_cfg(config, "min_doa_proximity_limit_cents"))

    ap_low = math.ceil(ap_thresh * prox_ratio)
    exp_low = math.ceil(exp_thresh * min(prox_ratio, 0.88))

    for entry in entries:
        if _is_system_preparer(entry, system_labels):
            continue
        amt = entry.total_debit_cents
        action = _source_action(entry, source_actions)
        if action == "supplier_invoice" and entry.approver_id is None and ap_low <= amt < ap_thresh:
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_UNDER_AP_THRESHOLD",
                25.0,
                f"Unapproved AP bill (${amt / 100:,.2f}) sits in [{prox_ratio:.0%}, 100%) of "
                f"${ap_thresh / 100:,.2f} threshold.",
                actor_id=entry.preparer_id,
            )
        elif action == "expense_claim" and exp_low <= amt < exp_thresh and amt % 100 != 0:
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_UNDER_EXPENSE_THRESHOLD",
                25.0,
                f"Non-whole-dollar expense claim (${amt / 100:,.2f}) sits just below "
                f"${exp_thresh / 100:,.2f} second-approval threshold.",
                actor_id=entry.preparer_id or entry.approver_id,
            )
        elif entry.approver_id:
            lim, unlimited = pid_limits.get(entry.approver_id.lower(), (None, False))
            if not unlimited and lim is not None and lim >= min_doa_lim:
                doa_low = math.ceil(lim * prox_ratio)
                if doa_low <= amt < lim:
                    add_signal(
                        entry.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_JUST_UNDER_APPROVER_DOA",
                        20.0,
                        f"Entry (${amt / 100:,.2f}) sits in [{prox_ratio:.0%}, 100%) of approver "
                        f"limit ${lim / 100:,.2f}.",
                        actor_id=entry.approver_id,
                    )

    # 2D. 7-day split AP bills & split/outlier expense claims.
    split_days = int(_cfg(config, "split_window_days"))
    split_max_freq = int(_cfg(config, "split_ap_max_vendor_freq"))
    split_min_bill = int(_cfg(config, "split_ap_min_bill_cents"))
    split_ec_min_cnt = int(_cfg(config, "split_expense_min_count"))
    split_ec_min_tot = int(_cfg(config, "split_expense_min_total_cents"))
    outlier_ec_mult = float(_cfg(config, "outlier_expense_median_mult"))
    outlier_ec_min_tot = int(_cfg(config, "outlier_expense_min_total_cents"))
    outlier_ec_min_claim = int(_cfg(config, "outlier_expense_min_claim_cents"))

    ap_entries: list[EntryRecord] = []
    ap_by_party: dict[str, list[EntryRecord]] = defaultdict(list)
    ec_by_emp: dict[str, list[EntryRecord]] = defaultdict(list)
    pymt_by_party_doc: dict[tuple[str, str], list[EntryRecord]] = defaultdict(list)

    for entry in entries:
        action = _source_action(entry, source_actions)
        pkey = _party_key(entry)
        if action == "supplier_invoice":
            ap_entries.append(entry)
            if pkey:
                ap_by_party[pkey].append(entry)
        elif action == "expense_claim" and entry.extracted_emp_no:
            ec_by_emp[entry.extracted_emp_no].append(entry)
        elif action == "payment_run" and pkey:
            doc_match = _INV_REF_RE.search(entry.memo)
            doc_ref = doc_match.group(1).upper() if doc_match else entry.document_number.upper()
            if doc_ref:
                pymt_by_party_doc[(pkey, doc_ref)].append(entry)

    for pkey, bills in ap_by_party.items():
        dated_bills = [b for b in bills if b.posting_date is not None and b.entry_number not in resolved_map]
        if len(dated_bills) > split_max_freq:
            continue
        dated_bills.sort(key=lambda b: (b.posting_date or date.min, b.entry_number))
        for i, bill in enumerate(dated_bills):
            if bill.total_debit_cents >= ap_thresh or bill.total_debit_cents < split_min_bill:
                continue
            assert bill.posting_date is not None
            end_dt = bill.posting_date + timedelta(days=max(split_days - 1, 0))
            window = [
                b
                for b in dated_bills[i:]
                if b.posting_date is not None
                and b.posting_date <= end_dt
                and split_min_bill <= b.total_debit_cents < ap_thresh
            ]
            win_sum = sum(b.total_debit_cents for b in window)
            if len(window) >= 2 and win_sum >= ap_thresh:
                for b in window:
                    add_signal(
                        b.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_SPLIT_AP_UNDER_THRESHOLD",
                        25.0,
                        f"Part of {len(window)} AP bills to {pkey} within {split_days}d totaling "
                        f"${win_sum / 100:,.2f} (each below ${ap_thresh / 100:,.2f}).",
                        linked_entry=bill.entry_number if b.entry_number != bill.entry_number else None,
                        actor_id=b.preparer_id,
                    )

    emp_totals = {
        emp: sum(
            c.total_debit_cents
            for c in claims
            if c.entry_number not in resolved_map and c.total_debit_cents % 100 != 0
        )
        for emp, claims in ec_by_emp.items()
    }
    sorted_totals = sorted(v for v in emp_totals.values() if v > 0)
    median_ec = sorted_totals[len(sorted_totals) // 2] if sorted_totals else 100_000

    # Peer sub-threshold non-whole-dollar concentration (catches systematic receipt-inflating structurers).
    sub_thresh_nw_counts = {
        emp: sum(
            1
            for c in claims
            if c.entry_number not in resolved_map
            and c.total_debit_cents % 100 != 0
            and exp_low <= c.total_debit_cents < exp_thresh
        )
        for emp, claims in ec_by_emp.items()
    }
    nz_sub_counts = sorted(v for v in sub_thresh_nw_counts.values() if v > 0)
    median_sub_nw = nz_sub_counts[len(nz_sub_counts) // 2] if nz_sub_counts else 2

    for emp_no, claims in ec_by_emp.items():
        active_claims = [c for c in claims if c.entry_number not in resolved_map]
        tot_c = emp_totals[emp_no]
        sub_cnt = sub_thresh_nw_counts[emp_no]
        if sub_cnt >= max(10, int(median_sub_nw * 2.5)):
            for c in active_claims:
                if c.total_debit_cents % 100 != 0 and exp_low <= c.total_debit_cents < exp_thresh:
                    add_signal(
                        c.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_OUTLIER_EXPENSE_CLAIMANT",
                        40.0,
                        f"Employee {emp_no} filed {sub_cnt} non-whole-dollar claims just below "
                        f"${exp_thresh / 100:,.2f} (peer median {median_sub_nw}).",
                        actor_id=emp_to_pid.get(emp_no.lower()),
                    )
        elif tot_c > max(int(median_ec * outlier_ec_mult), outlier_ec_min_tot):
            for c in active_claims:
                if c.total_debit_cents % 100 != 0 and c.total_debit_cents >= outlier_ec_min_claim:
                    add_signal(
                        c.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_OUTLIER_EXPENSE_CLAIMANT",
                        30.0,
                        f"Employee {emp_no} non-whole-dollar claims ${tot_c / 100:,.2f} exceed "
                        f"{outlier_ec_mult:.1f}x peer median (${median_ec / 100:,.2f}).",
                        actor_id=emp_to_pid.get(emp_no.lower()),
                    )
        dated_claims = sorted(
            (c for c in active_claims if c.posting_date is not None),
            key=lambda c: (c.posting_date or date.min, c.entry_number),
        )
        for i, claim in enumerate(dated_claims):
            assert claim.posting_date is not None
            end_dt = claim.posting_date + timedelta(days=max(split_days - 1, 0))
            win = [c for c in dated_claims[i:] if c.posting_date is not None and c.posting_date <= end_dt]
            win_sum = sum(c.total_debit_cents for c in win)
            if len(win) >= split_ec_min_cnt and win_sum >= split_ec_min_tot:
                for c in win:
                    add_signal(
                        c.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_SPLIT_EXPENSE_CLAIMS",
                        25.0,
                        f"Employee {emp_no} filed {len(win)} expense claims within {split_days}d "
                        f"totaling ${win_sum / 100:,.2f}.",
                        linked_entry=claim.entry_number if c.entry_number != claim.entry_number else None,
                        actor_id=emp_to_pid.get(emp_no.lower()),
                    )

    # 2E. Unrecovered fuzzy-duplicate AP invoices with net outflow > 1x (+ paid disbursements).
    ap_net_by_entry: dict[str, int] = {}
    if ap_accounts:
        for en, net_cents in conn.execute(
            """
            SELECT entry_number, SUM(credit_cents - debit_cents)
            FROM journal_lines
            WHERE account_code = ANY(%s)
            GROUP BY entry_number
            """,
            (sorted(ap_accounts),),
        ):
            ap_net_by_entry[en] = int(net_cents or 0)

    dup_close_days = int(_cfg(config, "duplicate_close_days"))
    dup_min_close_cents = int(_cfg(config, "duplicate_min_close_cents"))
    sup_amt_groups: dict[tuple[str, int], list[EntryRecord]] = defaultdict(list)
    for entry in ap_entries:
        pkey = _party_key(entry)
        if pkey and entry.total_debit_cents > 0:
            sup_amt_groups[(pkey, entry.total_debit_cents)].append(entry)

    for (pkey, amt), grp in sup_amt_groups.items():
        if len(grp) < 2:
            continue
        if ap_accounts:
            net_ap = sum(ap_net_by_entry.get(e.entry_number, 0) for e in grp)
        else:
            net_ap = sum(
                -e.total_debit_cents if e.entry_number in resolved_map else e.total_debit_cents
                for e in grp
            )
        # Net outflow guard: if net AP <= 1x amount, duplicates were voided/recovered!
        if net_ap <= amt:
            continue

        for i in range(len(grp)):
            e1 = grp[i]
            ap1 = ap_net_by_entry.get(e1.entry_number, amt) if ap_accounts else amt
            if ap1 <= 0 or e1.entry_number in resolved_map:
                continue
            for j in range(i + 1, len(grp)):
                e2 = grp[j]
                ap2 = ap_net_by_entry.get(e2.entry_number, amt) if ap_accounts else amt
                if ap2 <= 0 or e2.entry_number in resolved_map:
                    continue
                fuzzy_doc = is_fuzzy_duplicate_doc(e1.document_number, e2.document_number)
                close_dates = (
                    e1.posting_date is not None
                    and e2.posting_date is not None
                    and abs((e2.posting_date - e1.posting_date).days) <= dup_close_days
                    and amt >= dup_min_close_cents
                )
                if not (fuzzy_doc or close_dates):
                    continue
                ca = canonical_inv_doc(e1.document_number)
                cb = canonical_inv_doc(e2.document_number)
                is_transposed = (
                    fuzzy_doc
                    and bool(e1.document_number and e2.document_number)
                    and len(e1.document_number.strip()) == len(e2.document_number.strip())
                    and ca != cb
                )
                dup_pts = 55.0 if is_transposed else 35.0
                dup_rule = (
                    "B2_TRANSPOSED_DUPLICATE_INVOICE"
                    if is_transposed
                    else "B2_UNRECOVERED_DUPLICATE_INVOICE"
                )
                party_label = e1.extracted_party or pkey
                reason = (
                    f"transposed-digit doc {e1.document_number!r} vs {e2.document_number!r}"
                    if is_transposed
                    else (
                        f"fuzzy doc {e1.document_number!r} vs {e2.document_number!r}"
                        if fuzzy_doc
                        else f"exact ${amt / 100:,.2f} within {abs((e2.posting_date - e1.posting_date).days)}d"  # type: ignore[operator]
                    )
                )
                add_signal(
                    e1.entry_number,
                    RuleBucket.B2_CONCEALMENT,
                    "B2_UNRECOVERED_DUPLICATE_INVOICE",
                    dup_pts,
                    f"Unrecovered duplicate AP bill to {party_label} ({reason}, net outflow > 1x).",
                    linked_entry=e2.entry_number,
                    actor_id=e1.preparer_id,
                )
                add_signal(
                    e2.entry_number,
                    RuleBucket.B2_CONCEALMENT,
                    "B2_UNRECOVERED_DUPLICATE_INVOICE",
                    dup_pts,
                    f"Unrecovered duplicate AP bill to {party_label} ({reason}, net outflow > 1x).",
                    linked_entry=e1.entry_number,
                    actor_id=e2.preparer_id,
                )
                if is_transposed:
                    add_signal(
                        e2.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        dup_rule,
                        25.0,
                        f"Transposed-digit duplicate invoice {e2.document_number!r} of {e1.document_number!r} ({party_label}).",
                        linked_entry=e1.entry_number,
                        actor_id=e2.preparer_id,
                    )
                for inv_entry in (e1, e2):
                    doc_up = inv_entry.document_number.upper()
                    for pay_entry in pymt_by_party_doc.get((pkey, doc_up), ()):
                        add_signal(
                            pay_entry.entry_number,
                            RuleBucket.B2_CONCEALMENT,
                            "B2_DUPLICATE_INVOICE_PAID",
                            35.0,
                            f"Cash disbursement paying unrecovered duplicate bill {inv_entry.document_number} "
                            f"({party_label}, ${amt / 100:,.2f}).",
                            linked_entry=inv_entry.entry_number,
                            actor_id=pay_entry.preparer_id,
                        )

    # 2F. H2-vs-H1 spend drift (dataset-agnostic primary fiscal year split).
    drift_ratio = float(_cfg(config, "price_drift_ratio"))
    drift_min_n = int(_cfg(config, "price_drift_min_half_count"))
    ap_year_counts = Counter(
        e.fiscal_year
        for e in ap_entries
        if e.fiscal_year is not None and e.entry_number not in resolved_map
    )
    primary_year = ap_year_counts.most_common(1)[0][0] if ap_year_counts else None
    if primary_year is not None:
        for pkey, bills in ap_by_party.items():
            h1 = [
                b
                for b in bills
                if b.posting_date is not None
                and b.fiscal_year == primary_year
                and b.posting_date.month <= 6
                and b.entry_number not in resolved_map
                and not b.memo.lower().startswith(("void", "correction"))
            ]
            h2 = [
                b
                for b in bills
                if b.posting_date is not None
                and b.fiscal_year == primary_year
                and b.posting_date.month >= 7
                and b.entry_number not in resolved_map
                and not b.memo.lower().startswith(("void", "correction"))
            ]
            if len(h1) >= drift_min_n and len(h2) >= drift_min_n:
                h1_avg = sum(b.total_debit_cents for b in h1) / len(h1)
                h2_avg = sum(b.total_debit_cents for b in h2) / len(h2)
                if h1_avg > 0 and (h2_avg / h1_avg) >= drift_ratio:
                    ratio = h2_avg / h1_avg
                    label = h2[0].extracted_party or pkey
                    for b in h2:
                        add_signal(
                            b.entry_number,
                            RuleBucket.B2_CONCEALMENT,
                            "B2_SUPPLIER_PRICE_DRIFT",
                            25.0,
                            f"Supplier {label} H2 average bill drifted {ratio:.2f}x above H1 baseline.",
                            actor_id=b.preparer_id,
                        )

    # 2G. Large stock shrinkage variances & manual expense reclasses.
    shrink_min = int(_cfg(config, "stock_shrinkage_min_cents"))
    shrink_entries: dict[str, int] = {}
    if shrinkage_accounts:
        for en, deb_c in conn.execute(
            """
            SELECT entry_number, SUM(debit_cents)
            FROM journal_lines
            WHERE account_code = ANY(%s) AND debit_cents >= %s
            GROUP BY entry_number
            """,
            (sorted(shrinkage_accounts), shrink_min),
        ):
            shrink_entries[en] = int(deb_c or 0)
    for entry in entries:
        if entry.entry_number in shrink_entries:
            deb_c = shrink_entries[entry.entry_number]
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_LARGE_STOCK_SHRINKAGE",
                30.0,
                f"Large inventory stock-count shrinkage loss (${deb_c / 100:,.2f}): {entry.memo}",
                actor_id=entry.preparer_id,
            )

    # 2H. Flat-pay outlier ghost payroll within variable-pay role cohorts.
    pay_by_emp: dict[str, list[EntryRecord]] = defaultdict(list)
    for entry in entries:
        if _source_action(entry, source_actions) == "payroll" and entry.extracted_emp_no:
            pay_by_emp[entry.extracted_emp_no.lower()].append(entry)
    role_emp_stats: dict[str, list[tuple[str, int, int, int, list[EntryRecord]]]] = defaultdict(list)
    for emp_low, runs in pay_by_emp.items():
        if len(runs) < 3:
            continue
        amts = [r.total_debit_cents for r in runs if r.total_debit_cents > 0]
        if len(amts) < 3:
            continue
        pid_for_emp = emp_to_pid.get(emp_low, "")
        rc = pid_roles.get(pid_for_emp.lower(), "") if pid_for_emp else ""
        role_emp_stats[rc].append((emp_low, min(amts), max(amts), sum(amts) // len(amts), runs))
    for rc, cohort in role_emp_stats.items():
        if len(cohort) < 10:
            continue
        var_frac = sum(1 for _, lo, hi, _, _ in cohort if hi > lo) / len(cohort)
        if var_frac < 0.80:
            continue
        med_avg = sorted(avg for _, _, _, avg, _ in cohort)[len(cohort) // 2]
        for emp_low, lo, hi, avg, runs in cohort:
            if lo == hi and med_avg > 0 and avg > int(med_avg * 1.5):
                runs_sorted = sorted(runs, key=lambda r: (r.posting_date or date.min, r.entry_number))
                for r in runs_sorted:
                    add_signal(
                        r.entry_number,
                        RuleBucket.B2_CONCEALMENT,
                        "B2_FLAT_OUTLIER_GHOST_PAYROLL",
                        68.0,
                        f"Employee {emp_low} ({rc or 'staff'}) paid identical ${avg / 100:,.2f} across "
                        f"{len(runs)} runs ({avg / med_avg:.2f}x variable-pay cohort median ${med_avg / 100:,.2f}).",
                        actor_id=emp_to_pid.get(emp_low),
                    )

    # 2I. Void-storm AP supplier (abnormal repeated AP voids indicating unlogged/phantom goods deliveries).
    void_bills_by_party: dict[str, list[EntryRecord]] = defaultdict(list)
    nonvoid_bills_by_party: dict[str, list[EntryRecord]] = defaultdict(list)
    for b in ap_entries:
        pkey = _party_key(b)
        if not pkey:
            continue
        if b.memo.lower().startswith("void"):
            void_bills_by_party[pkey].append(b)
        elif b.entry_number not in resolved_map:
            nonvoid_bills_by_party[pkey].append(b)
    void_counts = sorted((len(v) for v in void_bills_by_party.values()), reverse=True)
    second_max_voids = void_counts[1] if len(void_counts) >= 2 else 0
    for pkey, vlist in void_bills_by_party.items():
        if len(vlist) >= 5 and len(vlist) >= max(5, second_max_voids * 3):
            nv_list = nonvoid_bills_by_party.get(pkey, [])
            v_dates = sorted(v.posting_date for v in vlist if v.posting_date is not None)
            min_vd = v_dates[0] if v_dates else date.min
            max_vd = v_dates[-1] if v_dates else date.max
            in_window = [
                b
                for b in nv_list
                if b.posting_date is not None
                and min_vd <= b.posting_date <= max_vd
                and b.total_debit_cents >= 1_000_000
            ]
            targets = in_window or nv_list
            label = (targets[0].extracted_party if targets else vlist[0].extracted_party) or pkey
            for b in targets:
                add_signal(
                    b.entry_number,
                    RuleBucket.B2_CONCEALMENT,
                    "B2_VOID_STORM_SUPPLIER",
                    68.0,
                    f"Supplier {label} has {len(vlist)} voided AP entries (next highest peer: {second_max_voids}); "
                    f"verify physical goods receipt & stores log.",
                    actor_id=b.preparer_id,
                )
        elif (
            inv_accounts
            and bool(set(entry.credit_accounts) & inv_accounts)
            and _SHRINKAGE_MEMO_RE.search(entry.memo)
            and entry.total_debit_cents >= shrink_min
        ):
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_LARGE_STOCK_SHRINKAGE",
                30.0,
                f"Large inventory shrinkage write-off (${entry.total_debit_cents / 100:,.2f}): {entry.memo}",
                actor_id=entry.preparer_id,
            )

        if _source_action(entry, source_actions) == "manual_journal" and _RECLASS_RE.search(entry.memo):
            add_signal(
                entry.entry_number,
                RuleBucket.B2_CONCEALMENT,
                "B2_EXPENSE_RECLASS",
                20.0,
                f"Manual expense reclassification (${entry.total_debit_cents / 100:,.2f}): {entry.memo}",
                actor_id=entry.preparer_id,
            )

    # ------------------------------------------------------------------
    # 3. Bucket 3: Context & Timing rules (all rule_config parameterized)
    # ------------------------------------------------------------------
    # 3A. Supplier payment-speed z-score outliers (+ rapid-payment guard).
    rapid_max_days = int(_cfg(config, "rapid_payment_max_days"))
    rapid_z_min = float(_cfg(config, "rapid_payment_zscore_min"))
    rapid_baseline_min = float(_cfg(config, "rapid_payment_baseline_min_days"))

    payment_pairs: list[tuple[EntryRecord, EntryRecord, str, int]] = []
    days_by_party: dict[str, list[int]] = defaultdict(list)
    for inv in ap_entries:
        pkey = _party_key(inv)
        if not pkey or not inv.document_number or inv.posting_date is None:
            continue
        if inv.entry_number in resolved_map:
            continue
        for pay in pymt_by_party_doc.get((pkey, inv.document_number.upper()), ()):
            if pay.posting_date is None or pay.entry_number in resolved_map:
                continue
            delta = (pay.posting_date - inv.posting_date).days
            if delta >= 0:
                payment_pairs.append((inv, pay, pkey, delta))
                days_by_party[pkey].append(delta)

    if payment_pairs:
        all_days = [d for _, _, _, d in payment_pairs]
        co_mean = sum(all_days) / len(all_days)
        co_var = sum((d - co_mean) ** 2 for d in all_days) / len(all_days)
        co_std = math.sqrt(co_var)
        sorted_days = sorted(all_days)
        co_median = sorted_days[len(sorted_days) // 2]

        sup_stats: dict[str, tuple[float, float]] = {}
        for pkey, dlist in days_by_party.items():
            if len(dlist) >= 3:
                s_mean = sum(dlist) / len(dlist)
                s_std = math.sqrt(sum((d - s_mean) ** 2 for d in dlist) / len(dlist))
                sup_stats[pkey] = (s_mean, s_std)

        for inv, pay, pkey, delta in payment_pairs:
            z_co = ((co_mean - delta) / co_std) if co_std > 0 else 0.0
            s_mean, s_std = sup_stats.get(pkey, (0.0, 0.0))
            z_sup = ((s_mean - delta) / s_std) if s_std > 0 else 0.0
            is_fast_vs_terms = (
                delta <= rapid_max_days
                and max(co_mean, float(co_median)) >= rapid_baseline_min
            )
            if z_co >= rapid_z_min or z_sup >= rapid_z_min or is_fast_vs_terms:
                best_z = max(z_co, z_sup)
                label = inv.extracted_party or pkey
                add_signal(
                    inv.entry_number,
                    RuleBucket.B3_TIMING,
                    "B3_RAPID_PAYMENT_OUTLIER",
                    25.0,
                    f"Invoice {inv.document_number} ({label}) paid in {delta}d ({pay.entry_number}; "
                    f"baseline {co_mean:.1f}d, z={best_z:.2f}).",
                    linked_entry=pay.entry_number,
                    actor_id=inv.preparer_id,
                )
                add_signal(
                    pay.entry_number,
                    RuleBucket.B3_TIMING,
                    "B3_RAPID_PAYMENT_OUTLIER",
                    25.0,
                    f"Paid {label} invoice {inv.document_number} ({inv.entry_number}) in {delta}d "
                    f"(baseline {co_mean:.1f}d, z={best_z:.2f}).",
                    linked_entry=inv.entry_number,
                    actor_id=pay.preparer_id,
                )

    # 3B. Post-period credit-note reversals (dataset-agnostic year boundary & prior-quarter refs).
    post_period_days = int(_cfg(config, "post_period_reversal_days"))
    sales_entries = [e for e in entries if _source_action(e, source_actions) == "sales"]
    distinct_years = sorted({e.fiscal_year for e in sales_entries if e.fiscal_year is not None})
    sale_by_doc: dict[str, EntryRecord] = {
        e.document_number.upper(): e
        for e in sales_entries
        if e.document_number and not _CREDIT_NOTE_RE.search(e.memo)
    }

    for y_idx in range(len(distinct_years) - 1):
        yr_prev = distinct_years[y_idx]
        yr_next = distinct_years[y_idx + 1]
        if yr_next != yr_prev + 1:
            continue
        cutoff_start = date(yr_prev, 11, 1)
        cutoff_end = date(yr_next, 1, 1) + timedelta(days=post_period_days)

        late_sales_by_cust: dict[str, list[EntryRecord]] = defaultdict(list)
        for s in sales_entries:
            pkey = _party_key(s)
            if (
                pkey
                and s.posting_date is not None
                and cutoff_start <= s.posting_date <= date(yr_prev, 12, 31)
                and not _CREDIT_NOTE_RE.search(s.memo)
            ):
                late_sales_by_cust[pkey].append(s)

        for cn in sales_entries:
            pkey = _party_key(cn)
            if (
                not pkey
                or cn.posting_date is None
                or not (date(yr_next, 1, 1) <= cn.posting_date <= cutoff_end)
                or not _CREDIT_NOTE_RE.search(cn.memo)
            ):
                continue
            for sale in late_sales_by_cust.get(pkey, ()):
                amt_close = abs(sale.total_debit_cents - cn.total_debit_cents) <= max(
                    sale.total_debit_cents // 5, 10_000
                )
                if not _is_system_preparer(sale, system_labels) or amt_close:
                    label = sale.extracted_party or pkey
                    add_signal(
                        sale.entry_number,
                        RuleBucket.B3_TIMING,
                        "B3_POST_PERIOD_CREDIT_REVERSAL",
                        25.0,
                        f"Late-{yr_prev} sale (${sale.total_debit_cents / 100:,.2f}) to {label} "
                        f"followed by post-period credit note {cn.entry_number} "
                        f"(${cn.total_debit_cents / 100:,.2f}).",
                        linked_entry=cn.entry_number,
                        actor_id=sale.preparer_id,
                    )
                    add_signal(
                        cn.entry_number,
                        RuleBucket.B3_TIMING,
                        "B3_POST_PERIOD_CREDIT_REVERSAL",
                        25.0,
                        f"Post-period credit note (${cn.total_debit_cents / 100:,.2f}) reversing "
                        f"late-{yr_prev} sale {sale.entry_number} ({label}).",
                        linked_entry=sale.entry_number,
                        actor_id=cn.preparer_id,
                    )

    # Also catch credit notes explicitly referencing an earlier quarter-end invoice across period boundary.
    for cn in sales_entries:
        if not _CREDIT_NOTE_RE.search(cn.memo) or cn.posting_date is None:
            continue
        for regex in (_INV_REF_RE, _FOR_INV_RE):
            m = regex.search(cn.memo)
            if not m:
                continue
            ref_sale = sale_by_doc.get(m.group(1).upper())
            if (
                ref_sale is not None
                and ref_sale.posting_date is not None
                and ref_sale.period < cn.period
                and ref_sale.posting_date.month in (3, 6, 9, 12)
                and 0 < (cn.posting_date - ref_sale.posting_date).days <= post_period_days
            ):
                label = ref_sale.extracted_party or _party_key(ref_sale) or "customer"
                add_signal(
                    ref_sale.entry_number,
                    RuleBucket.B3_TIMING,
                    "B3_POST_PERIOD_CREDIT_REVERSAL",
                    25.0,
                    f"Quarter-end sale ({ref_sale.document_number}, {label}) reversed post-period by "
                    f"credit note {cn.entry_number}.",
                    linked_entry=cn.entry_number,
                    actor_id=ref_sale.preparer_id,
                )
                add_signal(
                    cn.entry_number,
                    RuleBucket.B3_TIMING,
                    "B3_POST_PERIOD_CREDIT_REVERSAL",
                    25.0,
                    f"Post-period credit note reversing quarter-end sale {ref_sale.entry_number} ({label}).",
                    linked_entry=ref_sale.entry_number,
                    actor_id=cn.preparer_id,
                )

    # 3C. Quarter-end manual postings & round-thousand manual entries.
    round_min = int(_cfg(config, "round_amount_min_cents"))
    round_mult = int(_cfg(config, "round_amount_multiple_cents"))

    for entry in entries:
        if _is_system_preparer(entry, system_labels):
            continue
        if entry.posting_date is not None:
            m, d = entry.posting_date.month, entry.posting_date.day
            if (m in (3, 12) and d >= 29) or (m in (6, 9) and d >= 28):
                add_signal(
                    entry.entry_number,
                    RuleBucket.B3_TIMING,
                    "B3_QUARTER_END_MANUAL",
                    10.0,
                    f"Manual {entry.source} entry posted in final 3 days of quarter ({entry.posting_date}).",
                    actor_id=entry.preparer_id,
                )
        action = _source_action(entry, source_actions)
        if (
            action not in {"property", "treasury"}
            and round_mult > 0
            and entry.total_debit_cents >= round_min
            and entry.total_debit_cents % round_mult == 0
            and not _is_insurance_premium_entry(entry, insurance_accounts, insurance_policy_ids)
        ):
            add_signal(
                entry.entry_number,
                RuleBucket.B3_TIMING,
                "B3_ROUND_THOUSAND_MANUAL",
                10.0,
                f"Exact round manual {entry.source} entry (${entry.total_debit_cents / 100:,.2f}).",
                actor_id=entry.preparer_id,
            )

    # ------------------------------------------------------------------
    # 4. Compute composite scores with synergy + resolution discounting & persist via COPY
    # ------------------------------------------------------------------
    syn2 = float(_cfg(config, "synergy_2_mult"))
    syn3 = float(_cfg(config, "synergy_3_mult"))
    res_disc = float(_cfg(config, "resolution_discount"))

    results: dict[str, EntryRiskResult] = {}
    signal_rows: list[tuple[Any, ...]] = []
    score_rows: list[tuple[Any, ...]] = []

    for en in sorted(signals_by_entry):
        sigs = signals_by_entry[en]
        raw_points = round(sum(s.points for s in sigs), 2)
        buckets_hit = len({s.bucket for s in sigs})
        synergy_mult = syn3 if buckets_hit >= 3 else (syn2 if buckets_hit == 2 else 1.0)
        is_resolved = en in resolved_map
        resolved_by = resolved_map.get(en)
        disc = res_disc if is_resolved else 1.0
        final_score = round(raw_points * synergy_mult * disc, 2)
        amt = entry_map[en].total_debit_cents
        rwd = round((final_score / 100.0) * (amt / 100.0), 2)
        rcodes = sorted({s.rule_code for s in sigs})

        results[en] = EntryRiskResult(
            entry_number=en,
            raw_points=raw_points,
            buckets_hit=buckets_hit,
            synergy_mult=synergy_mult,
            is_resolved=is_resolved,
            resolved_by=resolved_by,
            final_score=final_score,
            amount_cents=amt,
            risk_weighted_dollars=rwd,
            rule_codes=rcodes,
            signals=sigs,
        )
        for s in sigs:
            signal_rows.append(
                (s.entry_number, s.bucket.value, s.rule_code, s.points, s.explanation, s.linked_entry, s.actor_id)
            )
        score_rows.append(
            (
                en,
                raw_points,
                buckets_hit,
                synergy_mult,
                is_resolved,
                resolved_by,
                final_score,
                amt,
                rwd,
                _pg_text_array(rcodes),
            )
        )

    with conn.cursor() as cur:
        if signal_rows:
            db.stream_copy_rows(
                cur,
                "entry_risk_signals",
                ("entry_number", "bucket", "rule_code", "points", "explanation", "linked_entry", "actor_id"),
                signal_rows,
            )
        if score_rows:
            db.stream_copy_rows(
                cur,
                "entry_risk_scores",
                (
                    "entry_number",
                    "raw_points",
                    "buckets_hit",
                    "synergy_mult",
                    "is_resolved",
                    "resolved_by",
                    "final_score",
                    "amount_cents",
                    "risk_weighted_dollars",
                    "rule_codes",
                ),
                score_rows,
            )

    return results, entry_map
