"""Dataset-agnostic governance, access and Counterparty checks over ingested records."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from typing import Any

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from cortea.ledger import norm_entity_name
from cortea.models import Finding, Severity
from cortea.records import normalize_archetype_overrides

DEFAULT_CONFIG: dict[str, Any] = {
    "payment_weekdays": [1, 2, 3, 4, 5],  # ISO: Monday–Friday
    "expense_receipt_cap_cents": 10_000,
    "expense_second_approval_threshold_cents": 100_000,
    "purchase_order_approval_threshold_cents": 1_000_000,
    "role_title_overrides": {},
    "account_archetype_overrides": {},
    "source_actions": {
        "general": "manual_journal",
        "general ledger": "manual_journal",
        "manual journal": "manual_journal",
        "manual journals": "manual_journal",
        "accounts payable": "supplier_invoice",
        "ap": "supplier_invoice",
        "supplier invoices": "supplier_invoice",
        "vendor invoices": "supplier_invoice",
        "cash disbursements": "payment_run",
        "payment run": "payment_run",
        "payment runs": "payment_run",
        "wire payment": "wire_payment",
        "wire payments": "wire_payment",
        "wire transfers": "wire_payment",
        "outbound wires": "wire_payment",
        "expense claims": "expense_claim",
        "expense claim": "expense_claim",
        "payroll": "payroll",
        "sales": "sales",
        "inventory": "inventory",
        "purchasing": "purchase_order",
        "procurement": "purchase_order",
        "purchase orders": "purchase_order",
        "property": "property",
        "treasury": "treasury",
    },
    "action_memo_patterns": {
        "wire_payment": r"^\s*(?:(?:outbound|outgoing)\s+wire|wire\s+(?:payment|transfer))\y",
        "payment_run": r"^\s*(?:ap\s+(?:pymt|payment)|supplier\s+payment|payment\s+run)\y",
        "purchase_order": r"^\s*(?:purchase order|po)\s+[A-Z0-9-]*[0-9]\y",
        "period_end_close": (
            r"\y(?:(?:period|month|quarter|year)[ -]end|close|closing|accrual|reclass|"
            r"depreciation|amorti[sz]ation|adjusting entry)\y"
        ),
    },
    "action_document_patterns": {
        "wire_payment": r"^(?:(?:outbound|outgoing)[ -])?wire(?:[ -]|$)",
        "purchase_order": r"^po(?:[ -]|$)",
    },
    "access_right_patterns": {
        "manual_journal": r"\b(?:post|enter|create) manual journals?\b",
        "period_end_close": r"\b(?:post|enter|create) manual journals?\b",
        "supplier_invoice": r"\b(?:enter|post|create) (?:supplier|vendor|ap) invoices?\b",
        "payment_run": r"\b(?:release|run|process) (?:supplier )?payment runs?\b",
        "wire_payment": r"\b(?:release payment runs?|(?:initiate|release|send) (?:outbound )?wires?)\b",
        "expense_claim": r"\b(?:submit|enter|post) expense claims?\b",
        "payroll": r"\b(?:run|post|process) payroll\b",
    },
    "approval_scope_actions": {
        "period end close": ["period_end_close"],
        "month end close": ["period_end_close"],
        "period end close journals": ["period_end_close"],
        "standing journal approval": ["manual_journal", "period_end_close"],
        "journal approval": ["manual_journal", "period_end_close"],
        "manual journals": ["manual_journal", "period_end_close"],
        "general ledger": ["manual_journal", "period_end_close"],
        "wire payments": ["wire_payment"],
        "outbound wires": ["wire_payment"],
        "payments": ["payment_run", "wire_payment"],
        "payment runs": ["payment_run"],
        "accounts payable": ["supplier_invoice", "payment_run"],
        "supplier invoices": ["supplier_invoice"],
        "payroll": ["payroll"],
        "sales": ["sales"],
        "expense claims": ["expense_claim"],
        "purchase orders": ["purchase_order"],
    },
    "approval_function_patterns": {
        "manual_journal": r"\b(?:finance|accounting|controller|general ledger)\b",
        "period_end_close": r"\b(?:finance|accounting|controller|general ledger)\b",
        "supplier_invoice": r"\b(?:finance|accounting|controller|accounts payable|procurement)\b",
        "payment_run": r"\b(?:treasury|finance|accounting|controller|accounts payable)\b",
        "wire_payment": r"\b(?:treasury|finance|accounting|controller)\b",
        "payroll": r"\b(?:payroll|human resources)\b",
        "sales": r"\b(?:sales|commercial|accounts receivable)\b",
        "purchase_order": r"\b(?:purchasing|procurement|buyer)\b",
        "inventory": r"\b(?:inventory|stores|warehouse|finance|accounting)\b",
        "property": r"\b(?:property|facilities|finance|accounting|controller)\b",
        "treasury": r"\b(?:treasury|finance|accounting|controller)\b",
    },
    "system_actor_labels": ["system", "automated", "automation"],
    "counterparty_memo_patterns": [
        (
            r"^\s*(?:(?:void duplicate entry|correction of keying error|refund)\s+-\s+)?"
            r"(?:wire (?:payment|transfer)|outbound wire)\s+-\s+(.+?)(?:\s+(?:"
            r"settlement|monthly retainer|membership dues|service fee|"
            r"per agreement|retainer|advisory|premium|payroll withholdings|sales tax|property tax|"
            r"interest|repayment|fee|rent|dividend|purchase|closing)\y.*)?\s*$"
        ),
        (
            r"^\s*(?:(?:void duplicate entry|correction of keying error|refund)\s+-\s+)?"
            r"(?:(?:ap pymt|ap payment|cust rcpt|deposit|credit note)\s+-\s+)?"
            r"(.+?)\s+(?:duplicate pymt inv|inv|credit note)\s+\S.*$"
        ),
        r"^\s*(?:ap pymt|ap payment|cust rcpt|deposit)\s+-\s+(.+?)\s*$",
        (
            r"^\s*(?:interest|install?ment|drawdown|arrangement fee|commitment fee)\s+"
            r"(?:[A-Z0-9]+-[A-Z0-9-]+\s+)+(?:Q[1-4]\s+)?"
            r"(.+?\s+(?:inc\.?|llc|corp\.?|ltd\.?|plc))\s*$"
        ),
    ],
    "disclosure_name_pattern": (
        r"\b(?:owns|works\s+(?:at|for)|employed\s+(?:at|by)|director\s+of)\s+"
        r"(.+?)(?=\s*,\s+which\b|\s+which\b|[;\n]|$)"
    ),
}

_WORDS = re.compile(r"[^a-z0-9]+")
_PERSON_REF = re.compile(r"\((p-\d+)\)\s*$", re.IGNORECASE)
_PARTY_REF = re.compile(
    r"\s+\((?:(?:supplier|customer|vendor|party)[- ]\w[\w-]*)\)\s*$", re.IGNORECASE
)
_DISCLOSURE_RECORD = re.compile(
    r"(?<!non )\b(?:disclosures?|outside interests?|conflicts? of interest)\b"
)
_PARTY_FIELD = re.compile(
    r"(?:^(?:external |legal |contract )?| )"
    r"(?:counter ?party|party|payee|vendor|supplier|customer|dealer|contractor|lessor|landlord|"
    r"lessee|lender|borrower|bank|insurer|underwriter|beneficiary|broker|seller|buyer|"
    r"tax authority|entity|organisation|organization)(?: (?:legal |registered )?name)?$"
)
# Document text has lost HTML field boundaries. Prefer explicit labels and only
# treat properly capitalized legal names as corroboration in unstructured prose.
_CORPORATE_NAME = re.compile(
    r"\b[A-Z][A-Za-z'&.-]*(?:\s+[A-Z][A-Za-z'&.-]*){0,5}(?:,\s*|\s+)"
    r"(?:Inc\.?|LLC|Ltd\.?|Corp\.?|Corporation|Limited|PLC|LLP)(?![\w])"
)


def _words(value: str | None) -> str:
    return _WORDS.sub(" ", (value or "").lower()).strip()


def _party_norm(value: str | None) -> str:
    return norm_entity_name(_PARTY_REF.sub("", value.strip())) if value else ""


def _casefolded(value: str | None) -> str:
    return (value or "").strip().lower()


def _known_actor_aliases(
    rows: list[tuple[Any, ...]], index: int, normalize: Callable[[str | None], str]
) -> dict[str, str]:
    unique: dict[str, str] = {}
    ambiguous: set[str] = set()
    for row in rows:
        alias = normalize(row[index])
        person = _casefolded(row[0])
        if alias and unique.setdefault(alias, person) != person:
            ambiguous.add(alias)
    return {alias: person for alias, person in unique.items() if alias not in ambiguous}


@dataclass(slots=True)
class _Actors:
    ids: dict[str, str]
    employees: dict[str, str]
    names: dict[str, str]
    policies: list[dict[str, Any]]
    has_access_matrix: bool = False

    def resolve(self, actor_id: str | None, name: str | None) -> str | None:
        identifier = _casefolded(actor_id)
        if identifier == "-":
            identifier = ""
        embedded = _PERSON_REF.search(identifier or name or "")
        if embedded:
            return self.ids.get(embedded[1].lower())
        if identifier:
            return self.ids.get(identifier) or self.employees.get(identifier)
        display_id = _casefolded(name)
        return self.ids.get(display_id) or self.employees.get(display_id) or self.names.get(_words(name))


def _compile_patterns(patterns: dict[str, str]) -> dict[str, re.Pattern[str]]:
    return {action: re.compile(pattern, re.IGNORECASE) for action, pattern in patterns.items()}


def _scope(scope: str | None, named_scopes: dict[str, list[str]]) -> list[str]:
    return named_scopes.get(_words(scope), [])


def _actor_policies(conn: psycopg.Connection[Any], config: dict[str, Any]) -> _Actors:
    rows = conn.execute(
        "SELECT person_id, employee_no, name, title, role_code, department, manager_person_id "
        "FROM staff ORDER BY person_id"
    ).fetchall()
    actors = _Actors(
        _known_actor_aliases(rows, 0, _casefolded),
        _known_actor_aliases(rows, 1, _casefolded),
        _known_actor_aliases(rows, 2, _words),
        [],
    )
    authorities: dict[str, tuple[int | None, bool, str | None]] = {}
    roles_by_title: dict[str, list[str]] = defaultdict(list)
    for role, title, limit, unlimited, scope in conn.execute(
        "SELECT role_code, title, approval_limit_cents, is_unlimited, scope FROM authority_limits "
        "ORDER BY role_code"
    ):
        role_key, title_key = _casefolded(role), _casefolded(title)
        authorities[role_key] = (limit, unlimited, scope)
        # Ticket 02 used a display title even for its synthetic, unmapped role.
        if title_key and (role_key, title_key, limit, unlimited, _casefolded(scope)) != (
            "staff", "general operational staff", 0, False, "none",
        ):
            roles_by_title[title_key].append(role_key)
    rights: dict[str, list[str]] = defaultdict(list)
    for role, right in conn.execute("SELECT role_code, right_name FROM access_rights"):
        rights[_casefolded(role)].append(_words(right))
    role_overrides = {
        _words(title): _casefolded(role) for title, role in config["role_title_overrides"].items()
    }
    scopes = {_words(label): actions for label, actions in config["approval_scope_actions"].items()}
    access = _compile_patterns(config["access_right_patterns"])
    functions = _compile_patterns(config["approval_function_patterns"])
    actors.has_access_matrix = bool(rights)
    # Compute baseline actions granted to >= 80% of mapped roles (e.g. submitting own expense claims)
    # so unmapped operational staff roles inherit universal employee actions instead of false-flagging.
    baseline_access_actions: list[str] = []
    if rights:
        min_roles = max(1, int(len(rights) * 0.8))
        for action, pattern in access.items():
            if sum(1 for r_list in rights.values() if any(pattern.search(r) for r in r_list)) >= min_roles:
                baseline_access_actions.append(action)

    direct_mgr: dict[str, str | None] = {}
    for person, _, _, _, _, _, manager in rows:
        direct_mgr[_casefolded(person)] = actors.resolve(manager, None)

    for person, _, _, title, role, department, manager in rows:
        pid_key = _casefolded(person)
        effective_role = role_overrides.get(_words(title))
        if effective_role is None:
            # A persisted fallback or previous override is not proof of a title mapping.
            mapped_roles = roles_by_title.get(_casefolded(title), ())
            recorded_role = _casefolded(role)
            if recorded_role in mapped_roles:
                effective_role = recorded_role
            else:
                effective_role = mapped_roles[0] if len(mapped_roles) == 1 else ""
        limit, unlimited, scope = authorities.get(effective_role, (0, False, None))
        function = _words(f"{title} {department or ''} {effective_role}")
        own_function = _words(scope) == "own function"
        all_actions = _words(scope) in {"all", "all functions", "all transactions"}
        role_rights = rights.get(effective_role, ())
        if role_rights:
            actor_access = [
                action for action, pattern in access.items()
                if any(pattern.search(right) for right in role_rights)
            ]
        elif not effective_role or (limit == 0 and not unlimited and _words(scope) == "none"):
            actor_access = list(baseline_access_actions)
        else:
            actor_access = []
        # Walk up to 4 levels of reporting hierarchy so skip-level/division directors can second-approve expenses.
        ancestors: list[str] = []
        cur_mgr = direct_mgr.get(pid_key)
        seen_mgrs: set[str] = {pid_key}
        for _ in range(4):
            if not cur_mgr or cur_mgr in seen_mgrs:
                break
            ancestors.append(cur_mgr)
            seen_mgrs.add(cur_mgr)
            cur_mgr = direct_mgr.get(cur_mgr)
        actors.policies.append({
            "person_id": pid_key,
            "role_code": effective_role or "unmapped staff",
            "department": _words(department),
            "manager_id": direct_mgr.get(pid_key),
            "manager_chain": ancestors,
            "approval_limit": limit,
            "unlimited": unlimited,
            "all_actions": all_actions,
            "own_function": own_function,
            "scope_actions": (
                [action for action, pattern in functions.items() if pattern.search(function)]
                if own_function else _scope(scope, scopes)
            ),
            "access_actions": actor_access,
        })
    return actors


def _grants(
    conn: psycopg.Connection[Any], actors: _Actors, config: dict[str, Any]
) -> list[dict[str, Any]]:
    scopes = {_words(label): actions for label, actions in config["approval_scope_actions"].items()}
    grants = []
    for grantor, grantor_name, delegate, delegate_name, start, end, scope in conn.execute(
        "SELECT from_person_id, from_name, to_person_id, to_name, valid_from, valid_to, scope "
        "FROM delegations"
    ):
        recipient = actors.resolve(delegate, delegate_name)
        if recipient:
            giver = actors.resolve(grantor, grantor_name)
            grants.append({
                "delegate_id": recipient,
                "grantor_id": giver if giver != recipient else None,
                "valid_from": start.isoformat() if start else None,
                "valid_to": end.isoformat() if end else None,
                "all_actions": _words(scope) in {"all", "all functions", "all transactions"},
                "scope_actions": _scope(scope, scopes),
            })
    return grants


def _payment_accounts(
    conn: psycopg.Connection[Any], config: dict[str, Any]
) -> tuple[list[str], list[str]]:
    overrides = normalize_archetype_overrides(config["account_archetype_overrides"])
    archetypes = dict(conn.execute("SELECT account_code, archetype FROM accounts"))
    archetypes.update(overrides)
    return (
        [code for code, kind in archetypes.items() if kind == "CASH"],
        [code for code, kind in archetypes.items() if kind == "AP"],
    )


_GOVERNANCE_SQL = r"""
WITH policies AS MATERIALIZED (
    SELECT * FROM jsonb_to_recordset(%(policies)s::jsonb) AS p(
        person_id text, role_code text, department text, manager_id text, manager_chain text[],
        approval_limit bigint, unlimited boolean, all_actions boolean, own_function boolean,
        scope_actions text[], access_actions text[]
    )
), grant_sets AS MATERIALIZED (
    SELECT g.delegate_id,
           jsonb_agg(jsonb_build_object(
               'grantor_id', g.grantor_id, 'valid_from', g.valid_from, 'valid_to', g.valid_to,
               'all_actions', g.all_actions, 'scope_actions', g.scope_actions,
               'approval_limit', p.approval_limit, 'unlimited', p.unlimited,
               'grantor_all_actions', p.all_actions, 'grantor_own_function', p.own_function,
               'grantor_scope_actions', p.scope_actions, 'grantor_department', p.department
           )) AS grants
    FROM jsonb_to_recordset(%(grants)s::jsonb) AS g(
        delegate_id text, grantor_id text, valid_from date, valid_to date,
        all_actions boolean, scope_actions text[]
    )
    LEFT JOIN policies p ON p.person_id = g.grantor_id
    GROUP BY g.delegate_id
), classified AS (
    SELECT j.entry_number, j.posting_date, j.source,
           greatest(abs(j.total_debit_cents::numeric), abs(j.total_credit_cents::numeric)) AS amount,
           prep.ref AS prep_ref, appr.ref AS appr_ref,
           mapped.action AS source_action,
           (coalesce(embedded.prep, normalized.prep_id) =
            coalesce(embedded.appr, normalized.appr_id)) AS same_reported_id,
           CASE
               WHEN mapped.action = 'wire_payment'
                    OR j.document_number ~* %(wire_doc)s OR j.memo ~* %(wire_memo)s
                   THEN 'wire_payment'
               WHEN mapped.action = 'payment_run' OR j.memo ~* %(payment_memo)s
                    OR (mapped.action IN ('supplier_invoice', 'manual_journal')
                        AND j.credit_accounts && %(cash)s::text[]
                        AND j.debit_accounts && %(payables)s::text[])
                   THEN 'payment_run'
               WHEN mapped.action = 'manual_journal' AND j.memo ~* %(close_memo)s
                   THEN 'period_end_close'
               ELSE coalesce(mapped.action, 'unclassified')
           END AS action,
           (j.document_number ~* %(po_doc)s OR j.memo ~* %(po_memo)s) AS purchase_order,
           prep.person_id AS preparer_id, appr.person_id AS approver_id
    FROM journal_entries j
    CROSS JOIN LATERAL (VALUES (
        nullif(nullif(lower(btrim(j.preparer_id)), ''), '-'),
        nullif(nullif(lower(btrim(j.approver_id)), ''), '-'),
        btrim(regexp_replace(lower(coalesce(j.preparer_name, '')), '[^a-z0-9]+', ' ', 'g')),
        btrim(regexp_replace(lower(coalesce(j.approver_name, '')), '[^a-z0-9]+', ' ', 'g'))
    )) AS normalized(prep_id, appr_id, prep_name, appr_name)
    CROSS JOIN LATERAL (VALUES (
        %(sources)s::jsonb ->> btrim(regexp_replace(lower(j.source), '[^a-z0-9]+', ' ', 'g'))
    )) AS mapped(action)
    CROSS JOIN LATERAL (VALUES (
        substring(coalesce(normalized.prep_id, lower(j.preparer_name)) from '\((p-[0-9]+)\)\s*$'),
        substring(coalesce(normalized.appr_id, lower(j.approver_name)) from '\((p-[0-9]+)\)\s*$')
    )) AS embedded(prep, appr)
    CROSS JOIN LATERAL (VALUES (
        coalesce(embedded.prep, normalized.prep_id,
                 CASE WHEN normalized.prep_name <> '' AND
                           NOT (normalized.prep_name = ANY(%(system)s::text[]))
                      THEN btrim(j.preparer_name) END),
        CASE WHEN embedded.prep IS NOT NULL THEN %(ids)s::jsonb ->> embedded.prep
             WHEN normalized.prep_id IS NOT NULL THEN
                 coalesce(%(ids)s::jsonb ->> normalized.prep_id, %(employees)s::jsonb ->> normalized.prep_id)
             ELSE coalesce(%(ids)s::jsonb ->> lower(btrim(j.preparer_name)),
                           %(employees)s::jsonb ->> lower(btrim(j.preparer_name)),
                           %(names)s::jsonb ->> normalized.prep_name) END
    )) AS prep(ref, person_id)
    CROSS JOIN LATERAL (VALUES (
        coalesce(embedded.appr, normalized.appr_id,
                 CASE WHEN normalized.appr_name <> '' AND
                           NOT (normalized.appr_name = ANY(%(system)s::text[]))
                      THEN btrim(j.approver_name) END),
        CASE WHEN embedded.appr IS NOT NULL THEN %(ids)s::jsonb ->> embedded.appr
             WHEN normalized.appr_id IS NOT NULL THEN
                 coalesce(%(ids)s::jsonb ->> normalized.appr_id, %(employees)s::jsonb ->> normalized.appr_id)
             ELSE coalesce(%(ids)s::jsonb ->> lower(btrim(j.approver_name)),
                           %(employees)s::jsonb ->> lower(btrim(j.approver_name)),
                           %(names)s::jsonb ->> normalized.appr_name) END
    )) AS appr(ref, person_id)
), direct AS (
    SELECT e.*, p.role_code AS preparer_role, a.role_code AS approver_role,
           p.department AS prep_department, p.manager_id AS prep_manager,
           coalesce(p.manager_chain, ARRAY[]::text[]) AS prep_manager_chain,
           CASE WHEN %(has_access_matrix)s AND p.person_id IS NOT NULL
                     AND access.action = ANY(%(covered_access)s::text[])
                     AND NOT (access.action = ANY(p.access_actions))
                THEN access.action END AS missing_access_action,
           (coalesce(a.unlimited, false)
            OR coalesce(a.approval_limit > 0 AND e.amount <= a.approval_limit, false)) AS amount_ok,
           coalesce(a.all_actions OR e.action = ANY(a.scope_actions)
             OR (a.own_function AND e.action IN ('expense_claim', 'unclassified')
                 AND (a.person_id = p.manager_id
                      OR a.person_id = ANY(coalesce(p.manager_chain, ARRAY[]::text[]))
                      OR (a.department <> '' AND a.department = p.department))), false) AS scope_ok
    FROM classified e
    LEFT JOIN policies p ON p.person_id = e.preparer_id
    LEFT JOIN policies a ON a.person_id = e.approver_id
    CROSS JOIN LATERAL (VALUES (
        CASE WHEN e.source_action = 'manual_journal' THEN 'manual_journal' ELSE e.action END
    )) access(action)
), decisions AS (
    SELECT e.*,
           CASE
               WHEN e.approver_id IS NULL OR (e.amount_ok AND e.scope_ok) THEN NULL
               WHEN d.valid_authority THEN NULL
               WHEN d.active_in_scope AND NOT d.grantor_scope THEN 'delegation_grantor_scope'
               WHEN d.active_in_scope THEN 'authority_limit'
               WHEN d.active THEN 'delegation_scope'
               WHEN d.in_scope THEN 'delegation_window'
               WHEN NOT e.amount_ok THEN 'authority_limit'
               ELSE 'authority_scope'
           END AS authority_problem,
           (e.action = 'payment_run' AND NOT (
               extract(isodow FROM e.posting_date)::int = ANY(%(weekdays)s::int[])
           )) AS off_schedule,
           (e.action = 'expense_claim' AND e.amount >= %(expense_receipt)s) AS expense_receipt,
           (e.action = 'expense_claim' AND e.amount >= %(expense_second)s) AS expense_second,
           (e.purchase_order AND e.amount >= %(po_threshold)s) AS po_threshold
    FROM direct e
    LEFT JOIN grant_sets gs ON gs.delegate_id = e.approver_id AND NOT (e.amount_ok AND e.scope_ok)
    LEFT JOIN LATERAL (
        SELECT bool_or(valid_date AND scope_matches AND grantor_scope AND amount_matches)
                   AS valid_authority,
               bool_or(valid_date AND scope_matches) AS active_in_scope,
               bool_or(valid_date AND scope_matches AND grantor_scope) AS grantor_scope,
               bool_or(valid_date) AS active,
               bool_or(scope_matches) AS in_scope
        FROM (
            SELECT coalesce(e.posting_date BETWEEN g.valid_from AND g.valid_to, false) AS valid_date,
                   (g.all_actions OR e.action = ANY(g.scope_actions)) AS scope_matches,
                   coalesce(g.grantor_all_actions OR e.action = ANY(g.grantor_scope_actions)
                       OR (g.grantor_own_function AND e.action IN ('expense_claim', 'unclassified')
                           AND (g.grantor_id = e.prep_manager
                                OR g.grantor_id = ANY(e.prep_manager_chain)
                                OR (g.grantor_department <> ''
                                    AND g.grantor_department = e.prep_department))), false)
                       AS grantor_scope,
                   (coalesce(g.unlimited, false) OR
                    coalesce(g.approval_limit > 0 AND e.amount <= g.approval_limit, false))
                       AS amount_matches
            FROM jsonb_to_recordset(gs.grants) AS g(
                grantor_id text, valid_from date, valid_to date, all_actions boolean,
                scope_actions text[], approval_limit bigint, unlimited boolean,
                grantor_all_actions boolean, grantor_own_function boolean,
                grantor_scope_actions text[], grantor_department text
            )
        ) candidates
    ) d ON true
)
SELECT entry_number, source, action, amount, prep_ref, appr_ref, preparer_id, approver_id,
       preparer_role, approver_role, same_reported_id, missing_access_action, authority_problem,
       off_schedule,
       expense_receipt, expense_second, po_threshold
FROM decisions
WHERE (%(has_records)s AND ((preparer_id IS NULL AND prep_ref IS NOT NULL)
                            OR (approver_id IS NULL AND appr_ref IS NOT NULL)))
   OR preparer_id = approver_id OR same_reported_id
   OR missing_access_action IS NOT NULL OR authority_problem IS NOT NULL
   OR off_schedule OR expense_receipt OR expense_second OR po_threshold
"""


def _governance(
    conn: psycopg.Connection[Any], actors: _Actors, config: dict[str, Any], *, has_records: bool
) -> list[Finding]:
    cash, payables = _payment_accounts(conn, config) if has_records else ([], [])
    memo_patterns = config["action_memo_patterns"]
    document_patterns = config["action_document_patterns"]
    params = {
        "policies": Jsonb(actors.policies),
        "grants": Jsonb(_grants(conn, actors, config) if has_records else []),
        "sources": Jsonb({_words(source): action for source, action in config["source_actions"].items()}),
        "ids": Jsonb(actors.ids),
        "employees": Jsonb(actors.employees),
        "names": Jsonb(actors.names),
        "system": [_words(label) for label in config["system_actor_labels"]],
        "wire_doc": document_patterns.get("wire_payment"),
        "wire_memo": memo_patterns.get("wire_payment"),
        "payment_memo": memo_patterns.get("payment_run"),
        "close_memo": memo_patterns.get("period_end_close"),
        "po_memo": memo_patterns.get("purchase_order"),
        "po_doc": document_patterns.get("purchase_order"),
        "cash": cash,
        "payables": payables,
        "has_records": has_records,
        "has_access_matrix": actors.has_access_matrix,
        "covered_access": list(config["access_right_patterns"]),
        "weekdays": config["payment_weekdays"],
        "expense_receipt": config["expense_receipt_cap_cents"],
        "expense_second": config["expense_second_approval_threshold_cents"],
        "po_threshold": config["purchase_order_approval_threshold_cents"],
    }
    findings: list[Finding] = []
    for (
        entry, source, action, amount, prep_ref, appr_ref, preparer, approver, preparer_role,
        approver_role, same_reported_id, access, authority, off_schedule, expense_receipt,
        expense_second, po_threshold,
    ) in conn.execute(_GOVERNANCE_SQL, params):
        label = action.replace("_", " ")
        if has_records and prep_ref and not preparer:
            findings.append(Finding(
                "UNKNOWN_PREPARER", Severity.MEDIUM,
                f"Preparer {prep_ref!r} was not resolved in the staff directory.", entry, prep_ref, "staff",
            ))
        if has_records and appr_ref and not approver:
            findings.append(Finding(
                "UNKNOWN_APPROVER", Severity.MEDIUM,
                f"Approver {appr_ref!r} was not resolved in the staff directory.", entry, appr_ref, "staff",
            ))
        if same_reported_id or (preparer is not None and preparer == approver):
            findings.append(Finding(
                "SELF_APPROVAL", Severity.HIGH,
                "The preparer and approver refer to the same actor.",
                entry, preparer or prep_ref, "staff" if preparer else None,
            ))
        if access:
            access_label = access.replace("_", " ")
            findings.append(Finding(
                "ACCESS_RIGHT_MISMATCH", Severity.MEDIUM,
                f"Preparer role {preparer_role!r} has no listed right for {access_label} "
                f"(Source: {source}).",
                entry, preparer, "access_rights",
            ))
        if authority == "delegation_window":
            findings.append(Finding(
                "DELEGATION_OUT_OF_WINDOW", Severity.HIGH,
                f"No recorded delegation for {label} covers the posting date.",
                entry, approver, "delegations",
            ))
        elif authority in {"delegation_scope", "delegation_grantor_scope"}:
            reason = (
                "No active delegation lists a scope that covers" if authority == "delegation_scope"
                else "No grantor of the active in-scope delegations has authority for"
            )
            findings.append(Finding(
                "DELEGATION_SCOPE_MISMATCH", Severity.HIGH, f"{reason} {label}.",
                entry, approver, "delegations",
            ))
        elif authority == "authority_limit":
            findings.append(Finding(
                "AUTHORITY_LIMIT_EXCEEDED", Severity.HIGH,
                f"No positive direct or applicable delegated approval limit covers {amount:,} cents "
                f"for approver role {approver_role!r}.", entry, approver, "authority_limits",
            ))
        elif authority == "authority_scope":
            findings.append(Finding(
                "AUTHORITY_SCOPE_MISMATCH", Severity.HIGH,
                f"The recorded scope of approver role {approver_role!r} does not cover {label}.",
                entry, approver, "authority_limits",
            ))
        if off_schedule:
            findings.append(Finding(
                "OFF_SCHEDULE_PAYMENT", Severity.LOW,
                "Payment run was posted outside the configured payment weekdays.", entry, preparer,
            ))
        for criterion, code, next_step in (
            (expense_receipt, "EXPENSE_RECEIPT_REVIEW", "verify the receipt"),
            (expense_second, "EXPENSE_SECOND_APPROVAL_REVIEW", "verify the second approval"),
            (po_threshold, "PURCHASE_ORDER_APPROVAL_REVIEW", "verify the purchase order approval"),
        ):
            if criterion:
                findings.append(Finding(
                    code, Severity.INFO,
                    f"Amount ({amount:,} cents) meets the configured threshold; {next_step} in "
                    "supporting records.", entry, approver,
                ))
    return findings


def _party_field(field: str) -> bool:
    return _PARTY_FIELD.search(_words(field)) is not None


def _disclosure_fields(fields: Iterable[str]) -> bool:
    return {"filed on", "employee", "nature"}.issubset(_words(field) for field in fields)


def _company_parties(conn: psycopg.Connection[Any]) -> set[str]:
    names: set[str] = set()

    def add(value: Any) -> None:
        if isinstance(value, str):
            if name := _party_norm(value):
                names.add(name)
        elif isinstance(value, list):  # Multiple values of the same preamble key.
            for item in value:
                add(item)

    for table, kind, path, title, preamble, columns in conn.execute("""
        SELECT m.table_name, m.kind, m.source_path, m.title, m.preamble_json,
               array_agg(c.column_name::text ORDER BY c.ordinal_position)
        FROM record_meta m
        JOIN information_schema.columns c ON c.table_name = m.table_name
          AND c.table_schema = current_schema()
        GROUP BY m.table_name, m.kind, m.source_path, m.title, m.preamble_json
        """):
        if _DISCLOSURE_RECORD.search(_words(f"{kind} {path} {title}")) or _disclosure_fields(columns):
            continue
        for label, value in preamble.items():
            if _party_field(label):
                add(value)
        for column in columns:
            if _party_field(column):
                query = sql.SQL("SELECT DISTINCT {0} FROM {1} WHERE {0} <> ''").format(
                    sql.Identifier(column), sql.Identifier(table)
                )
                for (value,) in conn.execute(query):
                    add(value)

    for kind, path, title, metadata, tables, raw in conn.execute(
        "SELECT doc_kind, doc_path, title, kv_json, tables_json, raw_text FROM company_documents"
    ):
        if _DISCLOSURE_RECORD.search(_words(f"{kind} {path} {title}")) or _disclosure_fields(metadata):
            continue
        if any(_disclosure_fields(row) for table in tables for row in table):
            continue
        for label, value in metadata.items():
            if _party_field(label):
                add(value)
        for table in tables:
            for row in table:
                for label, value in row.items():
                    if _party_field(label):
                        add(value)
        for match in _CORPORATE_NAME.finditer(raw or ""):
            add(match[0])
    return names


@dataclass(frozen=True, slots=True)
class _Disclosure:
    row_id: int
    filed_on: date | None
    person_id: str | None
    employee_name: str


def _disclosures(
    conn: psycopg.Connection[Any], actors: _Actors, config: dict[str, Any]
) -> dict[str, list[_Disclosure]]:
    pattern = re.compile(config["disclosure_name_pattern"], re.IGNORECASE)
    by_party: dict[str, list[_Disclosure]] = defaultdict(list)
    for row_id, filed, pid, employee, supplier, identity_name, nature in conn.execute("""
        SELECT d.disclosure_id, d.filed_on, d.person_id, d.employee_name, d.supplier_name,
               s.norm_name, d.nature
        FROM disclosures d
        LEFT JOIN suppliers s ON lower(btrim(s.supplier_id)) = lower(btrim(d.supplier_id))
        ORDER BY d.disclosure_id
        """):
        match = pattern.search(nature or "") if not (identity_name or supplier) else None
        name = identity_name or _party_norm(supplier or (match[1].rstrip(". ") if match else None))
        if name:
            actor_id = actors.resolve(pid, employee) or _casefolded(pid) or None
            by_party[name].append(_Disclosure(row_id, filed, actor_id, employee))
    return by_party


_COUNTERPARTY_SQL = r"""
WITH known AS (
    SELECT norm_name FROM suppliers
    UNION SELECT norm_name FROM customers
    UNION SELECT unnest(%(company)s::text[])
), parties AS (
    SELECT entry_number, posting_date, preparer_id, preparer_name, approver_id, approver_name,
           btrim(candidate.name) AS party, btrim(regexp_replace(regexp_replace(regexp_replace(
               lower(regexp_replace(btrim(candidate.name),
                   '\s+\((?:supplier|customer|vendor|party)[- ]\w[\w-]*\)$', '', 'i')),
               '[.,''"()/\-]', ' ', 'g'),
               '\y(inc|llc|ltd|corp|co|company|incorporated|limited|corporation)\y', ' ', 'g'),
               '\s+', ' ', 'g')) AS norm_name
    FROM journal_entries j
    CROSS JOIN LATERAL (VALUES ({})) candidate(name)
    WHERE candidate.name IS NOT NULL
)
SELECT p.entry_number, p.posting_date, p.preparer_id, p.preparer_name, p.approver_id, p.approver_name,
       p.party, p.norm_name, known.norm_name IS NOT NULL
FROM parties p LEFT JOIN known USING (norm_name)
WHERE p.norm_name <> '' AND (known.norm_name IS NULL OR p.norm_name = ANY(%(declared)s::text[]))
"""


def _counterparties(
    conn: psycopg.Connection[Any], actors: _Actors, config: dict[str, Any]
) -> list[Finding]:
    patterns = config["counterparty_memo_patterns"]
    if not patterns:
        return []
    parties = _company_parties(conn)
    declared = _disclosures(conn, actors, config)
    names = sql.SQL(", ").join(
        sql.SQL("substring(j.memo from {})").format(sql.Placeholder(f"pattern_{n}"))
        for n in range(len(patterns))
    )
    candidate = sql.SQL("coalesce({})").format(names)
    if patterns == DEFAULT_CONFIG["counterparty_memo_patterns"]:
        # Prefer a corroborated full name over a default pattern's shorter capture.
        candidate = sql.SQL(
            "CASE WHEN j.extracted_party_norm IN (SELECT norm_name FROM known)"
            " OR j.extracted_party_norm = ANY(%(declared)s::text[]) THEN j.extracted_party"
            " ELSE {} END"
        ).format(candidate)
    query = sql.SQL(_COUNTERPARTY_SQL).format(candidate)
    params = {
        "company": sorted(parties), "declared": sorted(declared),
        **{f"pattern_{n}": "(?i)" + pattern for n, pattern in enumerate(patterns)},
    }
    findings: list[Finding] = []
    for entry, posted, prep_id, prep_name, appr_id, appr_name, party, norm, known in conn.execute(
        query, params
    ):
        if not known:
            findings.append(Finding(
                "OFF_MASTER_COUNTERPARTY", Severity.MEDIUM,
                f"Memo counterparty {party!r} was not found in supplier or customer masters or "
                "independent Company Records.", entry,
            ))
        matches = declared.get(norm)
        if not matches:
            continue
        preparer = actors.resolve(prep_id, prep_name)
        approver = actors.resolve(appr_id, appr_name)
        for disclosure in matches:
            person = disclosure.person_id
            roles = [role for actor, role in ((preparer, "preparer"), (approver, "approver"))
                     if person is not None and actor == person]
            participation = (
                f"recorded as {' and '.join(roles)}" if roles else "not recorded as preparer or approver"
            )
            timing = ""
            if disclosure.filed_on is None or posted is None:
                timing = "; filing relative to posting could not be established"
            elif disclosure.filed_on > posted:
                timing = f"; filed {disclosure.filed_on} after posting"
            else:
                timing = f"; filed {disclosure.filed_on} by posting date"
            findings.append(Finding(
                "DECLARED_INTEREST", Severity.INFO,
                f"Disclosure names {disclosure.employee_name!r} in connection with {party!r}; "
                f"the disclosed actor is {participation} on this entry{timing}.",
                entry, person, f"disclosures/{disclosure.row_id}",
            ))
    return findings


def run_controls(conn: psycopg.Connection[Any], config: dict[str, Any]) -> list[Finding]:
    """Return Static Rule findings without persisting or changing ingested records."""
    row = conn.execute(
        "SELECT to_regclass(format('%I.staff', current_schema())) IS NOT NULL"
    ).fetchone()
    has_records = row is not None and row[0]
    actors = _actor_policies(conn, config) if has_records else _Actors({}, {}, {}, [])
    findings = _governance(conn, actors, config, has_records=has_records)
    if has_records:
        findings.extend(_counterparties(conn, actors, config))
    return findings
