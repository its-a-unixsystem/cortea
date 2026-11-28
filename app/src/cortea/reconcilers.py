"""Tie Company Records back to the canonical ledger without making metered requests."""

from __future__ import annotations

import re
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date
from typing import Any

import psycopg
from psycopg import sql

from cortea import records
from cortea.ledger import parse_posting_date
from cortea.models import Finding, Reconciliation, Severity

_ENTRY_RE = re.compile(r"GJ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*")
_CURRENCY_RE = re.compile(
    r"[+-]?\s*(?:USD\s*|\$\s*)?([0-9]{1,19}|[0-9]{1,3}(?:,[0-9]{3}){1,6})?"
    r"(?:\.([0-9]{1,2}0*))?(?:\s+USD)?",
    re.IGNORECASE,
)
_OPENING_MEMO_PATTERN = r"^[[:space:]]*opening balances?\y"
_CONTROL_ROLES = {"receivable": "AR", "payable": "AP"}
_TB_FIELDS = ("opening", "debits", "credits", "closing")


def _dollars(cents: int) -> str:
    whole, fraction = divmod(abs(cents), 100)
    sign = "-" if cents < 0 else ""
    return f"{sign}${whole:,}.{fraction:02d}"


def _opening_entries(conn: psycopg.Connection[Any]) -> list[str]:
    # A carry-in is a starting balance, not activity in the first reporting month.
    return [
        row[0]
        for row in conn.execute(
            """
            SELECT entry_number FROM journal_entries
            WHERE posting_date = (SELECT MIN(posting_date) FROM journal_entries)
              AND memo ~* %s
            ORDER BY entry_number
            """,
            (_OPENING_MEMO_PATTERN,),
        )
    ]


def _period_bounds(period: str) -> tuple[date, date] | None:
    """Resolve inclusive posting dates; a specific cutoff date means month-to-date."""
    match = re.fullmatch(r"([0-9]{4})(?:-([0-9]{1,2}|Q[1-4]))?", period, re.IGNORECASE)
    if match is None:
        cutoff = parse_posting_date(period)
        return (cutoff.replace(day=1), cutoff) if cutoff is not None else None
    raw_year, unit = match.groups()
    year = int(raw_year)
    if not year:
        return None
    if unit is None:
        start, end = 1, 12
    elif unit.upper().startswith("Q"):
        end = int(unit[1]) * 3
        start = end - 2
    else:
        start = end = int(unit)
        if not 1 <= end <= 12:
            return None
    return date(year, start, 1), date(year, end, monthrange(year, end)[1])


def _trial_balances(
    conn: psycopg.Connection[Any], opening_entries: list[str], tolerance: int
) -> tuple[list[Finding], list[Reconciliation]]:
    periods: list[str] = []
    starts: list[date] = []
    ends: list[date] = []
    findings: list[Finding] = []
    summaries: list[Reconciliation] = []
    period_refs: dict[str, str] = {}
    for period, files, row_count in conn.execute(
        """
        SELECT period, array_agg(DISTINCT source_file ORDER BY source_file), COUNT(*)
        FROM trial_balance_lines GROUP BY period ORDER BY period
        """
    ):
        ref = " | ".join(files)
        bounds = _period_bounds(period)
        if bounds is None:
            findings.append(Finding(
                "TB_UNMATCHED", Severity.MEDIUM,
                f"Trial Balance period {period!r} does not identify a date, month, quarter or year.",
                record_ref=ref,
            ))
            summaries.append(Reconciliation("trial_balance", ref, 0, 0, row_count))
        else:
            periods.append(period)
            starts.append(bounds[0])
            ends.append(bounds[1])
            period_refs[period] = ref
    if not periods:
        return findings, summaries

    checked: Counter[str] = Counter()
    unmatched: Counter[str] = Counter()
    variances: Counter[str] = Counter()
    rows = conn.execute(
        """
        WITH requested AS (
            SELECT * FROM unnest(%s::text[], %s::date[], %s::date[])
                AS p(period, start_date, end_date)
        ), daily AS (
            SELECT jl.posting_date, jl.account_code,
                COALESCE(SUM(jl.debit_cents) FILTER (WHERE o.entry_number IS NULL), 0) AS debits,
                COALESCE(SUM(jl.credit_cents) FILTER (WHERE o.entry_number IS NULL), 0) AS credits,
                SUM(jl.debit_cents::numeric - jl.credit_cents)
                    FILTER (WHERE o.entry_number IS NOT NULL) AS carry_in
            FROM journal_lines jl
            LEFT JOIN unnest(%s::text[]) AS o(entry_number) USING (entry_number)
            WHERE jl.posting_date <= (SELECT MAX(end_date) FROM requested)
                AND jl.account_code IS NOT NULL
            GROUP BY jl.posting_date, jl.account_code
        ), ledger_periods AS (
            SELECT p.period, m.account_code,
                COALESCE(SUM(m.carry_in), 0)
                    + COALESCE(SUM(m.debits - m.credits) FILTER (WHERE m.posting_date < p.start_date), 0)
                    AS opening,
                COALESCE(SUM(m.debits) FILTER (WHERE m.posting_date >= p.start_date), 0) AS debits,
                COALESCE(SUM(m.credits) FILTER (WHERE m.posting_date >= p.start_date), 0) AS credits
            FROM requested p JOIN daily m ON m.posting_date <= p.end_date
            GROUP BY p.period, m.account_code
        ), stated AS (
            SELECT tb.* FROM trial_balance_lines tb JOIN requested USING (period)
        ), compared AS (
            SELECT period, account_code, tb.source_file,
                tb.opening_cents, tb.debits_cents, tb.credits_cents, tb.closing_cents,
                COALESCE(lp.opening, 0) AS opening,
                COALESCE(lp.debits, 0) AS debits,
                COALESCE(lp.credits, 0) AS credits
            FROM stated tb FULL JOIN ledger_periods lp USING (period, account_code)
        )
        SELECT period, account_code, source_file,
            ARRAY[opening, debits, credits, opening + debits - credits] AS ledger_values,
            ARRAY[opening_cents - opening, debits_cents - debits, credits_cents - credits,
                  closing_cents - (opening + debits - credits)] AS differences
        FROM compared
        WHERE source_file IS NOT NULL OR opening <> 0 OR debits <> 0 OR credits <> 0
        ORDER BY period, account_code
        """,
        (periods, starts, ends, opening_entries),
    )
    for period, account, source, ledger_values, differences in rows:
        label = f"Trial Balance {period} account {account}"
        if source is None:
            unmatched[period] += 1
            findings.append(Finding(
                "TB_UNMATCHED", Severity.MEDIUM,
                f"{label} has a ledger balance or movement but no Trial Balance row.",
                record_ref=period_refs[period],
            ))
            continue
        checked[period] += 1
        changes = [int(value) for value in differences]
        variances[period] += sum(abs(delta) for delta in changes)
        if any(abs(delta) > tolerance for delta in changes):
            detail = ", ".join(
                f"{field} {_dollars(int(actual) + delta)} vs ledger {_dollars(int(actual))}"
                for field, actual, delta in zip(_TB_FIELDS, ledger_values, changes, strict=True)
                if delta
            )
            findings.append(Finding(
                "TB_MISMATCH", Severity.HIGH, f"{label}: {detail}.", record_ref=source,
            ))
    summaries.extend(
        Reconciliation("trial_balance", ref, checked[period], variances[period], unmatched[period])
        for period, ref in period_refs.items()
    )
    return findings, summaries


def _record_sources(conn: psycopg.Connection[Any]) -> list[tuple[str, str, str, int, list[str]]]:
    return conn.execute(
        """
        SELECT m.table_name, m.source_path, m.kind, m.row_count,
               array_agg(c.column_name::text ORDER BY c.ordinal_position)
        FROM record_meta m JOIN information_schema.columns c
          ON c.table_schema = current_schema() AND c.table_name = m.table_name
        WHERE starts_with(m.table_name, 'rec_')
        GROUP BY m.table_name, m.source_path, m.kind, m.row_count
        ORDER BY m.source_path, m.table_name
        """
    ).fetchall()


def _schedule_columns(headers: list[str], *, sanitized_csv: bool = False) -> tuple[list[str], list[str]]:
    references: list[str] = []
    exact_amounts: list[str] = []
    qualified_amounts: list[str] = []
    for header in headers:
        name = header
        if sanitized_csv:
            # CSV ingestion appends _2, _3, ... to colliding sanitized identifiers.
            base, _, suffix = header.rpartition("_")
            if suffix.isdecimal() and base in headers:
                name = base
        words = re.findall(r"[a-z0-9]+", name.lower())
        if words and words[-1] == "usd":
            words.pop()
        compact = "".join(words)
        if compact in {"journalentry", "journalentryid", "journalentrynumber"}:
            references.append(header)
        elif compact == "amount":
            exact_amounts.append(header)
        elif "amount" in words:
            qualified_amounts.append(header)
    return references, exact_amounts or qualified_amounts


def _amount_cents(raw: str | None) -> int | None:
    """Parse the magnitude; a generic schedule does not specify the booked side."""
    value = (raw or "").strip()
    if value.startswith("(") and value.endswith(")"):
        value = value[1:-1].strip()
    match = _CURRENCY_RE.fullmatch(value)
    if match is None:
        return None
    whole, fraction = match.groups()
    if whole is None and fraction is None:
        return None
    return 100 * int((whole or "0").replace(",", "")) + int((fraction or "")[:2].ljust(2, "0"))


def _schedule(
    conn: psycopg.Connection[Any],
    ref: str,
    source_rows: sql.Composable,
    params: tuple[Any, ...],
    tolerance: int,
) -> tuple[list[Finding], Reconciliation]:
    rows = conn.execute(
        sql.SQL("""
            SELECT s.row_number, s.reference, s.amount, je.total_debit_cents, je.total_credit_cents
            FROM ({}) AS s
            LEFT JOIN journal_entries je ON je.entry_number = s.reference
            ORDER BY s.row_number
        """).format(source_rows),
        params,
    )
    findings: list[Finding] = []
    checked = variance = unmatched = 0
    for row, entry, raw_amount, debit, credit in rows:
        code = "SCHEDULE_UNMATCHED"
        severity = Severity.MEDIUM
        if entry is None or entry in ("", "-", "—"):
            problem = "does not cite a Journal Entry"
            entry = None
        elif _ENTRY_RE.fullmatch(entry) is None:
            problem = f"does not cite one exact Journal Entry: {entry!r}"
            entry = None
        elif debit is None:
            code = "SCHEDULE_MISSING_ENTRY"
            severity = Severity.HIGH
            problem = f"cites Journal Entry {entry}, which is absent from the ledger"
        elif debit != credit:
            problem = "cites an unbalanced entry with no single transaction amount"
        elif (expected := _amount_cents(raw_amount)) is None:
            problem = f"has no exact cents amount: {raw_amount!r}"
        else:
            checked += 1
            actual = abs(debit)
            delta = abs(expected - actual)
            variance += delta
            if delta > tolerance:
                findings.append(Finding(
                    "SCHEDULE_MISMATCH", Severity.HIGH,
                    f"Schedule row {row}: scheduled {_dollars(expected)} vs ledger {_dollars(actual)}.",
                    entry_number=entry, record_ref=ref,
                ))
            continue
        unmatched += 1
        findings.append(Finding(
            code, severity, f"Schedule row {row} {problem}.", entry_number=entry, record_ref=ref,
        ))
    return findings, Reconciliation("schedule", ref, checked, variance, unmatched)


def _schedule_ambiguity(
    ref: str, count: int, references: list[str], amounts: list[str]
) -> Finding:
    return Finding(
        "SCHEDULE_UNMATCHED", Severity.MEDIUM,
        f"Cannot compare {count} schedule row(s) with ambiguous columns "
        f"(Journal Entry: {', '.join(references)}; Amount: {', '.join(amounts)}).",
        record_ref=ref,
    )


def _schedules(
    conn: psycopg.Connection[Any], sources: list[tuple[str, str, str, int, list[str]]],
    tolerance: int,
) -> tuple[list[Finding], list[Reconciliation]]:
    findings: list[Finding] = []
    summaries: list[Reconciliation] = []
    for table, ref, _, count, headers in sources:
        references, amounts = _schedule_columns(headers, sanitized_csv=True)
        if not references or not amounts:
            continue
        if len(references) != 1 or len(amounts) != 1:
            if count:
                findings.append(_schedule_ambiguity(ref, count, references, amounts))
            summaries.append(Reconciliation("schedule", ref, 0, 0, count))
            continue
        source = sql.SQL("""
            SELECT row_number() OVER (ORDER BY ctid) AS row_number, {} AS reference, {} AS amount
            FROM {}
        """).format(sql.Identifier(references[0]), sql.Identifier(amounts[0]), sql.Identifier(table))
        exceptions, summary = _schedule(conn, ref, source, (), tolerance)
        findings.extend(exceptions)
        summaries.append(summary)

    for path, tables in conn.execute(
        "SELECT doc_path, tables_json FROM company_documents ORDER BY doc_path"
    ):
        for index, table in enumerate(tables, start=1):
            headers = sorted({key for row in table for key in row})
            references, amounts = _schedule_columns(headers)
            if not references or not amounts:
                continue
            ref = f"{path}#table-{index}"
            if len(references) != 1 or len(amounts) != 1:
                findings.append(_schedule_ambiguity(ref, len(table), references, amounts))
                summaries.append(Reconciliation("schedule", ref, 0, 0, len(table)))
                continue
            source = sql.SQL("""
                SELECT * FROM unnest(%s::text[], %s::text[]) WITH ORDINALITY
                    AS rows(reference, amount, row_number)
            """)
            params = (
                [(row.get(references[0]) or "").strip() for row in table],
                [row.get(amounts[0]) for row in table],
            )
            exceptions, summary = _schedule(conn, ref, source, params, tolerance)
            findings.extend(exceptions)
            summaries.append(summary)
    return findings, summaries


def _opening_items(
    conn: psycopg.Connection[Any], opening_entries: list[str],
    sources: list[tuple[str, str, str, int, list[str]]], tolerance: int,
) -> tuple[list[Finding], list[Reconciliation]]:
    items = conn.execute(
        """
        WITH parties AS (
            SELECT 'receivable' AS item_type, customer_id AS party_id, name, norm_name FROM customers
            UNION ALL
            SELECT 'payable', supplier_id, name, norm_name FROM suppliers
        ), unique_names AS (
            -- Ledger identifiers inferred from an ambiguous normalized name are not evidence.
            SELECT item_type, norm_name, MIN(party_id) AS party_id, MIN(name) AS name
            FROM parties WHERE norm_name <> ''
            GROUP BY item_type, norm_name HAVING COUNT(*) = 1
        )
        SELECT lower(btrim(oi.item_type)), oi.document_number, oi.party_name,
               oi.amount_cents, oi.settled_by_entry, je.entry_number IS NOT NULL,
               COUNT(*) OVER (PARTITION BY oi.settled_by_entry, lower(btrim(oi.item_type))),
               listed.party_id, settled.party_id, settled.name
        FROM opening_items oi LEFT JOIN journal_entries je ON je.entry_number = oi.settled_by_entry
        LEFT JOIN parties listed ON listed.item_type = lower(btrim(oi.item_type))
            AND listed.party_id = oi.party_id
        LEFT JOIN unique_names settled ON settled.item_type = listed.item_type
            AND settled.norm_name = je.extracted_party_norm
        ORDER BY oi.id
        """
    ).fetchall()
    if not items:
        return [], []

    refs = {
        source for _, source, kind, _, columns in sources
        if kind.lower() == "opening_items" or {"type", "party", "document", "amount"} <= set(columns)
    }
    ref = " | ".join(sorted(refs)) or "opening_items"
    codes: list[str] = []
    roles: list[str] = []
    row = conn.execute(
        "SELECT value_json FROM rule_config WHERE key = 'account_archetype_overrides'"
    ).fetchone()
    overrides = records.normalize_archetype_overrides(row[0] if row is not None else None)
    for code, stored in conn.execute("SELECT account_code, archetype FROM accounts"):
        role = overrides.get(code, stored)
        if role in ("AR", "AP"):
            codes.append(code)
            roles.append(role)

    ledger_amounts: dict[tuple[str, str], int] = {}
    opening_amounts: Counter[str] = Counter()
    if codes:
        opening_ids = set(opening_entries)
        for entry, role, net in conn.execute(
            """
            WITH cited AS (
                SELECT unnest(%s::text[]) AS entry_number
                UNION SELECT settled_by_entry FROM opening_items WHERE settled_by_entry IS NOT NULL
            ), control_accounts AS (
                SELECT * FROM unnest(%s::text[], %s::text[]) AS a(account_code, role)
            )
            SELECT jl.entry_number, a.role, SUM(jl.debit_cents::numeric - jl.credit_cents)
            FROM cited JOIN journal_lines jl USING (entry_number)
                JOIN control_accounts a USING (account_code)
            GROUP BY jl.entry_number, a.role
            """,
            (opening_entries, codes, roles),
        ):
            amount = int(net)
            ledger_amounts[entry, role] = amount
            if entry in opening_ids:
                opening_amounts[role] += amount

    findings: list[Finding] = []
    totals: dict[str, int] = defaultdict(int)
    checked = variance = unmatched = 0
    for (
        item_type, document, party, amount, entry, exists, citations,
        listed_party_id, settled_party_id, settled_party,
    ) in items:
        label = f"Opening {item_type or 'item'} {document} ({party})"
        role = _CONTROL_ROLES.get(item_type)
        if role is not None:
            totals[role] += amount
        if entry is not None and _ENTRY_RE.fullmatch(entry) and not exists:
            unmatched += 1
            findings.append(Finding(
                "OPENING_ITEM_MISSING_SETTLEMENT_ENTRY", Severity.HIGH,
                f"{label} cites missing settlement entry {entry}.",
                entry_number=entry, record_ref=ref,
            ))
            continue
        if role is None:
            problem = "has no recognizable receivable or payable type"
        elif entry is None:
            # No citation means the item may legitimately still be open.
            continue
        elif _ENTRY_RE.fullmatch(entry) is None:
            problem = f"does not cite one exact settlement entry: {entry!r}"
        elif citations > 1:
            problem = "shares a settlement entry without an auditable per-item allocation"
        elif (entry, role) not in ledger_amounts:
            problem = f"cites a settlement with no {role} ledger posting"
        elif listed_party_id and settled_party_id and listed_party_id != settled_party_id:
            unmatched += 1
            findings.append(Finding(
                "OPENING_ITEM_MISMATCH", Severity.HIGH,
                f"{label}: listed party {listed_party_id} vs ledger settlement for "
                f"{settled_party} ({settled_party_id}).",
                entry_number=entry, record_ref=ref,
            ))
            continue
        else:
            checked += 1
            net = ledger_amounts[entry, role]
            actual = -net if role == "AR" else net
            delta = abs(amount - actual)
            variance += delta
            if delta > tolerance:
                findings.append(Finding(
                    "OPENING_ITEM_MISMATCH", Severity.HIGH,
                    f"{label}: listed {_dollars(amount)} vs ledger settlement {_dollars(actual)}.",
                    entry_number=entry, record_ref=ref,
                ))
            continue
        unmatched += 1
        findings.append(Finding(
            "OPENING_ITEM_UNMATCHED", Severity.MEDIUM, f"{label} {problem}.",
            entry_number=entry if exists else None, record_ref=ref,
        ))

    # Settlement checks above count cited item rows. Opening control totals are independent checks.
    for role, expected in sorted(totals.items()):
        if role not in roles or not opening_entries:
            unmatched += 1
            findings.append(Finding(
                "OPENING_ITEM_UNMATCHED", Severity.MEDIUM,
                f"Cannot compare the opening {role} subledger without an opening journal and mapped {role} account.",
                record_ref=ref,
            ))
            continue
        checked += 1
        actual = opening_amounts[role] if role == "AR" else -opening_amounts[role]
        delta = abs(expected - actual)
        variance += delta
        if delta > tolerance:
            findings.append(Finding(
                "OPENING_ITEM_MISMATCH", Severity.HIGH,
                f"Opening {role} subledger: listed {_dollars(expected)} vs ledger {_dollars(actual)}.",
                entry_number=opening_entries[0] if len(opening_entries) == 1 else None,
                record_ref=ref,
            ))
    return findings, [Reconciliation("opening_items", ref, checked, variance, unmatched)]


def reconcile(
    conn: psycopg.Connection[Any], tolerance_cents: int,
) -> tuple[list[Finding], list[Reconciliation]]:
    """Return row-level exceptions and full tie-out totals for the active dataset schema."""
    opening_entries = _opening_entries(conn)
    sources = _record_sources(conn)
    findings, summaries = _trial_balances(conn, opening_entries, tolerance_cents)
    exceptions, results = _schedules(conn, sources, tolerance_cents)
    findings.extend(exceptions)
    summaries.extend(results)
    exceptions, results = _opening_items(conn, opening_entries, sources, tolerance_cents)
    findings.extend(exceptions)
    summaries.extend(results)
    summaries.sort(key=lambda row: (row.kind, row.record_ref))
    return findings, summaries
