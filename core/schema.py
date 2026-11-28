"""Schema designs: check them, convert data to them, and turn them into CREATE TABLE.

The ingestion agent writes a *design* (plain JSON, see DESIGN_JSON_SCHEMA). This module
never trusts it: check_design() tests it against the file profile and the ClickHouse
rules in agents/rules/clickhouse_schema.md, convert() proves the real data fits, and
create_table_sql() builds the DDL. Errors go back to the agent so it can fix its design.

A design looks like:
{
  "table": "staff_directory",
  "description": "Company staff list",
  "columns": [
    {"source": "Person ID", "name": "person_id", "type": "String", "role": "person_id",
     "description": "...", "reason": "unique ID, keep as text"},
    {"source": "Posting date", "name": "posting_date", "type": "Date", "role": "date",
     "date_format": "%m/%d/%Y", "reason": "..."},
    {"source": "Status", "skip": true, "reason": "constant value 'posted'"}
  ],
  "order_by": ["department", "person_id"],
  "partition_by": null,
  "links": [{"column": "manager_id", "to_table": "staff_directory", "to_column": "person_id"}],
  "reason": "..."
}
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

import pandas as pd

from core.profile import TableProfile

ROLES = [
    "entry_id", "line_id", "document_id", "person_id", "person_name", "preparer", "approver",
    "supplier", "customer", "counterparty", "amount", "debit", "credit", "balance", "quantity",
    "price", "date", "datetime", "period", "account", "category", "status", "description",
    "reference", "location", "text", "other",
]
MONEY_ROLES = {"amount", "debit", "credit", "balance", "price"}

_IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_INT_RANGES = {
    "UInt8": (0, 2**8 - 1), "UInt16": (0, 2**16 - 1), "UInt32": (0, 2**32 - 1), "UInt64": (0, 2**64 - 1),
    "Int8": (-(2**7), 2**7 - 1), "Int16": (-(2**15), 2**15 - 1),
    "Int32": (-(2**31), 2**31 - 1), "Int64": (-(2**63), 2**63 - 1),
}
_DECIMAL = re.compile(r"^Decimal\((\d{1,2}),\s*(\d{1,2})\)$")
_FIXED = re.compile(r"^FixedString\((\d{1,3})\)$")
_SIMPLE = {"String", "LowCardinality(String)", "Date", "Date32", "DateTime", "Bool", "Float64", *_INT_RANGES}
LOW_CARDINALITY_MAX = 10_000

# JSON Schema of a design, used for Gemini structured output.
DESIGN_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "table": {"type": "string"},
        "description": {"type": "string"},
        "columns": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "source": {"type": "string"},
                    "name": {"type": "string"},
                    "type": {"type": "string"},
                    "role": {"type": "string", "enum": ROLES},
                    "date_format": {"type": "string"},
                    "skip": {"type": "boolean"},
                    "description": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["source", "reason"],
            },
        },
        "order_by": {"type": "array", "items": {"type": "string"}},
        "partition_by": {"type": "string"},
        "links": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "column": {"type": "string"},
                    "to_table": {"type": "string"},
                    "to_column": {"type": "string"},
                },
                "required": ["column", "to_table", "to_column"],
            },
        },
        "reason": {"type": "string"},
    },
    "required": ["table", "columns", "order_by", "reason"],
}


@dataclass
class CheckResult:
    errors: list = field(default_factory=list)  # must be fixed before loading
    warnings: list = field(default_factory=list)  # rule advice; loading is allowed

    @property
    def ok(self) -> bool:
        return not self.errors

    def to_text(self) -> str:
        lines = [f"ERROR: {e}" for e in self.errors] + [f"WARNING: {w}" for w in self.warnings]
        return "\n".join(lines) or "OK"


def _base_type(t: str) -> tuple[str, bool]:
    """'Nullable(Decimal(18, 2))' -> ('Decimal(18, 2)', True)."""
    t = t.strip()
    if t.startswith("Nullable(") and t.endswith(")"):
        return t[len("Nullable("):-1].strip(), True
    return t, False


def is_identifier(name: str) -> bool:
    """Lower snake_case name that is safe to put in SQL."""
    return bool(_IDENT.match(name or ""))


def type_allowed(t: str) -> bool:
    base, _ = _base_type(t)
    return base in _SIMPLE or bool(_DECIMAL.match(base)) or bool(_FIXED.match(base))


def mapped_columns(design: dict) -> list[dict]:
    return [c for c in design.get("columns", []) if not c.get("skip")]


# ---------------------------------------------------------------- design checks


def check_design(design: dict, profile: TableProfile) -> CheckResult:
    """Test a design against the profile and the ClickHouse rules. No database needed."""
    res = CheckResult()
    prof = {c.name: c for c in profile.columns}
    table = design.get("table", "")
    if not _IDENT.match(table or ""):
        res.errors.append(f"table name {table!r} must be lower snake_case (rule 16)")

    seen_sources, names = set(), {}
    for col in design.get("columns", []):
        src = col.get("source")
        if src not in prof:
            res.errors.append(f"source column {src!r} does not exist in the file")
            continue
        if src in seen_sources:
            res.errors.append(f"source column {src!r} is mapped twice")
        seen_sources.add(src)
        if col.get("skip"):
            continue
        name = col.get("name", "")
        if not _IDENT.match(name or ""):
            res.errors.append(f"column name {name!r} must be lower snake_case (rule 16)")
        if name in names:
            res.errors.append(f"column name {name!r} is used twice")
        names[name] = col
        _check_column(col, prof[src], res)

    missing = [c for c in prof if c not in seen_sources]
    if missing:
        res.errors.append(f"source columns not mapped or skipped: {missing} (rule 17)")

    _check_order_by(design, names, prof, res)
    _check_partition(design, names, prof, res)
    return res


def _check_column(col: dict, p, res: CheckResult) -> None:
    name, t = col.get("name"), col.get("type", "")
    role = col.get("role")
    if role not in ROLES:
        res.errors.append(f"{name}: role {role!r} is not one of {ROLES}")
    if not type_allowed(t):
        res.errors.append(f"{name}: type {t!r} is not allowed")
        return
    base, nullable = _base_type(t)

    if nullable and p.empty == 0:
        res.warnings.append(f"{name}: Nullable but the data has no empty values (rule 9)")
    if p.empty and not nullable and base not in ("String", "LowCardinality(String)"):
        res.warnings.append(f"{name}: {p.empty} empty values will be stored as the type's default "
                            f"(0 / 1970-01-01); use Nullable only if empty has a meaning (rule 9)")

    if role in MONEY_ROLES and not _DECIMAL.match(base) and base not in _INT_RANGES:
        res.errors.append(f"{name}: money (role {role}) must be Decimal, not {base} (rule 7)")
    if base == "Float64":
        res.warnings.append(f"{name}: Float64 loses exactness; prefer Decimal for amounts (rule 7)")

    if base == "LowCardinality(String)" and p.distinct > LOW_CARDINALITY_MAX:
        res.errors.append(f"{name}: LowCardinality with {p.distinct} distinct values; "
                          f"use String above {LOW_CARDINALITY_MAX} (rule 8)")
    if (base == "String" and p.inferred_type == "text" and p.distinct <= LOW_CARDINALITY_MAX
            and p.non_empty and p.distinct <= 0.5 * p.non_empty):
        res.warnings.append(f"{name}: only {p.distinct} distinct values; "
                            f"LowCardinality(String) would be smaller and faster (rule 8)")

    if base in _INT_RANGES:
        if p.inferred_type != "integer":
            res.errors.append(f"{name}: {base} but the data is {p.inferred_type} "
                              f"(examples {p.examples[:3]})")
        else:
            lo, hi = _INT_RANGES[base]
            if float(p.min) < lo or float(p.max) > hi:
                res.errors.append(f"{name}: values {p.min}..{p.max} do not fit {base} (rule 6)")
    m = _DECIMAL.match(base)
    if m:
        prec, scale = int(m.group(1)), int(m.group(2))
        if p.inferred_type not in ("decimal", "integer"):
            res.errors.append(f"{name}: Decimal but the data is {p.inferred_type} "
                              f"(examples {p.examples[:3]}; notes {p.notes})")
        else:
            if scale > prec:
                res.errors.append(f"{name}: Decimal scale {scale} > precision {prec}")
            if p.decimal_scale and p.decimal_scale > scale:
                res.errors.append(f"{name}: data has {p.decimal_scale} decimals, type allows {scale}")
            int_digits = (p.decimal_precision or p.max_length) - (p.decimal_scale or 0)
            if int_digits > prec - scale:
                res.errors.append(f"{name}: needs {int_digits} digits before the point, "
                                  f"{base} allows {prec - scale}")
    if base in ("Date", "Date32", "DateTime"):
        fmt = col.get("date_format") or p.date_format
        if not fmt:
            res.errors.append(f"{name}: {base} needs a date_format (rule 10)")
        elif p.date_format and fmt != p.date_format:
            res.warnings.append(f"{name}: date_format {fmt} differs from detected {p.date_format}")
        if p.inferred_type not in ("date", "datetime") and not fmt:
            res.errors.append(f"{name}: {base} but the data is {p.inferred_type}")
    if base == "Bool" and p.inferred_type != "boolean":
        res.errors.append(f"{name}: Bool but the data is {p.inferred_type}")
    f = _FIXED.match(base)
    if f and p.max_length > int(f.group(1)):
        res.errors.append(f"{name}: values up to {p.max_length} chars do not fit {base}")
    if base in _INT_RANGES and any("leading zeros" in n for n in p.notes):
        res.errors.append(f"{name}: has leading zeros, keep as text (rule 11)")


def _check_order_by(design: dict, names: dict, prof: dict, res: CheckResult) -> None:
    order = design.get("order_by") or []
    if not order:
        res.errors.append("order_by is empty; choose it from how auditors will filter (rule 1)")
        return
    if len(order) > 5:
        res.warnings.append(f"order_by has {len(order)} columns; 2-4 is usually best (rule 5)")
    cards = []
    for name in order:
        col = names.get(name)
        if not col:
            res.errors.append(f"order_by column {name!r} is not a column of the table")
            continue
        if _base_type(col.get("type", ""))[1]:
            res.errors.append(f"order_by column {name!r} must not be Nullable (rule 4)")
        cards.append((name, prof[col["source"]].distinct))
    if len(cards) >= 2 and cards[0][1] > max(c for _, c in cards[1:]) and cards[0][1] > 1000:
        res.warnings.append(f"order_by starts with {cards[0][0]} ({cards[0][1]} distinct values); "
                            f"put low-cardinality columns first (rule 3)")


def _check_partition(design: dict, names: dict, prof: dict, res: CheckResult) -> None:
    part = design.get("partition_by")
    if not part:
        return
    m = re.match(r"^(toYYYYMM|toYear|toStartOfMonth)\((\w+)\)$", part.strip())
    col = names.get(m.group(2) if m else part.strip())
    if not col:
        res.errors.append(f"partition_by {part!r} must be a column or toYYYYMM(date_column)")
        return
    if not m and prof[col["source"]].distinct > 1000:
        res.errors.append(f"partition_by {part!r} has {prof[col['source']].distinct} values; "
                          f"keep it under 1,000 (rule 13)")


# ---------------------------------------------------------------- data conversion


def _to_decimal(value: str):
    return Decimal(value.replace(",", "")) if value else None


def convert(df: pd.DataFrame, design: dict, max_examples: int = 5) -> tuple[pd.DataFrame, list]:
    """Convert the text table to the design's types. Returns (typed frame, problems).

    Problems name the column, how many values failed and a few examples, so the agent
    can fix its design (e.g. a wrong date format). Nothing is silently dropped.
    """
    out, problems = {}, []
    for col in mapped_columns(design):
        s = df[col["source"]].astype("string").fillna("")
        base, nullable = _base_type(col["type"])
        empty = s == ""
        try:
            if base in _INT_RANGES:
                vals = pd.to_numeric(s.str.replace(",", "", regex=False).where(~empty), errors="coerce")
                bad = vals.isna() & ~empty
                vals = vals if nullable else vals.fillna(0)
                out[col["name"]] = vals.astype("Int64" if nullable else "int64")
            elif _DECIMAL.match(base):
                vals, bad_mask = [], []
                for v in s:
                    try:
                        vals.append(_to_decimal(v))
                        bad_mask.append(False)
                    except InvalidOperation:
                        vals.append(None)
                        bad_mask.append(True)
                bad = pd.Series(bad_mask, index=s.index)
                if not nullable:
                    vals = [v if v is not None else Decimal(0) for v in vals]
                out[col["name"]] = pd.Series(vals, index=s.index, dtype="object")
            elif base == "Float64":
                vals = pd.to_numeric(s.str.replace(",", "", regex=False).where(~empty), errors="coerce")
                bad = vals.isna() & ~empty
                out[col["name"]] = vals if nullable else vals.fillna(0.0)
            elif base in ("Date", "Date32", "DateTime"):
                fmt = col.get("date_format")
                vals = pd.to_datetime(s.where(~empty), format=fmt, errors="coerce")
                bad = vals.isna() & ~empty
                if base != "DateTime":
                    vals = vals.dt.date
                    if not nullable:
                        vals = vals.where(~vals.isna(), pd.Timestamp("1970-01-01").date())
                elif not nullable:
                    vals = vals.fillna(pd.Timestamp("1970-01-01"))
                out[col["name"]] = vals
            elif base == "Bool":
                low = s.str.lower()
                vals = low.isin(["true", "yes", "y", "t", "1"])
                bad = ~low.isin(["true", "yes", "y", "t", "1", "false", "no", "n", "f", "0", ""])
                out[col["name"]] = vals
            else:  # String, LowCardinality(String), FixedString
                bad = pd.Series(False, index=s.index)
                out[col["name"]] = s.astype(object)
        except Exception as exc:  # noqa: BLE001 - report any conversion failure to the agent
            problems.append(f"{col['name']}: conversion failed ({type(exc).__name__}: {exc})")
            continue
        if bad.any():
            examples = s[bad].head(max_examples).tolist()
            problems.append(f"{col['name']}: {int(bad.sum())} value(s) do not fit {col['type']}, "
                            f"e.g. {examples}")
    return pd.DataFrame(out), problems


# ---------------------------------------------------------------- DDL


def _quote_comment(text: str) -> str:
    return (text or "").replace("\\", "\\\\").replace("'", "\\'")[:500]


def create_table_sql(design: dict, database: str) -> str:
    """Build CREATE TABLE for a checked design. Identifiers were validated by check_design."""
    if not _IDENT.match(database):
        raise ValueError(f"bad database name {database!r}")
    cols = []
    for col in mapped_columns(design):
        if not _IDENT.match(col["name"]) or not type_allowed(col["type"]):
            raise ValueError(f"unchecked column in design: {col}")
        cols.append(f"    `{col['name']}` {col['type']} COMMENT '{_quote_comment(col.get('description', ''))}'")
    order = ", ".join(f"`{c}`" for c in design["order_by"])
    sql = (f"CREATE TABLE IF NOT EXISTS `{database}`.`{design['table']}`\n(\n" + ",\n".join(cols) +
           f"\n)\nENGINE = MergeTree\n")
    part = (design.get("partition_by") or "").strip()
    if part:
        if not (re.match(r"^(toYYYYMM|toYear|toStartOfMonth)\([a-z][a-z0-9_]*\)$", part) or _IDENT.match(part)):
            raise ValueError(f"unchecked partition_by {part!r}")
        sql += f"PARTITION BY {part}\n"
    sql += f"ORDER BY ({order})\nCOMMENT '{_quote_comment(design.get('description', ''))}'"
    return sql
