"""Profiler: a short fact sheet per table and per column.

The agent never sees full files. It sees these profiles, which stay small
whether a table has 300 rows or 1 million, so the AI step stays fast.

Main entry points
- profile_table(name, df)          -> TableProfile
- find_links(profiles, tables)     -> columns whose values point at another table's key
- TableProfile.to_prompt()         -> compact text for the agent
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import asdict, dataclass, field

import pandas as pd

TYPE_SAMPLE_ROWS = 100_000  # type detection runs on at most this many non-empty values
TOP_N = 8
LOW_CARDINALITY_MAX = 10_000  # ClickHouse guidance: LowCardinality pays off below ~10k distinct

_INT = re.compile(r"^[+-]?\d+$")
_DEC = re.compile(r"^[+-]?(\d{1,3}(,\d{3})+|\d+)?(\.\d+)?$")
_BOOL = {"true", "false", "yes", "no", "y", "n", "t", "f"}

# (strftime format, what it looks like); order matters for ambiguous dates
DATE_FORMATS = [
    ("%Y-%m-%d", "date"),
    ("%m/%d/%Y", "date"),
    ("%d/%m/%Y", "date"),
    ("%d.%m.%Y", "date"),
    ("%Y/%m/%d", "date"),
    ("%d-%m-%Y", "date"),
    ("%B %d, %Y", "date"),
    ("%d %B %Y", "date"),
    ("%Y-%m-%d %H:%M:%S", "datetime"),
    ("%Y-%m-%dT%H:%M:%S", "datetime"),
    ("%m/%d/%Y %H:%M", "datetime"),
    ("%Y-%m", "year_month"),
]


@dataclass
class ColumnProfile:
    name: str
    inferred_type: str  # empty | boolean | integer | decimal | date | datetime | year_month | text
    non_empty: int
    empty: int
    distinct: int
    unique: bool  # every non-empty value is different
    examples: list
    top_values: list = field(default_factory=list)  # [(value, count)] for low-cardinality columns
    patterns: list = field(default_factory=list)  # [(shape, count)] e.g. "AA-9999-9999999"
    min: str | None = None
    max: str | None = None
    max_length: int = 0
    date_format: str | None = None
    decimal_scale: int | None = None  # digits after the point
    decimal_precision: int | None = None  # total digits
    thousands_separator: bool = False
    notes: list = field(default_factory=list)


@dataclass
class TableProfile:
    name: str
    source: str
    rows: int
    columns: list  # list[ColumnProfile]
    candidate_keys: list
    fingerprint: str
    metadata: dict = field(default_factory=dict)
    links: list = field(default_factory=list)  # filled by find_links

    def to_dict(self) -> dict:
        return asdict(self)

    def to_prompt(self) -> str:
        """Compact, readable profile for the agent (a few dozen lines per table)."""
        out = [f"TABLE {self.name}  (source: {self.source}, rows: {self.rows})"]
        if self.metadata:
            out.append(f"  file metadata: {self.metadata}")
        out.append(f"  candidate keys: {self.candidate_keys or 'none'}")
        for c in self.columns:
            line = (f"  - {c.name!r}: {c.inferred_type}, distinct={c.distinct}, "
                    f"empty={c.empty}, max_len={c.max_length}")
            if c.unique:
                line += ", UNIQUE"
            if c.date_format:
                line += f", date_format={c.date_format}"
            if c.decimal_scale is not None:
                line += f", precision={c.decimal_precision}, scale={c.decimal_scale}"
            if c.min is not None:
                line += f", min={c.min}, max={c.max}"
            out.append(line)
            if c.top_values:
                out.append(f"      top: {c.top_values}")
            elif c.examples:
                out.append(f"      examples: {c.examples}")
            if c.patterns:
                out.append(f"      shapes: {c.patterns}")
            for n in c.notes:
                out.append(f"      note: {n}")
        for link in self.links:
            out.append(f"  link: {link['column']!r} -> {link['to_table']}.{link['to_column']!r} "
                       f"({link['match']:.0%} of values found)")
        return "\n".join(out)


# ---------------------------------------------------------------- column profiling


SHAPE_SAMPLE_ROWS = 20_000


def _shapes(values: pd.Series) -> pd.Series:
    """Letters -> A, digits -> 9 (vectorised), so IDs reveal their structure."""
    return values.str.replace(r"[A-Za-z]", "A", regex=True).str.replace(r"\d", "9", regex=True)


def _mostly(sample: pd.Series, col: ColumnProfile) -> None:
    """Note when a text column is >= 90% numbers or dates, listing the odd values."""
    n = len(sample)
    numeric = sample.str.fullmatch(_DEC) & sample.str.contains(r"\d")
    if numeric.sum() >= 0.9 * n:
        odd = sample[~numeric].value_counts().head(5).index.tolist()
        col.notes.append(f"mostly decimal numbers; other values: {odd}")
        return
    if sample.head(200).str.match(_DATE_HINT).mean() < 0.5:
        return
    for fmt, kind in DATE_FORMATS:
        ok = pd.to_datetime(sample.head(2000), format=fmt, errors="coerce").notna()
        if ok.sum() >= 0.9 * len(ok):
            odd = sample.head(2000)[~ok].value_counts().head(5).index.tolist()
            col.notes.append(f"mostly {kind} ({fmt}); other values: {odd}")
            return


_DATE_HINT = re.compile(
    r"^\s*(\d{1,4}[-/.]\d{1,2}([-/.]\d{1,4})?|\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}|[A-Za-z]{3,9}\s+\d{1,2},\s+\d{4})"
)


def _looks_like_dates(values: pd.Series) -> bool:
    """Cheap pre-check so we only try date formats on columns that could be dates."""
    head = values.head(200)
    return bool(len(head)) and head.str.len().max() <= 30 and head.str.match(_DATE_HINT).mean() >= 0.9


def _detect_date(values: pd.Series) -> tuple[str, str] | None:
    if not _looks_like_dates(values):
        return None
    sample = values.head(2000)
    for fmt, kind in DATE_FORMATS:
        parsed = pd.to_datetime(sample, format=fmt, errors="coerce")
        if parsed.notna().all():
            full = pd.to_datetime(values, format=fmt, errors="coerce")
            if full.notna().all():
                return fmt, kind
    return None


def _profile_numbers(values: pd.Series, col: ColumnProfile) -> None:
    has_sep = values.str.contains(",", regex=False).any()
    clean = values.str.replace(",", "", regex=False) if has_sep else values
    col.thousands_separator = bool(has_sep)
    nums = pd.to_numeric(clean, errors="coerce")
    col.min, col.max = str(nums.min()), str(nums.max())
    if col.inferred_type == "decimal":
        frac = clean.str.extract(r"\.(\d+)$")[0].fillna("")
        intpart = clean.str.replace(r"^[+-]", "", regex=True).str.split(".").str[0]
        col.decimal_scale = int(frac.str.len().max())
        col.decimal_precision = int(intpart.str.len().max()) + col.decimal_scale


def profile_column(name: str, series: pd.Series) -> ColumnProfile:
    s = series.astype("string").fillna("")
    non_empty = s[s != ""]
    counts = non_empty.value_counts()
    col = ColumnProfile(
        name=name,
        inferred_type="empty",
        non_empty=int(len(non_empty)),
        empty=int(len(s) - len(non_empty)),
        distinct=int(len(counts)),
        unique=bool(len(non_empty) > 0 and len(counts) == len(non_empty)),
        examples=non_empty.drop_duplicates().head(5).tolist(),
        max_length=int(non_empty.str.len().max()) if len(non_empty) else 0,
    )
    if not len(non_empty):
        return col

    if col.distinct <= 50 or col.distinct <= 0.05 * col.non_empty:
        col.top_values = [(str(v), int(n)) for v, n in counts.head(TOP_N).items()]
    shapes = _shapes(non_empty.head(SHAPE_SAMPLE_ROWS)).value_counts()
    if len(shapes) <= 5:
        col.patterns = [(str(p), int(n)) for p, n in shapes.items()]

    sample = non_empty.head(TYPE_SAMPLE_ROWS)
    lowered = set(sample.str.lower().unique()[:10])
    if lowered and lowered <= _BOOL and col.distinct <= 2:
        col.inferred_type = "boolean"
    elif sample.str.fullmatch(_INT).all():
        col.inferred_type = "integer"
        if sample.str.match(r"^0\d").any():
            col.inferred_type = "text"
            col.notes.append("numbers with leading zeros: keep as text (an identifier)")
        else:
            _profile_numbers(non_empty, col)
    elif sample.str.fullmatch(_DEC).all() and sample.str.contains(r"\d").all():
        col.inferred_type = "decimal"
        _profile_numbers(non_empty, col)
    else:
        found = _detect_date(non_empty)
        if found:
            col.date_format, col.inferred_type = found
            parsed = pd.to_datetime(non_empty, format=col.date_format)
            col.min, col.max = str(parsed.min().date()), str(parsed.max().date())
            if col.date_format in ("%m/%d/%Y", "%d/%m/%Y"):
                other = "%d/%m/%Y" if col.date_format == "%m/%d/%Y" else "%m/%d/%Y"
                if pd.to_datetime(non_empty, format=other, errors="coerce").notna().all():
                    col.notes.append(f"ambiguous: also parses as {other}")
        else:
            col.inferred_type = "text"
            _mostly(sample, col)

    if len(sample) < len(non_empty):
        col.notes.append(f"type inferred from first {len(sample)} values")
    if col.inferred_type == "text" and col.distinct <= LOW_CARDINALITY_MAX and col.distinct < col.non_empty:
        col.notes.append("repeating text values: candidate for LowCardinality")
    return col


# ---------------------------------------------------------------- table profiling


def fingerprint(columns: list[str], fmt: str = "") -> str:
    """Same column names (any order, any case) -> same fingerprint. Used to cache schemas."""
    norm = "|".join(sorted(c.strip().lower() for c in columns))
    return hashlib.sha1(f"{fmt}:{norm}".encode()).hexdigest()[:16]


def profile_table(name: str, df: pd.DataFrame, source: str = "", fmt: str = "",
                  metadata: dict | None = None) -> TableProfile:
    columns = [profile_column(c, df[c]) for c in df.columns]
    keys = [c.name for c in columns if c.unique and c.empty == 0]
    if not keys:
        keys = _composite_key(df, columns)
    return TableProfile(
        name=name,
        source=source,
        rows=int(len(df)),
        columns=columns,
        candidate_keys=keys,
        fingerprint=fingerprint(list(df.columns), fmt),
        metadata=metadata or {},
    )


def _composite_key(df: pd.DataFrame, columns: list[ColumnProfile]) -> list:
    """Try pairs of high-cardinality columns when no single column is unique."""
    ranked = sorted((c for c in columns if c.empty == 0 and c.distinct > 1),
                    key=lambda c: -c.distinct)[:5]
    for i, a in enumerate(ranked):
        for b in ranked[i + 1:]:
            if not df.duplicated(subset=[a.name, b.name]).any():
                return [f"({a.name}, {b.name})"]
    return []


# ---------------------------------------------------------------- links between tables


def find_links(profiles: dict[str, TableProfile], tables: dict[str, pd.DataFrame],
               min_match: float = 0.95) -> list[dict]:
    """Find columns whose values are (almost all) found in another table's unique key.

    Example: ledger.'Approver ID' -> staff_directory.'Person ID'. The links are also
    attached to each TableProfile so they appear in to_prompt().
    """
    key_sets = {}
    for tname, prof in profiles.items():
        for c in prof.columns:
            if c.unique and c.inferred_type in ("text", "integer") and c.distinct >= 2:
                key_sets[(tname, c.name)] = set(tables[tname][c.name].astype("string"))

    links = []
    for tname, prof in profiles.items():
        for c in prof.columns:
            if c.inferred_type not in ("text", "integer") or c.distinct < 2:
                continue
            values = tables[tname][c.name].astype("string")
            distinct = set(values[values != ""].unique()[:5000])
            for (kt, kc), keyset in key_sets.items():
                if (kt, kc) == (tname, c.name):
                    continue
                match = len(distinct & keyset) / len(distinct)
                if match >= min_match:
                    link = {"table": tname, "column": c.name, "to_table": kt,
                            "to_column": kc, "match": round(match, 3)}
                    links.append(link)
                    prof.links.append(link)
    return links
