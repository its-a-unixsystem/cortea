"""Loader: put a checked design and its data into ClickHouse, then record it in the catalog.

Flow for one table:
  check_design -> convert (all rows) -> CREATE TABLE -> insert in batches -> verify count -> catalog
Every step stops on a problem and returns it as text, so the agent can react.
"""
from __future__ import annotations

import difflib
import time
from dataclasses import dataclass, field

import pandas as pd

from core import catalog, config, db
from core import schema as sc
from core.profile import TableProfile

BATCH_ROWS = 50_000  # ClickHouse rule: insert in batches of 10k-100k rows


@dataclass
class LoadResult:
    ok: bool
    table: str
    rows: int = 0
    seconds: float = 0.0
    errors: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    sql: str = ""

    def to_text(self) -> str:
        if self.ok:
            text = f"loaded {self.rows} rows into {self.table} in {self.seconds:.1f}s"
        else:
            text = f"NOT loaded {self.table}:\n" + "\n".join(f"ERROR: {e}" for e in self.errors)
        if self.warnings:
            text += "\n" + "\n".join(f"WARNING: {w}" for w in self.warnings)
        return text


def table_exists(name: str) -> bool:
    return name in db.list_tables()


def owned_by_catalog(name: str) -> bool:
    """True when the table was created by our loader (so it may be replaced)."""
    df = db.query_df("SELECT count() AS n FROM catalog_tables FINAL WHERE table_name = {t:String}",
                     {"t": name})
    return bool(df.iloc[0]["n"])


def load_table(df: pd.DataFrame, design: dict, profile: TableProfile, *, upload_id: str,
               source_file: str, file_format: str, replace: bool = False) -> LoadResult:
    """Create the table from the design and load every row. Never touches other tables."""
    start = time.time()
    name = design.get("table", "")
    res = LoadResult(ok=False, table=name)

    if name in catalog.RESERVED:
        res.errors.append(f"{name!r} is a reserved catalog table name")
        return res
    check = sc.check_design(design, profile)
    res.warnings = check.warnings
    if not check.ok:
        res.errors = check.errors
        return res
    check_links(design, res)
    if res.errors:
        return res

    typed, problems = sc.convert(df, design)
    if problems:
        res.errors = problems
        return res

    catalog.ensure_catalog()
    if table_exists(name):
        if not replace:
            res.errors.append(f"table {name!r} already exists; choose another name or replace it")
            return res
        if not owned_by_catalog(name):
            res.errors.append(f"table {name!r} was not created by the loader; refusing to replace it")
            return res
        db.command(f"DROP TABLE `{config.CLICKHOUSE_DB}`.`{name}`")

    res.sql = sc.create_table_sql(design, config.CLICKHOUSE_DB)
    db.command(res.sql)
    try:
        db.insert_df(name, typed, batch_size=BATCH_ROWS)
    except Exception as exc:  # noqa: BLE001 - report the database error and clean up
        db.command(f"DROP TABLE IF EXISTS `{config.CLICKHOUSE_DB}`.`{name}`")
        res.errors.append(f"insert failed: {type(exc).__name__}: {str(exc)[:500]}")
        return res

    count = int(db.query_df(f"SELECT count() AS n FROM `{name}`").iloc[0]["n"])
    if count != len(typed):
        res.errors.append(f"row count mismatch: file {len(typed)}, table {count}")
        return res

    catalog.record_table(upload_id, design, profile, source_file, file_format, count)
    res.ok, res.rows, res.seconds = True, count, time.time() - start
    catalog.log(upload_id, "load_table", res.to_text())
    return res


def load_design_files(data_dir: str, designs_dir: str, upload_id: str, replace: bool = False) -> list:
    """Fallback path without AI: load every saved design (JSON) in designs_dir.

    Each file is {"source_file": "...", "read_options": {...}, "design": {...}}.
    Staff-like tables are loaded first so links can be verified afterwards.
    """
    import json
    from pathlib import Path

    from core import profile as pf
    from core import readers

    files = sorted(Path(designs_dir).glob("*.json"))
    specs = [json.loads(f.read_text(encoding="utf-8")) for f in files]
    specs.sort(key=lambda s: bool(s["design"].get("links")) and
               any(l["to_table"] != s["design"]["table"] for l in s["design"]["links"]))
    results = []
    for spec in specs:
        path = Path(data_dir) / spec["source_file"]
        read = readers.read_table(path, options=spec.get("read_options"))
        prof = pf.profile_table(spec["design"]["table"], read.table, spec["source_file"],
                                read.fmt, read.metadata)
        res = load_table(read.table, spec["design"], prof, upload_id=upload_id,
                         source_file=spec["source_file"], file_format=read.fmt, replace=replace)
        if res.ok:
            catalog.cache_design(prof.fingerprint, spec["design"], read.options, "design_file")
            res.warnings += verify_links(spec["design"])
        results.append(res)
    return results


def table_columns(name: str) -> list[str]:
    """Column names of an existing table in the project database."""
    df = db.query_df("SELECT name FROM system.columns WHERE database = {d:String} AND table = {t:String} "
                     "ORDER BY position", {"d": config.CLICKHOUSE_DB, "t": name})
    return df["name"].tolist()


def check_links(design: dict, res: LoadResult) -> None:
    """Links must start at a column of this table and point at a column that really exists.

    A target table that is not loaded yet is allowed (it may come later), but when it
    exists, the target column must be one of its columns. Errors name the real columns
    so the agent can fix the link itself.
    """
    names = [c.get("name") for c in sc.mapped_columns(design)]
    for link in design.get("links", []) or []:
        col, to_t, to_c = link.get("column"), link.get("to_table", ""), link.get("to_column", "")
        if col not in names:
            res.errors.append(f"link column {col!r} is not in table {design.get('table')!r}")
        if not (sc.is_identifier(to_t) and sc.is_identifier(to_c)):
            res.errors.append(f"link target {to_t!r}.{to_c!r} must be lower snake_case names")
            continue
        if to_t == design.get("table"):
            target_cols = names
        elif table_exists(to_t):
            target_cols = table_columns(to_t)
        else:
            res.warnings.append(f"link {col} -> {to_t}.{to_c}: table {to_t!r} is not loaded yet")
            continue
        if to_c not in target_cols:
            guess = difflib.get_close_matches(to_c, target_cols, n=1)
            hint = f" Did you mean {guess[0]!r}?" if guess else ""
            res.errors.append(f"link {col} -> {to_t}.{to_c}: table {to_t!r} has no column {to_c!r}. "
                              f"Its columns are: {target_cols}.{hint}")


def verify_links(design: dict) -> list[str]:
    """After loading: share of values found in the linked table (warnings, not errors)."""
    notes = []
    for link in design.get("links", []) or []:
        to_t, to_c, col = link.get("to_table", ""), link.get("to_column", ""), link.get("column", "")
        if not all(sc.is_identifier(x) for x in (to_t, to_c, col, design.get("table", ""))):
            notes.append(f"link {col} -> {to_t}.{to_c}: invalid names, not checked")
            continue
        if not table_exists(to_t):
            notes.append(f"link {col} -> {to_t}.{to_c}: target table not loaded yet")
            continue
        if to_c not in table_columns(to_t):
            notes.append(f"link {col} -> {to_t}.{to_c}: target column does not exist")
            continue
        sql = (f"SELECT countIf(toString(`{col}`) IN (SELECT toString(`{to_c}`) FROM `{to_t}`)) "
               f"/ greatest(count(), 1) AS share FROM `{design['table']}` WHERE toString(`{col}`) != ''")
        try:
            share = float(db.query_df(sql).iloc[0]["share"])
            notes.append(f"link {col} -> {to_t}.{to_c}: {share:.0%} of values found")
        except Exception as exc:  # noqa: BLE001 - a link check must never break a load
            notes.append(f"link {col} -> {to_t}.{to_c}: could not be checked ({type(exc).__name__})")
    return notes
