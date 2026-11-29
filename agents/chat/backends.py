"""Data backends for the chat app, chosen with DATA_BACKEND in .env: "engine" (default,
the team's investigation engine in app/ on PostgreSQL, used only through its CLI) or
"clickhouse" (the ClickHouse analytics copy).

Both expose the same small interface, so the chat agent and the UI never care which
database the team uses:
    status()                      -> (ok, message)
    list_tables()                 -> DataFrame[table, rows]
    describe(table=None)          -> text: tables, columns, types (and catalog roles if present)
    run_sql(sql, limit)           -> DataFrame   (read-only; enforced twice: guard + database)
    ingest(folder, on_event)      -> text summary

The engine CLI (`cortea ...` in app/) is reachable through EngineCli for investigation commands.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Callable, Protocol

import pandas as pd
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

MAX_ROWS = 2_000
_ALLOWED_START = ("select", "with", "show", "describe", "desc", "explain")
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|alter|drop|create|truncate|rename|grant|revoke|attach|detach|"
    r"optimize|system|kill|set|use|copy|call|do|merge|vacuum|into\s+outfile|pg_sleep|lo_)\b",
    re.IGNORECASE,
)


class ReadOnlyError(ValueError):
    """Raised when a query is not a single read-only statement."""


def check_readonly_sql(sql: str) -> str:
    """Return the cleaned query, or raise ReadOnlyError. First line of defence; the
    database connection is also read-only, so a missed case still cannot write."""
    text = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.DOTALL).strip().rstrip(";").strip()
    if not text:
        raise ReadOnlyError("empty query")
    if ";" in text:
        raise ReadOnlyError("only one statement is allowed")
    if not text.lower().startswith(_ALLOWED_START):
        raise ReadOnlyError("only SELECT / WITH / SHOW / DESCRIBE / EXPLAIN queries are allowed")
    bad = _FORBIDDEN.search(re.sub(r"'(?:[^']|'')*'", "''", text))  # ignore words inside strings
    if bad:
        raise ReadOnlyError(f"keyword {bad.group(0).upper()!r} is not allowed in a read-only query")
    return text


def _limited(sql: str, limit: int) -> str:
    if sql.lower().startswith(("select", "with")):
        return f"SELECT * FROM ({sql}) AS q LIMIT {int(limit)}"
    return sql


class Backend(Protocol):
    name: str

    def status(self) -> tuple[bool, str]: ...
    def list_tables(self) -> pd.DataFrame: ...
    def describe(self, table: str | None = None) -> str: ...
    def run_sql(self, sql: str, limit: int = MAX_ROWS) -> pd.DataFrame: ...
    def ingest(self, folder: Path, on_event: Callable[[str, str], None]) -> str: ...


# ---------------------------------------------------------------- ClickHouse


class ClickHouseBackend:
    name = "ClickHouse"

    def __init__(self):
        self.database = os.getenv("CLICKHOUSE_DB", "cortea")
        self._client = None

    def _c(self):
        if self._client is None:
            import clickhouse_connect

            self._client = clickhouse_connect.get_client(
                host=os.getenv("CLICKHOUSE_HOST", "localhost"),
                port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
                username=os.getenv("CLICKHOUSE_USER", "default"),
                password=os.getenv("CLICKHOUSE_PASSWORD", ""),
                secure=os.getenv("CLICKHOUSE_SECURE", "false").lower() in ("1", "true", "yes"),
                database=self.database,
                connect_timeout=20,
            )
        return self._client

    def status(self) -> tuple[bool, str]:
        try:
            version = self._c().query("SELECT version()").result_rows[0][0]
            return True, f"ClickHouse {version} · database {self.database}"
        except Exception as exc:  # noqa: BLE001 - shown to the user, not raised
            return False, f"ClickHouse not reachable: {type(exc).__name__}"

    def list_tables(self) -> pd.DataFrame:
        return self._c().query_df(
            "SELECT name AS table, total_rows AS rows FROM system.tables "
            "WHERE database = {d:String} ORDER BY name", parameters={"d": self.database})

    def describe(self, table: str | None = None) -> str:
        where = "AND table = {t:String}" if table else ""
        cols = self._c().query_df(
            f"SELECT table, name, type FROM system.columns WHERE database = {{d:String}} {where} "
            f"ORDER BY table, position", parameters={"d": self.database, "t": table or ""})
        roles = {}
        try:  # the ingestion agent's catalog, when present, adds meaning and links
            cat = self._c().query_df("SELECT table_name, column_name, role, links_to "
                                     "FROM catalog_columns FINAL")
            roles = {(r.table_name, r.column_name): (r.role, r.links_to) for r in cat.itertuples()}
        except Exception:  # noqa: BLE001 - catalog is optional
            pass
        lines, current = [], None
        for r in cols.itertuples():
            if r.table != current:
                current = r.table
                lines.append(f"{current}:")
            role, link = roles.get((r.table, r.name), ("", ""))
            extra = f" [{role}]" if role else ""
            extra += f" -> {link}" if link else ""
            lines.append(f"  {r.name} {r.type}{extra}")
        return "\n".join(lines) or "no tables"

    def run_sql(self, sql: str, limit: int = MAX_ROWS) -> pd.DataFrame:
        clean = check_readonly_sql(sql)
        return self._c().query_df(_limited(clean, limit),
                                  settings={"readonly": 2, "max_execution_time": 30})

    def ingest(self, folder: Path, on_event: Callable[[str, str], None]) -> str:
        sys.path.insert(0, str(ROOT))
        try:
            from agents.ingest_agent import run  # the Gemini ingestion agent (agents/)
        except ImportError:
            return ("The ClickHouse ingestion agent (agents/ingest_agent.py) is not on this branch. "
                    "Merge feature/ingestion-agent to enable uploads into ClickHouse.")
        session = run(folder, on_event=on_event)
        return session.finished or "ingestion stopped before finishing"


# ---------------------------------------------------------------- investigation engine (app/)

# Global flags the app sets itself; the agent may not pass them.
_RESERVED_FLAGS = ("--dataset", "--env-file", "--json", "--ingest", "--reset", "--remote", "--confirm")


class EngineCli:
    """Runs the team's `cortea` CLI (app/) with --json and returns its JSON envelope.

    Team rule (README): agents operate app/ only through this CLI, never the database
    directly. Success is {"ok": true, "data": ...} on stdout; errors are {"ok": false,
    "error": {...}} on stderr.
    """

    READ_ONLY = {"status", "sanity", "detect", "findings", "schema", "docs", "usage",
                 "clusters", "suspects", "sample", "inspect", "eval"}
    READ_ONLY_SUB = {"rules": {"list", "run"}, "dossier": {"show"}, "accuse": {"list"}}
    # Metered (pbc costs 1 unit per Entry number) or lasting changes: the auditor confirms.
    NEEDS_CONFIRMATION = {"pbc": None, "accuse": {"submit", "withdraw"},
                          "dossier": {"create", "update", "exonerate", "draft-reasoning", "export"}}
    # Dynamic Rules belong to the Discovery Agent, not the chat.
    DISCOVERY_ONLY = {"rules": {"set-config", "add-sql", "disable"}}

    def __init__(self):
        self.dataset = os.getenv("DATASET", "practice")

    @classmethod
    def access(cls, command: str, args: list[str]) -> str:
        """'read', 'confirm' or 'refuse' for one CLI call proposed by the agent."""
        sub = args[0] if args else ""
        if any(a.split("=")[0] in _RESERVED_FLAGS for a in args):
            return "refuse"
        if "--help" in args or "-h" in args:  # reading a command's usage is always safe
            return "read"
        if sub in cls.DISCOVERY_ONLY.get(command, ()):
            return "refuse"
        if command in cls.READ_ONLY or sub in cls.READ_ONLY_SUB.get(command, ()):
            return "read"
        if command in cls.NEEDS_CONFIRMATION:
            subs = cls.NEEDS_CONFIRMATION[command]
            if subs is None or sub in subs:
                return "confirm"
        return "refuse"

    @staticmethod
    def confirmed(command: str, args: list[str]) -> list[str]:
        """CLI arguments for an action the auditor confirmed. The engine refuses
        `accuse submit` without --confirm; the auditor's click is that confirmation."""
        full = [command, *args]
        if command == "accuse" and args[:1] == ["submit"]:
            full.append("--confirm")
        return full

    def _launcher(self) -> list[str]:
        uv = shutil.which("uv") or shutil.which("uv", path=str(Path(sys.executable).parent))
        if uv:
            return [uv, "run", "--quiet", "--project", str(ROOT / "app"), "cortea"]
        return [sys.executable, "-m", "cortea"]  # needs app/ installed in this interpreter

    def run(self, args: list[str], on_event: Callable[[str, str], None] = lambda k, t: None,
            timeout: int = 900) -> dict:
        cmd = self._launcher() + ["--dataset", self.dataset, "--json", *args]
        on_event("cli", "cortea " + " ".join(args))
        # libpq waits forever for an unreachable PostgreSQL unless told otherwise.
        env = {**os.environ, "PGCONNECT_TIMEOUT": os.getenv("PGCONNECT_TIMEOUT", "10")}
        try:
            proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                                  errors="replace", timeout=timeout, env=env)
        except FileNotFoundError:
            return {"ok": False, "error": {"message": "cortea CLI not installed (uv sync --project app)"}}
        except subprocess.TimeoutExpired:
            return {"ok": False, "error": {"message": f"timed out after {timeout}s"}}
        return _envelope(proc.stdout) or _envelope(proc.stderr) or {
            "ok": False, "error": {"message": (proc.stderr or proc.stdout or "no output").strip()[-1500:]}}


def _envelope(text: str) -> dict | None:
    """The CLI's JSON envelope from stdout (pretty-printed) or stderr (one line)."""
    text = (text or "").strip()
    for candidate in (text, text.splitlines()[-1] if text else ""):
        try:
            value = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "ok" in value:
            return value
    return None


class EngineError(RuntimeError):
    """The engine answered with ok=false; the message is safe to show."""


class EngineBackend:
    """PostgreSQL through the team's investigation engine: schema, docs and read-only SQL
    all go through `cortea` commands, so the engine's own guards apply."""

    name = "Investigation engine (PostgreSQL)"

    def __init__(self):
        self.cli = EngineCli()
        self.loaded = True  # set by status(): False while the dataset has no ledger yet

    def _data(self, args: list[str], timeout: int = 120):
        out = self.cli.run(args, timeout=timeout)
        if not out.get("ok"):
            err = out.get("error") or {}
            raise EngineError(f"{err.get('type', 'Error')}: {err.get('message', 'engine call failed')}")
        return out.get("data")

    def status(self) -> tuple[bool, str]:
        try:
            data = self._data(["status"], timeout=60) or {}
            self.loaded = bool(data.get("schema_exists")) and bool(data.get("journal_entries_count"))
            return True, f"Investigation engine · PostgreSQL · dataset {self.cli.dataset}"
        except EngineError as exc:
            return False, f"Engine not ready: {str(exc)[:200]}"

    def _tables(self, table: str | None = None) -> list[dict]:
        return self._data(["schema", "--table", table] if table else ["schema"]) or []

    def list_tables(self) -> pd.DataFrame:
        rows = [{"table": t["table_name"], "rows": t.get("row_count", 0), "kind": t.get("kind", "")}
                for t in self._tables()]
        return pd.DataFrame(rows, columns=["table", "rows", "kind"])

    def describe(self, table: str | None = None) -> str:
        lines = ["SQL dialect: PostgreSQL (tables are in the dataset schema; no prefix needed)."]
        for t in self._tables(table):
            lines.append(f"{t['table_name']} ({t.get('row_count', 0)} rows, {t.get('kind', '')}):")
            lines.append("  " + ", ".join(f"{c} {ty}" for c, ty in t.get("columns", [])))
            for row in (t.get("sample_rows") or [])[:3]:
                lines.append(f"  sample: {json.dumps(row, default=str)[:400]}")
        return "\n".join(lines)

    def run_sql(self, sql: str, limit: int = MAX_ROWS) -> pd.DataFrame:
        clean = check_readonly_sql(sql)  # first guard here, the engine checks again
        data = self._data(["query", clean, "--limit", str(int(limit))]) or {}
        return pd.DataFrame(list(data.get("rows") or []), columns=list(data.get("columns") or []))

    def ingest(self, folder: Path, on_event: Callable[[str, str], None]) -> str:
        """Load an uploaded ledger CSV and/or records (folder or .zip) with `cortea ingest`."""
        args = ["ingest"]
        ledger = next(iter(sorted(folder.glob("*ledger*.csv"))), None)
        if ledger:
            args += ["--ledger", str(ledger)]
        records = _records_dir(folder)
        if records:
            args += ["--records", str(records)]
        if len(args) == 1:
            return ("The investigation engine loads a ledger CSV (e.g. ledger.csv) and a records "
                    "folder or records.zip. Attach those files and send again.")
        out = self.cli.run(args, on_event=on_event, timeout=1800)
        if not out.get("ok"):
            err = out.get("error") or {}
            return f"Loading failed: {err.get('message', 'engine error')}"
        return describe_ingest(out.get("data") or {})


def describe_ingest(data: dict) -> str:
    """A short, readable summary of `cortea ingest` (not the raw JSON)."""
    tables = data.get("dynamic_tables_created") or []
    sanity = ("all sanity checks passed" if data.get("sanity_passed")
              else "some sanity checks need a look (ask: *run the sanity checks*)")
    return "\n".join([
        f"**Loaded into the investigation engine** (dataset `{data.get('dataset', '?')}`)",
        "",
        f"- {data.get('journal_entries_loaded', 0):,} journal entries "
        f"({data.get('journal_lines_loaded', 0):,} lines)",
        f"- {data.get('records_loaded', 0):,} company records in {len(tables)} tables",
        f"- {data.get('company_documents_loaded', 0):,} company documents",
        f"- {sanity}",
    ])


def describe_result(command: str, args: list[str], out: dict) -> tuple[bool, str]:
    """(ok, readable markdown) for a command the auditor confirmed."""
    label = f"`{command} {' '.join(args[:2])}`"
    if not out.get("ok"):
        err = out.get("error") or {}
        return False, f"{label} failed: {err.get('message', 'engine error')}"
    data = out.get("data") or {}
    if command == "pbc":
        docs = data.get("documents") or []
        lines = [f"**Received {len(docs)} document{'s' if len(docs) != 1 else ''}** for "
                 f"{', '.join(data.get('requested_entries') or args)} · "
                 f"{data.get('net_new_units', 0)} new metered unit(s)"]
        lines += [f"- {d.get('filename', '?')} (`{d.get('document_id', '?')}`)" for d in docs]
        return True, "\n".join(lines)
    if command == "accuse" and args[:1] == ["submit"]:
        meta = data.get("metadata") or {}
        verdict = {True: "**Correct.**", False: "**Not correct.**"}.get(
            meta.get("correct"), "**Recorded** (the result is known after the event).")
        found = f" Found {meta['found']} of {meta['culprits']}." if "found" in meta else ""
        wrong = f" Wrong so far: {meta['wrong']}." if "wrong" in meta else ""
        head = f"Accusation against **{data.get('actor_name', '?')}** submitted. {verdict}{found}{wrong}"
        return True, (head + "\n\n" + str(meta.get("message", ""))).strip()
    if command == "dossier":
        tier = str(data.get("confidence_tier", "")).replace("_", " ").title()
        gates = ("active proof: " + ("yes" if data.get("gate_active_proof") else "no") +
                 " · innocent explanations checked: " + ("yes" if data.get("gate_exoneration_checked") else "no"))
        return True, (f"Case file **{data.get('slug', '?')}** ({data.get('actor_name', '')}) updated: "
                      f"{tier} · {gates} · {len(data.get('entry_numbers') or [])} entries, "
                      f"{len(data.get('document_ids') or [])} documents")
    return True, f"{label} done."


def _records_dir(folder: Path) -> Path | None:
    """The records folder in an upload: a safely unpacked records zip, or a folder with index.csv."""
    for zpath in sorted(folder.glob("*.zip")):
        target = folder / zpath.stem
        with zipfile.ZipFile(zpath) as zf:
            if sum(i.file_size for i in zf.infolist()) > 2_000_000_000:
                raise ValueError(f"{zpath.name} unpacks to more than 2 GB")
            for info in zf.infolist():
                if not (target / info.filename).resolve().is_relative_to(target.resolve()):
                    raise ValueError(f"unsafe path in {zpath.name}: {info.filename}")
            zf.extractall(target)
        index = next(iter(target.rglob("index.csv")), None)
        return index.parent if index else target
    index = next(iter(folder.rglob("index.csv")), None)
    return index.parent if index else None


def get_backend() -> Backend:
    kind = os.getenv("DATA_BACKEND", "engine").strip().lower()
    return ClickHouseBackend() if kind == "clickhouse" else EngineBackend()
