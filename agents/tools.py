"""The ingestion agent's tools: its only way to touch files and the database.

The agent (Gemini) decides which tool to call and with which arguments; these
functions do the work with tested code. They:
- only read files inside the upload folder (no path tricks),
- keep big tables in memory behind short "handles" (T1, T2, ...), so the agent
  only ever sees profiles, never full data,
- can only create tables through the loader (checked designs, no free SQL),
- return short text, which is what the agent reads next.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import pandas as pd

from core import catalog, loader, readers
from core import profile as pf
from core import schema as sc

MAX_RESULT_CHARS = 12_000


@dataclass
class Handle:
    handle: str
    paths: list
    read: readers.ReadResult
    profile: pf.TableProfile | None = None
    loaded_as: str | None = None


@dataclass
class Session:
    """State of one ingestion run."""

    upload_dir: Path
    upload_id: str
    on_event: Callable[[str, str], None] = lambda kind, text: None
    handles: dict = field(default_factory=dict)
    documents: dict = field(default_factory=dict)  # path -> kind
    skipped: dict = field(default_factory=dict)  # path -> reason
    created_tables: list = field(default_factory=list)
    finished: str | None = None

    def __post_init__(self):
        self.upload_dir = Path(self.upload_dir).resolve()

    # ------------------------------------------------------------ helpers

    def _path(self, rel: str) -> Path:
        p = (self.upload_dir / rel).resolve()
        if not p.is_relative_to(self.upload_dir) or not p.is_file():
            raise ValueError(f"{rel!r} is not a file in the upload")
        return p

    def _rel(self, p: Path) -> str:
        return p.relative_to(self.upload_dir).as_posix()

    def _new_handle(self, paths: list, read: readers.ReadResult) -> Handle:
        h = Handle(f"T{len(self.handles) + 1}", paths, read)
        self.handles[h.handle] = h
        return h

    def _get(self, handle: str) -> Handle:
        if handle not in self.handles:
            raise ValueError(f"unknown handle {handle!r}; read the file first")
        return self.handles[handle]

    def handled_paths(self) -> set:
        done = set(self.documents) | set(self.skipped)
        for h in self.handles.values():
            if h.loaded_as:
                done |= set(h.paths)
        return done

    # ------------------------------------------------------------ tools

    def list_files(self) -> str:
        """All uploaded files (zips already unpacked) with format and size, plus progress."""
        files = readers.list_files(self.upload_dir)
        done = self.handled_paths()
        lines = [f"{len(files)} files ({len(done)} handled)"]
        for f in files:
            mark = "done" if f["path"] in done else "todo"
            lines.append(f"[{mark}] {f['path']}  {f['format']}  {f['bytes']} bytes")
        return "\n".join(lines)

    def peek_file(self, path: str) -> str:
        """First lines of a file (or a binary note) so the agent can judge it."""
        return json.dumps(readers.peek_file(self._path(path)), ensure_ascii=False)

    def read_table(self, paths: list, fmt: str | None = None, options: dict | None = None) -> str:
        """Read one file, or several files with the same columns combined into one table.

        Combined files get a `source_file` column, plus a column for every metadata
        key whose value differs between files (e.g. `Period` of monthly reports).
        """
        if isinstance(paths, str):
            paths = [paths]
        reads = [readers.read_table(self._path(p), fmt, options) for p in paths]
        cols = list(reads[0].table.columns)
        for p, r in zip(paths, reads):
            if list(r.table.columns) != cols:
                return f"ERROR: {p} has columns {list(r.table.columns)}, expected {cols}; read it separately"
        if len(reads) == 1:
            read = reads[0]
        else:
            frames = []
            varying = {k for k in reads[0].metadata
                       if len({r.metadata.get(k) for r in reads}) > 1}
            for p, r in zip(paths, reads):
                df = r.table.copy()
                df.insert(0, "source_file", p)
                for k in sorted(varying):
                    df[k] = r.metadata.get(k, "")
                frames.append(df)
            read = readers.ReadResult(pd.concat(frames, ignore_index=True), reads[0].fmt,
                                      reads[0].options,
                                      metadata={k: v for k, v in reads[0].metadata.items() if k not in varying},
                                      notes=[f"combined {len(paths)} files; per-file metadata columns: {sorted(varying)}"])
        h = self._new_handle(list(paths), read)
        h.profile = pf.profile_table(h.handle, read.table, ", ".join(paths), read.fmt, read.metadata)
        out = [f"{h.handle}: {read.summary()}"]
        if read.metadata:
            out.append(f"metadata above the table: {read.metadata}")
        if read.footer:
            out.append(f"summary lines dropped below the table: {read.footer}")
        out += read.notes
        hit = catalog.cached_design(h.profile.fingerprint)
        if hit:
            out.append(f"CACHED DESIGN available for these columns: table {hit['design']['table']!r}; "
                       f"call use_cached_design('{h.handle}') to load it without designing")
        return "\n".join(out)

    def profile(self, handles: list) -> str:
        """Profiles of tables already read, including links to any other table read so far."""
        if isinstance(handles, str):
            handles = [handles]
        all_profiles = {h: x.profile for h, x in self.handles.items()}
        for p in all_profiles.values():
            p.links = []
        pf.find_links(all_profiles, {h: x.read.table for h, x in self.handles.items()})
        text = "\n\n".join(self._get(h).profile.to_prompt() for h in handles)
        loaded = self.loaded_tables()
        if loaded:
            text += ("\n\nALREADY LOADED TABLES (use these exact names in links; profile links above "
                     "use source handles and original headers):\n" + loaded)
        return text

    def loaded_tables(self) -> str:
        """Each loaded table with its real column names (and which handle it came from)."""
        lines = []
        by_table = {h.loaded_as: h.handle for h in self.handles.values() if h.loaded_as}
        for table in sorted(set(loader.db.list_tables()) - catalog.RESERVED):
            cols = loader.table_columns(table)
            src = f" [from {by_table[table]}]" if table in by_table else ""
            lines.append(f"- {table}{src}: {', '.join(cols)}")
        return "\n".join(lines)

    def create_table(self, handle: str, design: dict, replace: bool = False) -> str:
        """Check the design, create the ClickHouse table and load all rows (see loader)."""
        h = self._get(handle)
        if h.loaded_as:
            return f"ERROR: {handle} is already loaded as {h.loaded_as}"
        prof = pf.profile_table(design.get("table", handle), h.read.table, h.profile.source,
                                h.read.fmt, h.read.metadata)
        res = loader.load_table(h.read.table, design, prof, upload_id=self.upload_id,
                                source_file=", ".join(h.paths), file_format=h.read.fmt,
                                replace=replace or design.get("table") in self.created_tables)
        if not res.ok:
            catalog.log(self.upload_id, "create_table", res.to_text(), status="rejected")
            return res.to_text() + "\nFix the design and call create_table again."
        h.loaded_as = design["table"]
        self.created_tables.append(design["table"])
        if len(h.paths) == 1:
            catalog.cache_design(prof.fingerprint, design, h.read.options, "agent")
        try:
            notes = loader.verify_links(design)
        except Exception as exc:  # noqa: BLE001 - the table is loaded; never report that as a failure
            notes = [f"link check skipped ({type(exc).__name__})"]
        return "\n".join([res.to_text()] + notes)

    def use_cached_design(self, handle: str) -> str:
        """Load a table with the approved design stored for files with the same columns."""
        h = self._get(handle)
        hit = catalog.cached_design(h.profile.fingerprint)
        if not hit:
            return "ERROR: no cached design for this table; design one with create_table"
        return self.create_table(handle, hit["design"], replace=True)

    def store_documents(self, paths: list, kind: str = "") -> str:
        """Store the text of documents (PDF, HTML, text) in the `documents` table."""
        if isinstance(paths, str):
            paths = [paths]
        catalog.ensure_catalog()
        out = []
        for rel in paths:
            try:
                extracted = readers.extract_text(self._path(rel))
            except ValueError as exc:
                out.append(f"{rel}: ERROR {exc}")
                continue
            catalog.record_document(self.upload_id, rel, kind or Path(rel).parent.name, extracted)
            self.documents[rel] = kind
            preview = extracted["text"][:150].replace("\n", " ")
            flag = " NEEDS VISION (no text layer)" if extracted["needs_vision"] else ""
            out.append(f"{rel}: stored {len(extracted['text'])} chars{flag} | {preview}")
        return "\n".join(out)

    def skip_files(self, paths: list, reason: str) -> str:
        """Mark files as intentionally not loaded (e.g. duplicates, archives already unpacked)."""
        if isinstance(paths, str):
            paths = [paths]
        for rel in paths:
            self._path(rel)
            self.skipped[rel] = reason
        catalog.log(self.upload_id, "skip_files", f"{paths}: {reason}")
        return f"skipped {len(paths)} file(s): {reason}"

    def finish(self, summary: str) -> str:
        """End the run. Refused while files are still unhandled."""
        todo = [f["path"] for f in readers.list_files(self.upload_dir) if f["path"] not in self.handled_paths()]
        if todo:
            return f"ERROR: {len(todo)} file(s) not handled yet: {todo[:20]}"
        self.finished = summary
        catalog.log(self.upload_id, "finish", summary)
        return "finished"


# Tool declarations for Gemini (name -> description + JSON schema of arguments).
TOOL_SPECS = {
    "list_files": ("List every uploaded file with its format, size and done/todo status.",
                   {"type": "object", "properties": {}}),
    "peek_file": ("Show the first lines of one file to judge its format and structure.",
                  {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}),
    "read_table": (
        "Read a tabular file into a handle (T1, T2, ...) and get its size, metadata and notes. "
        "Pass several paths with identical columns to combine them into one table "
        "(adds source_file and per-file metadata columns). Format and options are detected "
        "automatically; override only if a previous read was wrong.",
        {"type": "object", "properties": {
            "paths": {"type": "array", "items": {"type": "string"}},
            "fmt": {"type": "string", "enum": sorted(readers.TABLE_FORMATS)},
            "options": {"type": "object", "properties": {
                "delimiter": {"type": "string"}, "header_line": {"type": "integer"},
                "footer_lines": {"type": "integer"}, "sheet": {"type": "string"},
                "record_path": {"type": "string"}}},
        }, "required": ["paths"]}),
    "profile": ("Get column profiles (types, distinct counts, examples, keys, links) for handles.",
                {"type": "object", "properties": {"handles": {"type": "array", "items": {"type": "string"}}},
                 "required": ["handles"]}),
    "create_table": (
        "Create a ClickHouse table from a handle with your schema design and load all rows. "
        "The design is checked against the data and the ClickHouse rules; errors come back "
        "for you to fix. Set replace=true only to redo a table you created in this run.",
        {"type": "object", "properties": {
            "handle": {"type": "string"},
            "design": sc.DESIGN_JSON_SCHEMA,
            "replace": {"type": "boolean"}},
         "required": ["handle", "design"]}),
    "use_cached_design": ("Load a handle with the previously approved design for the same columns.",
                          {"type": "object", "properties": {"handle": {"type": "string"}},
                           "required": ["handle"]}),
    "store_documents": ("Store the text of non-tabular documents (PDF, HTML, TXT) for later reading.",
                        {"type": "object", "properties": {
                            "paths": {"type": "array", "items": {"type": "string"}},
                            "kind": {"type": "string"}}, "required": ["paths"]}),
    "skip_files": ("Mark files as deliberately not loaded, with a reason (e.g. exact duplicate).",
                   {"type": "object", "properties": {
                       "paths": {"type": "array", "items": {"type": "string"}},
                       "reason": {"type": "string"}}, "required": ["paths", "reason"]}),
    "finish": ("End the run with a short summary for the auditor, once every file is handled.",
               {"type": "object", "properties": {"summary": {"type": "string"}}, "required": ["summary"]}),
}


def call_tool(session: Session, name: str, args: dict) -> str:
    """Run one tool by name. Any error becomes text for the agent, never a crash."""
    if name not in TOOL_SPECS:
        return f"ERROR: unknown tool {name!r}"
    try:
        result = getattr(session, name)(**(args or {}))
    except Exception as exc:  # noqa: BLE001 - the agent must see the error to recover
        result = f"ERROR: {type(exc).__name__}: {exc}"
    if len(result) > MAX_RESULT_CHARS:
        result = result[:MAX_RESULT_CHARS] + f"\n... (truncated, {len(result)} chars)"
    return result
