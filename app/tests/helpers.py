"""Shared synthetic data builders and PostgreSQL test helpers for Cortea tests."""

from __future__ import annotations

import csv
import io
import json
import struct
import uuid
import zipfile
import zlib
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from cortea import db
from cortea.config import AppConfig, load_config

WORKTREE_ENV = Path(__file__).resolve().parents[2] / ".env"
MAIN_REPO_ENV = Path("/Users/thomas/src/cortea/.env")
_CHECKOUT_PRACTICE_DATA = WORKTREE_ENV.parent / "data" / "practice"
PRACTICE_DATA_DIR = (
    _CHECKOUT_PRACTICE_DATA
    if _CHECKOUT_PRACTICE_DATA.is_dir()
    else MAIN_REPO_ENV.parent / "data" / "practice"
)

LEDGER_HEADER = [
    "Entry number", "Line", "Line ID", "Parent line ID", "Posting date", "Source",
    "Document number", "Memo", "Account", "Debit", "Credit", "Preparer", "Approver",
    "Status", "Company", "Company code", "Preparer ID", "Approver ID",
]


def resolve_env_path() -> Path:
    return WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV


def load_pg_base_config() -> AppConfig:
    env_path = resolve_env_path()
    cfg = load_config(env_path if env_path.is_file() else None)
    if not (cfg.database_url or cfg.pghost or cfg.pgdatabase):
        pytest.skip("No PostgreSQL credentials configured in .env")
    return cfg


def make_ephemeral_config(
    base: AppConfig, root: Path, *, prefix: str = "test_", token: str = "test-secret-token",
) -> AppConfig:
    schema = f"{prefix}{uuid.uuid4().hex[:12]}"
    return AppConfig(
        dataset=schema,
        database_url=base.database_url,
        pghost=base.pghost,
        pgport=base.pgport,
        pguser=base.pguser,
        pgpassword=base.pgpassword,
        pgdatabase=base.pgdatabase,
        bearer_token=token,
        base_url=base.base_url,
        vault_dir=root / "documents",
        ledger_path=root / schema / "ledger.csv",
        records_dir=root / schema / "records",
    )


def drop_schema(cfg: AppConfig, schema: str | None = None) -> None:
    with db.connect(cfg) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema or cfg.dataset)))
        conn.commit()


@contextmanager
def ephemeral_schema_ctx(
    base: AppConfig, root: Path, *, prefix: str = "test_", token: str = "test-secret-token",
) -> Iterator[AppConfig]:
    cfg = make_ephemeral_config(base, root, prefix=prefix, token=token)
    try:
        yield cfg
    finally:
        drop_schema(base, cfg.dataset)


def write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode("utf-8"))
    return path


def write_pg_env_file(path: Path, cfg: AppConfig) -> Path:
    pairs = (
        ("DATABASE_URL", cfg.database_url), ("PGHOST", cfg.pghost), ("PGPORT", cfg.pgport),
        ("PGUSER", cfg.pguser), ("PGPASSWORD", cfg.pgpassword),
        ("PGDATABASE", cfg.pgdatabase), ("BEARER_TOKEN", cfg.bearer_token),
    )
    path.write_text("\n".join(f"{k}={v}" for k, v in pairs if v is not None) + "\n", encoding="utf-8")
    return path


def write_ledger(
    path: Path, rows: Sequence[Sequence[str]], *, header: Sequence[str] | None = None,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(header if header is not None else LEDGER_HEADER)
        writer.writerows(rows)
    return path


def ledger_bytes(rows: Sequence[Sequence[str]]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(LEDGER_HEADER)
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def records_zip(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def make_entry(
    entry_no: str | int,
    legs: Sequence[tuple[str, str, str]],
    *,
    line_seq: int | None = None,
    date: str = "01/01/2025",
    source: str = "General",
    doc: str = "internal journal",
    memo: str = "",
    preparer: tuple[str, str] = ("SYSTEM", ""),
    approver: tuple[str, str] = ("", ""),
    company: tuple[str, str] = ("Nova Corp", "NC01"),
    status: str = "posted",
) -> list[list[str]]:
    eno = f"GJ-2025-{entry_no:07d}" if isinstance(entry_no, int) else entry_no
    seq = line_seq if line_seq is not None else (entry_no * 10 if isinstance(entry_no, int) else 1)
    parent = f"JEL-{seq:08d}"
    return [
        [
            eno, str(idx), f"JEL-{seq + idx - 1:08d}", parent, date, source, doc, memo,
            acct if acct.startswith("Source account ") else f"Source account {acct}",
            debit, credit, preparer[0], approver[0], status,
            company[0], company[1], preparer[1], approver[1],
        ]
        for idx, (acct, debit, credit) in enumerate(legs, start=1)
    ]


class LedgerBuilder:
    """Sequential 18-column synthetic ledger builder."""

    def __init__(
        self,
        *,
        start_line_id: int = 1,
        company: tuple[str, str] = ("Nova Corp", "NC01"),
        preparer: tuple[str, str] = ("SYSTEM", ""),
        approver: tuple[str, str] = ("", ""),
    ) -> None:
        self.next_line_id = start_line_id
        self.company, self.preparer, self.approver = company, preparer, approver
        self.rows: list[list[str]] = []

    def add(
        self,
        entry_no: str | int,
        legs: Sequence[tuple[str, str, str]],
        *,
        date: str = "01/01/2025",
        source: str = "General",
        doc: str = "internal journal",
        memo: str = "",
        preparer: tuple[str, str] | None = None,
        approver: tuple[str, str] | None = None,
        line_id: int | None = None,
    ) -> None:
        seq = self.next_line_id if line_id is None else line_id
        self.rows.extend(make_entry(
            entry_no, legs, line_seq=seq, date=date, source=source, doc=doc, memo=memo,
            preparer=self.preparer if preparer is None else preparer,
            approver=self.approver if approver is None else approver,
            company=self.company,
        ))
        self.next_line_id = seq + len(legs)


def minimal_balanced_ledger_rows() -> list[list[str]]:
    return make_entry(
        1,
        [("1010 Operating Checking", "50000.00", ""), ("3100 Retained Surplus", "", "50000.00")],
        line_seq=1, doc="OPEN-1", memo="Opening balances carried forward",
        approver=("Alice Chief", "p-00001"),
    )


def write_records(
    records_dir: Path,
    items: Sequence[tuple[str, str, str, str, str | bytes]],
    *,
    crlf: bool = False,
) -> Path:
    sep = "\r\n" if crlf else "\n"
    index_lines = ["path,kind,subject ids,title"]
    for rel_path, kind, subject_ids, title, content in items:
        index_lines.append(f"{rel_path},{kind},{subject_ids},{title}")
        target = records_dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content if isinstance(content, bytes) else content.encode("utf-8"))
    write_text(records_dir / "index.csv", sep.join(index_lines) + sep)
    return records_dir


def build_minimal_pdf(lines: Sequence[str]) -> bytes:
    """Create a valid self-contained single-page PDF 1.4 extractable by pypdf."""
    cmds = ["BT", "/F1 12 Tf", "72 720 Td", "16 TL"]
    for idx, line in enumerate(lines):
        esc = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        cmds.append(f"({esc}) Tj" if idx == 0 else f"T* ({esc}) Tj")
    stream = "\n".join([*cmds, "ET"]).encode("latin-1")
    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
         b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n"),
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
        f"5 0 obj\n<< /Length {len(stream)} >>\nstream\n".encode("ascii") + stream + b"\nendstream\nendobj\n",
    ]
    buf, offsets = bytearray(b"%PDF-1.4\n"), []
    for obj in objects:
        offsets.append(len(buf))
        buf.extend(obj)
    xref = len(buf)
    buf.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    buf.extend("".join(f"{off:010d} 00000 n \n" for off in offsets).encode("ascii"))
    buf.extend(f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii"))
    return bytes(buf)


def build_minimal_png(
    width: int, height: int, text_chunks: dict[str, str] | None = None,
    *, extra_chunks: Sequence[tuple[bytes, bytes]] = (),
) -> bytes:
    """Build a valid minimal PNG with IHDR dimensions and optional metadata chunks."""

    def _chunk(ctype: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(ctype + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + ctype + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    idat = zlib.compress((b"\x00" + b"\x00\x00\x00" * width) * height)
    parts = [b"\x89PNG\r\n\x1a\n", _chunk(b"IHDR", ihdr)]
    parts.extend(_chunk(ct, data) for ct, data in extra_chunks)
    parts.extend(_chunk(b"tEXt", k.encode("latin-1") + b"\x00" + v.encode("latin-1"))
                 for k, v in (text_chunks or {}).items())
    return b"".join([*parts, _chunk(b"IDAT", idat), _chunk(b"IEND", b"")])


def set_rule_config(cfg: AppConfig, overrides: dict[str, Any]) -> None:
    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        with conn.cursor() as cur:
            cur.executemany(
                "UPDATE rule_config SET value_json = %s WHERE key = %s",
                [(Jsonb(value), key) for key, value in overrides.items()],
            )
        conn.commit()


def cli_json(
    capsys: pytest.CaptureFixture[str], args: Sequence[str], *, expect_rc: int = 0,
) -> dict[str, Any]:
    from cortea.cli import main

    rc = main(list(args))
    out = capsys.readouterr()
    assert rc == expect_rc, f"rc={rc} != {expect_rc}; out={out.out!r}; err={out.err!r}"
    if expect_rc != 0:
        assert out.out == ""
    return json.loads(out.out if expect_rc == 0 else out.err)
