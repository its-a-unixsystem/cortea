"""Shared test helpers for Cortea tests."""

from __future__ import annotations

import json
import struct
import uuid
import zlib
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from psycopg import sql

from cortea import db
from cortea.config import AppConfig, load_config

WORKTREE_ENV = Path(__file__).resolve().parents[2] / ".env"


def load_pg_base_config() -> AppConfig:
    cfg = load_config(WORKTREE_ENV if WORKTREE_ENV.is_file() else None)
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
