"""Minimal online PostgreSQL smoke test: reachability and ephemeral read/write."""

from __future__ import annotations

from cortea import db
from cortea.config import AppConfig


def test_postgres_reachable_read_write(ephemeral_pg_config: AppConfig) -> None:
    with db.connect(ephemeral_pg_config) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)

        db.ensure_schema(conn, ephemeral_pg_config.dataset)
        db.set_search_path(conn, ephemeral_pg_config.dataset)
        conn.execute("CREATE TABLE probe (id INT PRIMARY KEY, payload TEXT NOT NULL)")
        conn.execute("INSERT INTO probe (id, payload) VALUES (%s, %s)", (1, "ok"))
        conn.commit()

        assert conn.execute("SELECT id, payload FROM probe WHERE id = 1").fetchone() == (1, "ok")
