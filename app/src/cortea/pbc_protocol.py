"""PostgreSQL coordination for calls sharing the team's Audit Clue quota."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Any

import psycopg

from cortea.adapters.gateway import GatewayRetryableError

_SEMAPHORES: dict[str, threading.BoundedSemaphore] = {}
_SEMAPHORES_LOCK = threading.Lock()


def _get_semaphore(quota_key: str) -> threading.BoundedSemaphore:
    with _SEMAPHORES_LOCK:
        sem = _SEMAPHORES.get(quota_key)
        if sem is None:
            sem = threading.BoundedSemaphore(4)
            _SEMAPHORES[quota_key] = sem
        return sem


class PbcProtocol:
    """Reserve request slots under the vault lock and honor server retry delays."""

    def __init__(self, conn: psycopg.Connection[Any], quota_key: str) -> None:
        self._conn = conn
        self._quota_key = quota_key
        self._ready = False
        self._conn_lock = threading.Lock()

    def _ensure_table(self) -> None:
        with self._conn_lock:
            if self._ready:
                return
            conn = self._conn
            conn.execute("CREATE SCHEMA IF NOT EXISTS cortea_pbc_protocol")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS cortea_pbc_protocol.request_slots (
                    quota_key TEXT NOT NULL,
                    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            conn.commit()
            self._ready = True

    def _reserve_slot(self) -> None:
        self._ensure_table()
        while True:
            with self._conn_lock:
                row = self._conn.execute("""
                    WITH expired AS (
                        DELETE FROM cortea_pbc_protocol.request_slots
                        WHERE started_at <= statement_timestamp() - interval '60 seconds'
                    ), active AS (
                        SELECT count(*) AS count, min(started_at) AS oldest
                        FROM cortea_pbc_protocol.request_slots
                        WHERE quota_key = %(key)s
                          AND started_at > statement_timestamp() - interval '60 seconds'
                    ), reserved AS (
                        INSERT INTO cortea_pbc_protocol.request_slots (quota_key)
                        SELECT %(key)s FROM active WHERE count < 60 RETURNING true
                    )
                    SELECT count, EXTRACT(EPOCH FROM (
                        oldest + interval '60 seconds' - statement_timestamp()
                    )) FROM active
                """, {"key": self._quota_key}).fetchone()
                self._conn.commit()
            assert row is not None
            count, cooldown = row
            if count < 60:
                return
            time.sleep(max(0.0, float(cooldown) if cooldown is not None else 0.5))

    def call[T](self, fn: Callable[[], T]) -> T:
        semaphore = _get_semaphore(self._quota_key)
        for attempt in range(6):
            self._reserve_slot()
            try:
                with semaphore:
                    return fn()
            except GatewayRetryableError as exc:
                if attempt == 5:
                    raise
                delay = exc.retry_after if exc.retry_after is not None else 0.5 * 2**attempt
                if delay > 0:
                    time.sleep(delay)
        raise AssertionError("unreachable")
