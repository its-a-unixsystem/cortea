"""Shared pytest fixtures for Cortea tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from cortea.config import AppConfig
from helpers import ephemeral_schema_ctx, load_pg_base_config


@pytest.fixture(scope="session")
def pg_base_config() -> AppConfig:
    return load_pg_base_config()


@pytest.fixture
def ephemeral_pg_config(
    pg_base_config: AppConfig,
    tmp_path: Path,
) -> Iterator[AppConfig]:
    with ephemeral_schema_ctx(pg_base_config, tmp_path) as cfg:
        yield cfg
