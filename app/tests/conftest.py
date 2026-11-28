"""Shared pytest fixtures for Cortea tests."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from cortea.adapters import FakeAuditClueAdapter, StubLlmBriefingAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.models import IngestReport
from helpers import (
    PRACTICE_DATA_DIR,
    ephemeral_schema_ctx,
    load_pg_base_config,
)


@pytest.fixture
def app_config() -> AppConfig:
    return AppConfig(dataset="test_bootstrap")


@pytest.fixture
def fake_gateway() -> FakeAuditClueAdapter:
    return FakeAuditClueAdapter()


@pytest.fixture
def stub_briefing() -> StubLlmBriefingAdapter:
    return StubLlmBriefingAdapter()


@pytest.fixture
def engine(
    app_config: AppConfig,
    fake_gateway: FakeAuditClueAdapter,
    stub_briefing: StubLlmBriefingAdapter,
) -> InvestigationEngine:
    return InvestigationEngine(
        app_config,
        gateway=fake_gateway,
        briefing=stub_briefing,
    )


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


@pytest.fixture(scope="session")
def practice_ingested(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[InvestigationEngine, IngestReport, float]]:
    """Ingest data/practice/ ONCE per test session into an ephemeral schema dropped on teardown."""
    ledger_path = PRACTICE_DATA_DIR / "ledger.csv"
    records_dir = PRACTICE_DATA_DIR / "records"
    if not ledger_path.is_file() or not (records_dir / "index.csv").is_file():
        pytest.skip("data/practice/ dataset files not available locally")

    root = tmp_path_factory.mktemp("practice_session")
    with ephemeral_schema_ctx(pg_base_config, root, prefix="test_prac_") as cfg:
        eng = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
        t0 = time.monotonic()
        report = eng.ingest(ledger_path=ledger_path, records_dir=records_dir, reset_schema=True)
        elapsed = time.monotonic() - t0
        yield eng, report, elapsed
