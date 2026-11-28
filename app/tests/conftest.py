"""Shared pytest fixtures for Cortea tests."""

from __future__ import annotations

import pytest

from cortea.adapters import FakeAuditClueAdapter, StubLlmBriefingAdapter
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine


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
