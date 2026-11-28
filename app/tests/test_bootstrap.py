"""Bootstrap smoke tests verifying 4-stage scaffold wiring, CLI discovery, and config loading."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cortea.adapters import (
    AuditClueGateway,
    FakeAuditClueAdapter,
    HttpAuditClueAdapter,
    LiveLlmBriefingAdapter,
    LlmBriefingAdapter,
    StubLlmBriefingAdapter,
)
from cortea.cli import build_parser, main
from cortea.config import AppConfig, load_config
from cortea.engine import InvestigationEngine
from cortea.models import ConfidenceTier, DetectionReport, HypothesisCluster


def test_adapter_skeletons_satisfy_protocols() -> None:
    assert isinstance(HttpAuditClueAdapter(base_url="https://example.test"), AuditClueGateway)
    assert isinstance(FakeAuditClueAdapter(), AuditClueGateway)
    assert isinstance(LiveLlmBriefingAdapter(), LlmBriefingAdapter)
    assert isinstance(StubLlmBriefingAdapter(), LlmBriefingAdapter)


def test_config_redacts_secrets_in_repr_and_messages() -> None:
    cfg = AppConfig(
        dataset="practice",
        database_url="postgresql://user:super-secret@localhost:5432/db",
        pgpassword="super-secret-password",
        bearer_token="secret-bearer-token",
    )
    rendered = repr(cfg)
    assert "super-secret" not in rendered
    assert "secret-bearer-token" not in rendered

    leaked = "Failed connecting with super-secret-password and secret-bearer-token"
    scrubbed = cfg.redact_secrets(leaked)
    assert "super-secret-password" not in scrubbed
    assert "secret-bearer-token" not in scrubbed
    assert "***REDACTED***" in scrubbed


def test_load_config_supports_both_bearer_and_cortea_token_conventions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key in (
        "BEARER_TOKEN",
        "CORTEA_TOKEN",
        "CORTEA_BASE_URL",
        "DATASET",
        "DATABASE_URL",
        "PGHOST",
        "PGPORT",
        "PGUSER",
        "PGPASSWORD",
        "PGDATABASE",
    ):
        monkeypatch.delenv(key, raising=False)

    env_a = tmp_path / "team.env"
    env_a.write_text(
        "CORTEA_TOKEN=team-token-123\nDATASET=final\nPGHOST=db.internal\nPGPORT=5433\n",
        encoding="utf-8",
    )
    cfg_a = load_config(env_a)
    assert cfg_a.bearer_token == "team-token-123"
    assert cfg_a.dataset == "final"
    assert cfg_a.pghost == "db.internal"
    assert cfg_a.pgport == 5433
    assert str(cfg_a.ledger_path).endswith("data/final/ledger.csv")
    assert str(cfg_a.records_dir).endswith("data/final/records")

    env_b = tmp_path / "local.env"
    env_b.write_text("BEARER_TOKEN=local-bearer-456\n", encoding="utf-8")
    cfg_b = load_config(env_b, dataset="practice")
    assert cfg_b.bearer_token == "local-bearer-456"
    assert cfg_b.dataset == "practice"


def test_config_defaults_match_repo_layout() -> None:
    cfg = AppConfig()
    assert str(cfg.ledger_path) == "data/practice/ledger.csv"
    assert str(cfg.records_dir) == "data/practice/records"
    assert str(cfg.vault_dir) == "data/documents"

    cfg_final = AppConfig(dataset="final")
    assert str(cfg_final.ledger_path) == "data/final/ledger.csv"
    assert str(cfg_final.records_dir) == "data/final/records"


def test_top_level_help_documents_four_stages_and_ingest(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == 0
    help_text = capsys.readouterr().out
    assert "--ingest" in help_text
    assert "--json" in help_text
    assert "Stage 1" in help_text
    assert "Stage 2" in help_text
    assert "Stage 3" in help_text
    assert "Stage 4" in help_text
    assert "Discovery Agent" in help_text
    assert "Chat Agent" in help_text


@pytest.mark.parametrize(
    "help_args",
    [
        ["--help"],
        ["status", "--help"],
        ["ingest", "--help"],
        ["sanity", "--help"],
        ["detect", "--help"],
        ["findings", "--help"],
        ["schema", "--help"],
        ["docs", "--help"],
        ["docs", "list", "--help"],
        ["docs", "search", "--help"],
        ["docs", "show", "--help"],
        ["query", "--help"],
        ["rules", "--help"],
        ["rules", "list", "--help"],
        ["rules", "set-config", "--help"],
        ["rules", "add-sql", "--help"],
        ["rules", "disable", "--help"],
        ["rules", "run", "--help"],
        ["clusters", "--help"],
        ["sample", "--help"],
        ["suspects", "--help"],
        ["pbc", "--help"],
        ["usage", "--help"],
        ["inspect", "--help"],
        ["dossier", "--help"],
        ["dossier", "create", "--help"],
        ["dossier", "update", "--help"],
        ["dossier", "exonerate", "--help"],
        ["dossier", "draft-reasoning", "--help"],
        ["dossier", "show", "--help"],
        ["dossier", "export", "--help"],
        ["accuse", "--help"],
        ["accuse", "submit", "--help"],
        ["accuse", "list", "--help"],
        ["accuse", "withdraw", "--help"],
        ["eval", "--help"],
    ],
)
def test_cli_help_exits_zero(help_args: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(help_args)
    assert exc_info.value.code == 0


@pytest.mark.parametrize(
    ("cli_args", "expected_dataset"),
    [
        (["--dataset", "bad;drop", "--json", "eval"], "bad;drop"),
        (["--dataset", "practice", "accuse", "submit", "case-01", "--json"], "practice"),
        (["--dataset", "final", "accuse", "withdraw", "../evil", "--json"], "final"),
    ],
)
def test_cli_json_error_envelope_is_machine_readable(
    cli_args: list[str],
    expected_dataset: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = main(cli_args)
    captured = capsys.readouterr()
    assert exit_code == 1
    assert captured.out == ""
    payload = json.loads(captured.err)
    assert payload["ok"] is False
    assert payload["dataset"] == expected_dataset
    assert payload["error"]["type"] == "ValueError"
    assert payload["error"]["message"]


def test_models_support_open_dynamic_cluster_kinds_and_confidence_tiers() -> None:
    cluster = HypothesisCluster(
        cluster_id="clu-dyn-01",
        kind="CUSTOM_REVENUE_CHANNEL_STUFFING",
        title="Custom Discovery Agent cluster",
        score=92.5,
    )
    assert cluster.kind == "CUSTOM_REVENUE_CHANNEL_STUFFING"
    assert ConfidenceTier.TIER_1_PROVEN == "TIER_1_PROVEN"


@pytest.mark.parametrize(
    "argv",
    [
        ["status", "--json"],
        ["ingest", "--json"],
        ["sanity", "--json"],
        ["--json", "sanity"],
        ["detect", "--json"],
        ["findings", "--json"],
        ["rules", "run", "--json"],
        ["pbc", "GJ-2025-0000001", "--dry-run", "--json"],
        ["usage", "--json"],
    ],
)
def test_cli_accepts_trailing_and_leading_json_on_all_subcommands(argv: list[str]) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    assert args.json_output is True


def test_cli_rules_run_dispatches_to_run_detection_with_trailing_json(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    called: list[str] = []

    def _fake_run_detection(self: InvestigationEngine) -> DetectionReport:
        called.append(self.config.dataset)
        return DetectionReport(
            dataset=self.config.dataset,
            static_findings_count=3,
            dynamic_hits_count=2,
            scored_entries_count=4,
            clusters_count=1,
            suspects_count=2,
        )

    monkeypatch.setattr(InvestigationEngine, "run_detection", _fake_run_detection)
    rc = main(["--dataset", "practice", "rules", "run", "--json"])
    assert rc == 0
    assert called == ["practice"]
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["command"] == "rules.run"
    assert payload["data"]["dynamic_hits_count"] == 2

