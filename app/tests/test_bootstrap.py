"""Bootstrap tests verifying CLI discovery, argument parsing, error envelopes, and config loading."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cortea.cli import build_parser, main
from cortea.config import AppConfig, load_config
from cortea.engine import InvestigationEngine
from cortea.models import DetectionReport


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
