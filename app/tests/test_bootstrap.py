"""Bootstrap smoke tests verifying 4-stage scaffold wiring, CLI discovery, and config loading."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cortea.cli import main
from cortea.config import AppConfig, load_config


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


def test_cli_commands_route_cleanly_to_engine_skeleton(
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = main(["eval"])
    captured = capsys.readouterr()
    assert exit_code == 2
    assert "Not implemented:" in captured.err


def test_cli_json_error_envelope_is_machine_readable(
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = main(["--dataset", "final", "--json", "eval"])
    captured = capsys.readouterr()
    assert exit_code == 2
    payload = json.loads(captured.err)
    assert payload["ok"] is False
    assert payload["dataset"] == "final"
    assert payload["error"]["type"] == "NotImplementedError"
