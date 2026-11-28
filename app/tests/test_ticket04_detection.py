"""Stage 2 detection and findings CLI behavior over an isolated Dataset."""

from __future__ import annotations

import json
from typing import Any

import pytest

from cortea import db
from cortea.cli import main
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from test_ticket02_records_ingest import (
    MAIN_REPO_ENV,
    WORKTREE_ENV,
    _minimal_balanced_ledger_rows,
    _write_ledger,
    _write_text,
    ephemeral_pg_config,  # noqa: F401 (pytest fixture)
)


def test_detection_replaces_persisted_findings_and_reads_live_config(
    ephemeral_pg_config: AppConfig,  # noqa: F811
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = ephemeral_pg_config
    env_file = WORKTREE_ENV if WORKTREE_ENV.is_file() else MAIN_REPO_ENV
    cli = ["--env-file", str(env_file), "--dataset", config.dataset]
    assert main([*cli, "detect", "--json"]) == 1
    error = json.loads(capsys.readouterr().err)["error"]
    assert error["type"] == "ValueError"
    assert "--ingest" in error["message"]

    assert config.ledger_path is not None and config.records_dir is not None
    _write_ledger(config.ledger_path, _minimal_balanced_ledger_rows())
    _write_text(
        config.records_dir / "index.csv",
        "path,kind,subject ids,title\nrebates.csv,custom_rebates,,Rebate schedule\n",
    )
    _write_text(
        config.records_dir / "rebates.csv",
        "Journal entry,Amount\nGJ-2025-0000001,49999.99\nGJ-2025-0000099,10.00\n",
    )
    engine = InvestigationEngine(config)
    engine.ingest()

    def call(*args: str) -> dict[str, Any]:
        exit_code = main([*cli, *args])
        output = capsys.readouterr()
        assert exit_code == 0, output.err
        return json.loads(output.out)

    assert call("findings", "--json")["data"] == []
    first = call("detect", "--json")["data"]
    findings = call("findings", "--json")["data"]
    schedule_variance = next(item for item in findings if item["code"] == "SCHEDULE_MISMATCH")
    assert first["static_findings_count"] == len(findings)
    assert first["metered_units"] == 0
    for severity in (schedule_variance["severity"], "INFO"):
        assert call("findings", "--severity", severity, "--json")["data"] == [
            item for item in findings if item["severity"] == severity
        ]
    assert call("detect", "--json")["data"] == first
    assert call("findings", "--json")["data"] == findings

    # Exercise the PostgreSQL config seam before the Stage 3 rule editor lands.
    with db.connect(config) as conn:
        db.set_search_path(conn, config.dataset)
        conn.execute(
            "UPDATE rule_config SET value_json = '1'::jsonb "
            "WHERE key = 'reconciliation_tolerance_cents'"
        )
    call("detect", "--json")
    assert schedule_variance not in call("findings", "--json")["data"]
    assert engine.get_status().findings_count == first["static_findings_count"] - 1

    # A new ingest invalidates the prior snapshot but keeps policy overrides.
    engine.ingest()
    assert call("findings", "--json")["data"] == []
    call("detect", "--json")
    assert schedule_variance not in call("findings", "--json")["data"]
