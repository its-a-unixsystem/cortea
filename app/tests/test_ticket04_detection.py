"""Stage 2 detection and findings CLI behavior over an isolated Dataset."""

from __future__ import annotations

import pytest

from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from helpers import (
    cli_json,
    minimal_balanced_ledger_rows,
    resolve_env_path,
    set_rule_config,
    write_ledger,
    write_records,
)


def test_detection_replaces_persisted_findings_and_reads_live_config(
    ephemeral_pg_config: AppConfig,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = ephemeral_pg_config
    cli = ["--env-file", str(resolve_env_path()), "--dataset", cfg.dataset]
    error = cli_json(capsys, [*cli, "detect", "--json"], expect_rc=1)["error"]
    assert error["type"] == "ValueError" and "--ingest" in error["message"]

    assert cfg.ledger_path is not None and cfg.records_dir is not None
    write_ledger(cfg.ledger_path, minimal_balanced_ledger_rows())
    write_records(
        cfg.records_dir,
        [("rebates.csv", "custom_rebates", "", "Rebate schedule",
          "Journal entry,Amount\nGJ-2025-0000001,49999.99\nGJ-2025-0000099,10.00\n")],
    )
    engine = InvestigationEngine(cfg)
    engine.ingest()

    assert cli_json(capsys, [*cli, "findings", "--json"])["data"] == []
    first = cli_json(capsys, [*cli, "detect", "--json"])["data"]
    findings = cli_json(capsys, [*cli, "findings", "--json"])["data"]
    schedule_variance = next(item for item in findings if item["code"] == "SCHEDULE_MISMATCH")
    assert first["static_findings_count"] == len(findings) and first["metered_units"] == 0
    for severity in (schedule_variance["severity"], "INFO"):
        assert cli_json(capsys, [*cli, "findings", "--severity", severity, "--json"])["data"] == [
            item for item in findings if item["severity"] == severity
        ]
    assert cli_json(capsys, [*cli, "detect", "--json"])["data"] == first
    assert cli_json(capsys, [*cli, "findings", "--json"])["data"] == findings

    # Exercise live rule_config override without re-ingesting.
    set_rule_config(cfg, {"reconciliation_tolerance_cents": 1})
    cli_json(capsys, [*cli, "detect", "--json"])
    assert schedule_variance not in cli_json(capsys, [*cli, "findings", "--json"])["data"]
    assert engine.get_status().findings_count == first["static_findings_count"] - 1

    # Re-ingest invalidates prior findings snapshot while preserving policy overrides.
    engine.ingest()
    assert cli_json(capsys, [*cli, "findings", "--json"])["data"] == []
    cli_json(capsys, [*cli, "detect", "--json"])
    assert schedule_variance not in cli_json(capsys, [*cli, "findings", "--json"])["data"]
