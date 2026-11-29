"""The chat app talks to the investigation engine only through `cortea --json` (no database needed)."""
import io
import sys
import zipfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import agent  # noqa: E402
import backends  # noqa: E402
from backends import EngineCli  # noqa: E402


@pytest.mark.parametrize("command,args,expected", [
    ("findings", ["--severity", "HIGH"], "read"),
    ("docs", ["search", "expense policy"], "read"),
    ("rules", ["list"], "read"),
    ("dossier", ["show", "case-1"], "read"),
    ("accuse", ["list"], "read"),
    ("pbc", ["GJ-2025-0000123"], "confirm"),
    ("accuse", ["submit", "case-1"], "confirm"),
    ("dossier", ["update", "case-1", "--entry", "GJ-1"], "confirm"),
    ("dossier", ["draft-reasoning", "case-1"], "confirm"),  # saves reasoning text
    ("rules", ["run"], "read"),  # re-runs rules, 0 Metered Units
    ("suspects", ["--limit", "10"], "read"),
    ("sample", ["--max-per-cluster", "2"], "read"),
    ("eval", [], "read"),
    ("accuse", ["submit", "case-1", "--confirm"], "refuse"),  # only the app adds --confirm
    ("rules", ["add-sql", "--code", "X"], "refuse"),  # Discovery Agent only
    ("rules", ["set-config", "k", "1"], "refuse"),
    ("findings", ["--dataset", "final"], "refuse"),  # the app sets the dataset
    ("detect", ["--reset"], "refuse"),
    ("ingest", [], "refuse"),
    ("drop", [], "refuse"),
])
def test_access_rules(command, args, expected):
    assert EngineCli.access(command, args) == expected


def test_envelope_from_pretty_stdout_and_one_line_stderr():
    assert backends._envelope('{\n  "ok": true,\n  "data": [1]\n}') == {"ok": True, "data": [1]}
    err = 'warning: x\n{"ok": false, "error": {"type": "ValueError", "message": "no schema"}}'
    assert backends._envelope(err)["error"]["message"] == "no schema"
    assert backends._envelope("not json") is None


class FakeCli:
    dataset = "practice"

    def __init__(self, replies):
        self.replies, self.calls = replies, []

    def run(self, args, on_event=None, timeout=0):
        self.calls.append(args)
        return self.replies[args[0]]


def test_engine_backend_reads_schema_and_query():
    be = backends.EngineBackend()
    be.cli = FakeCli({
        "schema": {"ok": True, "data": [{"table_name": "staff", "kind": "core", "row_count": 3,
                                         "columns": [["person_id", "text"], ["name", "text"]]}]},
        "query": {"ok": True, "data": {"columns": ["n"], "rows": [{"n": 3}], "row_count": 1}},
    })
    assert be.list_tables().to_dict("records") == [{"table": "staff", "rows": 3, "kind": "core"}]
    assert "staff (3 rows, core):\n  person_id text, name text" in be.describe()
    assert be.run_sql("SELECT count(*) AS n FROM staff")["n"].tolist() == [3]
    assert be.cli.calls[-1][:2] == ["query", "SELECT count(*) AS n FROM staff"]


def test_engine_backend_refuses_writes_before_calling_the_engine():
    be = backends.EngineBackend()
    be.cli = FakeCli({})
    with pytest.raises(backends.ReadOnlyError):
        be.run_sql("DELETE FROM staff")
    assert be.cli.calls == []


def test_engine_errors_are_raised_with_the_message():
    be = backends.EngineBackend()
    be.cli = FakeCli({"schema": {"ok": False, "error": {"type": "ValueError", "message": "not ingested"}}})
    with pytest.raises(backends.EngineError, match="not ingested"):
        be.list_tables()
    be.cli.replies["status"] = be.cli.replies["schema"]
    ok, message = be.status()
    assert not ok and "not ingested" in message


def test_pbc_is_previewed_with_dry_run_and_never_executed():
    a = object.__new__(agent.ChatAgent)
    a.cli = FakeCli({"pbc": {"ok": True, "data": {"net_new_units": 1, "cached_entries": ["GJ-2"]}}})
    turn = agent.Turn()
    out = a._cli({"command": "pbc", "args": ["GJ-1", "GJ-2"], "reason": "check invoice"}, turn)
    assert a.cli.calls == [["pbc", "GJ-1", "GJ-2", "--dry-run"]]
    assert out.startswith("PENDING") and turn.pending[0].units == 1


def test_records_zip_is_unpacked_safely(tmp_path):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("records/index.csv", "kind,path\n")
    (tmp_path / "records.zip").write_bytes(buf.getvalue())
    assert backends._records_dir(tmp_path) == tmp_path / "records" / "records"

    bad = io.BytesIO()
    with zipfile.ZipFile(bad, "w") as zf:
        zf.writestr("../evil.txt", "x")
    other = tmp_path / "bad"
    other.mkdir()
    (other / "x.zip").write_bytes(bad.getvalue())
    with pytest.raises(ValueError, match="unsafe path"):
        backends._records_dir(other)


def test_steps_are_recorded_live_with_rows_and_sql():
    a = object.__new__(agent.ChatAgent)
    be = backends.EngineBackend()
    be.cli = FakeCli({"query": {"ok": True, "data": {"columns": ["n"], "rows": [{"n": 3}]}}})
    a.backend = be
    seen, turn = [], agent.Turn()
    a._run_tool("run_sql", {"sql": "SELECT 3 AS n", "title": "Count"}, turn,
                lambda step: seen.append(step.ok))
    step = turn.steps[0]
    assert seen == [None, True]  # reported when it starts and when it finishes
    assert step.label == "Querying: Count" and step.detail == "SELECT 3 AS n" and step.rows == 1


def test_confirmed_accusation_gets_the_engine_confirm_flag():
    assert EngineCli.confirmed("accuse", ["submit", "case-1"]) == ["accuse", "submit", "case-1", "--confirm"]
    assert EngineCli.confirmed("pbc", ["GJ-1"]) == ["pbc", "GJ-1"]
    assert EngineCli.confirmed("accuse", ["withdraw", "A-1"]) == ["accuse", "withdraw", "A-1"]


def test_describe_one_table_uses_the_table_option():
    be = backends.EngineBackend()
    be.cli = FakeCli({"schema": {"ok": True, "data": [{"table_name": "suppliers", "columns": [["name", "text"]]}]}})
    be.describe("suppliers")
    assert be.cli.calls[-1] == ["schema", "--table", "suppliers"]


def test_help_is_always_readable():
    assert EngineCli.access("dossier", ["--help"]) == "read"
    assert EngineCli.access("accuse", ["submit", "--help"]) == "read"


def test_failed_engine_command_is_an_error_step():
    a = object.__new__(agent.ChatAgent)
    a.cli = FakeCli({"sample": {"ok": False, "error": {"type": "SystemExit", "message": "unrecognized arguments"}}})
    out = a._cli({"command": "sample", "args": ["--max-per-cluster", "1"]}, agent.Turn())
    assert out.startswith("ERROR") and "unrecognized" in out


def test_confirmed_results_are_readable():
    ok, text = backends.describe_result("pbc", ["GJ-1"], {"ok": True, "data": {
        "requested_entries": ["GJ-1"], "net_new_units": 1,
        "documents": [{"filename": "invoice-1.html", "document_id": "doc-1"}]}})
    assert ok and "Received 1 document" in text and "invoice-1.html" in text and "{" not in text
    ok, text = backends.describe_result("accuse", ["submit", "x"], {"ok": False, "error": {
        "type": "ValueError", "message": "Blocked: failed Gate 3"}})
    assert not ok and "Gate 3" in text
    assert "45,165 journal entries" in backends.describe_ingest({"journal_entries_loaded": 45165})
