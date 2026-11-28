"""Tests for the agent tools, called directly (no AI). Uses a throwaway ClickHouse database."""
import pytest

from agents.tools import Session, call_tool
from core import config, db

pytestmark = pytest.mark.skipif(not config.CLICKHOUSE_PASSWORD, reason="no ClickHouse configured")


@pytest.fixture(scope="module", autouse=True)
def test_database():
    real = config.CLICKHOUSE_DB
    config.CLICKHOUSE_DB = "cortea_test_tools"
    db._client = None
    db.get_client().command("DROP DATABASE IF EXISTS cortea_test_tools")
    db._client = None
    yield
    db.get_client().command("DROP DATABASE IF EXISTS cortea_test_tools")
    config.CLICKHOUSE_DB = real
    db._client = None


@pytest.fixture
def session(tmp_path):
    (tmp_path / "tb").mkdir()
    for month, cash in (("2025-01", "10.00"), ("2025-02", "12.00")):
        (tmp_path / "tb" / f"{month}.csv").write_text(
            f"Record,Trial balance\nPeriod,{month}\n\nAccount,Balance,Side\nCASH,{cash},dr\nAP,-{cash},cr\n"
            f"Total,0.00\n", encoding="utf-8")
    (tmp_path / "policy.html").write_text("<html><body><h1>Expenses</h1><p>Receipt from USD 60</p></body></html>",
                                          encoding="utf-8")
    return Session(tmp_path, "test-upload")


def design():
    return {"table": "trial_balance", "description": "monthly trial balances", "reason": "x",
            "columns": [
                {"source": "source_file", "skip": True, "reason": "period column is enough"},
                {"source": "Account", "name": "account", "type": "LowCardinality(String)",
                 "role": "account", "reason": "2 values"},
                {"source": "Balance", "name": "balance", "type": "Decimal(18, 2)", "role": "balance",
                 "reason": "money"},
                {"source": "Side", "name": "side", "type": "LowCardinality(String)", "role": "category",
                 "reason": "2 values"},
                {"source": "Period", "name": "period", "type": "LowCardinality(String)", "role": "period",
                 "reason": "2 months"},
            ],
            "order_by": ["period", "account"]}


def test_full_flow(session):
    assert "3 files (0 handled)" in call_tool(session, "list_files", {})
    out = call_tool(session, "read_table", {"paths": ["tb/2025-01.csv", "tb/2025-02.csv"]})
    assert out.startswith("T1: 4 rows") and "Period" in out
    assert "'Period'" in call_tool(session, "profile", {"handles": ["T1"]})
    res = call_tool(session, "create_table", {"handle": "T1", "design": design()})
    assert "loaded 4 rows into trial_balance" in res, res
    assert "finish" not in call_tool(session, "finish", {"summary": "x"})  # policy.html still todo
    assert "stored" in call_tool(session, "store_documents", {"paths": ["policy.html"], "kind": "policy"})
    assert call_tool(session, "finish", {"summary": "done"}) == "finished"
    total = db.query_df("SELECT sum(balance) AS s FROM trial_balance WHERE account = 'CASH'").iloc[0]["s"]
    assert float(total) == 22.0


def test_bad_design_comes_back_as_text(session):
    call_tool(session, "read_table", {"paths": ["tb/2025-01.csv"]})
    d = design()
    d["table"] = "tb_bad"
    d["columns"] = d["columns"][1:4]  # Period no longer exists in a single-file read; source_file gone too
    d["columns"][1]["type"] = "Float64"
    out = call_tool(session, "create_table", {"handle": "T1", "design": d})
    assert "NOT loaded" in out and "must be Decimal" in out


def test_paths_cannot_escape_upload(session):
    assert call_tool(session, "peek_file", {"path": "../../etc/passwd"}).startswith("ERROR")
    assert call_tool(session, "read_table", {"paths": ["../x.csv"]}).startswith("ERROR")


def test_unknown_tool_and_handle(session):
    assert call_tool(session, "drop_database", {}).startswith("ERROR")
    assert call_tool(session, "profile", {"handles": ["T99"]}).startswith("ERROR")
