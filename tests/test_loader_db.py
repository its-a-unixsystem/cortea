"""Integration tests: loader + catalog against a real ClickHouse, in a throwaway database.

Skipped when no ClickHouse password is configured. Uses database 'cortea_test',
which is dropped at the end, so the real 'cortea' database is never touched.
"""
import pandas as pd
import pytest

from core import catalog, config, db, loader
from core import profile as pf

pytestmark = pytest.mark.skipif(not config.CLICKHOUSE_PASSWORD, reason="no ClickHouse configured")

PEOPLE = pd.DataFrame({"Person ID": ["p-1", "p-2", "p-3"], "Dept": ["Fin", "Fin", "Ops"]})
LEDGER = pd.DataFrame({
    "Entry": ["E1", "E2", "E3"],
    "Date": ["01/31/2025", "02/01/2025", "02/03/2025"],
    "Amount": ["10.50", "2,000.00", "3.25"],
    "Approver": ["p-1", "p-2", "p-9"],
})


def people_design():
    return {"table": "people", "description": "staff", "reason": "x",
            "columns": [
                {"source": "Person ID", "name": "person_id", "type": "String", "role": "person_id", "reason": "key"},
                {"source": "Dept", "name": "dept", "type": "LowCardinality(String)", "role": "category", "reason": "2"},
            ],
            "order_by": ["dept", "person_id"]}


def ledger_design():
    return {"table": "ledger", "description": "entries", "reason": "x",
            "columns": [
                {"source": "Entry", "name": "entry_id", "type": "String", "role": "entry_id", "reason": "id"},
                {"source": "Date", "name": "posting_date", "type": "Date", "role": "date",
                 "date_format": "%m/%d/%Y", "reason": "date"},
                {"source": "Amount", "name": "amount", "type": "Decimal(18, 2)", "role": "amount", "reason": "money"},
                {"source": "Approver", "name": "approver_id", "type": "LowCardinality(String)",
                 "role": "approver", "reason": "few"},
            ],
            "order_by": ["posting_date", "entry_id"],
            "links": [{"column": "approver_id", "to_table": "people", "to_column": "person_id"}]}


@pytest.fixture(scope="module", autouse=True)
def test_database():
    real = config.CLICKHOUSE_DB
    config.CLICKHOUSE_DB = "cortea_test"
    db._client = None
    db.get_client().command("DROP DATABASE IF EXISTS cortea_test")
    db._client = None
    yield
    db.get_client().command("DROP DATABASE IF EXISTS cortea_test")
    config.CLICKHOUSE_DB = real
    db._client = None


def load(df, design, **kw):
    prof = pf.profile_table(design["table"], df)
    return loader.load_table(df, design, prof, upload_id="test", source_file="t.csv",
                             file_format="csv", **kw)


def test_load_and_catalog():
    assert load(PEOPLE, people_design()).ok
    res = load(LEDGER, ledger_design())
    assert res.ok, res.to_text()
    total = db.query_df("SELECT sum(amount) AS s FROM ledger").iloc[0]["s"]
    assert float(total) == 2013.75
    roles = db.query_df("SELECT column_name FROM catalog_columns FINAL "
                        "WHERE table_name = 'ledger' AND role = 'approver'")
    assert roles["column_name"].tolist() == ["approver_id"]
    assert "ledger (3 rows" in catalog.describe()
    notes = loader.verify_links(ledger_design())
    assert notes == ["link approver_id -> people.person_id: 67% of values found"]


def test_existing_table_needs_replace():
    res = load(PEOPLE, people_design())
    assert not res.ok and "already exists" in res.errors[0]
    assert load(PEOPLE, people_design(), replace=True).ok


def test_bad_design_is_not_loaded():
    d = ledger_design()
    d["table"] = "ledger_bad"
    d["columns"][2]["type"] = "Float64"
    res = load(LEDGER, d)
    assert not res.ok and "ledger_bad" not in db.list_tables()


def test_reserved_name_and_bad_link():
    d = people_design()
    d["table"] = "ingest_log"
    assert not load(PEOPLE, d).ok
    d = ledger_design()
    d["table"] = "ledger_x"
    d["links"] = [{"column": "approver_id", "to_table": "people; DROP", "to_column": "person_id"}]
    assert not load(LEDGER, d).ok


def test_link_to_missing_column_is_explained():
    d = ledger_design()
    d["table"] = "ledger_links"
    d["links"] = [{"column": "approver_id", "to_table": "people", "to_column": "person_number"}]
    res = load(LEDGER, d)
    assert not res.ok
    assert "has no column 'person_number'" in res.errors[0] and "Did you mean 'person_id'?" in res.errors[0]
    d["links"] = [{"column": "approver_id", "to_table": "not_loaded_yet", "to_column": "x"}]
    res = load(LEDGER, d)
    assert res.ok and any("not loaded yet" in w for w in res.warnings)
    assert loader.verify_links(d) == ["link approver_id -> not_loaded_yet.x: target table not loaded yet"]


def test_schema_cache_roundtrip():
    catalog.ensure_catalog()
    catalog.cache_design("abc123", people_design(), {"header_line": 3}, "test")
    hit = catalog.cached_design("abc123")
    assert hit["design"]["table"] == "people" and hit["read_options"] == {"header_line": 3}
    assert catalog.cached_design("nope") is None
