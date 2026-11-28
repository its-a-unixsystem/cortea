"""Tests for core.schema: design checks, conversion and DDL."""
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from core import profile as pf
from core import readers
from core import schema as sc

PRACTICE = Path(__file__).resolve().parent.parent / "data" / "practice"

DF = pd.DataFrame({
    "Entry": ["E1", "E1", "E2", "E3"],
    "Date": ["01/31/2025", "01/31/2025", "02/01/2025", "12/15/2025"],
    "Source": ["Sales", "Sales", "Payroll", "Sales"],
    "Debit": ["10.50", "", "2,000.00", "3.25"],
    "Approver": ["p-1", "", "p-2", "p-1"],
    "Status": ["posted"] * 4,
})


def good_design():
    return {
        "table": "ledger",
        "description": "test ledger",
        "columns": [
            {"source": "Entry", "name": "entry_id", "type": "String", "role": "entry_id", "reason": "id"},
            {"source": "Date", "name": "posting_date", "type": "Date", "role": "date",
             "date_format": "%m/%d/%Y", "reason": "date"},
            {"source": "Source", "name": "source", "type": "LowCardinality(String)", "role": "category",
             "reason": "3 values"},
            {"source": "Debit", "name": "debit", "type": "Decimal(18, 2)", "role": "debit", "reason": "money"},
            {"source": "Approver", "name": "approver_id", "type": "LowCardinality(String)",
             "role": "approver", "reason": "few values"},
            {"source": "Status", "skip": True, "reason": "constant"},
        ],
        "order_by": ["source", "posting_date", "entry_id"],
        "reason": "filters by source and date",
    }


@pytest.fixture
def prof():
    return pf.profile_table("ledger", DF)


def test_good_design_passes(prof):
    res = sc.check_design(good_design(), prof)
    assert res.ok, res.to_text()


def test_money_as_float_is_error(prof):
    d = good_design()
    d["columns"][3]["type"] = "Float64"
    res = sc.check_design(d, prof)
    assert any("must be Decimal" in e for e in res.errors)


def test_unmapped_column_and_bad_name(prof):
    d = good_design()
    d["columns"] = d["columns"][:-1]  # drop Status mapping
    d["columns"][0]["name"] = "Entry ID"
    res = sc.check_design(d, prof)
    assert any("not mapped" in e for e in res.errors)
    assert any("snake_case" in e for e in res.errors)


def test_order_by_rules(prof):
    d = good_design()
    d["order_by"] = []
    assert any("order_by is empty" in e for e in sc.check_design(d, prof).errors)
    d["order_by"] = ["missing"]
    assert any("not a column" in e for e in sc.check_design(d, prof).errors)


def test_integer_on_text_is_error(prof):
    d = good_design()
    d["columns"][0]["type"] = "UInt32"
    assert not sc.check_design(d, prof).ok


def test_string_suggests_low_cardinality(prof):
    d = good_design()
    d["columns"][2]["type"] = "String"
    res = sc.check_design(d, prof)
    assert res.ok and any("LowCardinality" in w for w in res.warnings)


def test_convert_types(prof):
    typed, problems = sc.convert(DF, good_design())
    assert problems == []
    assert typed["debit"].tolist() == [Decimal("10.50"), Decimal("0"), Decimal("2000.00"), Decimal("3.25")]
    assert str(typed["posting_date"][0]) == "2025-01-31"
    assert "status" not in typed.columns


def test_convert_reports_bad_date_format():
    d = good_design()
    d["columns"][1]["date_format"] = "%d/%m/%Y"
    _, problems = sc.convert(DF, d)
    assert any("posting_date" in p and "12/15/2025" in p for p in problems)


def test_create_table_sql(prof):
    sql = sc.create_table_sql(good_design(), "cortea")
    assert "CREATE TABLE IF NOT EXISTS `cortea`.`ledger`" in sql
    assert "`debit` Decimal(18, 2)" in sql
    assert "ORDER BY (`source`, `posting_date`, `entry_id`)" in sql
    assert "status" not in sql


def test_create_table_rejects_injection():
    d = good_design()
    d["partition_by"] = "toYYYYMM(posting_date); DROP TABLE x"
    with pytest.raises(ValueError):
        sc.create_table_sql(d, "cortea")
    d = good_design()
    d["columns"][0]["description"] = "it's fine"
    assert "it\\'s fine" in sc.create_table_sql(d, "cortea")


@pytest.mark.skipif(not (PRACTICE / "ledger.csv").exists(), reason="practice data not present")
def test_practice_staff_design_end_to_end():
    res = readers.read_table(PRACTICE / "records/company/staff-directory.csv")
    p = pf.profile_table("staff_directory", res.table)
    design = {
        "table": "staff_directory",
        "columns": [
            {"source": "Person ID", "name": "person_id", "type": "String", "role": "person_id", "reason": "key"},
            {"source": "Employee no", "name": "employee_no", "type": "UInt32", "role": "person_id", "reason": "6 digits"},
            {"source": "Name", "name": "full_name", "type": "String", "role": "person_name", "reason": "unique"},
            {"source": "Title", "name": "title", "type": "LowCardinality(String)", "role": "category", "reason": "30"},
            {"source": "Department", "name": "department", "type": "LowCardinality(String)", "role": "category", "reason": "14"},
            {"source": "Site", "name": "site", "type": "LowCardinality(String)", "role": "location", "reason": "6"},
            {"source": "Manager", "name": "manager_id", "type": "LowCardinality(String)", "role": "person_id", "reason": "20"},
        ],
        "order_by": ["department", "person_id"],
        "reason": "filter by department, then person",
    }
    check = sc.check_design(design, p)
    assert check.ok, check.to_text()
    typed, problems = sc.convert(res.table, design)
    assert problems == [] and len(typed) == 350
