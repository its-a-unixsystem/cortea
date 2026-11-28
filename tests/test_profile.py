"""Tests for core.profile."""
from pathlib import Path

import pandas as pd
import pytest

from core import profile as pf
from core import readers

PRACTICE = Path(__file__).resolve().parent.parent / "data" / "practice"


def col(df, name):
    return pf.profile_column(name, df[name])


def test_types_detected():
    df = pd.DataFrame({
        "id": ["1", "2", "3"],
        "amount": ["10.50", "2,000.00", "-3.25"],
        "day": ["01/31/2025", "02/01/2025", "12/15/2025"],
        "code": ["007", "010", "123"],
        "flag": ["yes", "no", "yes"],
        "name": ["Ann", "Bob", "Cy"],
    })
    types = {c: col(df, c).inferred_type for c in df.columns}
    assert types == {"id": "integer", "amount": "decimal", "day": "date",
                     "code": "text", "flag": "boolean", "name": "text"}


def test_decimal_precision_and_separator():
    p = pf.profile_column("a", pd.Series(["1,234.56", "7.10", "100.00"]))
    assert p.decimal_scale == 2 and p.decimal_precision == 6 and p.thousands_separator


def test_date_format_and_ambiguity():
    p = pf.profile_column("d", pd.Series(["01/02/2025", "03/04/2025"]))
    assert p.date_format == "%m/%d/%Y"
    assert any("ambiguous" in n for n in p.notes)


def test_mostly_numeric_with_exception():
    p = pf.profile_column("limit", pd.Series(["100.00", "250.00", "Unlimited"] + ["5.00"] * 20))
    assert p.inferred_type == "text"
    assert any("Unlimited" in n for n in p.notes)


def test_empty_values_counted():
    p = pf.profile_column("x", pd.Series(["a", "", "b", ""]))
    assert p.empty == 2 and p.non_empty == 2 and p.unique


def test_candidate_key_and_fingerprint():
    df = pd.DataFrame({"k": ["a", "b"], "v": ["x", "x"]})
    p = pf.profile_table("t", df)
    assert p.candidate_keys == ["k"]
    assert p.fingerprint == pf.fingerprint(["V", "k"])  # order and case don't matter


def test_composite_key():
    df = pd.DataFrame({"a": ["1", "1", "2"], "b": ["x", "y", "x"]})
    assert pf.profile_table("t", df).candidate_keys == ["(a, b)"]


def test_find_links():
    people = pd.DataFrame({"pid": ["p1", "p2", "p3"], "name": ["A", "B", "C"]})
    ledger = pd.DataFrame({"entry": ["e1", "e2", "e3"], "approver": ["p1", "p2", "p1"]})
    profs = {"people": pf.profile_table("people", people), "ledger": pf.profile_table("ledger", ledger)}
    links = pf.find_links(profs, {"people": people, "ledger": ledger})
    assert {"table": "ledger", "column": "approver", "to_table": "people",
            "to_column": "pid", "match": 1.0} in links
    assert "approver" in profs["ledger"].to_prompt()


@pytest.mark.skipif(not (PRACTICE / "ledger.csv").exists(), reason="practice data not present")
def test_practice_ledger_profile():
    df = readers.read_table(PRACTICE / "ledger.csv").table
    p = pf.profile_table("ledger", df)
    by = {c.name: c for c in p.columns}
    assert by["Posting date"].date_format == "%m/%d/%Y"
    assert by["Debit"].inferred_type == "decimal" and by["Debit"].decimal_scale == 2
    assert by["Source"].distinct == 11
    assert "Line ID" in p.candidate_keys
