"""Tests for core.readers: synthetic files for each format, plus the practice data."""
import json
import zipfile
from pathlib import Path

import pandas as pd
import pytest

from core import readers

PRACTICE = Path(__file__).resolve().parent.parent / "data" / "practice"


def write(tmp_path: Path, name: str, text: str) -> Path:
    p = tmp_path / name
    p.write_text(text, encoding="utf-8")
    return p


def test_csv_with_metadata_and_footer(tmp_path):
    p = write(tmp_path, "tb.csv",
              "Record,Trial balance\nPeriod,2025-01\n\n"
              "Account,Debit,Credit\nCASH,10.00,0.00\nAP,0.00,10.00\n"
              "Total debits,10.00\nTotal credits,10.00\n")
    res = readers.read_table(p)
    assert list(res.table.columns) == ["Account", "Debit", "Credit"]
    assert len(res.table) == 2
    assert res.metadata == {"Record": "Trial balance", "Period": "2025-01"}
    assert res.footer == ["Total debits,10.00", "Total credits,10.00"]
    assert res.options["header_line"] == 3


def test_plain_csv_header_on_first_line(tmp_path):
    p = write(tmp_path, "a.csv", "id,name\n1,Ann\n2,Bob\n")
    res = readers.read_table(p)
    assert res.options["header_line"] == 0
    assert res.table["name"].tolist() == ["Ann", "Bob"]


def test_semicolon_and_values_stay_text(tmp_path):
    p = write(tmp_path, "b.csv", "code;amount\n007;1.50\n010;2.00\n")
    res = readers.read_table(p)
    assert res.options["delimiter"] == ";"
    assert res.table["code"].tolist() == ["007", "010"]  # leading zeros kept


def test_reuse_options_reads_identically(tmp_path):
    p = write(tmp_path, "c.csv", "Record,X\n\nid,v\n1,a\n2,b\n")
    first = readers.read_table(p)
    again = readers.read_table(p, "csv", first.options)
    pd.testing.assert_frame_equal(first.table, again.table)


def test_json_nested_records(tmp_path):
    data = {"meta": {"v": 1}, "rows": [{"id": 1, "addr": {"city": "Berlin"}}, {"id": 2, "addr": {"city": "Bonn"}}]}
    p = write(tmp_path, "d.json", json.dumps(data))
    res = readers.read_table(p)
    assert res.options["record_path"] == "rows"
    assert "addr_city" in res.table.columns and len(res.table) == 2


def test_excel_with_title_rows(tmp_path):
    p = tmp_path / "e.xlsx"
    raw = pd.DataFrame([["Report", "Q1", ""], ["", "", ""], ["id", "name", "amount"], ["1", "Ann", "5"]])
    raw.to_excel(p, header=False, index=False)
    res = readers.read_table(p)
    assert list(res.table.columns) == ["id", "name", "amount"]
    assert res.table.iloc[0]["name"] == "Ann"


def test_detect_format_by_content(tmp_path):
    p = tmp_path / "noext"
    p.write_bytes(b"%PDF-1.7 ...")
    assert readers.detect_format(p) == "pdf"


def test_html_text_extraction(tmp_path):
    p = write(tmp_path, "p.html", "<html><head><style>x{}</style></head><body><h1>Policy</h1>"
              "<table><tr><td>Receipt required from</td><td>USD 60.00</td></tr></table></body></html>")
    out = readers.extract_text(p)
    assert "Policy" in out["text"] and "USD 60.00" in out["text"] and "x{}" not in out["text"]


def test_unzip_blocks_path_escape(tmp_path):
    z = tmp_path / "evil.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("../escape.txt", "nope")
    with pytest.raises(ValueError):
        readers.safe_unzip(z, tmp_path / "out")
    assert not (tmp_path / "escape.txt").exists()


def test_unzip_skips_junk(tmp_path):
    z = tmp_path / "ok.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("a/data.csv", "id\n1\n")
        zf.writestr("a/.DS_Store", "junk")
        zf.writestr("__MACOSX/a/._data.csv", "junk")
    files = readers.safe_unzip(z, tmp_path / "out")
    assert [f.name for f in files] == ["data.csv"]


# ---------------------------------------------------------------- practice data

needs_practice = pytest.mark.skipif(not (PRACTICE / "ledger.csv").exists(), reason="practice data not present")


@needs_practice
def test_practice_ledger():
    res = readers.read_table(PRACTICE / "ledger.csv")
    assert res.table.shape == (107930, 18)
    assert res.table.columns[0] == "Entry number"


@needs_practice
def test_practice_staff_directory():
    res = readers.read_table(PRACTICE / "records/company/staff-directory.csv")
    assert res.table.shape == (350, 7)
    assert res.metadata["Record"] == "Staff directory"


@needs_practice
def test_practice_trial_balance_footer_dropped():
    res = readers.read_table(PRACTICE / "records/trial_balance/2025-01.csv")
    assert len(res.footer) == 3
    assert not res.table["Account"].str.startswith("Total").any()


@needs_practice
def test_practice_pdf_policy_text():
    out = readers.extract_text(PRACTICE / "records/company/policy-exp.pdf")
    assert out["text"] and not out["needs_vision"]
