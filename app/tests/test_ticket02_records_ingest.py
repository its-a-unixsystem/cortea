"""Offline unit tests for Company Record CSV, PDF layout-table and other-type parsing."""

from __future__ import annotations

from pathlib import Path

from cortea import records as cortea_records


def test_read_record_csv_does_not_split_quoted_multiline_blank_lines(tmp_path: Path) -> None:
    csv_file = tmp_path / "notes.csv"
    csv_file.write_text('Name,Notes\nAlice,"First paragraph\n\nSecond paragraph"\nBob,"Single line"\n', encoding="utf-8")
    assert cortea_records.read_record_csv(csv_file) == (
        {}, ["Name", "Notes"], [["Alice", "First paragraph\n\nSecond paragraph"], ["Bob", "Single line"]],
    )


def test_layout_tables_handle_row_gaps_wrapped_cells_and_page_continuation() -> None:
    page_1 = (
        "Premium instalments\n\n"
        "  PERIOD                       AMOUNT        JOURNAL ENTRY\n\n"
        "  2025-01          5,000.00      GJ-2025-0000141\n\n"
        "  2025-02          5,000.00      GJ-2025-0003317\n\n\n\n\n"
        "Synthetic challenge record                     Page 1 of 2\n"
    )
    page_2 = (
        "Company header line\n\n"
        "  PERIOD                       AMOUNT        JOURNAL ENTRY\n\n"
        "  2025-03          5,000.00      GJ-2025-0006420\n\n"
        "  SITE       NAME              ADDRESS                 SITE LEAD\n\n"
        "  SITE-07    Expansion depot   5626 Station Plaza,     -\n"
        "                               Dunmore\n\n"
        "  SITE-08    Spares            1 Main Street           Ann Lee\n\n"
        "Signed\n"
    )
    assert cortea_records.extract_layout_tables([page_1, page_2]) == [
        [
            {"Period": "2025-01", "Amount": "5,000.00", "Journal entry": "GJ-2025-0000141"},
            {"Period": "2025-02", "Amount": "5,000.00", "Journal entry": "GJ-2025-0003317"},
            {"Period": "2025-03", "Amount": "5,000.00", "Journal entry": "GJ-2025-0006420"},
        ],
        [
            {"Site": "SITE-07", "Name": "Expansion depot",
             "Address": "5626 Station Plaza, Dunmore", "Site lead": "-"},
            {"Site": "SITE-08", "Name": "Spares", "Address": "1 Main Street", "Site lead": "Ann Lee"},
        ],
    ]


def test_other_record_types_are_indexed_as_text_or_binary_metadata(tmp_path: Path) -> None:
    note = tmp_path / "memo.txt"
    note.write_text("Subject: Bank change\nApproved by: p-00004\n", encoding="utf-8")
    text_doc = cortea_records.extract_other_document(note, fallback_title="")
    assert text_doc["title"] == "Subject: Bank change"
    assert text_doc["kv"]["Approved by"] == "p-00004"
    assert "Bank change" in text_doc["raw_text"]

    blob = tmp_path / "scan.bin"
    blob.write_bytes(b"\x00\x01binary\x00")
    bin_doc = cortea_records.extract_other_document(blob, fallback_title="Scanned form")
    assert bin_doc["title"] == "Scanned form"
    assert bin_doc["kv"]["byte_size"] == 9
    assert bin_doc["raw_text"] == "File: scan.bin\nContent type: application/octet-stream"
