"""Offline unit tests for record CSV parsing."""

from __future__ import annotations

from pathlib import Path

from cortea import records as cortea_records


def test_read_record_csv_does_not_split_quoted_multiline_blank_lines(tmp_path: Path) -> None:
    csv_file = tmp_path / "notes.csv"
    csv_file.write_text('Name,Notes\nAlice,"First paragraph\n\nSecond paragraph"\nBob,"Single line"\n', encoding="utf-8")
    assert cortea_records.read_record_csv(csv_file) == (
        {}, ["Name", "Notes"], [["Alice", "First paragraph\n\nSecond paragraph"], ["Bob", "Single line"]],
    )
