"""File readers: turn any uploaded file into a table or plain text.

These are the agent's "hands" for reading. They never guess types: every table
cell is returned as text, and the profiler / agent decide types later.

Main entry points
- detect_format(path)            -> "csv", "excel", "json", "pdf", ... (by content, not only extension)
- peek_file(path)                -> first lines / bytes, for the agent to look at
- read_table(path, fmt, options) -> ReadResult with a DataFrame + what was detected
- extract_text(path)             -> text of a PDF / HTML / TXT document
- safe_unzip(zip_path, dest)     -> unpack an upload without path tricks or zip bombs
"""
from __future__ import annotations

import csv
import io
import json
import zipfile
from dataclasses import dataclass, field
from html.parser import HTMLParser
from pathlib import Path

import pandas as pd

TABLE_FORMATS = {"csv", "tsv", "excel", "json", "jsonl", "parquet", "xml", "html_table"}
DOCUMENT_FORMATS = {"pdf", "html", "txt"}

_EXTENSIONS = {
    ".csv": "csv", ".tsv": "tsv", ".tab": "tsv",
    ".xlsx": "excel", ".xlsm": "excel", ".xls": "excel",
    ".json": "json", ".jsonl": "jsonl", ".ndjson": "jsonl",
    ".parquet": "parquet", ".pq": "parquet",
    ".xml": "xml",
    ".pdf": "pdf",
    ".html": "html", ".htm": "html",
    ".txt": "txt", ".md": "txt",
    ".zip": "zip",
    ".png": "image", ".jpg": "image", ".jpeg": "image", ".gif": "image", ".webp": "image",
}
_JUNK = {".DS_Store", "Thumbs.db"}

MAX_UNZIP_BYTES = 2 * 1024**3  # refuse archives that expand beyond 2 GB (zip bomb guard)
_SNIFF_BYTES = 256 * 1024


@dataclass
class ReadResult:
    """A table read from a file, plus everything the reader detected about it."""

    table: pd.DataFrame
    fmt: str
    options: dict  # the exact options used; pass them back to re-read the same way
    metadata: dict = field(default_factory=dict)  # key/value lines found above the table
    footer: list = field(default_factory=list)  # summary lines found below the table
    notes: list = field(default_factory=list)

    def summary(self) -> str:
        rows, cols = self.table.shape
        return f"{rows} rows x {cols} columns ({self.fmt}, options={self.options})"


# ---------------------------------------------------------------- format detection


def detect_format(path: str | Path) -> str:
    """Guess the format from the first bytes, falling back to the file extension."""
    path = Path(path)
    head = path.read_bytes()[:2048] if path.stat().st_size else b""
    if head.startswith(b"%PDF"):
        return "pdf"
    if head.startswith(b"PK\x03\x04"):
        # .xlsx files are zip archives too
        return "excel" if path.suffix.lower() in (".xlsx", ".xlsm") else "zip"
    if head.startswith(b"PAR1"):
        return "parquet"
    if head[:8] == b"\x89PNG\r\n\x1a\n" or head[:3] == b"\xff\xd8\xff":
        return "image"
    if head.startswith(b"\xd0\xcf\x11\xe0"):
        return "excel"  # old .xls
    ext = _EXTENSIONS.get(path.suffix.lower())
    if ext:
        return ext
    text = head.decode("utf-8", errors="ignore").lstrip().lower()
    if text.startswith(("<!doctype html", "<html")):
        return "html"
    if text.startswith("<?xml") or text.startswith("<"):
        return "xml"
    if text.startswith(("{", "[")):
        return "json"
    return "csv" if "," in text or "\t" in text or ";" in text else "txt"


def peek_file(path: str | Path, lines: int = 15) -> dict:
    """Show the start of a file so the agent can judge it (text lines, or a binary note)."""
    path = Path(path)
    fmt = detect_format(path)
    info = {"path": str(path), "bytes": path.stat().st_size, "detected_format": fmt}
    if fmt in {"pdf", "zip", "excel", "parquet", "image"}:
        info["preview"] = f"binary {fmt} file"
        if fmt == "excel":
            info["sheets"] = list_sheets(path)
        return info
    encoding = _detect_encoding(path)
    with open(path, encoding=encoding, errors="replace") as f:
        info["preview"] = [next(f, "").rstrip("\n") for _ in range(lines)]
    info["encoding"] = encoding
    return info


def _detect_encoding(path: Path) -> str:
    sample = path.read_bytes()[:_SNIFF_BYTES]
    for enc in ("utf-8-sig", "cp1252"):
        try:
            sample.decode(enc)
            return enc
        except UnicodeDecodeError:
            continue
    return "latin-1"


# ---------------------------------------------------------------- tables


def read_table(path: str | Path, fmt: str | None = None, options: dict | None = None) -> ReadResult:
    """Read a tabular file into a DataFrame of strings.

    fmt: one of TABLE_FORMATS, or None to detect it.
    options (all optional; anything not given is detected):
      csv/tsv: delimiter, header_line (0-based line of the column names),
               footer_lines (summary lines to drop at the end), encoding, nrows
      excel:   sheet (name or index), header_line, nrows
      json:    record_path (key holding the list of records)
      xml:     xpath
      html_table: table_index
    """
    path = Path(path)
    fmt = fmt or detect_format(path)
    options = dict(options or {})
    if fmt in ("csv", "tsv", "txt"):
        return _read_delimited(path, "tsv" if fmt == "tsv" else "csv", options)
    if fmt == "excel":
        return _read_excel(path, options)
    if fmt in ("json", "jsonl"):
        return _read_json(path, fmt, options)
    if fmt == "parquet":
        df = pd.read_parquet(path).astype("string")
        return ReadResult(_clean(df), fmt, options)
    if fmt == "xml":
        df = pd.read_xml(path, xpath=options.get("xpath", "./*"), dtype=str)
        return ReadResult(_clean(df), fmt, options)
    if fmt in ("html", "html_table"):
        tables = pd.read_html(path, flavor="lxml")
        idx = int(options.get("table_index", 0))
        options["table_index"] = idx
        result = ReadResult(_clean(tables[idx].astype("string")), "html_table", options)
        result.notes.append(f"{len(tables)} table(s) found in the HTML")
        return result
    raise ValueError(f"'{fmt}' is not a table format; use extract_text() for documents")


def _read_delimited(path: Path, fmt: str, options: dict) -> ReadResult:
    encoding = options.get("encoding") or _detect_encoding(path)
    with open(path, encoding=encoding, errors="replace", newline="") as f:
        head_lines = f.read(_SNIFF_BYTES).splitlines()
    delimiter = options.get("delimiter") or _sniff_delimiter(head_lines, fmt)
    rows = list(csv.reader(head_lines, delimiter=delimiter))

    header_line = options.get("header_line")
    if header_line is None:
        header_line = _find_header_line(rows)
    header_line = int(header_line)
    metadata = _key_values(rows[:header_line])
    n_cols = len(rows[header_line]) if header_line < len(rows) else 0

    footer_lines = options.get("footer_lines")
    footer: list = []
    if footer_lines is None:
        footer = _find_footer(path, encoding, delimiter, n_cols)
        footer_lines = len(footer)

    with open(path, encoding=encoding, errors="replace", newline="") as f:
        df = pd.read_csv(
            f,
            sep=delimiter,
            skiprows=header_line,
            dtype=str,
            keep_default_na=False,
            nrows=options.get("nrows"),
            skip_blank_lines=True,
        )
    if footer_lines and not options.get("nrows"):
        df = df.iloc[: len(df) - int(footer_lines)]

    used = {"delimiter": delimiter, "header_line": header_line,
            "footer_lines": int(footer_lines), "encoding": encoding}
    if options.get("nrows"):
        used["nrows"] = options["nrows"]
    result = ReadResult(_clean(df), fmt, used, metadata=metadata, footer=footer)
    if header_line:
        result.notes.append(f"skipped {header_line} metadata line(s) above the table")
    if footer_lines:
        result.notes.append(f"dropped {footer_lines} summary line(s) below the table")
    return result


def _sniff_delimiter(lines: list[str], fmt: str) -> str:
    if fmt == "tsv":
        return "\t"
    sample = "\n".join(lines[:50])
    try:
        return csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except csv.Error:
        return ","


def _find_header_line(rows: list[list[str]]) -> int:
    """The header is the first row of the largest block of rows with the same width.

    Handles files that start with key/value metadata lines and a blank line,
    as well as plain CSVs whose header is the first line.
    """
    blocks: list[tuple[int, int, int]] = []  # (start, length, width)
    start, width = None, None
    for i, row in enumerate(rows + [[]]):
        w = len(row) if any(cell.strip() for cell in row) else 0
        if w and w == width:
            continue
        if start is not None and width:
            blocks.append((start, i - start, width))
        start, width = (i, w) if w else (None, None)
    if not blocks:
        return 0
    # the block holding the most cells wins (rows x width), so a long list of
    # 2-column metadata lines cannot beat a real table; ties -> earlier block
    best = max(blocks, key=lambda b: (b[1] * b[2], -b[0]))
    return best[0]


def _find_footer(path: Path, encoding: str, delimiter: str, n_cols: int) -> list[str]:
    """Summary lines at the end that are narrower than the table (e.g. 'Total debits,123')."""
    if n_cols < 2:
        return []
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        f.seek(max(0, size - 16384))
        tail = f.read().decode(encoding, errors="replace").splitlines()
    footer = []
    for line in reversed(tail):
        if not line.strip():
            continue
        cells = next(csv.reader([line], delimiter=delimiter))
        if len(cells) >= n_cols:
            break
        footer.append(line)
    return list(reversed(footer))


def _key_values(rows: list[list[str]]) -> dict:
    meta: dict = {}
    for row in rows:
        cells = [c for c in row if c.strip()]
        if len(cells) >= 2:
            key = cells[0].strip()
            value = ",".join(cells[1:]).strip()
            meta[key] = value if key not in meta else f"{meta[key]} | {value}"
    return meta


def list_sheets(path: str | Path) -> list[str]:
    return list(pd.ExcelFile(path).sheet_names)


def _read_excel(path: Path, options: dict) -> ReadResult:
    sheet = options.get("sheet", 0)
    raw = pd.read_excel(path, sheet_name=sheet, header=None, dtype=str, nrows=options.get("nrows"))
    raw = raw.fillna("")
    rows = raw.values.tolist()
    trimmed = [[c for c in r] for r in rows]
    # treat trailing empty cells as absent so the block finder sees real widths
    widths_rows = [[c for c in r if str(c).strip()] for r in trimmed]
    header_line = int(options.get("header_line", _find_header_line(widths_rows)))
    df = raw.iloc[header_line + 1 :].copy()
    df.columns = [str(c) if str(c).strip() else f"column_{i}" for i, c in enumerate(raw.iloc[header_line])]
    used = {"sheet": sheet, "header_line": header_line}
    result = ReadResult(_clean(df), "excel", used, metadata=_key_values(widths_rows[:header_line]))
    result.notes.append(f"sheets in file: {list_sheets(path)}")
    return result


def _read_json(path: Path, fmt: str, options: dict) -> ReadResult:
    if fmt == "jsonl":
        df = pd.read_json(path, lines=True, dtype=False)
        return ReadResult(_clean(pd.json_normalize(df.to_dict("records")).astype("string")), fmt, options)
    data = json.loads(path.read_text(encoding=_detect_encoding(path)))
    record_path = options.get("record_path")
    if record_path is None and isinstance(data, dict):
        lists = {k: v for k, v in data.items() if isinstance(v, list)}
        record_path = max(lists, key=lambda k: len(lists[k])) if lists else None
    records = data[record_path] if record_path else data
    if isinstance(records, dict):
        records = [records]
    df = pd.json_normalize(records, sep="_").astype("string")
    used = {"record_path": record_path}
    return ReadResult(_clean(df), "json", used)


def _clean(df: pd.DataFrame) -> pd.DataFrame:
    """Strip whitespace in headers and cells, drop fully empty rows/columns, keep strings."""
    df = df.copy()
    df.columns = [str(c).strip() for c in df.columns]
    df = df.astype("string").fillna("")
    for col in df.columns:
        df[col] = df[col].str.strip()
    df = df.loc[:, [c for c in df.columns if not (c.startswith("Unnamed") and (df[c] == "").all())]]
    df = df[(df != "").any(axis=1)]
    return df.reset_index(drop=True)


# ---------------------------------------------------------------- documents


class _TextExtractor(HTMLParser):
    _SKIP = {"script", "style", "head"}
    _BREAK = {"p", "div", "br", "tr", "li", "h1", "h2", "h3", "h4", "table", "section"}

    def __init__(self):
        super().__init__()
        self.parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP:
            self._skip_depth += 1
        elif tag in self._BREAK:
            self.parts.append("\n")
        elif tag in ("td", "th"):
            self.parts.append(" | ")

    def handle_endtag(self, tag):
        if tag in self._SKIP and self._skip_depth:
            self._skip_depth -= 1

    def handle_data(self, data):
        if not self._skip_depth:
            self.parts.append(data)

    def text(self) -> str:
        lines = [" ".join(line.split()) for line in "".join(self.parts).splitlines()]
        return "\n".join(line for line in lines if line)


def extract_text(path: str | Path) -> dict:
    """Plain text of a document. Sets needs_vision=True when no text layer exists (scans)."""
    path = Path(path)
    fmt = detect_format(path)
    if fmt == "pdf":
        from pypdf import PdfReader

        reader = PdfReader(str(path))
        pages = [(p.extract_text() or "").strip() for p in reader.pages]
        text = "\n\n".join(pages).strip()
        return {"format": "pdf", "pages": len(pages), "text": text, "needs_vision": not text}
    if fmt in ("html", "xml"):
        parser = _TextExtractor()
        parser.feed(path.read_text(encoding=_detect_encoding(path), errors="replace"))
        return {"format": fmt, "pages": 1, "text": parser.text(), "needs_vision": False}
    if fmt in ("txt", "csv", "tsv", "json"):
        text = path.read_text(encoding=_detect_encoding(path), errors="replace")
        return {"format": fmt, "pages": 1, "text": text, "needs_vision": False}
    if fmt == "image":
        return {"format": "image", "pages": 1, "text": "", "needs_vision": True}
    raise ValueError(f"cannot extract text from a '{fmt}' file")


# ---------------------------------------------------------------- archives


def safe_unzip(zip_path: str | Path, dest: str | Path) -> list[Path]:
    """Unpack a zip into dest. Refuses paths that escape dest and archives that are too big."""
    zip_path, dest = Path(zip_path), Path(dest).resolve()
    dest.mkdir(parents=True, exist_ok=True)
    out: list[Path] = []
    with zipfile.ZipFile(zip_path) as zf:
        total = sum(i.file_size for i in zf.infolist())
        if total > MAX_UNZIP_BYTES:
            raise ValueError(f"archive expands to {total} bytes, over the {MAX_UNZIP_BYTES} limit")
        for info in zf.infolist():
            name = Path(info.filename)
            if info.is_dir() or name.name in _JUNK or "__MACOSX" in name.parts:
                continue
            target = (dest / name).resolve()
            if not target.is_relative_to(dest):
                raise ValueError(f"unsafe path in archive: {info.filename}")
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info) as src, open(target, "wb") as dst:
                dst.write(src.read())
            out.append(target)
    return out


def list_files(folder: str | Path) -> list[dict]:
    """All files below folder with their detected format (junk files skipped)."""
    folder = Path(folder)
    files = []
    for p in sorted(folder.rglob("*")):
        if p.is_file() and p.name not in _JUNK and "__MACOSX" not in p.parts:
            files.append({"path": p.relative_to(folder).as_posix(), "bytes": p.stat().st_size,
                          "format": detect_format(p)})
    return files
