"""Integration tests for Ticket 07: Guarded PBC Vault, Remote Gateway & Document Text Extraction."""

from __future__ import annotations

import csv
import hashlib
import json
import struct
import uuid
import zlib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event

import httpx
import psycopg
import pytest
from psycopg import sql

from cortea.adapters import (
    FakeAuditClueAdapter,
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
    PbcTooBroadError,
)
from cortea.cli import main
from cortea.config import AppConfig, load_config
from cortea.engine import InvestigationEngine

WORKTREE_ENV = Path(__file__).resolve().parents[2] / ".env"

LEDGER_HEADER = [
    "Entry number",
    "Line",
    "Line ID",
    "Parent line ID",
    "Posting date",
    "Source",
    "Document number",
    "Memo",
    "Account",
    "Debit",
    "Credit",
    "Preparer",
    "Approver",
    "Status",
    "Company",
    "Company code",
    "Preparer ID",
    "Approver ID",
]


def _load_pg_base_config() -> AppConfig:
    cfg = load_config(WORKTREE_ENV if WORKTREE_ENV.is_file() else None)
    if not (cfg.database_url or cfg.pghost or cfg.pgdatabase):
        pytest.skip("No PostgreSQL credentials configured in .env")
    return cfg


def _raw_pg_connect(cfg: AppConfig) -> psycopg.Connection[tuple[object, ...]]:
    if cfg.database_url:
        return psycopg.connect(cfg.database_url)
    kwargs: dict[str, object] = {}
    if cfg.pghost is not None:
        kwargs["host"] = cfg.pghost
    if cfg.pgport is not None:
        kwargs["port"] = cfg.pgport
    if cfg.pguser is not None:
        kwargs["user"] = cfg.pguser
    if cfg.pgpassword is not None:
        kwargs["password"] = cfg.pgpassword
    if cfg.pgdatabase is not None:
        kwargs["dbname"] = cfg.pgdatabase
    return psycopg.connect(**kwargs)


def _write_synthetic_ledger(path: Path, count: int = 8) -> list[str]:
    """Write a balanced synthetic ledger with `count` entries GJ-2025-0000001..N."""
    path.parent.mkdir(parents=True, exist_ok=True)
    entry_numbers: list[str] = []
    rows: list[list[str]] = []
    line_seq = 100
    for idx in range(1, count + 1):
        entry_no = f"GJ-2025-{idx:07d}"
        entry_numbers.append(entry_no)
        line_id_1 = f"JEL-{line_seq:08d}"
        line_id_2 = f"JEL-{line_seq + 1:08d}"
        line_seq += 2
        rows.append(
            [
                entry_no, "1", line_id_1, line_id_1, f"01/{idx:02d}/2025",
                "Accounts Payable", f"INV-{1000 + idx}",
                f"Vendor {idx} Ltd inv INV-{1000 + idx}",
                "Source account OPEX 001 Consulting", "500.00", "",
                "Alice Clerk", "Bob Approver", "posted", "SynthCo Inc.", "SC10",
                "p-00001", "p-00002",
            ]
        )
        rows.append(
            [
                entry_no, "2", line_id_2, line_id_1, f"01/{idx:02d}/2025",
                "Accounts Payable", f"INV-{1000 + idx}",
                f"Vendor {idx} Ltd inv INV-{1000 + idx}",
                "Source account AP 001 Accounts payable", "", "500.00",
                "Alice Clerk", "Bob Approver", "posted", "SynthCo Inc.", "SC10",
                "p-00001", "p-00002",
            ]
        )
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(LEDGER_HEADER)
        writer.writerows(rows)
    return entry_numbers


@pytest.fixture
def ingested_pg_config(tmp_path: Path) -> Iterator[tuple[AppConfig, list[str]]]:
    base = _load_pg_base_config()
    schema = f"test_{uuid.uuid4().hex[:12]}"
    cfg = AppConfig(
        dataset=schema,
        database_url=base.database_url,
        pghost=base.pghost,
        pgport=base.pgport,
        pguser=base.pguser,
        pgpassword=base.pgpassword,
        pgdatabase=base.pgdatabase,
        bearer_token=f"test-token-{schema}",
        base_url=base.base_url,
        vault_dir=tmp_path / "documents",
        ledger_path=tmp_path / schema / "ledger.csv",
        records_dir=tmp_path / schema / "records",
    )
    assert cfg.ledger_path is not None
    entries = _write_synthetic_ledger(cfg.ledger_path, count=8)
    engine = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter())
    engine.ingest()
    try:
        yield cfg, entries
    finally:
        with _raw_pg_connect(base) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
            conn.commit()


def test_pbc_dry_run_validates_inputs_locally_and_costs_zero_network_calls(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    gw = FakeAuditClueAdapter()
    engine = InvestigationEngine(cfg, gateway=gw)

    # Rejects empty entry list
    with pytest.raises(ValueError, match="At least one"):
        engine.request_pbc([], dry_run=True)

    # Rejects JEL-... Journal Line IDs immediately (case-insensitive)
    with pytest.raises(ValueError, match="JEL-"):
        engine.request_pbc(["JEL-00000100"], dry_run=True)

    with pytest.raises(ValueError, match="JEL-"):
        engine.request_pbc([entries[0], "jel-00000101"], dry_run=True)

    # Rejects unknown Entry numbers not in the active dataset
    with pytest.raises(ValueError, match="GJ-2025-9999999"):
        engine.request_pbc([entries[0], "GJ-2025-9999999"], dry_run=True)

    # Valid dry-run deduplicates repeated entries and previews net new units with 0 network calls
    preview = engine.request_pbc([entries[0], entries[1], entries[0]], dry_run=True)
    assert preview.dataset == cfg.dataset
    assert preview.dry_run is True
    assert preview.requested_entries == (entries[0], entries[1])
    assert preview.cached_entries == ()
    assert preview.net_new_units == 2
    assert preview.documents == ()
    assert gw.pbc_requests == []
    assert gw.downloaded_documents == []


def test_pbc_permanent_cache_zero_repeat_units_and_usage_status(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_granted, e_no_ev, e_unavail, e_shared = entries[0], entries[1], entries[2], entries[3]

    doc_bytes = b"Invoice INV-1001\nRequester: Dana Boss\nAmount: 500.00\n"
    gw = FakeAuditClueAdapter(
        pbc_grants={
            e_granted: [
                {"document_id": "doc-shared-1", "filename": "inv_1001.txt", "content_type": "text/plain"},
            ],
            e_shared: [
                {"document_id": "doc-shared-1", "filename": "inv_1001.txt", "content_type": "text/plain"},
            ],
        },
        pbc_statuses={
            e_unavail: "unavailable",
        },
        documents={
            "doc-shared-1": doc_bytes,
        },
        units_limit=50,
    )
    engine = InvestigationEngine(cfg, gateway=gw)

    # First live call: 1 granted, 1 no_evidence, 1 unavailable => 3 metered units
    first = engine.request_pbc([e_granted, e_no_ev, e_unavail], dry_run=False)
    assert first.dry_run is False
    assert first.requested_entries == (e_granted, e_no_ev, e_unavail)
    assert first.cached_entries == ()
    assert first.net_new_units == 3
    assert len(first.documents) == 1
    assert first.documents[0].document_id == "doc-shared-1"
    assert first.documents[0].entry_number == e_granted
    assert first.documents[0].local_path is not None
    assert first.documents[0].local_path.is_file()
    assert first.documents[0].local_path.parent == cfg.vault_dir / cfg.dataset
    assert len(gw.pbc_requests) == 1
    assert len(gw.downloaded_documents) == 1

    # Dry-run after caching: already-cached entries cost 0, only new entry costs 1
    preview = engine.request_pbc([e_granted, e_no_ev, e_unavail, e_shared], dry_run=True)
    assert preview.dry_run is True
    assert preview.cached_entries == (e_granted, e_no_ev, e_unavail)
    assert preview.requested_entries == (e_shared,)
    assert preview.net_new_units == 1
    assert len(preview.documents) == 1
    assert preview.documents[0].document_id == "doc-shared-1"
    assert len(gw.pbc_requests) == 1  # still 0 new network calls on dry-run

    # Repeat live call for all 3 already-cached entries (including no_evidence and unavailable): 0 units!
    repeat = engine.request_pbc([e_granted, e_no_ev, e_unavail], dry_run=False)
    assert repeat.requested_entries == ()
    assert repeat.cached_entries == (e_granted, e_no_ev, e_unavail)
    assert repeat.net_new_units == 0
    assert len(repeat.documents) == 1
    assert repeat.documents[0].document_id == "doc-shared-1"
    assert len(gw.pbc_requests) == 1  # zero repeat server calls!

    # Fetch e_shared referencing the same doc-shared-1: costs 1 unit for entry, 0 repeat downloads!
    shared_res = engine.request_pbc([e_granted, e_shared], dry_run=False)
    assert shared_res.cached_entries == (e_granted,)
    assert shared_res.requested_entries == (e_shared,)
    assert shared_res.net_new_units == 1
    assert len(gw.pbc_requests) == 2
    assert len(gw.downloaded_documents) == 1  # binary downloaded only once!
    assert {d.entry_number for d in shared_res.documents} == {e_granted, e_shared}

    # Verify get_usage() combines live gateway counters + PostgreSQL vault counts
    usage = engine.get_usage()
    assert usage.dataset == cfg.dataset
    assert usage.units_used == 4
    assert usage.units_limit == 50
    assert usage.cached_entries_count == 4
    assert usage.cached_documents_count == 1

    # Verify get_status() reflects cached_pbc_entries_count
    status = engine.get_status()
    assert status.cached_pbc_entries_count == 4


def test_pbc_batches_max_three_bisects_too_broad_and_replays_idempotency_key_on_retries(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    seven = entries[:7]

    # Configure:
    # - First 2 calls fail transiently with 429 and 503 (Retry-After=0.0)
    # - First batch of 3 [e0, e1, e2] and its right half [e1, e2] both return 422 too_broad
    #   (free; triggers automatic bisection down to singletons)
    gw = FakeAuditClueAdapter(
        pbc_grants={
            seven[0]: [{"document_id": "doc-e0", "filename": "e0.txt"}],
            seven[6]: [{"document_id": "doc-e6", "filename": "e6.txt"}],
        },
        documents={
            "doc-e0": b"Proof for entry 0",
            "doc-e6": b"Proof for entry 6",
        },
        too_broad_batches=[seven[:3], seven[1:3]],
        transient_failures=[(429, 0.0), (503, 0.0)],
    )
    engine = InvestigationEngine(cfg, gateway=gw)

    result = engine.request_pbc(seven, dry_run=False)
    assert result.requested_entries == tuple(seven)
    assert result.cached_entries == ()
    assert result.net_new_units == 7
    assert {d.document_id for d in result.documents} == {"doc-e0", "doc-e6"}

    # Every single request sent to gateway had 1 <= len(entry_numbers) <= 3
    assert gw.pbc_requests
    for req in gw.pbc_requests:
        assert 1 <= len(req["entry_numbers"]) <= 3

    # Verify 429 and 503 retries replayed the EXACT same Idempotency-Key for the retried batch
    retry_attempts = [r for r in gw.pbc_requests if r["outcome"] in {"http_429", "http_503"}]
    assert len(retry_attempts) == 2
    for failed in retry_attempts:
        same_batch = [
            r
            for r in gw.pbc_requests
            if r["entry_numbers"] == failed["entry_numbers"]
        ]
        assert len({r["idempotency_key"] for r in same_batch}) == 1
        assert len(same_batch) >= 2

    # Verify 422 too_broad triggered bisection and cost 0 extra units
    too_broad_attempts = [r for r in gw.pbc_requests if r["outcome"] == "too_broad"]
    assert len(too_broad_attempts) == 2
    usage = engine.get_usage()
    assert usage.units_used == 7  # 0 units charged for 422s or 429/503s!
    assert usage.cached_entries_count == 7
    assert usage.cached_documents_count == 2

    # Single-entry 422 too_broad cannot be bisected further -> raises PbcTooBroadError cleanly
    gw_single_fail = FakeAuditClueAdapter(too_broad_batches=[[entries[7]]])
    engine_single = InvestigationEngine(cfg, gateway=gw_single_fail)
    with pytest.raises(PbcTooBroadError):
        engine_single.request_pbc([entries[7]], dry_run=False)
    assert engine_single.get_status().cached_pbc_entries_count == 7  # failed entry NOT cached


def test_overlapping_pbc_calls_spend_once_per_entry(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    first_in_gateway = Event()
    release_first = Event()
    concurrent_entry = Event()

    class PausingGateway(FakeAuditClueAdapter):
        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            if not first_in_gateway.is_set():
                first_in_gateway.set()
                assert release_first.wait(timeout=10)
            elif not release_first.is_set():
                concurrent_entry.set()
            return super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)

    gateway = PausingGateway()

    def request(batch: list[str]) -> tuple[str, ...]:
        return InvestigationEngine(cfg, gateway=gateway).request_pbc(batch).requested_entries

    with ThreadPoolExecutor(2) as pool:
        left = pool.submit(request, entries[:2])
        try:
            assert first_in_gateway.wait(timeout=10)
            right = pool.submit(request, entries[1:3])
            # Second worker must stay blocked on the vault lock until the first finishes.
            assert not concurrent_entry.wait(timeout=0.3)
            assert not right.done()
        finally:
            release_first.set()
        assert sorted(left.result() + right.result()) == entries[:3]
    assert not concurrent_entry.is_set()
    assert gateway.get_usage(cfg.dataset)["units_used"] == 3


def test_ambiguous_post_replays_original_body_when_a_subset_is_retried(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config

    class LostResponseGateway(FakeAuditClueAdapter):
        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            response = super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)
            if len(self.pbc_requests) == 1:
                return {}  # The server charged the request but its reply was incomplete.
            return response

    gateway = LostResponseGateway(units_limit=2)
    with pytest.raises(GatewayError, match="missing entry outcomes"):
        InvestigationEngine(cfg, gateway=gateway).request_pbc(entries[:2][::-1])
    engine = InvestigationEngine(cfg, gateway=gateway)
    replay_result = engine.request_pbc([entries[1]])
    assert replay_result.net_new_units == 0
    first, replay = gateway.pbc_requests
    assert replay["outcome"] == "idempotent_replay"
    assert first["entry_numbers"] == replay["entry_numbers"] == entries[:2][::-1]
    assert first["idempotency_key"] == replay["idempotency_key"]
    assert engine.get_usage().units_used == 2
    assert engine.request_pbc(entries[:2], dry_run=True).net_new_units == 0


def test_pbc_rejects_inadequate_remaining_budget_before_any_post(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    gateway = FakeAuditClueAdapter(initial_units_used=9, units_limit=10)
    engine = InvestigationEngine(cfg, gateway=gateway)

    with pytest.raises(GatewayError, match="only 1 remain"):
        engine.request_pbc(entries[:2])
    assert gateway.pbc_requests == []
    assert engine.request_pbc(entries[:1]).net_new_units == 1


def test_resetting_ingest_keeps_paid_pbc_outcomes(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    gateway = FakeAuditClueAdapter()
    engine = InvestigationEngine(cfg, gateway=gateway)
    engine.request_pbc(entries[:2])
    engine.ingest(reset_schema=True)
    assert engine.request_pbc(entries[:2]).cached_entries == tuple(entries[:2])
    assert len(gateway.pbc_requests) == 1


def _build_minimal_pdf(lines: list[str]) -> bytes:
    """Build a valid single-page PDF 1.4 binary with Helvetica text extractable by pypdf."""
    escaped_ops = ["BT", "/F1 12 Tf", "72 720 Td"]
    for idx, line in enumerate(lines):
        esc = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        if idx > 0:
            escaped_ops.append("0 -16 Td")
        escaped_ops.append(f"({esc}) Tj")
    escaped_ops.append("ET")
    stream_bytes = "\n".join(escaped_ops).encode("latin-1")

    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n"
        ),
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
        (
            f"5 0 obj\n<< /Length {len(stream_bytes)} >>\nstream\n".encode("ascii")
            + stream_bytes
            + b"\nendstream\nendobj\n"
        ),
    ]
    header = b"%PDF-1.4\n"
    body = bytearray(header)
    offsets: list[int] = []
    for obj in objects:
        offsets.append(len(body))
        body.extend(obj)
    xref_pos = len(body)
    body.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets:
        body.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    body.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode(
            "ascii"
        )
    )
    return bytes(body)


def _build_minimal_png(width: int, height: int, text_chunks: dict[str, str]) -> bytes:
    """Build a valid minimal PNG with IHDR dimensions and embedded tEXt metadata chunks."""

    def _chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    raw_scanline = b"\x00" + b"\x00\x00\x00" * width
    idat = zlib.compress(raw_scanline * height)

    parts = [b"\x89PNG\r\n\x1a\n", _chunk(b"IHDR", ihdr)]
    for k, v in text_chunks.items():
        parts.append(_chunk(b"tEXt", k.encode("latin-1") + b"\x00" + v.encode("latin-1")))
    parts.append(_chunk(b"IDAT", idat))
    parts.append(_chunk(b"IEND", b""))
    return b"".join(parts)


def test_pbc_sha256_mismatch_and_missing_header_fail_cleanly_without_caching_corrupt_file(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_bad_hash, e_no_hash = entries[0], entries[1]

    gw = FakeAuditClueAdapter(
        pbc_grants={
            e_bad_hash: [{"document_id": "doc-corrupt", "filename": "corrupt.pdf"}],
            e_no_hash: [{"document_id": "doc-nohash", "filename": "nohash.pdf"}],
        },
        documents={
            "doc-corrupt": (b"tampered bytes", {"X-Content-SHA256": "0" * 64}),
            "doc-nohash": (b"unsigned bytes", {}),
        },
    )
    engine = InvestigationEngine(cfg, gateway=gw)

    with pytest.raises(GatewayError, match="SHA256 mismatch"):
        engine.request_pbc([e_bad_hash], dry_run=False)

    with pytest.raises(GatewayError, match="Missing X-Content-SHA256"):
        engine.request_pbc([e_no_hash], dry_run=False)

    # Both paid grants survive, but neither corrupt document enters the vault.
    dataset_vault = cfg.vault_dir / cfg.dataset
    assert not dataset_vault.exists() or list(dataset_vault.iterdir()) == []
    usage = engine.get_usage()
    assert usage.cached_entries_count == 2
    assert usage.cached_documents_count == 0

    repaired_gateway = FakeAuditClueAdapter(documents={"doc-corrupt": _build_minimal_pdf(["Invoice"])})
    retry = InvestigationEngine(cfg, gateway=repaired_gateway).request_pbc([e_bad_hash])
    assert retry.net_new_units == 0
    assert retry.documents[0].document_id == "doc-corrupt"
    assert repaired_gateway.pbc_requests == []


def test_verified_file_is_reused_when_pdf_extraction_fails(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    gateway = FakeAuditClueAdapter(
        pbc_grants={entries[0]: [{"document_id": "doc-bad-pdf", "filename": "bad.pdf"}]},
        documents={"doc-bad-pdf": b"%PDF-1.4\ntruncated"},
    )
    for _ in range(2):
        engine = InvestigationEngine(cfg, gateway=gateway)
        with pytest.raises(GatewayError, match="Could not read PBC document"):
            engine.request_pbc(entries[:1])
    assert gateway.downloaded_documents == [(cfg.dataset, "doc-bad-pdf")]
    assert len(gateway.pbc_requests) == 1


def test_pbc_extracts_pdf_html_csv_and_image_into_pbc_documents_with_tsvector_gin_and_jsonb(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_pdf, e_html, e_csv, e_img = entries[0], entries[1], entries[2], entries[3]

    pdf_bytes = _build_minimal_pdf(
        [
            "Purchase Order PO-7788",
            "Requester: Victor Vance",
            "Beneficiary: Shadowline Holdings LLC",
            "Item                         Quantity",
            "Valve assembly               2",
        ]
    )
    html_bytes = (
        b"<html><head><title>Goods Receipt GR-42</title><style>body{color:red}</style></head>"
        b"<body><h1>Goods Receipt GR-42</h1>"
        b"<table class='kv'><tr><th>Signed By</th><td>Clara Oswald</td></tr>"
        b"<tr><th>Warehouse</th><td>Dock 9</td></tr></table>"
        b"<table class='lines'><thead><tr><th>Item</th><th>Qty</th><th>Amount</th></tr></thead>"
        b"<tbody><tr><td>Valve Assembly</td><td>5</td><td>2500.00</td></tr></tbody></table>"
        b"<div class='signoff'><div class='sig'><span class='sig-name'>Clara Oswald</span>"
        b"<span class='sig-role'>Stores Lead</span></div></div></body></html>"
    )
    csv_bytes = (
        b"Store,Main Warehouse\n"
        b"Period,2025-01\n"
        b"\n"
        b"Date,Item,ReceivedQty,Receiver\n"
        b"2025-01-05,Valve Assembly,0,None\n"
        b"2025-01-06,Pump Gasket,12,Samir Patel\n"
    )
    png_bytes = _build_minimal_png(
        32,
        24,
        {"Title": "Altered Hotel Receipt", "Author": "Mallory Vance"},
    )

    gw = FakeAuditClueAdapter(
        pbc_grants={
            e_pdf: [{"document_id": "doc-pdf-1", "filename": "po_7788.pdf", "content_type": "application/pdf"}],
            e_html: [{"document_id": "doc-html-1", "filename": "gr_42.html", "content_type": "text/html"}],
            e_csv: [{"document_id": "doc-csv-1", "filename": "stores_log.csv", "content_type": "text/csv"}],
            e_img: [{"document_id": "doc-img-1", "filename": "receipt_scan.png", "content_type": "image/png"}],
        },
        documents={
            "doc-pdf-1": pdf_bytes,
            "doc-html-1": html_bytes,
            "doc-csv-1": csv_bytes,
            "doc-img-1": png_bytes,
        },
    )
    engine = InvestigationEngine(cfg, gateway=gw)
    result = engine.request_pbc([e_pdf, e_html, e_csv, e_img], dry_run=False)
    assert len(result.documents) == 4
    for ref in result.documents:
        assert ref.local_path is not None and ref.local_path.is_file()

    with _raw_pg_connect(cfg) as conn:
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(cfg.dataset)))

        # Verify GIN index exists on pbc_documents.search_tsv
        idx_defs = conn.execute(
            "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = 'pbc_documents'",
            (cfg.dataset,),
        ).fetchall()
        assert any("gin" in str(defn).lower() and "search_tsv" in str(defn).lower() for _, defn in idx_defs)

        # Verify PDF extraction + full-text search
        pdf_row = conn.execute(
            """
            SELECT kv_json, raw_text, tables_json
            FROM pbc_documents
            WHERE document_id = 'doc-pdf-1'
              AND search_tsv @@ plainto_tsquery('english', 'Shadowline Victor')
            """
        ).fetchone()
        assert pdf_row is not None
        assert pdf_row[0].get("Requester") == "Victor Vance"
        assert pdf_row[0].get("page_count") == 1
        assert "Shadowline Holdings LLC" in pdf_row[1]
        assert pdf_row[2] == [{
            "page": 1, "headers": ["Item", "Quantity"],
            "rows": [{"Item": "Valve assembly", "Quantity": "2"}],
        }]

        # Verify HTML extraction (kv_json, tables_json, search_tsv)
        html_row = conn.execute(
            """
            SELECT kv_json, tables_json, raw_text
            FROM pbc_documents
            WHERE document_id = 'doc-html-1'
              AND search_tsv @@ plainto_tsquery('english', 'Valve Clara')
            """
        ).fetchone()
        assert html_row is not None
        assert html_row[0].get("Signed By") == "Clara Oswald"
        assert len(html_row[1]) == 1
        assert html_row[1][0]["headers"] == ["Item", "Qty", "Amount"]
        assert html_row[1][0]["rows"][0]["Item"] == "Valve Assembly"
        assert "body{color:red}" not in html_row[2]

        # Verify CSV extraction (preamble kv_json, table rows, search_tsv)
        csv_row = conn.execute(
            """
            SELECT kv_json, tables_json
            FROM pbc_documents
            WHERE document_id = 'doc-csv-1'
              AND search_tsv @@ plainto_tsquery('english', 'Samir Gasket')
            """
        ).fetchone()
        assert csv_row is not None
        assert csv_row[0].get("Store") == "Main Warehouse"
        assert csv_row[0].get("row_count") == 2
        assert len(csv_row[1]) == 1
        assert csv_row[1][0]["rows"][1]["Receiver"] == "Samir Patel"

        # Verify Image extraction (PNG dimensions + embedded tEXt metadata + search_tsv)
        img_row = conn.execute(
            """
            SELECT kv_json, raw_text
            FROM pbc_documents
            WHERE document_id = 'doc-img-1'
              AND search_tsv @@ plainto_tsquery('english', 'Mallory Hotel')
            """
        ).fetchone()
        assert img_row is not None
        assert img_row[0].get("format") == "PNG"
        assert img_row[0].get("width") == 32
        assert img_row[0].get("height") == 24
        assert img_row[0].get("Author") == "Mallory Vance"
        assert "Altered Hotel Receipt" in img_row[1]


def test_http_adapter_pbc_download_usage_protocol_and_secret_redaction() -> None:
    seen: list[httpx.Request] = []
    doc_payload = b"PDF-CONTENT-BYTES"
    doc_sha = hashlib.sha256(doc_payload).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/api/practice/pbc":
            body = json.loads(request.content.decode("utf-8"))
            entries = body["transaction_ids"]
            if entries == ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"]:
                return httpx.Response(
                    422, json={"code": "CLARIFICATION_REQUIRED", "reason": "too_broad"},
                )
            if entries == ["GJ-RATE-LIMIT"]:
                return httpx.Response(429, headers={"Retry-After": "1.5"}, text="slow down")
            if entries == ["GJ-UNAVAIL"]:
                return httpx.Response(503, headers={"Retry-After": "2"}, text="busy")
            if entries == ["GJ-SECRET-LEAK"]:
                return httpx.Response(500, text="x" * 290 + "super-secret-bearer-token-07")
            return httpx.Response(
                200,
                json={
                    "entries": [
                        {"entry_number": e, "status": "no_evidence", "documents": []}
                        for e in entries
                    ]
                },
            )
        if request.url.path == "/api/practice/documents/doc-100":
            return httpx.Response(
                200,
                content=doc_payload,
                headers={"X-Content-SHA256": doc_sha, "Content-Type": "application/pdf"},
            )
        if request.url.path == "/api/practice/documents/doc-err":
            return httpx.Response(403, text="Forbidden for super-secret-bearer-token-07")
        if request.url.path == "/api/practice/usage":
            return httpx.Response(200, json={"metered_units": 12})
        if request.url.path == "/api/broken/usage":
            return httpx.Response(401, text="Bad token super-secret-bearer-token-07")
        return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test",
        bearer_token="super-secret-bearer-token-07",
        transport=httpx.MockTransport(handler),
    )

    # request_pbc enforces <= 3 locally
    with pytest.raises(ValueError, match="1 and 3"):
        adapter.request_pbc("practice", ["E1", "E2", "E3", "E4"], idempotency_key="k1")

    # Happy path request_pbc sends Bearer auth + Idempotency-Key + JSON body
    res = adapter.request_pbc("practice", ["GJ-1"], idempotency_key="idem-abc")
    assert res["entries"][0]["entry_number"] == "GJ-1"
    assert seen[-1].headers["Authorization"] == "Bearer super-secret-bearer-token-07"
    assert seen[-1].headers["Idempotency-Key"] == "idem-abc"

    # 422 too_broad -> PbcTooBroadError
    with pytest.raises(PbcTooBroadError):
        adapter.request_pbc(
            "practice",
            ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"],
            idempotency_key="idem-tb",
        )

    # 429 & 503 -> GatewayRetryableError with parsed retry_after
    with pytest.raises(GatewayRetryableError) as exc_429:
        adapter.request_pbc("practice", ["GJ-RATE-LIMIT"], idempotency_key="idem-429")
    assert exc_429.value.status_code == 429
    assert exc_429.value.retry_after == pytest.approx(1.5)

    with pytest.raises(GatewayRetryableError) as exc_503:
        adapter.request_pbc("practice", ["GJ-UNAVAIL"], idempotency_key="idem-503")
    assert exc_503.value.status_code == 503
    assert exc_503.value.retry_after == pytest.approx(2.0)

    # Error messages redact bearer token
    with pytest.raises(GatewayError) as exc_500:
        adapter.request_pbc("practice", ["GJ-SECRET-LEAK"], idempotency_key="idem-500")
    assert "super-secret-bearer-token-07" not in str(exc_500.value)
    assert "super-secr" not in str(exc_500.value)

    # download_document returns bytes + headers, blocks traversal, redacts errors
    raw, headers = adapter.download_document("practice", "doc-100")
    assert raw == doc_payload
    assert headers.get("x-content-sha256") == doc_sha or headers.get("X-Content-SHA256") == doc_sha

    with pytest.raises(ValueError, match="document_id"):
        adapter.download_document("practice", "../secret")

    with pytest.raises(GatewayError) as exc_doc:
        adapter.download_document("practice", "doc-err")
    assert "super-secret-bearer-token-07" not in str(exc_doc.value)

    # get_usage returns payload and redacts errors
    usage = adapter.get_usage("practice")
    assert usage["metered_units"] == 12

    with pytest.raises(GatewayError) as exc_usage:
        adapter.get_usage("broken")
    assert "super-secret-bearer-token-07" not in str(exc_usage.value)


def test_pbc_uses_published_flat_grants_and_waits_full_retry_after(
    ingested_pg_config: tuple[AppConfig, list[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, entries = ingested_pg_config
    # Keep the test on a fake origin, even if the environment uses the competition host.
    cfg = replace(cfg, base_url="https://audit-clue.test")
    e_granted, e_unavailable = entries[:2]
    delays: list[float] = []
    posts: list[tuple[list[str], str]] = []
    content = b"Item,Amount\nValve,15.00\n"
    doc_path = f"/api/{cfg.dataset}/documents/d-0001"
    monkeypatch.setattr("cortea.pbc_protocol.time.sleep", delays.append)

    def handler(request: httpx.Request) -> httpx.Response:
        match request.method, request.url.path:
            case "GET", path if path.endswith("/usage"):
                return httpx.Response(200, json={"metered_units": 1})
            case "GET", path if path == doc_path:
                return httpx.Response(
                    200, content=content,
                    headers={"X-Content-SHA256": hashlib.sha256(content).hexdigest()},
                )
            case "POST", path if path.endswith("/pbc"):
                scope = json.loads(request.content)["transaction_ids"]
                posts.append((scope, request.headers["Idempotency-Key"]))
                if len(posts) == 1:
                    return httpx.Response(429, headers={"Retry-After": "120"})
                assert len(scope) == 1  # The published list has no per-document entry IDs.
                return httpx.Response(200, json={
                    "status": "ready",
                    "resolved_scope": {"transaction_ids": scope, "sources": []},
                    "documents": [{
                        "filename": "invoice.csv", "content_type": "text/csv",
                        "document_id": "d-0001", "download_path": doc_path,
                    }] if scope == [e_granted] else [],
                    "unavailable": [{
                        "reference": "GR-100", "status": "unavailable",
                        "reason": "Original was not retained",
                    }] if scope == [e_unavailable] else [],
                })
            case _:
                raise AssertionError(f"Unexpected request: {request.method} {request.url.path}")

    gateway = HttpAuditClueAdapter(base_url=cfg.base_url, transport=httpx.MockTransport(handler))
    engine = InvestigationEngine(cfg, gateway=gateway)
    result = engine.request_pbc(entries[:2])
    assert [doc.entry_number for doc in result.documents] == [e_granted]
    assert result.documents[0].local_path.read_bytes() == content
    assert delays == [120]
    assert posts[0] == posts[1]
    assert engine.request_pbc(entries[:2]).net_new_units == 0
    assert len(posts) == 3


def _write_pg_env_file(path: Path, cfg: AppConfig) -> Path:
    lines: list[str] = []
    if cfg.database_url:
        lines.append(f"DATABASE_URL={cfg.database_url}")
    if cfg.pghost:
        lines.append(f"PGHOST={cfg.pghost}")
    if cfg.pgport is not None:
        lines.append(f"PGPORT={cfg.pgport}")
    if cfg.pguser:
        lines.append(f"PGUSER={cfg.pguser}")
    if cfg.pgpassword:
        lines.append(f"PGPASSWORD={cfg.pgpassword}")
    if cfg.pgdatabase:
        lines.append(f"PGDATABASE={cfg.pgdatabase}")
    if cfg.bearer_token:
        lines.append(f"BEARER_TOKEN={cfg.bearer_token}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_cli_pbc_dry_run_and_usage_json_envelopes(
    ingested_pg_config: tuple[AppConfig, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg, entries = ingested_pg_config
    env_file = _write_pg_env_file(tmp_path / "pg.env", cfg)
    for key in ("DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "DATASET"):
        monkeypatch.delenv(key, raising=False)

    # 1. Dry-run valid entries -> ok JSON envelope, 0 network calls
    rc = main(
        [
            "--env-file", str(env_file),
            "--dataset", cfg.dataset,
            "pbc", entries[0], entries[1], "--dry-run", "--json",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["command"] == "pbc"
    assert out["data"]["dry_run"] is True
    assert out["data"]["requested_entries"] == [entries[0], entries[1]]
    assert out["data"]["cached_entries"] == []
    assert out["data"]["net_new_units"] == 2

    # 2. JEL-... rejected with exit 1 and clean JSON stderr envelope
    rc_bad = main(
        [
            "--env-file", str(env_file),
            "--dataset", cfg.dataset,
            "--json",
            "pbc", "JEL-00000100", "--dry-run",
        ]
    )
    assert rc_bad == 1
    err = json.loads(capsys.readouterr().err)
    assert err["ok"] is False
    assert err["error"]["type"] == "ValueError"
    assert "JEL-" in err["error"]["message"]

    # 3. cortea usage --json using injected fake gateway (never calls live server)
    fake_gw = FakeAuditClueAdapter(initial_units_used=9, units_limit=75)
    monkeypatch.setattr(InvestigationEngine, "_get_gateway", lambda self: fake_gw)
    rc_usage = main(
        [
            "--env-file", str(env_file),
            "--dataset", cfg.dataset,
            "usage", "--json",
        ]
    )
    assert rc_usage == 0
    usage_out = json.loads(capsys.readouterr().out)
    assert usage_out["ok"] is True
    assert usage_out["command"] == "usage"
    assert usage_out["data"]["units_used"] == 9
    assert usage_out["data"]["units_limit"] == 75
    assert usage_out["data"]["cached_entries_count"] == 0
    assert usage_out["data"]["cached_documents_count"] == 0


def test_pbc_csv_extraction_preserves_quoted_multiline_blank_line() -> None:
    from cortea.pbc import extract_document_content

    csv_bytes = (
        b'Item,Description\n'
        b'Widget,"First paragraph\n\nSecond paragraph"\n'
    )
    extracted = extract_document_content(csv_bytes, filename="items.csv", content_type="text/csv")
    assert len(extracted.tables) == 1
    assert extracted.tables[0]["headers"] == ["Item", "Description"]
    assert extracted.tables[0]["rows"] == [
        {"Item": "Widget", "Description": "First paragraph\n\nSecond paragraph"}
    ]
    assert "Item" not in extracted.kv


def test_pbc_png_extraction_bounds_compressed_ztxt_and_itxt_chunks() -> None:
    from cortea.pbc import extract_document_content

    def _chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    idat = zlib.compress(b"\x00\x00\x00\x00")
    huge_compressed = zlib.compress(b"A" * (512 * 1024))  # exceeds 256 KiB per-chunk limit
    small_compressed = zlib.compress(b"valid-note")

    png_bytes = b"".join(
        [
            b"\x89PNG\r\n\x1a\n",
            _chunk(b"IHDR", ihdr),
            _chunk(b"zTXt", b"BombZ\x00\x00" + huge_compressed),
            _chunk(b"iTXt", b"BombI\x00\x01\x00\x00\x00" + huge_compressed),
            _chunk(b"zTXt", b"SmallZ\x00\x00" + small_compressed),
            _chunk(b"tEXt", b"Title\x00Receipt"),
            _chunk(b"IDAT", idat),
            _chunk(b"IEND", b""),
        ]
    )
    extracted = extract_document_content(png_bytes, filename="bomb.png", content_type="image/png")
    assert "BombZ" not in extracted.kv
    assert "BombI" not in extracted.kv
    assert extracted.kv["SmallZ"] == "valid-note"
    assert extracted.kv["Title"] == "Receipt"


def test_pbc_redownloads_corrupted_cached_file_without_new_grant_post(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    original_bytes = b"<html><h1>Verified Invoice 777</h1></html>"
    expected_sha = hashlib.sha256(original_bytes).hexdigest()
    gateway = FakeAuditClueAdapter(
        pbc_grants={
            entries[0]: [
                {"document_id": "doc-html-1", "filename": "inv.html", "content_type": "text/html"}
            ]
        },
        documents={"doc-html-1": original_bytes},
    )
    engine = InvestigationEngine(cfg, gateway=gateway)
    first = engine.request_pbc([entries[0]])
    assert len(gateway.pbc_requests) == 1
    assert len(gateway.downloaded_documents) == 1
    local_path = first.documents[0].local_path
    assert local_path is not None and local_path.is_file()

    # Corrupt the cached local file on disk
    local_path.write_bytes(b"corrupted-and-truncated")

    second = engine.request_pbc([entries[0]])
    assert len(gateway.pbc_requests) == 1  # NO second grant POST
    assert len(gateway.downloaded_documents) == 2  # Re-downloaded via GET
    assert second.net_new_units == 0
    assert local_path.read_bytes() == original_bytes
    assert second.documents[0].sha256 == expected_sha


def test_pbc_continues_materializing_valid_documents_after_unreadable_pdf(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    good_html = b"<html><h1>Valid Companion Receipt</h1></html>"
    gateway = FakeAuditClueAdapter(
        pbc_grants={
            entries[0]: [
                {"document_id": "doc-bad-pdf", "filename": "broken.pdf", "content_type": "application/pdf"},
                {"document_id": "doc-good-html", "filename": "ok.html", "content_type": "text/html"},
            ]
        },
        documents={
            "doc-bad-pdf": b"%PDF-1.4\ntruncated",
            "doc-good-html": good_html,
        },
    )
    engine = InvestigationEngine(cfg, gateway=gateway)
    with pytest.raises(GatewayError, match="doc-bad-pdf"):
        engine.request_pbc([entries[0]])

    # Even though doc-bad-pdf failed, doc-good-html must have been materialized and committed!
    usage = engine.get_usage()
    assert usage.cached_documents_count == 1
    dry = engine.request_pbc([entries[0]], dry_run=True)
    assert [d.document_id for d in dry.documents] == ["doc-good-html"]


def test_pbc_budget_admission_accounts_for_unresolved_pending_reservations(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config

    class CrashBeforeChargeGateway(FakeAuditClueAdapter):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)  # type: ignore[arg-type]
            self.fail_next = True

        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            if self.fail_next:
                self.fail_next = False
                raise GatewayError("network drop before reaching server")
            return super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)

    # 1 unit remaining (9/10 used)
    gateway = CrashBeforeChargeGateway(initial_units_used=9, units_limit=10)
    engine = InvestigationEngine(cfg, gateway=gateway)

    # Request A commits a reservation in pbc_pending_batches, then fails before charging server
    with pytest.raises(GatewayError, match="network drop"):
        engine.request_pbc([entries[0]])
    assert gateway.get_usage(cfg.dataset)["units_used"] == 9

    # Unrelated request B must NOT be admitted while A holds an unresolved reservation for the last unit
    with pytest.raises(GatewayError, match="only 0 remain"):
        engine.request_pbc([entries[1]])
    assert gateway.get_usage(cfg.dataset)["units_used"] == 9

    # Retrying A replays its reservation cleanly and spends the 10th unit
    retry_a = engine.request_pbc([entries[0]])
    assert retry_a.net_new_units == 1
    assert gateway.get_usage(cfg.dataset)["units_used"] == 10




