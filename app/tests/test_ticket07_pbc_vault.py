"""Integration tests for Ticket 07: Guarded PBC Vault, Remote Gateway & Document Text Extraction."""

from __future__ import annotations

import hashlib
import json
import uuid
import zlib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event

import httpx
import pytest
from psycopg import sql

from cortea import db
from cortea.adapters import (
    FakeAuditClueAdapter,
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
    PbcTooBroadError,
)
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.pbc import extract_document_content
from helpers import (
    LedgerBuilder,
    build_minimal_pdf,
    build_minimal_png,
    cli_json,
    ephemeral_schema_ctx,
    write_ledger,
    write_pg_env_file,
)


def _write_synthetic_ledger(path: Path, count: int = 8) -> list[str]:
    b = LedgerBuilder(
        start_line_id=100,
        company=("SynthCo Inc.", "SC10"),
        preparer=("Alice Clerk", "p-00001"),
        approver=("Bob Approver", "p-00002"),
    )
    entries: list[str] = []
    for idx in range(1, count + 1):
        eno = f"GJ-2025-{idx:07d}"
        entries.append(eno)
        b.add(
            eno,
            [("OPEX 001 Consulting", "500.00", ""), ("AP 001 Accounts payable", "", "500.00")],
            date=f"01/{idx:02d}/2025",
            source="Accounts Payable",
            doc=f"INV-{1000 + idx}",
            memo=f"Vendor {idx} Ltd inv INV-{1000 + idx}",
        )
    write_ledger(path, b.rows)
    return entries


@pytest.fixture(scope="module")
def _pbc_module_schema(
    pg_base_config: AppConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[AppConfig, list[str]]]:
    """Ingest one 8-entry synthetic ledger ONCE per module for all PBC vault tests."""
    root = tmp_path_factory.mktemp("ticket07_pbc")
    with ephemeral_schema_ctx(pg_base_config, root) as cfg:
        assert cfg.ledger_path is not None
        entries = _write_synthetic_ledger(cfg.ledger_path, count=8)
        InvestigationEngine(cfg, gateway=FakeAuditClueAdapter()).ingest()
        yield cfg, entries


@pytest.fixture
def ingested_pg_config(
    _pbc_module_schema: tuple[AppConfig, list[str]],
    tmp_path: Path,
) -> tuple[AppConfig, list[str]]:
    """Fast per-test vault reset: truncate pbc_* tables + fresh local vault directory."""
    base_cfg, entries = _pbc_module_schema
    with db.connect(base_cfg) as conn:
        pbc_tables = sorted(
            {"pbc_entry_cache", "pbc_documents", "pbc_pending_batches"}
            & db.existing_tables(conn, base_cfg.dataset)
        )
        if pbc_tables:
            db.set_search_path(conn, base_cfg.dataset)
            tbls = sql.SQL(", ").join(sql.Identifier(t) for t in pbc_tables)
            conn.execute(sql.SQL("TRUNCATE TABLE {}").format(tbls))
            conn.commit()
    return (
        replace(
            base_cfg,
            vault_dir=tmp_path / "documents",
            bearer_token=f"test-token-{uuid.uuid4().hex[:8]}",
        ),
        entries,
    )


def test_pbc_dry_run_local_validation_and_cli_json_envelopes(
    ingested_pg_config: tuple[AppConfig, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg, entries = ingested_pg_config
    gw = FakeAuditClueAdapter()
    engine = InvestigationEngine(cfg, gateway=gw)

    with pytest.raises(ValueError, match="At least one"):
        engine.request_pbc([], dry_run=True)
    with pytest.raises(ValueError, match="JEL-"):
        engine.request_pbc(["JEL-00000100"], dry_run=True)
    with pytest.raises(ValueError, match="JEL-"):
        engine.request_pbc([entries[0], "jel-00000101"], dry_run=True)
    with pytest.raises(ValueError, match="GJ-2025-9999999"):
        engine.request_pbc([entries[0], "GJ-2025-9999999"], dry_run=True)

    preview = engine.request_pbc([entries[0], entries[1], entries[0]], dry_run=True)
    assert (preview.dataset, preview.dry_run, preview.requested_entries, preview.cached_entries,
            preview.net_new_units, preview.documents) == (
        cfg.dataset, True, (entries[0], entries[1]), (), 2, (),
    )
    assert gw.pbc_requests == [] and gw.downloaded_documents == []

    # CLI seam: pbc --dry-run, JEL- error, and usage --json (with injected fake gateway)
    env_file = write_pg_env_file(tmp_path / "pg.env", cfg)
    for key in ("DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "DATASET"):
        monkeypatch.delenv(key, raising=False)
    base = ["--env-file", str(env_file), "--dataset", cfg.dataset]

    out = cli_json(capsys, [*base, "pbc", entries[0], entries[1], "--dry-run", "--json"])
    assert (out["ok"], out["command"], out["data"]["dry_run"], out["data"]["net_new_units"]) == (
        True, "pbc", True, 2,
    )
    assert out["data"]["requested_entries"] == [entries[0], entries[1]]

    err = cli_json(capsys, [*base, "--json", "pbc", "JEL-00000100", "--dry-run"], expect_rc=1)
    assert err["ok"] is False and err["error"]["type"] == "ValueError" and "JEL-" in err["error"]["message"]

    fake_gw = FakeAuditClueAdapter(initial_units_used=9, units_limit=75)
    monkeypatch.setattr(InvestigationEngine, "_get_gateway", lambda self: fake_gw)
    usage_out = cli_json(capsys, [*base, "usage", "--json"])
    assert (usage_out["ok"], usage_out["command"]) == (True, "usage")
    assert (usage_out["data"]["units_used"], usage_out["data"]["units_limit"],
            usage_out["data"]["cached_entries_count"], usage_out["data"]["cached_documents_count"]) == (9, 75, 0, 0)


def test_pbc_permanent_cache_zero_repeat_units_usage_and_reset_ingest(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_granted, e_no_ev, e_unavail, e_shared = entries[:4]
    doc_meta = {"document_id": "doc-shared-1", "filename": "inv_1001.txt", "content_type": "text/plain"}
    gw = FakeAuditClueAdapter(
        pbc_grants={e_granted: [doc_meta], e_shared: [doc_meta]},
        pbc_statuses={e_unavail: "unavailable"},
        documents={"doc-shared-1": b"Invoice INV-1001\nRequester: Dana Boss\nAmount: 500.00\n"},
        units_limit=50,
    )
    engine = InvestigationEngine(cfg, gateway=gw)

    # First live call: granted + no_evidence + unavailable = 3 units
    first = engine.request_pbc([e_granted, e_no_ev, e_unavail], dry_run=False)
    assert (first.dry_run, first.requested_entries, first.cached_entries, first.net_new_units) == (
        False, (e_granted, e_no_ev, e_unavail), (), 3,
    )
    assert len(first.documents) == 1 and first.documents[0].document_id == "doc-shared-1"
    assert first.documents[0].local_path is not None and first.documents[0].local_path.is_file()
    assert first.documents[0].local_path.parent == cfg.vault_dir / cfg.dataset
    assert len(gw.pbc_requests) == 1 and len(gw.downloaded_documents) == 1

    # Dry-run & repeat live call for already-cached entries spend 0 repeat units
    preview = engine.request_pbc([e_granted, e_no_ev, e_unavail, e_shared], dry_run=True)
    assert (preview.cached_entries, preview.requested_entries, preview.net_new_units) == (
        (e_granted, e_no_ev, e_unavail), (e_shared,), 1,
    )
    assert len(gw.pbc_requests) == 1

    repeat = engine.request_pbc([e_granted, e_no_ev, e_unavail], dry_run=False)
    assert (repeat.requested_entries, repeat.cached_entries, repeat.net_new_units) == (
        (), (e_granted, e_no_ev, e_unavail), 0,
    )
    assert len(gw.pbc_requests) == 1

    # Shared document across e_shared costs 1 entry unit, 0 repeat binary downloads
    shared = engine.request_pbc([e_granted, e_shared], dry_run=False)
    assert (shared.cached_entries, shared.requested_entries, shared.net_new_units) == ((e_granted,), (e_shared,), 1)
    assert len(gw.pbc_requests) == 2 and len(gw.downloaded_documents) == 1
    assert {d.entry_number for d in shared.documents} == {e_granted, e_shared}

    usage = engine.get_usage()
    assert (usage.units_used, usage.units_limit, usage.cached_entries_count, usage.cached_documents_count) == (
        4, 50, 4, 1,
    )
    assert engine.get_status().cached_pbc_entries_count == 4

    # Resetting ingest preserves paid PBC outcomes
    engine.ingest(reset_schema=True)
    after_reset = engine.request_pbc([e_granted, e_no_ev])
    assert after_reset.cached_entries == (e_granted, e_no_ev) and len(gw.pbc_requests) == 2


def test_pbc_batches_max_three_bisects_too_broad_and_replays_idempotency_key(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    seven = entries[:7]
    gw = FakeAuditClueAdapter(
        pbc_grants={
            seven[0]: [{"document_id": "doc-e0", "filename": "e0.txt"}],
            seven[6]: [{"document_id": "doc-e6", "filename": "e6.txt"}],
        },
        documents={"doc-e0": b"Proof for entry 0", "doc-e6": b"Proof for entry 6"},
        too_broad_batches=[seven[:3], seven[1:3]],
        transient_failures=[(429, 0.0), (503, 0.0)],
    )
    engine = InvestigationEngine(cfg, gateway=gw)
    result = engine.request_pbc(seven, dry_run=False)
    assert (result.requested_entries, result.cached_entries, result.net_new_units) == (tuple(seven), (), 7)
    assert {d.document_id for d in result.documents} == {"doc-e0", "doc-e6"}

    assert gw.pbc_requests and all(1 <= len(r["entry_numbers"]) <= 3 for r in gw.pbc_requests)
    retry_attempts = [r for r in gw.pbc_requests if r["outcome"] in {"http_429", "http_503"}]
    assert len(retry_attempts) == 2
    for failed in retry_attempts:
        same_batch = [r for r in gw.pbc_requests if r["entry_numbers"] == failed["entry_numbers"]]
        assert len({r["idempotency_key"] for r in same_batch}) == 1 and len(same_batch) >= 2

    assert sum(r["outcome"] == "too_broad" for r in gw.pbc_requests) == 2
    usage = engine.get_usage()
    assert (usage.units_used, usage.cached_entries_count, usage.cached_documents_count) == (7, 7, 2)

    engine_single = InvestigationEngine(cfg, gateway=FakeAuditClueAdapter(too_broad_batches=[[entries[7]]]))
    with pytest.raises(PbcTooBroadError):
        engine_single.request_pbc([entries[7]], dry_run=False)
    assert engine_single.get_status().cached_pbc_entries_count == 7


def test_overlapping_pbc_calls_spend_once_per_entry(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    first_in_gw, release_first, concurrent_entry = Event(), Event(), Event()

    class PausingGateway(FakeAuditClueAdapter):
        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            if not first_in_gw.is_set():
                first_in_gw.set()
                assert release_first.wait(timeout=10)
            elif not release_first.is_set():
                concurrent_entry.set()
            return super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)

    gateway = PausingGateway()

    def req(batch: list[str]) -> tuple[str, ...]:
        return InvestigationEngine(cfg, gateway=gateway).request_pbc(batch).requested_entries

    with ThreadPoolExecutor(2) as pool:
        left = pool.submit(req, entries[:2])
        try:
            assert first_in_gw.wait(timeout=10)
            right = pool.submit(req, entries[1:3])
            assert not concurrent_entry.wait(timeout=0.3) and not right.done()
        finally:
            release_first.set()
        assert sorted(left.result() + right.result()) == entries[:3]
    assert not concurrent_entry.is_set() and gateway.get_usage(cfg.dataset)["units_used"] == 3


def test_ambiguous_post_replays_original_body_when_a_subset_is_retried(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config

    class LostResponseGateway(FakeAuditClueAdapter):
        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            resp = super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)
            return {} if len(self.pbc_requests) == 1 else resp

    gateway = LostResponseGateway(units_limit=2)
    with pytest.raises(GatewayError, match="missing entry outcomes"):
        InvestigationEngine(cfg, gateway=gateway).request_pbc(entries[:2][::-1])

    engine = InvestigationEngine(cfg, gateway=gateway)
    assert engine.request_pbc([entries[1]]).net_new_units == 0
    first, replay = gateway.pbc_requests
    assert replay["outcome"] == "idempotent_replay"
    assert first["entry_numbers"] == replay["entry_numbers"] == entries[:2][::-1]
    assert first["idempotency_key"] == replay["idempotency_key"]
    assert engine.get_usage().units_used == 2
    assert engine.request_pbc(entries[:2], dry_run=True).net_new_units == 0


def test_pbc_budget_admission_and_unresolved_pending_reservations(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config

    class CrashOnceGateway(FakeAuditClueAdapter):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)  # type: ignore[arg-type]
            self.fail_next = True

        def request_pbc(self, dataset, entry_numbers, *, idempotency_key):
            if self.fail_next:
                self.fail_next = False
                raise GatewayError("network drop before reaching server")
            return super().request_pbc(dataset, entry_numbers, idempotency_key=idempotency_key)

    gateway = CrashOnceGateway(initial_units_used=9, units_limit=10)
    engine = InvestigationEngine(cfg, gateway=gateway)

    # 1. Inadequate remaining budget rejected before any POST
    with pytest.raises(GatewayError, match="only 1 remain"):
        engine.request_pbc(entries[:2])
    assert gateway.pbc_requests == []

    # 2. Request A commits pending reservation then crashes before reaching server
    with pytest.raises(GatewayError, match="network drop"):
        engine.request_pbc([entries[0]])
    assert gateway.get_usage(cfg.dataset)["units_used"] == 9

    # 3. Unrelated request B blocked while A holds unresolved reservation for the last unit
    with pytest.raises(GatewayError, match="only 0 remain"):
        engine.request_pbc([entries[1]])
    assert gateway.get_usage(cfg.dataset)["units_used"] == 9

    # 4. Retrying A replays its reservation cleanly and spends the 10th unit
    assert engine.request_pbc([entries[0]]).net_new_units == 1
    assert gateway.get_usage(cfg.dataset)["units_used"] == 10


def test_pbc_sha256_corrupt_cache_and_partial_pdf_failure_handling(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_bad_hash, e_no_hash, e_corrupt_disk, e_partial = entries[:4]

    # 1. SHA-256 mismatch & missing header fail cleanly without writing corrupt files,
    # while preserving paid grants so repaired retry costs 0 new units.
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
        engine.request_pbc([e_bad_hash])
    with pytest.raises(GatewayError, match="Missing X-Content-SHA256"):
        engine.request_pbc([e_no_hash])

    dataset_vault = cfg.vault_dir / cfg.dataset
    assert not dataset_vault.exists() or list(dataset_vault.iterdir()) == []
    assert (engine.get_usage().cached_entries_count, engine.get_usage().cached_documents_count) == (2, 0)

    repaired_gw = FakeAuditClueAdapter(documents={"doc-corrupt": build_minimal_pdf(["Invoice"])})
    retry = InvestigationEngine(cfg, gateway=repaired_gw).request_pbc([e_bad_hash])
    assert retry.net_new_units == 0 and retry.documents[0].document_id == "doc-corrupt"
    assert repaired_gw.pbc_requests == []

    # 2. Corrupted cached file on disk is re-downloaded via GET with NO new grant POST
    original_html = b"<html><h1>Verified Invoice 777</h1></html>"
    expected_sha = hashlib.sha256(original_html).hexdigest()
    gw_disk = FakeAuditClueAdapter(
        pbc_grants={e_corrupt_disk: [{"document_id": "doc-disk-1", "filename": "inv.html", "content_type": "text/html"}]},
        documents={"doc-disk-1": original_html},
    )
    eng_disk = InvestigationEngine(cfg, gateway=gw_disk)
    local_path = eng_disk.request_pbc([e_corrupt_disk]).documents[0].local_path
    assert local_path is not None and local_path.is_file()
    local_path.write_bytes(b"corrupted-and-truncated")

    redown = eng_disk.request_pbc([e_corrupt_disk])
    assert len(gw_disk.pbc_requests) == 1 and len(gw_disk.downloaded_documents) == 2
    assert redown.net_new_units == 0 and local_path.read_bytes() == original_html
    assert redown.documents[0].sha256 == expected_sha

    # 3. Unreadable PDF reuses verified cached file on retry AND companion valid HTML still commits
    gw_partial = FakeAuditClueAdapter(
        pbc_grants={
            e_partial: [
                {"document_id": "doc-bad-pdf", "filename": "broken.pdf", "content_type": "application/pdf"},
                {"document_id": "doc-good-html", "filename": "ok.html", "content_type": "text/html"},
            ]
        },
        documents={
            "doc-bad-pdf": b"%PDF-1.4\ntruncated",
            "doc-good-html": b"<html><h1>Valid Companion Receipt</h1></html>",
        },
    )
    for _ in range(2):
        with pytest.raises(GatewayError, match="doc-bad-pdf"):
            InvestigationEngine(cfg, gateway=gw_partial).request_pbc([e_partial])
    assert gw_partial.downloaded_documents == [(cfg.dataset, "doc-bad-pdf"), (cfg.dataset, "doc-good-html")]
    assert len(gw_partial.pbc_requests) == 1
    dry = InvestigationEngine(cfg, gateway=gw_partial).request_pbc([e_partial], dry_run=True)
    assert [d.document_id for d in dry.documents] == ["doc-good-html"]


def test_pbc_extracts_pdf_html_csv_and_image_into_pbc_documents_with_gin_fts(
    ingested_pg_config: tuple[AppConfig, list[str]],
) -> None:
    cfg, entries = ingested_pg_config
    e_pdf, e_html, e_csv, e_img = entries[:4]
    gw = FakeAuditClueAdapter(
        pbc_grants={
            e_pdf: [{"document_id": "doc-pdf-1", "filename": "po_7788.pdf", "content_type": "application/pdf"}],
            e_html: [{"document_id": "doc-html-1", "filename": "gr_42.html", "content_type": "text/html"}],
            e_csv: [{"document_id": "doc-csv-1", "filename": "stores_log.csv", "content_type": "text/csv"}],
            e_img: [{"document_id": "doc-img-1", "filename": "receipt_scan.png", "content_type": "image/png"}],
        },
        documents={
            "doc-pdf-1": build_minimal_pdf([
                "Purchase Order PO-7788",
                "Requester: Victor Vance",
                "Beneficiary: Shadowline Holdings LLC",
                "Item                         Quantity",
                "Valve assembly               2",
            ]),
            "doc-html-1": (
                b"<html><head><title>Goods Receipt GR-42</title><style>body{color:red}</style></head>"
                b"<body><h1>Goods Receipt GR-42</h1>"
                b"<table class='kv'><tr><th>Signed By</th><td>Clara Oswald</td></tr>"
                b"<tr><th>Warehouse</th><td>Dock 9</td></tr></table>"
                b"<table class='lines'><thead><tr><th>Item</th><th>Qty</th><th>Amount</th></tr></thead>"
                b"<tbody><tr><td>Valve Assembly</td><td>5</td><td>2500.00</td></tr></tbody></table>"
                b"<div class='signoff'><div class='sig'><span class='sig-name'>Clara Oswald</span>"
                b"<span class='sig-role'>Stores Lead</span></div></div></body></html>"
            ),
            "doc-csv-1": (
                b"Store,Main Warehouse\nPeriod,2025-01\n\nDate,Item,ReceivedQty,Receiver\n"
                b"2025-01-05,Valve Assembly,0,None\n2025-01-06,Pump Gasket,12,Samir Patel\n"
            ),
            "doc-img-1": build_minimal_png(32, 24, {"Title": "Altered Hotel Receipt", "Author": "Mallory Vance"}),
        },
    )
    result = InvestigationEngine(cfg, gateway=gw).request_pbc([e_pdf, e_html, e_csv, e_img], dry_run=False)
    assert len(result.documents) == 4 and all(r.local_path and r.local_path.is_file() for r in result.documents)

    with db.connect(cfg) as conn:
        db.set_search_path(conn, cfg.dataset)
        idx_defs = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = 'pbc_documents'",
            (cfg.dataset,),
        ).fetchall()
        assert any("gin" in str(d).lower() and "search_tsv" in str(d).lower() for (d,) in idx_defs)

        pdf_row = conn.execute(
            "SELECT kv_json, raw_text, tables_json FROM pbc_documents "
            "WHERE document_id = 'doc-pdf-1' AND search_tsv @@ plainto_tsquery('english', 'Shadowline Victor')"
        ).fetchone()
        assert pdf_row is not None
        assert pdf_row[0].get("Requester") == "Victor Vance" and pdf_row[0].get("page_count") == 1
        assert "Shadowline Holdings LLC" in pdf_row[1]
        assert pdf_row[2] == [{"page": 1, "headers": ["Item", "Quantity"],
                               "rows": [{"Item": "Valve assembly", "Quantity": "2"}]}]

        html_row = conn.execute(
            "SELECT kv_json, tables_json, raw_text FROM pbc_documents "
            "WHERE document_id = 'doc-html-1' AND search_tsv @@ plainto_tsquery('english', 'Valve Clara')"
        ).fetchone()
        assert html_row is not None and html_row[0].get("Signed By") == "Clara Oswald"
        assert html_row[1][0]["headers"] == ["Item", "Qty", "Amount"]
        assert html_row[1][0]["rows"][0]["Item"] == "Valve Assembly" and "body{color:red}" not in html_row[2]

        csv_row = conn.execute(
            "SELECT kv_json, tables_json FROM pbc_documents "
            "WHERE document_id = 'doc-csv-1' AND search_tsv @@ plainto_tsquery('english', 'Samir Gasket')"
        ).fetchone()
        assert csv_row is not None and csv_row[0].get("Store") == "Main Warehouse" and csv_row[0].get("row_count") == 2
        assert csv_row[1][0]["rows"][1]["Receiver"] == "Samir Patel"

        img_row = conn.execute(
            "SELECT kv_json, raw_text FROM pbc_documents "
            "WHERE document_id = 'doc-img-1' AND search_tsv @@ plainto_tsquery('english', 'Mallory Hotel')"
        ).fetchone()
        assert img_row is not None
        assert (img_row[0].get("format"), img_row[0].get("width"), img_row[0].get("height"),
                img_row[0].get("Author")) == ("PNG", 32, 24, "Mallory Vance")
        assert "Altered Hotel Receipt" in img_row[1]


def test_pbc_uses_published_flat_grants_and_waits_full_retry_after(
    ingested_pg_config: tuple[AppConfig, list[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, entries = ingested_pg_config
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
                assert len(scope) == 1
                return httpx.Response(200, json={
                    "status": "ready",
                    "resolved_scope": {"transaction_ids": scope, "sources": []},
                    "documents": [{
                        "filename": "invoice.csv", "content_type": "text/csv",
                        "document_id": "d-0001", "download_path": doc_path,
                    }] if scope == [e_granted] else [],
                    "unavailable": [{
                        "reference": "GR-100", "status": "unavailable", "reason": "Original was not retained",
                    }] if scope == [e_unavailable] else [],
                })
            case _:
                raise AssertionError(f"Unexpected request: {request.method} {request.url.path}")

    engine = InvestigationEngine(
        cfg, gateway=HttpAuditClueAdapter(base_url=cfg.base_url, transport=httpx.MockTransport(handler))
    )
    result = engine.request_pbc(entries[:2])
    assert [doc.entry_number for doc in result.documents] == [e_granted]
    assert result.documents[0].local_path is not None and result.documents[0].local_path.read_bytes() == content
    assert delays == [120] and posts[0] == posts[1] and len(posts) == 3
    assert engine.request_pbc(entries[:2]).net_new_units == 0


def test_http_adapter_pbc_download_usage_protocol_and_secret_redaction() -> None:
    seen: list[httpx.Request] = []
    doc_payload = b"PDF-CONTENT-BYTES"
    doc_sha = hashlib.sha256(doc_payload).hexdigest()
    secret = "super-secret-bearer-token-07"

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/api/practice/pbc":
            entries = json.loads(request.content.decode("utf-8"))["transaction_ids"]
            if entries == ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"]:
                return httpx.Response(422, json={"code": "CLARIFICATION_REQUIRED", "reason": "too_broad"})
            if entries == ["GJ-RATE-LIMIT"]:
                return httpx.Response(429, headers={"Retry-After": "1.5"}, text="slow down")
            if entries == ["GJ-UNAVAIL"]:
                return httpx.Response(503, headers={"Retry-After": "2"}, text="busy")
            if entries == ["GJ-SECRET-LEAK"]:
                return httpx.Response(500, text="x" * 290 + secret)
            return httpx.Response(
                200, json={"entries": [{"entry_number": e, "status": "no_evidence", "documents": []} for e in entries]}
            )
        if request.url.path == "/api/practice/documents/doc-100":
            return httpx.Response(
                200, content=doc_payload, headers={"X-Content-SHA256": doc_sha, "Content-Type": "application/pdf"}
            )
        if request.url.path == "/api/practice/documents/doc-err":
            return httpx.Response(403, text=f"Forbidden for {secret}")
        if request.url.path == "/api/practice/usage":
            return httpx.Response(200, json={"metered_units": 12})
        if request.url.path == "/api/broken/usage":
            return httpx.Response(401, text=f"Bad token {secret}")
        return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test", bearer_token=secret, transport=httpx.MockTransport(handler)
    )

    with pytest.raises(ValueError, match="1 and 3"):
        adapter.request_pbc("practice", ["E1", "E2", "E3", "E4"], idempotency_key="k1")

    assert adapter.request_pbc("practice", ["GJ-1"], idempotency_key="idem-abc")["entries"][0]["entry_number"] == "GJ-1"
    assert seen[-1].headers["Authorization"] == f"Bearer {secret}"
    assert seen[-1].headers["Idempotency-Key"] == "idem-abc"

    with pytest.raises(PbcTooBroadError):
        adapter.request_pbc("practice", ["GJ-TOO-BROAD-1", "GJ-TOO-BROAD-2"], idempotency_key="idem-tb")

    with pytest.raises(GatewayRetryableError) as exc_429:
        adapter.request_pbc("practice", ["GJ-RATE-LIMIT"], idempotency_key="idem-429")
    assert exc_429.value.status_code == 429 and exc_429.value.retry_after == pytest.approx(1.5)

    with pytest.raises(GatewayRetryableError) as exc_503:
        adapter.request_pbc("practice", ["GJ-UNAVAIL"], idempotency_key="idem-503")
    assert exc_503.value.status_code == 503 and exc_503.value.retry_after == pytest.approx(2.0)

    with pytest.raises(GatewayError) as exc_500:
        adapter.request_pbc("practice", ["GJ-SECRET-LEAK"], idempotency_key="idem-500")
    assert secret not in str(exc_500.value) and "super-secr" not in str(exc_500.value)

    raw, headers = adapter.download_document("practice", "doc-100")
    assert raw == doc_payload and (headers.get("x-content-sha256") or headers.get("X-Content-SHA256")) == doc_sha
    with pytest.raises(ValueError, match="document_id"):
        adapter.download_document("practice", "../secret")
    with pytest.raises(GatewayError) as exc_doc:
        adapter.download_document("practice", "doc-err")
    assert secret not in str(exc_doc.value)

    assert adapter.get_usage("practice")["metered_units"] == 12
    with pytest.raises(GatewayError) as exc_usage:
        adapter.get_usage("broken")
    assert secret not in str(exc_usage.value)


def test_pbc_csv_multiline_and_png_bounded_decompression_extractors() -> None:
    csv_ext = extract_document_content(
        b'Item,Description\nWidget,"First paragraph\n\nSecond paragraph"\n',
        filename="items.csv",
        content_type="text/csv",
    )
    assert csv_ext.tables[0]["headers"] == ["Item", "Description"]
    assert csv_ext.tables[0]["rows"] == [{"Item": "Widget", "Description": "First paragraph\n\nSecond paragraph"}]
    assert "Item" not in csv_ext.kv

    huge = zlib.compress(b"A" * (512 * 1024))  # exceeds 256 KiB per-chunk limit
    small = zlib.compress(b"valid-note")
    png_bytes = build_minimal_png(
        1,
        1,
        {"Title": "Receipt"},
        extra_chunks=[
            (b"zTXt", b"BombZ\x00\x00" + huge),
            (b"iTXt", b"BombI\x00\x01\x00\x00\x00" + huge),
            (b"zTXt", b"SmallZ\x00\x00" + small),
        ],
    )
    png_ext = extract_document_content(png_bytes, filename="bomb.png", content_type="image/png")
    assert "BombZ" not in png_ext.kv and "BombI" not in png_ext.kv
    assert png_ext.kv["SmallZ"] == "valid-note" and png_ext.kv["Title"] == "Receipt"
