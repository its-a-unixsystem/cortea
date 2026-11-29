"""Tests for Multimodal OCR Seam, 4-Worker PBC Downloads, and Cassette Benchmark Gateway."""

from __future__ import annotations

import hashlib
import io
import json
import threading
import time
from pathlib import Path

import httpx
import pypdf
import pytest
from pypdf import generic

from cortea import db, ledger, records
from cortea.adapters.gateway import (
    CassetteAuditClueGateway,
    FakeAuditClueAdapter,
    GatewayError,
    HttpAuditClueAdapter,
)
from cortea.adapters.ocr import (
    FakeOcrAdapter,
    GeminiHydrogenOcrAdapter,
    OcrError,
    OcrResult,
    detect_pdf_ocr_pages,
    slice_pdf_pages,
)
from cortea.config import AppConfig
from cortea.engine import InvestigationEngine
from cortea.pbc import execute_pbc_request
from cortea.reconcilers import reconcile
from helpers import build_minimal_png


def _create_synthetic_pdf(
    *,
    text: str = "",
    add_image: bool = False,
    image_dim: int = 150,
) -> bytes:
    """Helper to create a PDF in memory with optional embedded Image XObject."""
    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(width=400, height=400)
    if add_image:
        img = generic.DecodedStreamObject()
        img.set_data(b"\x00" * (image_dim * image_dim * 3))
        img.update({
            generic.NameObject("/Type"): generic.NameObject("/XObject"),
            generic.NameObject("/Subtype"): generic.NameObject("/Image"),
            generic.NameObject("/Width"): generic.NumberObject(image_dim),
            generic.NameObject("/Height"): generic.NumberObject(image_dim),
            generic.NameObject("/BitsPerComponent"): generic.NumberObject(8),
            generic.NameObject("/ColorSpace"): generic.NameObject("/DeviceRGB"),
        })
        img_ref = writer._add_object(img)
        res = generic.DictionaryObject()
        xobj = generic.DictionaryObject()
        xobj[generic.NameObject("/Im1")] = img_ref
        res[generic.NameObject("/XObject")] = xobj
        page[generic.NameObject("/Resources")] = res

    buf = io.BytesIO()
    writer.write(buf)
    return buf.getvalue()


# =============================================================================
# 1. detect_pdf_ocr_pages & slice_pdf_pages
# =============================================================================


def test_detect_pdf_ocr_pages_text_and_raster_rules() -> None:
    """Verify detect_pdf_ocr_pages flags <80 char pages and >=100x100 raster images."""
    # Pure vector/text PDF with >80 chars: returns []
    pdf_no_img = _create_synthetic_pdf(text="Header", add_image=False)
    reader1 = pypdf.PdfReader(io.BytesIO(pdf_no_img))
    long_text = "Standard Company Policy Header and Details " * 5  # > 80 chars
    assert detect_pdf_ocr_pages(reader1, [long_text]) == []

    # Scanned/empty page (< 80 chars): flags page 0
    short_text = "Short text"
    assert detect_pdf_ocr_pages(reader1, [short_text]) == [0]

    # Hybrid PDF: has > 200 chars header text AND embedded 150x150 raster picture: flags page 0
    pdf_hybrid = _create_synthetic_pdf(add_image=True, image_dim=150)
    reader2 = pypdf.PdfReader(io.BytesIO(pdf_hybrid))
    assert detect_pdf_ocr_pages(reader2, [long_text * 2]) == [0]

    # Embedded image below min_image_dim (<100x100) on long-text page: not flagged
    pdf_small_img = _create_synthetic_pdf(add_image=True, image_dim=50)
    reader3 = pypdf.PdfReader(io.BytesIO(pdf_small_img))
    assert detect_pdf_ocr_pages(reader3, [long_text]) == []


def test_slice_pdf_pages_multipage() -> None:
    """Verify slice_pdf_pages slices requested pages accurately."""
    writer = pypdf.PdfWriter()
    for _ in range(6):
        writer.add_blank_page(width=300, height=300)
    buf = io.BytesIO()
    writer.write(buf)
    multipage_pdf = buf.getvalue()

    sliced_bytes = slice_pdf_pages(multipage_pdf, [1, 3, 5])
    sliced_reader = pypdf.PdfReader(io.BytesIO(sliced_bytes))
    assert len(sliced_reader.pages) == 3


# =============================================================================
# 2. GeminiHydrogenOcrAdapter with httpx.MockTransport
# =============================================================================


def test_gemini_hydrogen_ocr_adapter_parsing_and_redaction() -> None:
    """Verify GeminiHydrogenOcrAdapter parses structured JSON schema, retries on 429/500, and redacts secrets."""
    secret_key = "secret-gemini-api-key-xyz"
    attempts = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        assert request.headers.get("x-goog-api-key") == secret_key
        payload = json.loads(request.content.decode("utf-8"))
        assert payload["model"] == "gemini-4-hydrogen"
        assert payload["input"][0]["type"] == "user_input"
        assert payload["input"][0]["content"][1]["type"] == "image"

        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.01"}, text=f"rate limit {secret_key}")

        return httpx.Response(
            200,
            json={
                "status": "completed",
                "output_text": json.dumps({
                    "raw_text": "Invoice #9001 from Supplier Acme\nTotal: $500.00",
                    "kv": [
                        {"key": "Invoice Number", "value": "9001"},
                        {"key": "Supplier", "value": "Acme"},
                    ],
                    "tables": [
                        {
                            "headers": ["Item", "Cost"],
                            "rows": [["Widget A", "$300.00"], ["Widget B", "$200.00"]],
                        }
                    ],
                    "visual_notes": ["Rubber stamp APPROVED on 2025-05-01"],
                }),
            },
        )

    adapter = GeminiHydrogenOcrAdapter(
        api_key=secret_key,
        model="gemini-4-hydrogen",
        transport=httpx.MockTransport(mock_handler),
    )

    res = adapter.extract_visual(b"dummy image bytes", filename="receipt.png", mime_type="image/png")
    assert res.raw_text.startswith("Invoice #9001")
    assert res.kv["Invoice Number"] == "9001"
    assert res.kv["Supplier"] == "Acme"
    assert len(res.tables) == 1
    assert res.tables[0]["headers"] == ["Item", "Cost"]
    assert res.tables[0]["rows"] == [
        {"Item": "Widget A", "Cost": "$300.00"},
        {"Item": "Widget B", "Cost": "$200.00"},
    ]
    assert res.visual_notes == ("Rubber stamp APPROVED on 2025-05-01",)
    assert attempts == 2

    # Verify secret redaction on fatal error
    def fatal_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text=f"Invalid query containing {secret_key} here")

    fatal_adapter = GeminiHydrogenOcrAdapter(
        api_key=secret_key,
        transport=httpx.MockTransport(fatal_handler),
    )
    with pytest.raises(OcrError) as exc_info:
        fatal_adapter.extract_visual(b"bytes", filename="doc.pdf", mime_type="application/pdf")
    err_str = str(exc_info.value)
    assert secret_key not in err_str
    assert "***REDACTED***" in err_str


# =============================================================================
# 3. FakeOcrAdapter in records.ingest_records & reconcilers.py
# =============================================================================


def test_fake_ocr_adapter_records_ingest_and_reconciliation(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Verify FakeOcrAdapter extracts tables and text into company_documents and feeds reconcilers cleanly."""
    records_dir = tmp_path / "records"
    records_dir.mkdir(parents=True)

    # 1. Create a scanned invoice image
    img_bytes = build_minimal_png(120, 120)
    img_file = records_dir / "invoice_scanned.png"
    img_file.write_bytes(img_bytes)

    # 2. Create a hybrid PDF schedule
    pdf_bytes = _create_synthetic_pdf(add_image=True, image_dim=120)
    pdf_file = records_dir / "hybrid_schedule.pdf"
    pdf_file.write_bytes(pdf_bytes)

    # index.csv listing both
    index_csv = records_dir / "index.csv"
    index_csv.write_text(
        "path,kind,title,subject_ids\n"
        "invoice_scanned.png,invoice,Scanned Invoice,p-99\n"
        "hybrid_schedule.pdf,schedule,Hybrid Schedule,p-99\n",
        encoding="utf-8",
    )

    ocr_handler = {
        "invoice_scanned.png": OcrResult(
            raw_text="Invoice #12345 Approved by Carol Manager",
            kv={"InvoiceNumber": "12345", "Approver": "Carol Manager"},
            visual_notes=("Red stamp: PAID",),
        ),
        "hybrid_schedule.pdf": OcrResult(
            raw_text="Hybrid Schedule Header",
            kv={"ScheduleDate": "2025-06-01"},
            tables=[
                {
                    "headers": ["Reference", "Amount"],
                    "rows": [
                        {"Reference": "INV-100", "Amount": "5000.00"},
                        {"Reference": "INV-101", "Amount": "3500.00"},
                    ],
                }
            ],
        ),
    }
    fake_ocr = FakeOcrAdapter(ocr_handler)

    with db.connect(ephemeral_pg_config) as conn:
        db.ensure_schema(conn, ephemeral_pg_config.dataset)
        db.set_search_path(conn, ephemeral_pg_config.dataset)
        cur = conn.cursor()
        cur.execute(ledger._LEDGER_DDL)
        records.ingest_records(conn, ephemeral_pg_config.dataset, records_dir, ocr=fake_ocr)
        conn.commit()

        # Verify company_documents content
        rows = cur.execute(
            """
            SELECT doc_path, title, kv_json, tables_json, raw_text
            FROM company_documents ORDER BY doc_path
            """
        ).fetchall()
        assert len(rows) == 2

        sched_doc = next(r for r in rows if r[0] == "hybrid_schedule.pdf")
        sched_tables = sched_doc[3]
        # Must be list[list[dict[str, str]]]
        assert isinstance(sched_tables, list)
        assert len(sched_tables) >= 1
        assert sched_tables[0] == [
            {"Reference": "INV-100", "Amount": "5000.00"},
            {"Reference": "INV-101", "Amount": "3500.00"},
        ]

        # Verify reconcilers runs on this table without error
        findings, summaries = reconcile(conn, tolerance_cents=0)
        assert isinstance(findings, list)
        assert isinstance(summaries, list)


# =============================================================================
# 4. FakeOcrAdapter in pbc.execute_pbc_request & pbc_document_actors
# =============================================================================


def test_fake_ocr_adapter_pbc_actor_linking(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Verify OCR extracted text from PBC image receipt links actor via pbc_document_actors."""
    schema = ephemeral_pg_config.dataset
    vault_dir = tmp_path / "documents"

    img_content = build_minimal_png(150, 150)
    img_sha = hashlib.sha256(img_content).hexdigest()

    # Staff row for Dan Culprit
    with db.connect(ephemeral_pg_config) as conn:
        db.ensure_schema(conn, schema)
        cur = conn.cursor()
        cur.execute(ledger._LEDGER_DDL)
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS staff (
                person_id TEXT PRIMARY KEY,
                employee_no TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                norm_name TEXT NOT NULL,
                title TEXT NOT NULL,
                role_code TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS authority_limits (
                role_code TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                approval_limit_cents BIGINT,
                is_unlimited BOOLEAN NOT NULL DEFAULT FALSE,
                scope TEXT
            );
            INSERT INTO authority_limits (role_code, title) VALUES ('DIR', 'Director') ON CONFLICT DO NOTHING;
            INSERT INTO staff (person_id, employee_no, name, norm_name, title, role_code)
            VALUES ('p-dan', 'EMP-DAN', 'Dan Culprit', 'dan culprit', 'Director', 'DIR')
            ON CONFLICT DO NOTHING;
            INSERT INTO journal_entries (entry_number, line_count, total_debit_cents, total_credit_cents, debit_accounts, credit_accounts)
            VALUES ('GJ-2025-0000001', 1, 100, 100, ARRAY['CASH'], ARRAY['EXP']);
            """
        )
        conn.commit()

    fake_gw = FakeAuditClueAdapter(
        pbc_grants={
            "GJ-2025-0000001": [
                {
                    "document_id": "doc-dan-receipt",
                    "filename": "dan_receipt.png",
                    "content_type": "image/png",
                }
            ]
        },
        documents={"doc-dan-receipt": (img_content, {"X-Content-SHA256": img_sha, "Content-Type": "image/png"})},
    )

    ocr_handler = {
        "dan_receipt.png": OcrResult(
            raw_text="Payment Receipt Signed by Dan Culprit (EMP-DAN)",
            kv={"Signer": "Dan Culprit"},
        )
    }
    fake_ocr = FakeOcrAdapter(ocr_handler)

    with db.connect(ephemeral_pg_config) as conn:
        res = execute_pbc_request(
            conn,
            schema_name=schema,
            entry_numbers=["GJ-2025-0000001"],
            dry_run=False,
            gateway=fake_gw,
            vault_dir=vault_dir,
            config=ephemeral_pg_config,
            ocr=fake_ocr,
        )
        assert len(res.documents) == 1
        assert res.net_new_units == 1

        # Check pbc_document_actors
        db.set_search_path(conn, schema)
        cur = conn.cursor()
        actors = cur.execute(
            """
            SELECT document_id, actor_id, actor_name
            FROM pbc_document_actors
            WHERE document_id = 'doc-dan-receipt'
            """
        ).fetchall()
        assert len(actors) >= 1
        assert actors[0][1] == "p-dan"
        assert actors[0][2] == "Dan Culprit"


# =============================================================================
# 5. 4-Worker Concurrent PBC Downloads & Persistent Connection Pool
# =============================================================================


def test_concurrent_pbc_downloads_and_persistent_connection(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Verify 4-worker concurrent downloads run in parallel and reuse persistent httpx.Client."""
    schema = ephemeral_pg_config.dataset
    vault_dir = tmp_path / "documents"

    # 4 distinct docs
    docs_payloads = {f"doc-{i}": f"content-bytes-{i}".encode() for i in range(1, 5)}
    docs_shas = {d: hashlib.sha256(b).hexdigest() for d, b in docs_payloads.items()}

    with db.connect(ephemeral_pg_config) as conn:
        db.ensure_schema(conn, schema)
        cur = conn.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS cortea_pbc_protocol")
        cur.execute("DELETE FROM cortea_pbc_protocol.request_slots")
        cur.execute(ledger._LEDGER_DDL)
        cur.execute(
            """
            INSERT INTO journal_entries (entry_number, line_count, total_debit_cents, total_credit_cents, debit_accounts, credit_accounts)
            VALUES ('GJ-2025-0000001', 1, 100, 100, ARRAY['CASH'], ARRAY['EXP']);
            """
        )
        conn.commit()

    conc_lock = threading.Lock()
    active_downloads = 0
    max_concurrent_downloads = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal active_downloads, max_concurrent_downloads
        path = request.url.path
        if path == f"/api/{schema}/usage":
            return httpx.Response(200, json={"metered_units": 0})
        if path == f"/api/{schema}/pbc":
            return httpx.Response(
                200,
                json={
                    "status": "ready",
                    "resolved_scope": {"transaction_ids": ["GJ-2025-0000001"]},
                    "documents": [
                        {"document_id": f"doc-{i}", "filename": f"doc_{i}.txt", "download_path": f"/api/{schema}/documents/doc-{i}"}
                        for i in range(1, 5)
                    ],
                    "unavailable": [],
                },
            )
        if path.startswith(f"/api/{schema}/documents/"):
            doc_id = path.split("/")[-1]
            with conc_lock:
                active_downloads += 1
                max_concurrent_downloads = max(max_concurrent_downloads, active_downloads)
            try:
                time.sleep(0.20)
                return httpx.Response(
                    200,
                    content=docs_payloads[doc_id],
                    headers={"X-Content-SHA256": docs_shas[doc_id], "Content-Type": "text/plain"},
                )
            finally:
                with conc_lock:
                    active_downloads -= 1
        return httpx.Response(404)

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test",
        transport=httpx.MockTransport(mock_handler),
    )

    with db.connect(ephemeral_pg_config) as conn:
        res = execute_pbc_request(
            conn,
            schema_name=schema,
            entry_numbers=["GJ-2025-0000001"],
            dry_run=False,
            gateway=adapter,
            vault_dir=vault_dir,
            config=ephemeral_pg_config,
        )

    assert len(res.documents) == 4
    # All 4 workers executed downloads concurrently under ThreadPoolExecutor(4)
    assert max_concurrent_downloads == 4

    # Check client reuse (adapter._client is not None and remains active)
    assert adapter._client is not None
    adapter.close()
    assert adapter._client is None


# =============================================================================
# 6. CassetteAuditClueGateway & Accusations / cortea eval
# =============================================================================


def test_cassette_audit_clue_gateway_cross_process_state_and_scoring(
    ephemeral_pg_config: AppConfig,
    tmp_path: Path,
) -> None:
    """Verify CassetteAuditClueGateway state file persistence, 422 checks, and accusation scoring."""
    master_schema = f"{ephemeral_pg_config.dataset}_mst"
    state_file = tmp_path / "cassette_state.json"
    ground_truth_path = tmp_path / "ground_truth.json"

    # Set up master schema with cached PBC entry and document
    doc_bytes = b"Sample PBC contract text"
    doc_sha = hashlib.sha256(doc_bytes).hexdigest()

    with db.connect(ephemeral_pg_config) as conn:
        db.ensure_schema(conn, master_schema, reset=True)
        cur = conn.cursor()
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {master_schema}.pbc_entry_cache (
                entry_number TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                document_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
                idempotency_key TEXT,
                response_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS {master_schema}.pbc_documents (
                document_id TEXT PRIMARY KEY,
                entry_number TEXT NOT NULL,
                filename TEXT NOT NULL,
                content_type TEXT NOT NULL DEFAULT '',
                sha256 TEXT NOT NULL,
                local_path TEXT NOT NULL,
                kv_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                tables_json JSONB NOT NULL DEFAULT '[]'::jsonb,
                raw_text TEXT NOT NULL DEFAULT ''
            );
            INSERT INTO {master_schema}.pbc_entry_cache (entry_number, status, document_ids, response_json)
            VALUES ('GJ-2025-0000001', 'granted', '["doc-c1"]'::jsonb, '{{}}'::jsonb);
            INSERT INTO {master_schema}.pbc_documents (document_id, entry_number, filename, content_type, sha256, local_path, raw_text)
            VALUES ('doc-c1', 'GJ-2025-0000001', 'contract.txt', 'text/plain', '{doc_sha}', '{tmp_path / "doc-c1.txt"}', 'Sample PBC contract text');
            """
        )
        conn.commit()

    (tmp_path / "doc-c1.txt").write_bytes(doc_bytes)

    # Set up ground truth
    ground_truth_path.write_text(
        json.dumps({
            "culprits": [
                {
                    "person_id": "p-dan",
                    "employee_no": "EMP-DAN",
                    "name": "Dan Culprit",
                    "transaction_ids": ["GJ-2025-0000001"],
                }
            ]
        }),
        encoding="utf-8",
    )

    cassette = CassetteAuditClueGateway(
        config=ephemeral_pg_config,
        source_schema=master_schema,
        state_file=state_file,
        ground_truth_path=ground_truth_path,
        live_fallback=False,
    )

    # 1. Request PBC
    pbc_resp = cassette.request_pbc("test_run", ["GJ-2025-0000001"], idempotency_key="idemp-1")
    assert pbc_resp["status"] == "ready"
    assert len(pbc_resp["documents"]) == 1
    assert pbc_resp["documents"][0]["document_id"] == "doc-c1"

    # Idempotent replay adds 0 units
    pbc_replay = cassette.request_pbc("test_run", ["GJ-2025-0000001"], idempotency_key="idemp-1")
    assert pbc_replay == pbc_resp
    assert cassette.get_usage("test_run")["metered_units"] == 1

    # 2. Download document
    c_bytes, c_headers = cassette.download_document("test_run", "doc-c1")
    assert c_bytes == doc_bytes
    assert c_headers["X-Content-SHA256"] == doc_sha

    # 3. Accusation Validation checks
    # Extra keys:
    with pytest.raises(GatewayError) as exc_info:
        cassette.submit_accusation(
            "test_run",
            {
                "name": "Dan Culprit",
                "transaction_ids": ["GJ-2025-0000001"],
                "document_ids": ["doc-c1"],
                "reasoning": "A" * 60,
                "bogus_field": 123,
            },
        )
    assert exc_info.value.status_code == 422

    # Ungranted document_id:
    with pytest.raises(GatewayError) as exc_info:
        cassette.submit_accusation(
            "test_run",
            {
                "name": "Dan Culprit",
                "transaction_ids": ["GJ-2025-0000001"],
                "document_ids": ["doc-unauthorized"],
                "reasoning": "A" * 60,
            },
        )
    assert exc_info.value.status_code == 422

    # Correct accusation:
    acc1 = cassette.submit_accusation(
        "test_run",
        {
            "name": "Dan Culprit",
            "employee_id": "EMP-DAN",
            "transaction_ids": ["GJ-2025-0000001"],
            "document_ids": ["doc-c1"],
            "reasoning": "Valid reasoning explaining the collusion between Dan Culprit and supplier." * 2,
        },
    )
    assert acc1["correct"] is True
    assert acc1["found"] == 1
    assert acc1["wrong"] == 0

    # Repeat duplicate accusation returns same record with 0 extra wrong
    acc1_repeat = cassette.submit_accusation(
        "test_run",
        {
            "name": "Dan Culprit",
            "employee_id": "EMP-DAN",
            "transaction_ids": ["GJ-2025-0000001"],
            "document_ids": ["doc-c1"],
            "reasoning": "Valid reasoning explaining the collusion between Dan Culprit and supplier." * 2,
        },
    )
    assert acc1_repeat["id"] == acc1["id"]
    assert acc1_repeat["wrong"] == 0

    # Incorrect accusation:
    acc2 = cassette.submit_accusation(
        "test_run",
        {
            "name": "Innocent Clerk",
            "employee_id": "EMP-INNOCENT",
            "transaction_ids": ["GJ-2025-0000001"],
            "document_ids": ["doc-c1"],
            "reasoning": "Valid reasoning erroneously blaming the innocent clerk for transaction." * 2,
        },
    )
    assert acc2["correct"] is False
    assert acc2["wrong"] == 1

    # List accusations
    standing = cassette.list_accusations("test_run")
    assert len(standing) == 2

    # Withdraw accusation
    wd_resp = cassette.withdraw_accusation("test_run", acc2["accusation_id"])
    assert wd_resp["withdrawn"] is True
    standing_after = cassette.list_accusations("test_run")
    assert len(standing_after) == 1
    assert standing_after[0]["id"] == acc1["id"]

    # Verify state_file was updated and persistent
    saved_state = json.loads(state_file.read_text("utf-8"))
    assert saved_state["units_used"] == 1
    assert "doc-c1" in saved_state["granted_doc_ids"]
    assert len(saved_state["accusations"]) == 2

    # Also test InvestigationEngine with CORTEA_GATEWAY_MODE=cassette and evaluate_score()
    import os

    from helpers import drop_schema

    os.environ["CORTEA_GATEWAY_MODE"] = "cassette"
    os.environ["CORTEA_CASSETTE_SOURCE_SCHEMA"] = master_schema
    os.environ["CORTEA_CASSETTE_STATE_FILE"] = str(state_file)
    os.environ["CORTEA_GROUND_TRUTH_PATH"] = str(ground_truth_path)
    try:
        engine = InvestigationEngine(ephemeral_pg_config)
        gw = engine._get_gateway()
        assert isinstance(gw, CassetteAuditClueGateway)
        with db.connect(ephemeral_pg_config) as conn:
            db.ensure_schema(conn, ephemeral_pg_config.dataset)
        eval_score = engine.evaluate_score()
        assert eval_score is not None
    finally:
        os.environ.pop("CORTEA_GATEWAY_MODE", None)
        os.environ.pop("CORTEA_CASSETTE_SOURCE_SCHEMA", None)
        os.environ.pop("CORTEA_CASSETTE_STATE_FILE", None)
        os.environ.pop("CORTEA_GROUND_TRUTH_PATH", None)
        drop_schema(ephemeral_pg_config, master_schema)
