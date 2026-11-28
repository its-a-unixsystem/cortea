"""Offline unit tests for secret redaction, HTTP archive downloads, and ledger memo parsing."""

from __future__ import annotations

import gzip
import hashlib
import secrets
from pathlib import Path

import httpx
import pytest

from cortea.adapters import GatewayError, HttpAuditClueAdapter
from cortea.config import AppConfig
from cortea.ledger import extract_memo_entities
from helpers import cli_json


def test_cli_and_config_redact_secrets_including_malformed_urls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for key in (
        "DATABASE_URL", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD",
        "PGDATABASE", "BEARER_TOKEN", "CORTEA_TOKEN",
    ):
        monkeypatch.delenv(key, raising=False)

    bad_url_pw = f"pw-{secrets.token_hex(8)}"
    bad_pg_pw = f"pg-{secrets.token_hex(8)}"
    bad_bearer = f"tok-{secrets.token_hex(8)}"
    bad_env = tmp_path / "bad.env"
    bad_env.write_text(
        f"DATABASE_URL=postgresql://baduser:{bad_url_pw}@127.0.0.1:1/nodb\n"
        f"PGPASSWORD={bad_pg_pw}\nBEARER_TOKEN={bad_bearer}\n",
        encoding="utf-8",
    )

    err = cli_json(
        capsys,
        ["--env-file", str(bad_env), "--dataset", "test_bad_conn", "--json", "status"],
        expect_rc=1,
    )
    raw_err = str(err)
    assert err["ok"] is False and err["dataset"] == "test_bad_conn" and err["error"]["type"]
    for secret in (bad_url_pw, bad_pg_pw, bad_bearer):
        assert secret not in raw_err

    runtime_pw = f"urlpw-{secrets.token_hex(8)}"
    cfg = AppConfig(database_url=f"postgresql://user:{runtime_pw}@db.host:5432/app")
    assert runtime_pw not in cfg.redact_secrets(f"auth failed for {runtime_pw} on host")

    malformed_url = f"postgresql://user:{runtime_pw}@[invalid-host/app"
    redacted = AppConfig(database_url=malformed_url, bearer_token=bad_bearer).redact_secrets(
        f"failed url={malformed_url} token={bad_bearer}"
    )
    assert malformed_url not in redacted and bad_bearer not in redacted


def test_http_adapter_archive_download_auth_and_redirect_origin_guard() -> None:
    sent_urls: list[str] = []
    seen_requests: list[httpx.Request] = []
    ledger_gz = gzip.compress(b"Entry number,Line\nGJ-1,1\n")

    def handler(request: httpx.Request) -> httpx.Response:
        sent_urls.append(str(request.url))
        seen_requests.append(request)
        match request.url.path:
            case "/api/practice/downloads/ledger":
                return httpx.Response(
                    200,
                    content=ledger_gz,
                    headers={
                        "Content-Type": "application/gzip",
                        "X-Content-SHA256": hashlib.sha256(ledger_gz).hexdigest(),
                    },
                )
            case "/api/practice/downloads/records":
                return httpx.Response(
                    200, content=b"PK\x03\x04", headers={"X-Content-SHA256": "0" * 64},
                )
            case "/api/leak/downloads/records":
                return httpx.Response(500, text="boom top-secret-bearer-token")
            case "/api/practice/pbc" if request.url.host == "example.test":
                return httpx.Response(307, headers={"Location": "https://evil.example/steal"})
            case "/api/downgrade/pbc":
                return httpx.Response(307, headers={"Location": "http://example.test/api/downgrade/pbc"})
            case "/api/same/pbc":
                return httpx.Response(307, headers={"Location": "/api/same/pbc-final"})
            case "/api/same/pbc-final":
                return httpx.Response(
                    200,
                    json={"status": "ready", "resolved_scope": {"transaction_ids": ["GJ-1"]},
                          "documents": [], "unavailable": []},
                )
            case _:
                return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://example.test",
        bearer_token="top-secret-bearer-token",
        transport=httpx.MockTransport(handler),
    )

    assert adapter.download_dataset_archive("practice", "ledger.csv") == b"Entry number,Line\nGJ-1,1\n"
    assert seen_requests[0].headers["Authorization"] == "Bearer top-secret-bearer-token"
    with pytest.raises(ValueError, match="artifact"):
        adapter.download_dataset_archive("practice", "../etc/passwd")
    with pytest.raises(RuntimeError, match="Checksum mismatch"):
        adapter.download_dataset_archive("practice", "records.zip")
    with pytest.raises(RuntimeError) as exc_info:
        adapter.download_dataset_archive("leak", "records.zip")
    assert "top-secret-bearer-token" not in str(exc_info.value)

    sent_urls.clear()
    with pytest.raises(GatewayError, match="redirect"):
        adapter.request_pbc("practice", ["GJ-1"], idempotency_key="k1")
    assert all("evil.example" not in u for u in sent_urls)

    sent_urls.clear()
    with pytest.raises(GatewayError, match="redirect"):
        adapter.request_pbc("downgrade", ["GJ-1"], idempotency_key="k2")
    assert all(not u.startswith("http://") for u in sent_urls)

    sent_urls.clear()
    assert adapter.request_pbc("same", ["GJ-1"], idempotency_key="k3")["status"] == "ready"
    assert len(sent_urls) == 2


def test_ledger_memo_parsing_handles_deposit_and_duplicate_pymt_formats() -> None:
    assert extract_memo_entities("General", "Deposit - Acme Inc inv INV-1")[0] == "Acme Inc"
    assert extract_memo_entities("Accounts Payable", "Acme Inc duplicate pymt inv INV-1")[0] == "Acme Inc"
    assert extract_memo_entities("Sales", "Acme Inc inv INV-1")[0] == "Acme Inc"
