"""Offline unit tests for Ticket 10 accusation HTTP gateway contracts and security."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from cortea.adapters.gateway import (
    GatewayError,
    GatewayRetryableError,
    HttpAuditClueAdapter,
)


def test_http_adapter_accusations_submit_list_withdraw_and_security() -> None:
    secret_token = "super-secret-bearer-xyz"
    seen_requests: list[tuple[str, str, dict[str, Any] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == f"Bearer {secret_token}"
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        seen_requests.append((request.method, request.url.path, body))

        if request.method == "POST" and request.url.path == "/api/practice/accuse":
            return httpx.Response(
                200,
                json={
                    "accusation_id": "acc-100",
                    "name": body["name"],
                    "employee_id": body["employee_id"],
                    "correct": True,
                    "entries_matched": 2,
                    "entries_cited": len(body["entry_numbers"]),
                },
            )
        if request.method == "GET" and request.url.path == "/api/practice/accusations":
            return httpx.Response(
                200,
                json={
                    "accusations": [
                        {
                            "accusation_id": "acc-100",
                            "name": "Victor Culprit",
                            "employee_id": "p-00004",
                            "correct": True,
                            "entries_matched": 2,
                            "entries_cited": 2,
                        }
                    ]
                },
            )
        if request.method == "GET" and request.url.path == "/api/final/accusations":
            return httpx.Response(
                200,
                json=[
                    {
                        "accusation_id": "acc-200",
                        "name": "Victor Culprit",
                        "employee_id": "p-00004",
                        "status": "standing",
                        "correct": None,
                        "remaining": 19,
                    }
                ],
            )
        if request.method == "DELETE" and request.url.path == "/api/final/accusations/acc-200":
            return httpx.Response(204)
        if request.method == "DELETE" and request.url.path == "/api/final/accusations/acc-201":
            return httpx.Response(
                200,
                json={"accusation_id": "acc-201", "status": "withdrawn", "remaining": 20},
            )
        if request.method == "POST" and request.url.path == "/api/final/accuse":
            return httpx.Response(
                429,
                headers={"Retry-After": "3"},
                text=f"rate limited token={secret_token}",
            )
        if request.method == "GET" and request.url.path == "/api/leak/accusations":
            return httpx.Response(
                500,
                text=f"server exploded with {secret_token}",
            )
        if request.method == "POST" and request.url.path == "/api/redir/accuse":
            return httpx.Response(
                302,
                headers={"Location": f"https://evil.attacker.test/steal?t={secret_token}"},
            )
        return httpx.Response(404, text="not found")

    adapter = HttpAuditClueAdapter(
        base_url="https://audit-clue.test",
        bearer_token=secret_token,
        transport=httpx.MockTransport(handler),
    )

    submit_resp = adapter.submit_accusation(
        "practice",
        {
            "name": "Victor Culprit",
            "employee_id": "p-00004",
            "entry_numbers": ["GJ-2025-0000005", "GJ-2025-0000006"],
            "document_ids": ["doc-1"],
            "reasoning": "X" * 60,
        },
    )
    assert submit_resp["accusation_id"] == "acc-100"
    assert submit_resp["correct"] is True
    assert submit_resp["entries_matched"] == 2

    # List handles both envelope object {"accusations": [...]} and raw JSON array [...]
    listed_practice = adapter.list_accusations("practice")
    assert len(listed_practice) == 1
    assert listed_practice[0]["accusation_id"] == "acc-100"

    listed_final = adapter.list_accusations("final")
    assert len(listed_final) == 1
    assert listed_final[0]["accusation_id"] == "acc-200"

    # Withdraw handles both 204 No Content and 200 JSON payload
    withdrawn_204 = adapter.withdraw_accusation("final", "acc-200")
    assert withdrawn_204["accusation_id"] == "acc-200"
    assert withdrawn_204["status"] == "withdrawn"

    withdrawn_200 = adapter.withdraw_accusation("final", "acc-201")
    assert withdrawn_200["remaining"] == 20

    # Path traversal on accusation_id rejected locally before HTTP call
    calls_before = len(seen_requests)
    for bad_id in ("", "   ", "../acc-1", "a/b", "acc..1", "acc 1"):
        with pytest.raises(ValueError, match="Invalid accusation_id"):
            adapter.withdraw_accusation("final", bad_id)
    assert len(seen_requests) == calls_before

    # Retryable 429 redacts secret and parses Retry-After
    with pytest.raises(GatewayRetryableError) as retry_exc:
        adapter.submit_accusation("final", {"name": "Victor Culprit"})
    assert retry_exc.value.status_code == 429
    assert retry_exc.value.retry_after == 3.0
    assert secret_token not in str(retry_exc.value)
    assert "***REDACTED***" in str(retry_exc.value)

    # 500 error redacts secret
    with pytest.raises(GatewayError) as err_exc:
        adapter.list_accusations("leak")
    assert err_exc.value.status_code == 500
    assert secret_token not in str(err_exc.value)
    assert "***REDACTED***" in str(err_exc.value)

    # Cross-origin redirect blocked and secret redacted
    with pytest.raises(GatewayError, match="unapproved origin") as redir_exc:
        adapter.submit_accusation("redir", {"name": "Victor Culprit"})
    assert secret_token not in str(redir_exc.value)
