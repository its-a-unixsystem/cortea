"""Audit Clue remote API gateway seam and adapter skeletons."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

import httpx

_ALLOWED_DATASET_ARTIFACTS = frozenset({"ledger.csv", "records.zip"})


def _validate_dataset_artifact(artifact: str) -> str:
    if artifact not in _ALLOWED_DATASET_ARTIFACTS:
        raise ValueError(
            f"Unsupported dataset artifact {artifact!r}: expected one of "
            f"{sorted(_ALLOWED_DATASET_ARTIFACTS)}."
        )
    return artifact


@runtime_checkable
class AuditClueGateway(Protocol):
    """External seam for remote Audit Clue endpoints."""

    def request_pbc(
        self,
        dataset: str,
        entry_numbers: Sequence[str],
        *,
        idempotency_key: str,
    ) -> Mapping[str, Any]:
        """Request metered PBC supporting documents for up to 3 journal entry numbers."""
        ...

    def download_document(self, dataset: str, document_id: str) -> tuple[bytes, Mapping[str, str]]:
        """Download a granted PBC document binary and its HTTP headers."""
        ...

    def download_dataset_archive(self, dataset: str, artifact: str) -> bytes:
        """Download free dataset artifacts (`ledger.csv` or `records.zip`)."""
        ...

    def get_usage(self, dataset: str) -> Mapping[str, Any]:
        """Fetch current metered unit usage for the dataset."""
        ...

    def submit_accusation(self, dataset: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        """Submit a formal accusation payload."""
        ...

    def list_accusations(self, dataset: str) -> Sequence[Mapping[str, Any]]:
        """List standing accusations."""
        ...

    def withdraw_accusation(self, dataset: str, accusation_id: str) -> Mapping[str, Any]:
        """Withdraw a standing accusation in final mode."""
        ...


class HttpAuditClueAdapter:
    """Production HTTP adapter for the Audit Clue server."""

    def __init__(
        self,
        *,
        base_url: str,
        bearer_token: str | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 120.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._bearer_token = bearer_token
        self._transport = transport
        self._timeout = timeout

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self._bearer_token:
            headers["Authorization"] = f"Bearer {self._bearer_token}"
        return headers

    def _redact(self, message: str) -> str:
        if self._bearer_token:
            return message.replace(self._bearer_token, "***REDACTED***")
        return message

    def _make_client(self) -> httpx.Client:
        return httpx.Client(
            base_url=self.base_url,
            headers=self._headers(),
            transport=self._transport,
            timeout=self._timeout,
            follow_redirects=True,
        )

    def request_pbc(
        self,
        dataset: str,
        entry_numbers: Sequence[str],
        *,
        idempotency_key: str,
    ) -> Mapping[str, Any]:
        raise NotImplementedError("HttpAuditClueAdapter.request_pbc is not implemented yet.")

    def download_document(self, dataset: str, document_id: str) -> tuple[bytes, Mapping[str, str]]:
        raise NotImplementedError("HttpAuditClueAdapter.download_document is not implemented yet.")

    def download_dataset_archive(self, dataset: str, artifact: str) -> bytes:
        safe_artifact = _validate_dataset_artifact(artifact)
        url_path = f"/api/{dataset}/{safe_artifact}"
        try:
            with self._make_client() as client:
                response = client.get(url_path)
                response.raise_for_status()
                return response.content
        except httpx.HTTPStatusError as exc:
            detail = self._redact(exc.response.text[:300].strip())
            raise RuntimeError(
                f"Failed to download {safe_artifact} for dataset {dataset!r}: "
                f"HTTP {exc.response.status_code} ({detail})"
            ) from exc
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"HTTP error downloading {safe_artifact} for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from exc

    def get_usage(self, dataset: str) -> Mapping[str, Any]:
        raise NotImplementedError("HttpAuditClueAdapter.get_usage is not implemented yet.")

    def submit_accusation(self, dataset: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        raise NotImplementedError("HttpAuditClueAdapter.submit_accusation is not implemented yet.")

    def list_accusations(self, dataset: str) -> Sequence[Mapping[str, Any]]:
        raise NotImplementedError("HttpAuditClueAdapter.list_accusations is not implemented yet.")

    def withdraw_accusation(self, dataset: str, accusation_id: str) -> Mapping[str, Any]:
        raise NotImplementedError(
            "HttpAuditClueAdapter.withdraw_accusation is not implemented yet."
        )


class FakeAuditClueAdapter:
    """In-memory test adapter for offline verification."""

    def __init__(
        self,
        *,
        dataset_archives: Mapping[tuple[str, str], bytes] | None = None,
    ) -> None:
        self._dataset_archives: dict[tuple[str, str], bytes] = dict(dataset_archives or {})
        self.downloaded_archives: list[tuple[str, str]] = []

    def request_pbc(
        self,
        dataset: str,
        entry_numbers: Sequence[str],
        *,
        idempotency_key: str,
    ) -> Mapping[str, Any]:
        raise NotImplementedError("FakeAuditClueAdapter.request_pbc is not implemented yet.")

    def download_document(self, dataset: str, document_id: str) -> tuple[bytes, Mapping[str, str]]:
        raise NotImplementedError("FakeAuditClueAdapter.download_document is not implemented yet.")

    def download_dataset_archive(self, dataset: str, artifact: str) -> bytes:
        safe_artifact = _validate_dataset_artifact(artifact)
        key = (dataset, safe_artifact)
        if key not in self._dataset_archives:
            raise FileNotFoundError(
                f"No fake archive registered for dataset={dataset!r}, artifact={safe_artifact!r}"
            )
        self.downloaded_archives.append(key)
        return self._dataset_archives[key]

    def get_usage(self, dataset: str) -> Mapping[str, Any]:
        raise NotImplementedError("FakeAuditClueAdapter.get_usage is not implemented yet.")

    def submit_accusation(self, dataset: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        raise NotImplementedError("FakeAuditClueAdapter.submit_accusation is not implemented yet.")

    def list_accusations(self, dataset: str) -> Sequence[Mapping[str, Any]]:
        raise NotImplementedError("FakeAuditClueAdapter.list_accusations is not implemented yet.")

    def withdraw_accusation(self, dataset: str, accusation_id: str) -> Mapping[str, Any]:
        raise NotImplementedError(
            "FakeAuditClueAdapter.withdraw_accusation is not implemented yet."
        )
