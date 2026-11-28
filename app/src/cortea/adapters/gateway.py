"""Audit Clue remote API gateway seam and adapter skeletons."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable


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
    """Production HTTP adapter skeleton for the Audit Clue server."""

    def __init__(self, *, base_url: str, bearer_token: str | None = None) -> None:
        self.base_url = base_url
        self._bearer_token = bearer_token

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
        raise NotImplementedError(
            "HttpAuditClueAdapter.download_dataset_archive is not implemented yet."
        )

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
    """In-memory test adapter skeleton for offline verification."""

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
        raise NotImplementedError(
            "FakeAuditClueAdapter.download_dataset_archive is not implemented yet."
        )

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
