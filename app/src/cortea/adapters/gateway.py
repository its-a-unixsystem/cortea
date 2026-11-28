"""Audit Clue remote API gateway and offline test adapter."""

from __future__ import annotations

import copy
import gzip
import hashlib
import math
import re
import threading
from collections import deque
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Protocol, runtime_checkable

import httpx

_ACCUSATION_REQUIRED_FIELDS = frozenset({"name", "transaction_ids", "document_ids", "reasoning"})
_ACCUSATION_FIELDS = _ACCUSATION_REQUIRED_FIELDS | {"employee_id"}

# Local artifact name -> server `file_id` under /api/{dataset}/downloads/.
_DATASET_DOWNLOAD_IDS = {"ledger.csv": "ledger", "records.zip": "records"}


class GatewayError(RuntimeError):
    """Base error raised by AuditClueGateway implementations."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code


class PbcTooBroadError(GatewayError):
    """Raised on HTTP 422 `too_broad` PBC responses (free; triggers automatic batch bisection)."""

    def __init__(self, message: str = "PBC request batch is too broad (422 too_broad).") -> None:
        super().__init__(message, status_code=422, error_code="too_broad")


class GatewayRetryableError(GatewayError):
    """Raised on transient HTTP 429/503 responses carrying an optional Retry-After delay."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, error_code="retryable")
        self.retry_after = retry_after


def _validate_dataset_artifact(artifact: str) -> str:
    if artifact not in _DATASET_DOWNLOAD_IDS:
        raise ValueError(
            f"Unsupported dataset artifact {artifact!r}: expected one of "
            f"{sorted(_DATASET_DOWNLOAD_IDS)}."
        )
    return artifact


def _validate_document_id(document_id: str) -> str:
    cleaned = document_id.strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", cleaned) or ".." in cleaned:
        raise ValueError(f"Invalid document_id {document_id!r}.")
    return cleaned


def validate_accusation_id(accusation_id: str) -> str:
    """Validate an accusation_id locally, blocking path traversal and illegal characters."""
    cleaned = accusation_id.strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", cleaned) or ".." in cleaned:
        raise ValueError(f"Invalid accusation_id {accusation_id!r}.")
    return cleaned


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        seconds = float(raw)
        return max(0.0, seconds) if math.isfinite(seconds) else None
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return max(0.0, (dt - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return None


def _is_too_broad_response(response: httpx.Response) -> bool:
    if response.status_code != 422:
        return False
    try:
        payload = response.json()
    except ValueError:
        payload = None
    return isinstance(payload, Mapping) and payload.get("reason") == "too_broad"


@runtime_checkable
class AuditClueGateway(Protocol):
    """External seam for remote Audit Clue endpoints."""

    pbc_batch_size: int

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


def _url_origin(url: httpx.URL) -> tuple[str, str, int | None]:
    scheme = url.scheme.lower()
    host = (url.host or "").lower()
    port = url.port
    if port is None:
        if scheme == "http":
            port = 80
        elif scheme == "https":
            port = 443
    return scheme, host, port


class HttpAuditClueAdapter:
    """Production HTTP adapter for the Audit Clue server."""

    # The published response contains a flat document list without per-entry provenance.
    pbc_batch_size = 1

    def __init__(
        self,
        *,
        base_url: str,
        bearer_token: str | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 120.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._allowed_origin = _url_origin(httpx.URL(self.base_url))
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

    def _validate_request_origin(self, request: httpx.Request) -> None:
        if _url_origin(request.url) != self._allowed_origin:
            raise GatewayError(
                f"Refusing redirect to unapproved origin/scheme: {self._redact(str(request.url))}"
            )

    def _make_client(self) -> httpx.Client:
        return httpx.Client(
            base_url=self.base_url,
            headers=self._headers(),
            transport=self._transport,
            timeout=self._timeout,
            follow_redirects=True,
            event_hooks={"request": [self._validate_request_origin]},
        )

    def request_pbc(
        self,
        dataset: str,
        entry_numbers: Sequence[str],
        *,
        idempotency_key: str,
    ) -> Mapping[str, Any]:
        entries = list(entry_numbers)
        if not entries or len(entries) > 3:
            raise ValueError(
                f"PBC request batch must contain between 1 and 3 entries (got {len(entries)})."
            )
        url_path = f"/api/{dataset}/pbc"
        try:
            with self._make_client() as client:
                response = client.post(
                    url_path,
                    json={"transaction_ids": entries},
                    headers={"Idempotency-Key": idempotency_key},
                )
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error requesting PBC for dataset {dataset!r}: {self._redact(str(exc))}"
            ) from None

        retry_after_header = response.headers.get("Retry-After")
        if response.status_code in {429, 503} or (
            response.status_code == 409 and retry_after_header is not None
        ):
            retry_after = _parse_retry_after(retry_after_header)
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} requesting PBC for dataset {dataset!r}: "
                f"{detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if _is_too_broad_response(response):
            detail = self._redact(response.text).strip()[:300]
            raise PbcTooBroadError(
                f"PBC batch too broad (HTTP 422) for dataset {dataset!r}: {detail}"
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to request PBC for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        try:
            data = response.json()
        except ValueError:
            raise GatewayError(
                f"Invalid JSON response from PBC endpoint for dataset {dataset!r}."
            ) from None
        if not isinstance(data, Mapping):
            raise GatewayError(
                f"Unexpected non-object JSON payload from PBC endpoint for dataset {dataset!r}."
            )
        if data.get("status") == "ready" and isinstance(data.get("documents"), list):
            for document in data["documents"]:
                if not isinstance(document, Mapping):
                    raise GatewayError("Invalid document metadata in PBC response.")
                doc_id = _validate_document_id(str(document.get("document_id", "")))
                if document.get("download_path") != f"/api/{dataset}/documents/{doc_id}":
                    raise GatewayError("Invalid download_path in PBC response.")
        return data

    def download_document(self, dataset: str, document_id: str) -> tuple[bytes, Mapping[str, str]]:
        safe_doc_id = _validate_document_id(document_id)
        url_path = f"/api/{dataset}/documents/{safe_doc_id}"
        try:
            with self._make_client() as client:
                response = client.get(url_path)
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error downloading PBC document {safe_doc_id!r} for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from None

        if response.status_code in {429, 503}:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} downloading document {safe_doc_id!r}: "
                f"{detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to download PBC document {safe_doc_id!r} for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        return response.content, dict(response.headers)

    def download_dataset_archive(self, dataset: str, artifact: str) -> bytes:
        safe_artifact = _validate_dataset_artifact(artifact)
        url_path = f"/api/{dataset}/downloads/{_DATASET_DOWNLOAD_IDS[safe_artifact]}"
        try:
            with self._make_client() as client:
                response = client.get(url_path)
                response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            detail = self._redact(exc.response.text).strip()[:300]
            raise RuntimeError(
                f"Failed to download {safe_artifact} for dataset {dataset!r}: "
                f"HTTP {exc.response.status_code} ({detail})"
            ) from None
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"HTTP error downloading {safe_artifact} for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from None

        content = response.content
        expected_sha = response.headers.get("X-Content-SHA256")
        if expected_sha and hashlib.sha256(content).hexdigest() != expected_sha.strip().lower():
            raise RuntimeError(
                f"Checksum mismatch downloading {safe_artifact} for dataset {dataset!r}."
            )
        # The ledger is served as `ledger.csv.gz` (Content-Type application/gzip).
        if content[:2] == b"\x1f\x8b":
            try:
                content = gzip.decompress(content)
            except (OSError, EOFError) as exc:
                raise RuntimeError(
                    f"Corrupt gzip payload downloading {safe_artifact} for dataset {dataset!r}: "
                    f"{exc}"
                ) from None
        return content

    def get_usage(self, dataset: str) -> Mapping[str, Any]:
        url_path = f"/api/{dataset}/usage"
        try:
            with self._make_client() as client:
                response = client.get(url_path)
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error fetching usage for dataset {dataset!r}: {self._redact(str(exc))}"
            ) from None

        if response.status_code in {429, 503}:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} fetching usage for dataset {dataset!r}: "
                f"{detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to fetch usage for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        try:
            data = response.json()
        except ValueError:
            raise GatewayError(
                f"Invalid JSON response from usage endpoint for dataset {dataset!r}."
            ) from None
        if not isinstance(data, Mapping):
            raise GatewayError(
                f"Unexpected non-object JSON payload from usage endpoint for dataset {dataset!r}."
            )
        return data

    def submit_accusation(self, dataset: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        url_path = f"/api/{dataset}/accuse"
        try:
            with self._make_client() as client:
                response = client.post(url_path, json=dict(payload))
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error submitting accusation for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from None

        if response.status_code in {429, 503}:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} submitting accusation for dataset "
                f"{dataset!r}: {detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to submit accusation for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        try:
            data = response.json()
        except ValueError:
            raise GatewayError(
                f"Invalid JSON response from accusation endpoint for dataset {dataset!r}."
            ) from None
        if not isinstance(data, Mapping):
            raise GatewayError(
                f"Unexpected non-object JSON payload from accusation endpoint for dataset "
                f"{dataset!r}."
            )
        return data

    def list_accusations(self, dataset: str) -> Sequence[Mapping[str, Any]]:
        url_path = f"/api/{dataset}/accuse"
        try:
            with self._make_client() as client:
                response = client.get(url_path)
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error listing accusations for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from None

        if response.status_code in {429, 503}:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} listing accusations for dataset "
                f"{dataset!r}: {detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to list accusations for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        try:
            data = response.json()
        except ValueError:
            raise GatewayError(
                f"Invalid JSON response from accusations list endpoint for dataset {dataset!r}."
            ) from None

        items: Any
        if isinstance(data, list):
            items = data
        elif isinstance(data, Mapping) and isinstance(data.get("accusations"), list):
            items = data["accusations"]
        elif isinstance(data, Mapping) and isinstance(data.get("items"), list):
            items = data["items"]
        else:
            raise GatewayError(
                f"Unexpected JSON payload from accusations list endpoint for dataset {dataset!r}."
            )

        if not all(isinstance(item, Mapping) for item in items):
            raise GatewayError(
                f"Invalid accusation entry in list response for dataset {dataset!r}."
            )
        return list(items)

    def withdraw_accusation(self, dataset: str, accusation_id: str) -> Mapping[str, Any]:
        safe_id = validate_accusation_id(accusation_id)
        url_path = f"/api/{dataset}/accuse/{safe_id}"
        try:
            with self._make_client() as client:
                response = client.delete(url_path)
        except httpx.HTTPError as exc:
            raise GatewayError(
                f"HTTP error withdrawing accusation {safe_id!r} for dataset {dataset!r}: "
                f"{self._redact(str(exc))}"
            ) from None

        if response.status_code in {429, 503}:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            detail = self._redact(response.text).strip()[:300]
            raise GatewayRetryableError(
                f"Transient HTTP {response.status_code} withdrawing accusation {safe_id!r} "
                f"for dataset {dataset!r}: {detail}",
                status_code=response.status_code,
                retry_after=retry_after,
            )
        if response.is_error:
            detail = self._redact(response.text).strip()[:300]
            raise GatewayError(
                f"Failed to withdraw accusation {safe_id!r} for dataset {dataset!r}: "
                f"HTTP {response.status_code} ({detail})",
                status_code=response.status_code,
            )
        if response.status_code == 204 or not response.content.strip():
            return {"accusation_id": safe_id, "status": "withdrawn"}
        try:
            data = response.json()
        except ValueError:
            raise GatewayError(
                f"Invalid JSON response withdrawing accusation {safe_id!r} for dataset {dataset!r}."
            ) from None
        if not isinstance(data, Mapping):
            raise GatewayError(
                f"Unexpected non-object JSON payload withdrawing accusation {safe_id!r} "
                f"for dataset {dataset!r}."
            )
        return data


class FakeAuditClueAdapter:
    """In-memory test adapter for offline verification."""

    pbc_batch_size = 3

    def __init__(
        self,
        *,
        dataset_archives: Mapping[tuple[str, str], bytes] | None = None,
        pbc_grants: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
        pbc_statuses: Mapping[str, str] | None = None,
        documents: Mapping[str, tuple[bytes, Mapping[str, str]] | bytes] | None = None,
        too_broad_batches: Sequence[Sequence[str]] | None = None,
        too_broad_max_batch_size: int | None = None,
        transient_failures: Sequence[tuple[int, float | None]] | None = None,
        units_limit: int | None = None,
        initial_units_used: int = 0,
        accusation_mode: str | None = None,
        practice_culprits: Mapping[str, Sequence[str]] | None = None,
        final_slot_limit: int = 20,
    ) -> None:
        self._lock = threading.Lock()
        self._dataset_archives: dict[tuple[str, str], bytes] = dict(dataset_archives or {})
        self._pbc_grants: dict[str, list[dict[str, Any]]] = {
            k: [dict(d) for d in v] for k, v in (pbc_grants or {}).items()
        }
        self._pbc_statuses: dict[str, str] = dict(pbc_statuses or {})
        self._documents: dict[str, tuple[bytes, dict[str, str]]] = {}
        for doc_id, val in (documents or {}).items():
            if isinstance(val, tuple):
                raw_bytes, raw_headers = val
                self._documents[doc_id] = (raw_bytes, dict(raw_headers))
            else:
                digest = hashlib.sha256(val).hexdigest()
                self._documents[doc_id] = (val, {"X-Content-SHA256": digest})

        self._too_broad_batches: set[frozenset[str]] = {
            frozenset(b) for b in (too_broad_batches or ())
        }
        self._too_broad_max_batch_size = too_broad_max_batch_size
        self._transient_failures: deque[tuple[int, float | None]] = deque(
            transient_failures or ()
        )
        self._units_limit = units_limit
        self._initial_units_used = initial_units_used
        self._units_used_by_dataset: dict[str, int] = {}
        self._idempotency_responses: dict[tuple[str, str], dict[str, Any]] = {}

        if accusation_mode is not None and accusation_mode not in {"practice", "final"}:
            raise ValueError(
                f"Invalid accusation_mode {accusation_mode!r}: expected 'practice' or 'final'."
            )
        self._accusation_mode = accusation_mode
        self._practice_culprits: dict[str, set[str]] | None = (
            {k.strip().lower(): {str(e) for e in v} for k, v in practice_culprits.items()}
            if practice_culprits is not None
            else None
        )
        self._final_slot_limit = max(1, int(final_slot_limit))
        self._accusation_seq = 0
        self._accusations_by_dataset: dict[str, list[dict[str, Any]]] = {}

        self.downloaded_archives: list[tuple[str, str]] = []
        self.pbc_requests: list[dict[str, Any]] = []
        self.downloaded_documents: list[tuple[str, str]] = []
        self.accusation_submissions: list[tuple[str, dict[str, Any]]] = []
        self.accusation_withdrawals: list[tuple[str, str]] = []

    def request_pbc(
        self,
        dataset: str,
        entry_numbers: Sequence[str],
        *,
        idempotency_key: str,
    ) -> Mapping[str, Any]:
        entries = list(entry_numbers)
        if not entries or len(entries) > 3:
            raise ValueError(
                f"PBC request batch must contain between 1 and 3 entries (got {len(entries)})."
            )
        with self._lock:
            if self._transient_failures:
                status_code, retry_after = self._transient_failures.popleft()
                self.pbc_requests.append(
                    {
                        "dataset": dataset,
                        "entry_numbers": list(entries),
                        "idempotency_key": idempotency_key,
                        "outcome": f"http_{status_code}",
                    }
                )
                raise GatewayRetryableError(
                    f"Simulated transient HTTP {status_code} for dataset {dataset!r}",
                    status_code=status_code,
                    retry_after=retry_after,
                )

            if (
                frozenset(entries) in self._too_broad_batches
                or (
                    self._too_broad_max_batch_size is not None
                    and len(entries) > self._too_broad_max_batch_size
                )
            ):
                self.pbc_requests.append(
                    {
                        "dataset": dataset,
                        "entry_numbers": list(entries),
                        "idempotency_key": idempotency_key,
                        "outcome": "too_broad",
                    }
                )
                raise PbcTooBroadError(
                    f"Simulated 422 too_broad for batch {entries!r} in dataset {dataset!r}"
                )

            cache_key = (dataset, idempotency_key)
            if cache_key in self._idempotency_responses:
                self.pbc_requests.append(
                    {
                        "dataset": dataset,
                        "entry_numbers": list(entries),
                        "idempotency_key": idempotency_key,
                        "outcome": "idempotent_replay",
                    }
                )
                return copy.deepcopy(self._idempotency_responses[cache_key])

            results: list[dict[str, Any]] = []
            for entry_no in entries:
                granted = self._pbc_grants.get(entry_no, [])
                if granted:
                    status = self._pbc_statuses.get(entry_no, "granted")
                else:
                    status = self._pbc_statuses.get(entry_no, "no_evidence")
                results.append(
                    {
                        "entry_number": entry_no,
                        "status": status,
                        "documents": [dict(d) for d in granted],
                    }
                )

            current_used = self._units_used_by_dataset.get(dataset, self._initial_units_used)
            self._units_used_by_dataset[dataset] = current_used + len(entries)

            payload: dict[str, Any] = {
                "dataset": dataset,
                "entries": results,
                "units_charged": len(entries),
            }
            self._idempotency_responses[cache_key] = payload
            self.pbc_requests.append(
                {
                    "dataset": dataset,
                    "entry_numbers": list(entries),
                    "idempotency_key": idempotency_key,
                    "outcome": "ok",
                }
            )
            return copy.deepcopy(payload)

    def download_document(self, dataset: str, document_id: str) -> tuple[bytes, Mapping[str, str]]:
        with self._lock:
            if document_id not in self._documents:
                raise GatewayError(
                    f"No fake document registered for document_id={document_id!r}",
                    status_code=404,
                )
            content, headers = self._documents[document_id]
            self.downloaded_documents.append((dataset, document_id))
            return content, dict(headers)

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
        with self._lock:
            used = self._units_used_by_dataset.get(dataset, self._initial_units_used)
            return {
                "dataset": dataset,
                "units_used": used,
                "units_limit": self._units_limit,
            }

    def _raise_transient_failure(self, action: str, dataset: str) -> None:
        if self._transient_failures:
            status_code, retry_after = self._transient_failures.popleft()
            raise GatewayRetryableError(
                f"Simulated transient HTTP {status_code} {action} for dataset {dataset!r}",
                status_code=status_code,
                retry_after=retry_after,
            )

    def _resolve_accusation_mode(self, dataset: str) -> str:
        if self._accusation_mode is not None:
            return self._accusation_mode
        if dataset == "final" or "final" in dataset.lower():
            return "final"
        return "practice"

    def submit_accusation(self, dataset: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        with self._lock:
            self._raise_transient_failure("submitting accusation", dataset)
            mode = self._resolve_accusation_mode(dataset)
            payload_copy = copy.deepcopy(dict(payload))
            self.accusation_submissions.append((dataset, payload_copy))
            unknown = sorted(set(payload_copy) - _ACCUSATION_FIELDS)
            missing = sorted(_ACCUSATION_REQUIRED_FIELDS - set(payload_copy))
            if unknown or missing:
                raise GatewayError(
                    f"Invalid accusation body for dataset {dataset!r}: "
                    f"unknown={unknown} missing={missing}",
                    status_code=400,
                    error_code="bad_body",
                )

            name = str(payload_copy["name"])
            employee_id = str(payload_copy.get("employee_id", ""))
            transaction_ids = [str(e) for e in payload_copy["transaction_ids"]]
            document_ids = [str(d) for d in payload_copy["document_ids"]]
            reasoning = str(payload_copy["reasoning"])
            records = self._accusations_by_dataset.setdefault(dataset, [])

            if mode == "final":
                standing_count = sum(1 for r in records if r.get("status") == "standing")
                if standing_count >= self._final_slot_limit:
                    raise GatewayError(
                        f"Standing accusation slot limit ({self._final_slot_limit}) reached "
                        f"for dataset {dataset!r}.",
                        status_code=409,
                        error_code="slot_limit_reached",
                    )
                self._accusation_seq += 1
                acc_id = f"acc-{self._accusation_seq:04d}"
                remaining = self._final_slot_limit - (standing_count + 1)
                record: dict[str, Any] = {
                    "accusation_id": acc_id,
                    "id": acc_id,
                    "dataset": dataset,
                    "mode": "final",
                    "name": name,
                    "employee_id": employee_id,
                    "transaction_ids": transaction_ids,
                    "document_ids": document_ids,
                    "reasoning": reasoning,
                    "status": "standing",
                    "correct": None,
                    "remaining": remaining,
                }
                records.append(record)
                return copy.deepcopy(record)

            self._accusation_seq += 1
            acc_id = f"acc-{self._accusation_seq:04d}"
            entries_cited = len(transaction_ids)
            if self._practice_culprits is None:
                correct = True
                entries_matched = entries_cited
            else:
                culprit_entries = self._practice_culprits.get(
                    employee_id.strip().lower()
                ) or self._practice_culprits.get(name.strip().lower())
                if culprit_entries is not None:
                    correct = True
                    entries_matched = sum(1 for e in transaction_ids if e in culprit_entries)
                else:
                    correct = False
                    entries_matched = 0

            record = {
                "accusation_id": acc_id,
                "id": acc_id,
                "dataset": dataset,
                "mode": "practice",
                "name": name,
                "employee_id": employee_id,
                "transaction_ids": transaction_ids,
                "document_ids": document_ids,
                "reasoning": reasoning,
                "status": "correct" if correct else "incorrect",
                "correct": correct,
                "entries_matched": entries_matched,
                "entries_cited": entries_cited,
            }
            records.append(record)
            return copy.deepcopy(record)

    def list_accusations(self, dataset: str) -> Sequence[Mapping[str, Any]]:
        with self._lock:
            self._raise_transient_failure("listing accusations", dataset)
            mode = self._resolve_accusation_mode(dataset)
            records = self._accusations_by_dataset.get(dataset, [])
            if mode == "final":
                return [copy.deepcopy(r) for r in records if r.get("status") != "withdrawn"]
            return [copy.deepcopy(r) for r in records]

    def withdraw_accusation(self, dataset: str, accusation_id: str) -> Mapping[str, Any]:
        safe_id = validate_accusation_id(accusation_id)
        with self._lock:
            self._raise_transient_failure("withdrawing accusation", dataset)
            mode = self._resolve_accusation_mode(dataset)
            if mode == "practice":
                raise GatewayError(
                    f"Accusation withdrawal is not supported in practice mode for dataset "
                    f"{dataset!r}.",
                    status_code=400,
                    error_code="withdrawal_not_supported",
                )
            records = self._accusations_by_dataset.get(dataset, [])
            target = next((r for r in records if r.get("accusation_id") == safe_id), None)
            if target is None:
                raise GatewayError(
                    f"Accusation {safe_id!r} not found in dataset {dataset!r}.",
                    status_code=404,
                    error_code="not_found",
                )
            if target.get("status") == "withdrawn":
                raise GatewayError(
                    f"Accusation {safe_id!r} is already withdrawn in dataset {dataset!r}.",
                    status_code=409,
                    error_code="already_withdrawn",
                )
            target["status"] = "withdrawn"
            self.accusation_withdrawals.append((dataset, safe_id))
            return {"withdrawn": True}
