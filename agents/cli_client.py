"""Cortea CLI subprocess client and thread-safe metered PBC budget coordinator."""

from __future__ import annotations

import collections
import importlib.util
import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from dotenv import dotenv_values

REPO_ROOT = Path(__file__).resolve().parents[1]


class CorteaCliError(RuntimeError):
    """Raised when an executed cortea CLI command fails."""

    def __init__(
        self,
        command: str,
        error_type: str,
        message: str,
        returncode: int = 1,
    ) -> None:
        self.command = command
        self.error_type = error_type
        self.message = message
        self.returncode = returncode
        super().__init__(f"CLI command '{command}' failed ({error_type}): {message}")


class BudgetExceededError(RuntimeError):
    """Raised when a requested PBC operation exceeds the allocated Metered Unit budget."""


class CorteaCliClient:
    """Client for executing Cortea CLI commands via subprocess JSON envelopes or in-process mock."""

    def __init__(
        self,
        dataset: str,
        env_file: Path | None = None,
        extra_env: Mapping[str, str] | None = None,
        executor: Callable[[Sequence[str]], Mapping[str, Any]] | None = None,
    ) -> None:
        self.dataset = dataset
        self.env_file = env_file
        self.extra_env = dict(extra_env or {})
        if "GEMINI_API_KEY" not in self.extra_env and executor is None:
            target_env = env_file or (Path(".env") if Path(".env").is_file() else REPO_ROOT / ".env")
            if target_env.is_file():
                gkey = (dotenv_values(target_env).get("GEMINI_API_KEY") or "").strip()
                if gkey:
                    self.extra_env["GEMINI_API_KEY"] = gkey
        self.executor = executor

    def call(self, args: Sequence[str]) -> Any:
        """Execute a CLI command and return the unwrapped `data` field from its JSON envelope."""
        if self.executor is not None:
            res = self.executor(args)
            if isinstance(res, Mapping):
                if res.get("ok") is False:
                    err = res.get("error") or {}
                    raise CorteaCliError(
                        command=" ".join(args),
                        error_type=err.get("type", "Error"),
                        message=err.get("message", "Executor returned failure"),
                        returncode=1,
                    )
                return res.get("data", res)
            return res

        use_module = importlib.util.find_spec("cortea") is not None
        base_cmd = [sys.executable, "-m", "cortea"] if use_module else [
            "uv",
            "run",
            "--project",
            str(REPO_ROOT / "app"),
            "cortea",
        ]

        full_cmd = [
            *base_cmd,
            "--dataset",
            self.dataset,
            *(["--env-file", str(self.env_file)] if self.env_file else []),
            *args,
            "--json",
        ]

        env = {**os.environ, **self.extra_env}
        can_retry = not (args and args[0] == "accuse")
        max_attempts = 3 if can_retry else 1
        last_err: CorteaCliError | None = None

        for attempt in range(1, max_attempts + 1):
            try:
                proc = subprocess.run(
                    full_cmd,
                    capture_output=True,
                    text=True,
                    timeout=180,
                    env=env,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise CorteaCliError(
                    command=" ".join(args),
                    error_type="TimeoutExpired",
                    message=f"Command timed out after 180s: {exc}",
                    returncode=-1,
                ) from exc

            stdout = proc.stdout.strip()
            stderr = proc.stderr.strip()

            if proc.returncode != 0:
                err_type = "CommandError"
                err_msg = stderr or stdout or f"Exited with return code {proc.returncode}"
                if stderr:
                    try:
                        payload = json.loads(stderr)
                        if isinstance(payload, dict) and "error" in payload:
                            err_type = payload["error"].get("type", err_type)
                            err_msg = payload["error"].get("message", err_msg)
                    except json.JSONDecodeError:
                        pass
                elif stdout:
                    try:
                        payload = json.loads(stdout)
                        if isinstance(payload, dict) and "error" in payload:
                            err_type = payload["error"].get("type", err_type)
                            err_msg = payload["error"].get("message", err_msg)
                    except json.JSONDecodeError:
                        pass
                last_err = CorteaCliError(
                    command=" ".join(args),
                    error_type=err_type,
                    message=err_msg,
                    returncode=proc.returncode,
                )
                is_transient = err_type == "OperationalError" or any(
                    tok in err_msg.lower()
                    for tok in ("name or service not known", "failed to resolve host", "connection refused", "server closed the connection")
                )
                if is_transient and attempt < max_attempts:
                    time.sleep(float(attempt))
                    continue
                raise last_err
            break

        try:
            payload = json.loads(stdout)
        except json.JSONDecodeError as exc:
            raise CorteaCliError(
                command=" ".join(args),
                error_type="JSONDecodeError",
                message=f"Failed to parse CLI output as JSON: {stdout[:400]}",
                returncode=proc.returncode,
            ) from exc

        if isinstance(payload, dict):
            if payload.get("ok") is False:
                err = payload.get("error") or {}
                raise CorteaCliError(
                    command=" ".join(args),
                    error_type=err.get("type", "Error"),
                    message=err.get("message", "Command returned failure"),
                    returncode=proc.returncode,
                )
            return payload.get("data", payload)
        return payload

    def status(self) -> dict[str, Any]:
        return self.call(["status"])

    def ingest(
        self,
        reset: bool = False,
        remote: bool = False,
        ledger: Path | None = None,
        records: Path | None = None,
    ) -> dict[str, Any]:
        cmd = ["ingest"]
        if reset:
            cmd.append("--reset")
        if remote:
            cmd.append("--remote")
        if ledger:
            cmd.extend(["--ledger", str(ledger)])
        if records:
            cmd.extend(["--records", str(records)])
        return self.call(cmd)

    def sanity(self) -> dict[str, Any]:
        return self.call(["sanity"])

    def detect(self) -> dict[str, Any]:
        return self.call(["detect"])

    def findings(self, severity: str | None = None) -> list[dict[str, Any]]:
        cmd = ["findings"]
        if severity:
            cmd.extend(["--severity", severity])
        return self.call(cmd)

    def schema(self, table: str | None = None) -> Any:
        cmd = ["schema"]
        if table:
            cmd.extend(["--table", table])
        return self.call(cmd)

    def docs_list(self, kind: str | None = None) -> list[dict[str, Any]]:
        cmd = ["docs", "list"]
        if kind:
            cmd.extend(["--kind", kind])
        return self.call(cmd)

    def docs_search(self, query: str, limit: int = 20) -> list[dict[str, Any]]:
        return self.call(["docs", "search", query, "--limit", str(limit)])

    def docs_show(self, doc_path: str) -> dict[str, Any]:
        return self.call(["docs", "show", doc_path])

    def query(self, sql: str, limit: int = 200) -> list[dict[str, Any]]:
        res = self.call(["query", sql, "--limit", str(limit)])
        if isinstance(res, dict) and "rows" in res:
            return res["rows"]
        if isinstance(res, list):
            return res
        return []

    def rules_list(self) -> dict[str, Any]:
        return self.call(["rules", "list"])

    def rules_set_config(self, key: str, value: Any) -> dict[str, Any]:
        val_str = json.dumps(value) if isinstance(value, (dict, list, bool, int, float)) else str(value)
        return self.call(["rules", "set-config", key, val_str])

    def rules_add_sql(
        self,
        code: str,
        bucket: str,
        points: float,
        severity: str,
        sql: str,
        description: str = "",
    ) -> dict[str, Any]:
        return self.call([
            "rules",
            "add-sql",
            "--code",
            code,
            "--bucket",
            bucket,
            "--points",
            str(points),
            "--severity",
            severity,
            "--sql",
            sql,
            "--description",
            description,
        ])

    def rules_disable(self, code: str) -> dict[str, Any]:
        return self.call(["rules", "disable", code])

    def clusters(self) -> list[dict[str, Any]]:
        return self.call(["clusters"])

    def sample(self, max_per_cluster: int = 3) -> dict[str, Any] | list[dict[str, Any]]:
        return self.call(["sample", "--max-per-cluster", str(max_per_cluster)])

    def suspects(self, limit: int = 50) -> list[dict[str, Any]]:
        return self.call(["suspects", "--limit", str(limit)])

    def pbc(self, entry_numbers: Sequence[str], dry_run: bool = False) -> dict[str, Any]:
        cmd = ["pbc", *entry_numbers]
        if dry_run:
            cmd.append("--dry-run")
        return self.call(cmd)

    def usage(self) -> dict[str, Any]:
        return self.call(["usage"])

    def inspect(self, target: str) -> dict[str, Any]:
        return self.call(["inspect", target])

    def dossier_create(self, slug: str, name: str, employee_id: str) -> dict[str, Any]:
        return self.call(["dossier", "create", slug, "--name", name, "--employee-id", employee_id])

    def dossier_update(
        self,
        slug: str,
        state: str | None = None,
        entries: Sequence[str] = (),
        docs: Sequence[str] = (),
        records: Sequence[str] = (),
        reasoning: str | None = None,
    ) -> dict[str, Any]:
        cmd = ["dossier", "update", slug]
        if state:
            cmd.extend(["--state", state])
        for entry in entries:
            cmd.extend(["--entry", entry])
        for doc in docs:
            cmd.extend(["--doc", doc])
        for record in records:
            cmd.extend(["--record", record])
        if reasoning is not None:
            cmd.extend(["--reasoning", reasoning])
        return self.call(cmd)

    def dossier_exonerate(self, slug: str, actor_id: str, reason: str) -> dict[str, Any]:
        return self.call(["dossier", "exonerate", slug, "--actor-id", actor_id, "--reason", reason])

    def dossier_draft_reasoning(self, slug: str) -> dict[str, Any]:
        return self.call(["dossier", "draft-reasoning", slug])

    def dossier_show(self, slug: str) -> dict[str, Any]:
        return self.call(["dossier", "show", slug])

    def dossier_export(self, slug: str, output: Path | None = None) -> dict[str, Any]:
        cmd = ["dossier", "export", slug]
        if output:
            cmd.extend(["--output", str(output)])
        return self.call(cmd)

    def accuse_submit(self, slug: str, confirm: bool = True) -> dict[str, Any]:
        cmd = ["accuse", "submit", slug]
        if confirm:
            cmd.append("--confirm")
        return self.call(cmd)

    def accuse_list(self) -> list[dict[str, Any]]:
        return self.call(["accuse", "list"])

    def accuse_withdraw(self, accusation_id: str) -> dict[str, Any]:
        return self.call(["accuse", "withdraw", accusation_id])

    def eval_score(self) -> dict[str, Any]:
        return self.call(["eval"])


class BudgetCoordinator:
    """Thread-safe coordinator for tracking and constraining metered PBC units across parallel workers."""

    def __init__(self, max_total_units: int = 25) -> None:
        self.max_total_units = max_total_units
        self.spent_new_units = 0
        self.cluster_spent: dict[str, int] = collections.defaultdict(int)
        self.accused_actor_ids: set[str] = set()
        self._alias_to_canonical: dict[str, str] = {}
        self._canonical_to_aliases: dict[str, set[str]] = collections.defaultdict(set)
        self._lock = threading.Lock()

    def register_staff(self, staff_rows: Sequence[Mapping[str, Any]]) -> None:
        """Register staff person_id / employee_no / name aliases for canonical deduplication."""
        with self._lock:
            for row in staff_rows:
                pid = str(row.get("person_id") or "").strip().lower()
                emp = str(row.get("employee_no") or "").strip().lower()
                name = str(row.get("name") or "").strip().lower()
                canon = pid or emp or name
                if not canon:
                    continue
                for alias in (pid, emp, name):
                    if alias:
                        self._alias_to_canonical[alias] = canon
                        self._canonical_to_aliases[canon].add(alias)

    @property
    def remaining_units(self) -> int:
        with self._lock:
            return max(0, self.max_total_units - self.spent_new_units)

    def _expand_keys(self, actor_id: str, actor_name: str = "") -> set[str]:
        keys: set[str] = set()
        for raw in (actor_id, actor_name):
            cleaned = str(raw or "").strip().lower()
            if not cleaned:
                continue
            keys.add(cleaned)
            canon = self._alias_to_canonical.get(cleaned)
            if canon:
                keys.add(canon)
                keys.update(self._canonical_to_aliases.get(canon, ()))
        return keys

    def is_already_accused(self, actor_id: str, actor_name: str = "") -> bool:
        with self._lock:
            keys = self._expand_keys(actor_id, actor_name)
            return bool(keys & self.accused_actor_ids)

    def mark_accused(self, actor_id: str, actor_name: str = "") -> None:
        with self._lock:
            self.accused_actor_ids.update(self._expand_keys(actor_id, actor_name))

    def try_claim_accusation(self, actor_id: str, actor_name: str = "") -> bool:
        """Atomically reserve an actor for accusation to prevent concurrent duplicate filings."""
        with self._lock:
            keys = self._expand_keys(actor_id, actor_name)
            if keys & self.accused_actor_ids:
                return False
            self.accused_actor_ids.update(keys)
            return True

    def release_accusation(self, actor_id: str, actor_name: str = "") -> None:
        """Release a reserved actor if accusation submission fails or is cancelled."""
        with self._lock:
            self.accused_actor_ids.difference_update(self._expand_keys(actor_id, actor_name))

    def get_cluster_spent(self, cluster_id: str) -> int:
        with self._lock:
            return self.cluster_spent[cluster_id]

    def request_pbc_guarded(
        self,
        cli: CorteaCliClient,
        cluster_id: str,
        entry_numbers: Sequence[str],
        *,
        max_cluster_units: int = 2,
    ) -> dict[str, Any]:
        """Preview unit cost with --dry-run, reserve budget safely, and execute live PBC request."""
        if not entry_numbers:
            return {
                "dry_run": False,
                "requested_entries": [],
                "cached_entries": [],
                "net_new_units": 0,
                "documents": [],
            }

        dry = cli.pbc(entry_numbers, dry_run=True)
        net_new = int(dry.get("net_new_units", 0))

        if net_new == 0:
            return cli.pbc(entry_numbers, dry_run=False)

        with self._lock:
            curr_cluster = self.cluster_spent[cluster_id]
            cluster_allowance = max(0, max_cluster_units - curr_cluster)
            global_allowance = max(0, self.max_total_units - self.spent_new_units)
            allowed_units = min(cluster_allowance, global_allowance)

            if allowed_units <= 0:
                raise BudgetExceededError(
                    f"Budget exceeded for cluster {cluster_id}: cluster_spent={curr_cluster}/{max_cluster_units}, "
                    f"global_spent={self.spent_new_units}/{self.max_total_units}, requested={net_new}"
                )

            entries_to_request = list(entry_numbers)
            if net_new > allowed_units:
                while len(entries_to_request) > 1 and net_new > allowed_units:
                    entries_to_request.pop()
                    test_dry = cli.pbc(entries_to_request, dry_run=True)
                    net_new = int(test_dry.get("net_new_units", 0))

                if net_new > allowed_units or not entries_to_request:
                    raise BudgetExceededError(
                        f"Cannot fit requested entries under remaining allowance {allowed_units} for cluster {cluster_id}"
                    )

            self.spent_new_units += net_new
            self.cluster_spent[cluster_id] += net_new
            reserved = net_new

        try:
            actual = cli.pbc(entries_to_request, dry_run=False)
            actual_net_new = int(actual.get("net_new_units", 0))
        except Exception:
            with self._lock:
                self.spent_new_units -= reserved
                self.cluster_spent[cluster_id] -= reserved
            raise

        if actual_net_new != reserved:
            with self._lock:
                diff = actual_net_new - reserved
                self.spent_new_units += diff
                self.cluster_spent[cluster_id] += diff

        return actual
