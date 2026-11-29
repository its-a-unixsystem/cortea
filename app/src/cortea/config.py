"""Configuration structures and .env loader for the Audit Clue Investigation CLI."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlsplit

from dotenv import dotenv_values

REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True, slots=True)
class AppConfig:
    """Runtime configuration for a single dataset session."""

    dataset: str = "practice"
    database_url: str | None = field(default=None, repr=False)
    pghost: str | None = None
    pgport: int | None = None
    pguser: str | None = None
    pgpassword: str | None = field(default=None, repr=False)
    pgdatabase: str | None = None
    bearer_token: str | None = field(default=None, repr=False)
    base_url: str = "https://audit-clue.exe.xyz"
    gemini_api_key: str | None = field(default=None, repr=False)
    gemini_model: str = "gemini-4-hydrogen"
    ocr_gemini_model: str = "gemini-4-hydrogen"
    vault_dir: Path = Path("data/documents")
    ledger_path: Path | None = None
    records_dir: Path | None = None

    def __post_init__(self) -> None:
        if self.ledger_path is None:
            object.__setattr__(self, "ledger_path", Path(f"data/{self.dataset}/ledger.csv"))
        if self.records_dir is None:
            object.__setattr__(self, "records_dir", Path(f"data/{self.dataset}/records"))

    def redact_secrets(self, text: str) -> str:
        """Mask any configured secret values appearing in an output or error string."""
        redacted = text
        secrets: list[str] = []
        for secret in (self.bearer_token, self.pgpassword, self.database_url, self.gemini_api_key):
            if secret:
                secrets.append(secret)
        if self.database_url:
            try:
                parsed = urlsplit(self.database_url)
                password = parsed.password
            except ValueError:
                password = None
            if password:
                secrets.append(password)
                decoded = unquote(password)
                if decoded != password:
                    secrets.append(decoded)
        for secret in sorted(set(secrets), key=len, reverse=True):
            redacted = redacted.replace(secret, "***REDACTED***")
        return redacted


def load_config(env_file: Path | None = None, *, dataset: str | None = None) -> AppConfig:
    """Load configuration from root `.env` and environment variables without leaking secrets.

    Supports both `BEARER_TOKEN` and `CORTEA_TOKEN` as well as `DATABASE_URL` or `PG*` vars.
    """
    if env_file is not None:
        target_env = env_file
    elif Path(".env").is_file():
        target_env = Path(".env")
    else:
        target_env = REPO_ROOT / ".env"

    file_values = dotenv_values(target_env) if target_env.is_file() else {}

    def _get(key: str) -> str | None:
        env_val = os.environ.get(key)
        if env_val is not None and env_val.strip() != "":
            return env_val.strip()
        raw_val = file_values.get(key)
        if raw_val is not None and raw_val.strip() != "":
            return raw_val.strip()
        return None

    resolved_dataset = dataset or _get("DATASET") or "practice"
    bearer_token = _get("BEARER_TOKEN") or _get("CORTEA_TOKEN")
    base_url = _get("CORTEA_BASE_URL") or "https://audit-clue.exe.xyz"
    pgport_str = _get("PGPORT")
    pgport = int(pgport_str) if pgport_str is not None else None

    data_root = Path("data") if Path("data").is_dir() else REPO_ROOT / "data"
    ledger_path = data_root / resolved_dataset / "ledger.csv"
    records_dir = data_root / resolved_dataset / "records"
    vault_dir = data_root / "documents"

    return AppConfig(
        dataset=resolved_dataset,
        database_url=_get("DATABASE_URL"),
        pghost=_get("PGHOST"),
        pgport=pgport,
        pguser=_get("PGUSER"),
        pgpassword=_get("PGPASSWORD"),
        pgdatabase=_get("PGDATABASE"),
        bearer_token=bearer_token,
        base_url=base_url,
        gemini_api_key=_get("GEMINI_API_KEY"),
        gemini_model=_get("GEMINI_MODEL") or "gemini-4-hydrogen",
        ocr_gemini_model=_get("OCR_GEMINI_MODEL") or "gemini-4-hydrogen",
        vault_dir=vault_dir,
        ledger_path=ledger_path,
        records_dir=records_dir,
    )
