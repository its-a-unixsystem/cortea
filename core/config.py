"""Load settings from .env. Never print secret values.

Every other module imports its settings from here, so switching between
local and cloud services only means editing .env.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")


def _bool(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes")


# Cortea Audit Clue API
# Same precedence as app/ (cortea.config.load_config).
CORTEA_TOKEN = os.getenv("BEARER_TOKEN") or os.getenv("CORTEA_TOKEN", "")
CORTEA_BASE_URL = os.getenv("CORTEA_BASE_URL", "https://audit-clue.exe.xyz")
DATASET = os.getenv("DATASET", "practice")  # "practice" or "final"

# Data folders
DATA_DIR = ROOT / "data"
DATASET_DIR = DATA_DIR / DATASET

# ClickHouse (local Docker or ClickHouse Cloud)
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "cortea")
CLICKHOUSE_SECURE = _bool("CLICKHOUSE_SECURE")  # true for ClickHouse Cloud

# AI and partner APIs
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen")
TAVILY_API_KEY = os.getenv("TAVILY_API_KEY", "")
VONAGE_API_KEY = os.getenv("VONAGE_API_KEY", "")
VONAGE_API_SECRET = os.getenv("VONAGE_API_SECRET", "")

_SECRETS = [
    "CORTEA_TOKEN",
    "CLICKHOUSE_PASSWORD",
    "GEMINI_API_KEY",
    "TAVILY_API_KEY",
    "VONAGE_API_KEY",
    "VONAGE_API_SECRET",
]


def check() -> None:
    """Print which settings are present, without showing secret values."""
    print(f"DATASET: {DATASET}  (folder exists: {DATASET_DIR.exists()})")
    print(f"CLICKHOUSE: {CLICKHOUSE_HOST}:{CLICKHOUSE_PORT} secure={CLICKHOUSE_SECURE}")
    for name in _SECRETS:
        print(f"{name}: {'set' if globals()[name] else 'MISSING'}")


if __name__ == "__main__":
    check()
