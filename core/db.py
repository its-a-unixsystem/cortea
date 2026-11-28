"""ClickHouse connection and small helpers used by the rest of the app.

Works with local Docker (CLICKHOUSE_SECURE=false, port 8123) and
ClickHouse Cloud (CLICKHOUSE_SECURE=true, port 8443). Settings come from .env.
"""
import clickhouse_connect
import pandas as pd

from core import config

_client = None


def get_client(database: str | None = None):
    """Return a cached ClickHouse client. Creates the project database on first use."""
    global _client
    if _client is None:
        admin = clickhouse_connect.get_client(
            host=config.CLICKHOUSE_HOST,
            port=config.CLICKHOUSE_PORT,
            username=config.CLICKHOUSE_USER,
            password=config.CLICKHOUSE_PASSWORD,
            secure=config.CLICKHOUSE_SECURE,
            connect_timeout=20,
        )
        admin.command(f"CREATE DATABASE IF NOT EXISTS {config.CLICKHOUSE_DB}")
        admin.close()
        _client = clickhouse_connect.get_client(
            host=config.CLICKHOUSE_HOST,
            port=config.CLICKHOUSE_PORT,
            username=config.CLICKHOUSE_USER,
            password=config.CLICKHOUSE_PASSWORD,
            secure=config.CLICKHOUSE_SECURE,
            database=database or config.CLICKHOUSE_DB,
            connect_timeout=20,
        )
    return _client


def command(sql: str, parameters: dict | None = None):
    """Run a statement that returns no rows (CREATE, DROP, INSERT ... SELECT)."""
    return get_client().command(sql, parameters=parameters)


def query_df(sql: str, parameters: dict | None = None) -> pd.DataFrame:
    """Run a SELECT and return the result as a pandas DataFrame."""
    return get_client().query_df(sql, parameters=parameters)


def insert_df(table: str, df: pd.DataFrame, batch_size: int = 50_000) -> int:
    """Insert a DataFrame in batches (fast even on slow Wi-Fi). Returns rows inserted."""
    client = get_client()
    for start in range(0, len(df), batch_size):
        client.insert_df(table, df.iloc[start : start + batch_size])
    return len(df)


def list_tables() -> list[str]:
    """Names of all tables in the project database."""
    return [r[0] for r in get_client().query("SHOW TABLES").result_rows]


if __name__ == "__main__":
    client = get_client()
    version = client.query("SELECT version()").result_rows[0][0]
    print(f"Connected to ClickHouse {version} at {config.CLICKHOUSE_HOST}")
    print(f"Database '{config.CLICKHOUSE_DB}' tables: {list_tables() or 'none yet'}")
