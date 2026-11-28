# Cortea Investigation CLI (`app/`)

Pure-Python PostgreSQL investigation CLI operated by the **Chat Agent** (`Abaidullah889`) and **Discovery Agent** (`AmitSharmamad`), backed by the deep `InvestigationEngine` module.

## Four-Stage Live-Adaptable Architecture

1. **Stage 1 — Ingest (`--ingest` / `ingest`, `sanity`):** Bulk-loads `data/<dataset>/ledger.csv` and `data/<dataset>/records/` into an isolated PostgreSQL schema via `COPY ... FROM STDIN`, creating dynamic `rec_*` tables and full-text `company_documents`.
2. **Stage 2 — Static Rules (`detect`, `findings`):** Runs company-agnostic tie-outs, access/authority checks, and 3-bucket synergy + reversal-discounted scoring parameterized by PostgreSQL `rule_config`.
3. **Stage 3 — Agent Discovery (`schema`, `docs`, `query`, `rules`):** Gives the **Discovery Agent** read-only schema/document/SQL inspection and live **Dynamic Rule** registration in PostgreSQL with zero code changes.
4. **Stage 4 — Blaming, Guarded PBC API & Score Evaluation (`clusters`, `suspects`, `sample`, `pbc`, `dossier`, `accuse`, `eval`):** Enforces 0-duplicate-charge PBC caching, re-attributes blame from **Preparer Traps** onto active **Culprits**, gates **Accusations** by Confidence Tier, and evaluates accuracy vs. **Metered Units**.

## Layout

```text
app/
├── pyproject.toml        # uv project configuration & dependencies (Python 3.12+)
├── src/cortea/
│   ├── cli.py            # Self-discoverable CLI (--help, --ingest, --json)
│   ├── config.py         # AppConfig & root .env loader (BEARER_TOKEN / CORTEA_TOKEN + PG*)
│   ├── engine.py         # Deep InvestigationEngine interface (Stages 1–4)
│   ├── models.py         # Public domain dataclasses & enums
│   └── adapters/
│       ├── gateway.py    # AuditClueGateway protocol + HTTP/Fake skeletons
│       └── briefing.py   # LlmBriefingAdapter protocol + Live/Stub skeletons
└── tests/                # Bootstrap & integration tests
```

## Usage (from repository root)

```bash
uv sync --project app
uv run --project app cortea --help
uv run --project app cortea --dataset practice --ingest --json
uv run --project app pytest
uv run --project app ruff check app/src app/tests
```
