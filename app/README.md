# Cortea Investigation CLI (`app/`)

Pure-Python PostgreSQL investigation CLI operated by the **Chat Agent** (`Abaidullah889`) and **Discovery Agent** (`AmitSharmamad`), backed by the deep `InvestigationEngine` module.

## Four-Stage Live-Adaptable Architecture

1. **Stage 1 — Ingest (`--ingest` / `ingest`, `sanity`):** Bulk-loads `data/<dataset>/ledger.csv` and `data/<dataset>/records/` into an isolated PostgreSQL schema via `COPY ... FROM STDIN`, creating dynamic `rec_*` tables and full-text `company_documents`.
2. **Stage 2 — Static Rules (`detect`, `findings`):** Runs offline access, approval, Counterparty, and ledger tie-out checks using PostgreSQL `rule_config`.
3. **Stage 3 — Agent Discovery (`schema`, `docs`, `query`, `rules`):** Gives the **Discovery Agent** read-only schema/document/SQL inspection and live **Dynamic Rule** registration in PostgreSQL with zero code changes.
4. **Stage 4 — Blaming, Guarded PBC API & Score Evaluation (`clusters`, `suspects`, `sample`, `pbc`, `dossier`, `accuse`, `eval`):** Enforces 0-duplicate-charge PBC caching, re-attributes blame from **Preparer Traps** onto active **Culprits**, gates **Accusations** by Confidence Tier, and evaluates accuracy vs. **Metered Units**.

## Layout

```text
app/
├── pyproject.toml         # uv project configuration & dependencies (Python 3.12+)
├── src/cortea/
│   ├── cli.py             # Self-discoverable CLI (--help, --ingest, --json, rules run)
│   ├── config.py          # AppConfig & root .env loader (BEARER_TOKEN / CORTEA_TOKEN + PG*)
│   ├── db.py              # Isolated per-dataset PostgreSQL schema, durable reset & chunked COPY
│   ├── engine.py          # Deep InvestigationEngine interface (Stages 1–4)
│   ├── models.py          # Public domain dataclasses & enums
│   ├── ledger.py          # Stage 1 ledger COPY ingest, SQL aggregation & sanity checks
│   ├── records.py         # Stage 1 dynamic rec_* CSV loader, HTML/PDF/other docs & master normalization
│   ├── discovery.py       # Stage 3 Discovery Agent schema, doc search & read-only SQL queries
│   ├── static_rules.py    # Stage 2 rule runner, findings snapshot & rule_config seeding
│   ├── static_controls.py # Stage 2 governance, SoD, DoA, delegation, access & counterparty rules
│   ├── reconcilers.py     # Stage 2 Trial Balance, schedule & opening subledger tie-outs
│   ├── scoring.py         # Stage 2/4 3-bucket risk scoring, synergy & resolution discounting
│   ├── clustering.py      # Stage 4 Actor roll-up, Preparer-Trap guard, clustering & sampling
│   ├── dynamic_rules.py   # Stage 3 live rule_config overrides & read-only SQL Dynamic Rules
│   ├── pbc.py             # Stage 4 deduplicated PBC vault & document text/table extraction
│   ├── pbc_protocol.py    # Cross-process rate-limit & concurrency guardrails for PBC API
│   ├── attribution.py     # Stage 4 PBC actor extraction, re-attribution & Confidence Tiers
│   ├── inspection.py      # Stage 4 universal inspect view (actor, counterparty, entry, cluster, doc)
│   ├── dossiers.py        # Stage 4 Case Dossier CRUD, 3-gate blaming & Markdown export
│   ├── accusations.py     # Stage 4 Accusation pre-validation, submit, withdraw & score eval
│   └── adapters/
│       ├── gateway.py     # Audit Clue protocol, HTTP adapter, and offline fake
│       └── briefing.py    # LlmBriefingAdapter protocol + Live (Gemini, if GEMINI_API_KEY)/Stub drafters
└── tests/                 # Bootstrap & PostgreSQL integration tests (Tickets 01–10)
```

## PostgreSQL Schema (per Dataset)

Running `cortea --dataset <practice|final> --ingest --json` creates an isolated schema named after the dataset with:

| Group | Tables |
| --- | --- |
| Core ledger | `journal_lines`, `journal_entries`, `ledger_ingest_meta` |
| Dynamic Company Records | `record_meta`, `rec_<kind>_<slug>` (one per CSV in `records/index.csv`) |
| Full-text Company Documents | `company_documents` (`kv_json`, `tables_json`, `raw_text`, `search_tsv` + `GIN`) |
| Canonical master data | `accounts` (with semantic `archetype`), `staff`, `suppliers`, `customers`, `authority_limits`, `access_rights`, `delegations`, `disclosures`, `trial_balance_lines`, `opening_items` |
| Detection, scoring & clustering | `rule_config`, `dynamic_rules`, `findings`, `entry_risk_signals`, `entry_risk_scores`, `actor_suspects`, `hypothesis_clusters`, `cluster_entries` |

Tables created on demand (not during `--ingest`):

| Group | Tables | Created when |
| --- | --- | --- |
| Guarded PBC vault & attribution (per dataset) | `pbc_entry_cache`, `pbc_pending_batches`, `pbc_documents` (`search_tsv` + `GIN`), `pbc_document_actors` | First live `pbc` request that fetches or parses documents |
| Case Dossiers & Accusations (per dataset) | `dossiers`, `accusations` | First `dossier create` or `accuse submit` / `withdraw` |
| Shared PBC rate-limit protocol | `cortea_pbc_protocol.request_slots` | First live gateway call that reserves a request slot |

Durable tables preserved across `--ingest --reset`: `pbc_entry_cache`, `pbc_documents`, `pbc_pending_batches`, `pbc_document_actors`, `dossiers`, `accusations`, `dynamic_rules`, and `rule_config`.

## Usage (from repository root)

```bash
uv sync --project app
uv run --project app cortea --help
uv run --project app cortea --dataset practice --ingest --json
uv run --project app pytest
uv run --project app ruff check app/src app/tests
```

## Static Rules

```bash
uv run --project app cortea --dataset practice detect --json
uv run --project app cortea --dataset practice findings --severity HIGH --json
```

`detect` replaces the Dataset's findings snapshot without contacting Audit Clue
or spending Metered Units. `findings` sorts by severity and then by evidence.
`DECLARED_INTEREST` identifies a disclosure; it is not itself a finding of
wrongdoing and does not remove an independent control or off-master finding.

Reconciliation results report checked rows, unmatched rows, and absolute
variance in cents for each Trial Balance period, schedule, or opening subledger.
A zero variance with unmatched rows is not a clean tie-out. Generic schedules
with `Journal entry` and `Amount` columns compare each cited row to the amount
on one side of the balanced Journal Entry, not to its zero net movement.
Date-labelled Trial Balances use an inclusive month-to-date cutoff. An opening
settlement for a different identifiable Counterparty is unmatched even when the
amount agrees.

The Dataset's `rule_config` table stores JSON values by key. Defaults use
Monday–Friday payment runs (ISO weekdays), exact-cent tie-outs, and generic
review thresholds rather than company policies. Detection reads the current
values, including memo patterns, source and scope mappings, and role and account
overrides. Ordinary re-ingest keeps overrides and clears stale findings.
Removing a role override takes effect in detection immediately. Re-ingest
to refresh roles and account archetypes already materialized during ingest.

## PBC vault

```bash
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 --dry-run --json
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 --json
uv run --project app cortea --dataset practice usage --json
```

The dry run checks the ledger and shows at most one new Metered Unit per uncached
entry, without contacting Audit Clue. `usage` reports the server's actual Metered
Units and the local entry and document cache counts. The CLI checks remaining
budget if the gateway advertises a limit; the public Audit Clue API reports
usage, not a fixed cap.

Use the same PostgreSQL database across CLI invocations for shared rate limiting
and caching. The vault survives dataset re-ingestion, including `--reset`. If
download or verification fails, rerun `pbc` to resume without buying the grant
again. The [Audit Clue API](https://audit-clue.exe.xyz/api) returns documents as
a flat list with no per-document entry ID, so the production adapter uses
one-entry requests to preserve evidence provenance.
