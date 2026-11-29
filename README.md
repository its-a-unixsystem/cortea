# Cortea: Audit Clue ("Who Cooked the Books?")

Big Berlin Hack 2026 — Cortea track. Agent-driven forensic audit system that ingests a company's ledger and records into PostgreSQL, runs deterministic and live-discovered rules, fetches minimal metered PBC evidence, and proves culpability while clearing innocent clerks. **No proof, no accusation.**

See [`GLOSSARY.md`](GLOSSARY.md) for canonical domain terms (**Chat Agent**, **Discovery Agent**, **Static Rule**, **Dynamic Rule**, **Preparer Trap**, **Declared Look-Alike**, **Metered Unit**, **Case Dossier**, **Accusation**).

## Repo Structure & Ownership

```text
app/            Pure-Python PostgreSQL CLI engine (`cortea`), invoked by agents via subprocess
  src/cortea/   cli.py (--help, --ingest, --json), engine.py (Stages 1-4), config.py, models.py,
                db.py, ledger.py, records.py, discovery.py, static_rules.py, static_controls.py,
                reconcilers.py, scoring.py, clustering.py, dynamic_rules.py, pbc.py,
                pbc_protocol.py, attribution.py, inspection.py, dossiers.py, accusations.py,
                adapters/
  tests/        pytest suite for CLI, config, and Stages 1-4 PostgreSQL engine seams
agents/         Gemini agent layer:
                  - Chat Agent (Abaidullah889): orchestrates CLI, PBC sampling, dossiers, accusations
                  - Discovery Agent (AmitSharmamad): inspects new company docs/schemas, adds Dynamic Rules
  chat/         Audit Clue chat app (Streamlit + Gemini + Gradium voice) for the Chat Agent;
                drives app/ only through the `cortea` CLI (see agents/chat/README.md)
core/           Root environment helper (`python -m core.config`)
data/
  practice/     Practice dataset: ledger.csv + records/ (committed)
  final/        Final dataset: 1M lines, 20 culprits, blind verdicts (gitignored)
  documents/    Downloaded metered PBC binaries, cached per dataset (gitignored)
GLOSSARY.md     Shared domain vocabulary across agents/ and app/
```

## Four-Stage Workflow (Zero Code Changes on `final`)

Tomorrow's `final` dataset introduces an unseen company, chart of accounts, and prose policies. Agents adapt live through PostgreSQL rules without editing Python code:

1. **Stage 1 — Ingest (`0` Metered Units):** **Chat Agent** runs `cortea --dataset <practice|final> --ingest --json` to load `ledger.csv`, auto-create `rec_*` tables for every CSV in `records/index.csv`, and index every other **Company Record** (HTML, PDF incl. layout tables, text/JSON, images, binaries) into PostgreSQL.
2. **Stage 2 — Static Rules (`0` Metered Units):** **Chat Agent** runs `cortea --dataset <dataset> detect --json` for company-agnostic schedule/Trial Balance tie-outs, authority checks, and 3-bucket risk scoring.
3. **Stage 3 — Agent Discovery (`0` Metered Units):** **Discovery Agent** inspects unfamiliar tables and policies (`schema`, `docs`, `query`), registers live parameter overrides and read-only SQL **Dynamic Rules** (`rules set-config`, `rules add-sql`), and re-runs `detect`.
4. **Stage 4 — Blaming, PBC API & Score Evaluation:** **Chat Agent** proposes minimal samples (`sample`), fetches cached **PBC Documents** (`pbc`), re-attributes blame from **Preparer Traps** onto active **Culprits**, verifies Confidence Tiers (`dossier`), manages **Accusations** (`accuse`), and checks accuracy vs. budget (`eval`).

## Agent CLI Contract (`app/`)

Agents operate `app/` exclusively via CLI commands:

```bash
# Discover all commands, subcommands, and arguments dynamically:
uv run --project app cortea --help
uv run --project app cortea rules --help

# Bootstrap a dataset and emit machine-readable JSON:
uv run --project app cortea --dataset practice --ingest --json
```

- **JSON Envelope:** Pass `--json` on every agent call. Success writes `{"ok": true, "dataset": "...", "command": "...", "data": ...}` to `stdout` (exit `0`); errors write `{"ok": false, "dataset": "...", "error": {...}}` to `stderr` (non-zero exit).
- **Dataset Isolation:** Each `--dataset` (`practice` or `final`) maps to `data/<dataset>/` and its own PostgreSQL schema.
- **Metered Budget Guardrail:** PBC requests take `Entry number` (`GJ-...`), never `Line ID` (`JEL-...`). Each served PBC call costs `1` **Metered Unit** per `Entry number` and repeat server calls charge again — always route PBC fetches through `cortea pbc` (use `--dry-run` first) so the local vault deduplicates requests.

## PostgreSQL Schema (`app/`)

Every **Dataset** (`practice`, `final`, or ephemeral test schemas) is isolated inside its own PostgreSQL schema populated by `cortea --dataset <name> --ingest --json`:

- **Core Ledger:** `journal_lines` (exact `BIGINT` `debit_cents`/`credit_cents` + all 18 raw columns), `journal_entries` (SQL-aggregated totals, account arrays, preparer/approver IDs, memo extractions), `ledger_ingest_meta`
- **Dynamic Company Records:** `record_meta` (preamble `JSONB` per CSV) + auto-created `rec_<kind>_<slug>` tables for every CSV listed in `records/index.csv` (35 tables on `practice`)
- **Full-Text Company Documents:** `company_documents` (extracted `.html`/`.pdf`/other record text, `kv_json`, `tables_json` incl. PDF layout tables, and `search_tsv` with `GIN` index)
- **Canonical Master Tables:** `accounts` (with semantic `archetype`), `staff`, `suppliers`, `customers`, `authority_limits`, `access_rights`, `delegations`, `disclosures`, `trial_balance_lines`, `opening_items`
- **Detection, Scoring & Clustering:** `rule_config`, `dynamic_rules`, `findings`, `entry_risk_signals`, `entry_risk_scores`, `actor_suspects`, `hypothesis_clusters`, `cluster_entries`
- **Metered PBC Vault & Blaming:** `pbc_entry_cache`, `pbc_pending_batches`, `pbc_documents` (`search_tsv` + `GIN`), `pbc_document_actors`, `dossiers`, `accusations`, plus shared cross-process rate-limit tracking in `cortea_pbc_protocol.request_slots`

See [`app/README.md`](app/README.md) for CLI examples and vault details.

## Setup

Requires Python 3.12+ and `uv` for `app/` (root `agents/` uses `requirements.txt`).

```bash
cp .env.example .env                 # set CORTEA_TOKEN (or BEARER_TOKEN), PG* / DATABASE_URL, GEMINI_API_KEY
uv sync --project app                # install app/ CLI environment
uv run --project app cortea --help   # verify CLI discovery
uv run --project app pytest          # run app/ tests

python -m pip install -r requirements.txt   # optional: root agents/ dependencies
python -m core.config                       # check root .env keys (redacted)

# Chat app on http://localhost:8501 (with uv, no manual venv needed):
uv run --python 3.12 --with-requirements agents/chat/requirements.txt python agents/chat/run.py

# Or with pip:
python -m pip install -r agents/chat/requirements.txt
python agents/chat/run.py                   # chat app on http://localhost:8501
```
