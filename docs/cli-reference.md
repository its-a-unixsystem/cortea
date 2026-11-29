# Cortea CLI Reference (`cortea`)

Complete command reference for the `cortea` investigation CLI (`app/`). Every command is self-discoverable via `--help` and runs against an isolated per-dataset schema in the database on ClickHouse.

> **Tip:** Run commands from the repository root with `uv run --project app cortea ...` (or activate `app/.venv` to invoke `cortea` directly).

---

## Global Options & Output Contract

```bash
uv run --project app cortea [GLOBAL OPTIONS] <command> [COMMAND OPTIONS]
```

| Global Flag | Default | Description |
| --- | --- | --- |
| `--dataset DATASET` | `DATASET` in `.env` (fallback: `practice`) | Target **Dataset** schema (`practice`, `final`, or custom schema name). Maps to `data/<dataset>/` and its own schema in the database on ClickHouse. |
| `--env-file PATH` | Repo-root `.env` | Override path to the `.env` configuration file. |
| `--json` | `false` | Emit a deterministic machine-readable JSON envelope on `stdout`. Can be placed before or after any subcommand. |
| `--ingest` | `false` | Shorthand for Stage 1 `ingest` (loads `data/<dataset>/ledger.csv` and `data/<dataset>/records/`). |
| `--reset` | `false` | With `--ingest`: drop and recreate the target dataset schema before loading (durable vault/dossier/rule tables are preserved). |
| `--remote` | `false` | With `--ingest`: download free dataset files from the Audit Clue server before loading. |
| `-h`, `--help` | — | Show help for top-level CLI or any subcommand. |

### JSON Envelope & Exit Codes

Pass `--json` for scripted or agent calls:

- **Success (exit `0`)** — written to `stdout`:
  ```json
  {
    "ok": true,
    "dataset": "practice",
    "command": "detect",
    "data": { }
  }
  ```
- **Validation / Runtime Error (exit `1`)** — written to `stderr` (secrets are redacted):
  ```json
  {
    "ok": false,
    "dataset": "practice",
    "error": { "type": "ValueError", "message": "..." }
  }
  ```
- **Not Implemented (exit `2`)** — written to `stderr` with `"type": "NotImplementedError"`.

---

## Dataset Status

### `cortea status`

Show dataset schema counts from the database on ClickHouse (journal entries, lines, dynamic `rec_*` tables, company documents, dynamic rules, findings, clusters, cached PBC entries, and dossiers).

```bash
uv run --project app cortea --dataset practice status --json
```

---

## Stage 1 — Ingest & Sanity Checks (`0` Metered Units)

### `cortea ingest` (or `cortea --ingest`)

Bulk-loads `ledger.csv` via `COPY ... FROM STDIN`, auto-creates a `rec_<kind>_<slug>` table for every CSV listed in `records/index.csv`, indexes all other **Company Records** (HTML, PDF including layout tables, text/JSON, images, and binaries) into `company_documents` (with full-text `GIN` search), and populates canonical master tables (`accounts`, `staff`, `suppliers`, `customers`, `authority_limits`, `access_rights`, `delegations`, `disclosures`, `trial_balance_lines`, `opening_items`).

| Flag | Default | Description |
| --- | --- | --- |
| `--ledger PATH` | `data/<dataset>/ledger.csv` | Override path to the ledger CSV file. |
| `--records PATH` | `data/<dataset>/records/` | Override path to the records directory (or archive). |
| `--remote` | `false` | Download free dataset files from the Audit Clue server first. |
| `--reset` | `false` | Drop and recreate non-durable schema tables before loading. |

> **Durable tables preserved across `--reset`:** `pbc_entry_cache`, `pbc_documents`, `pbc_pending_batches`, `pbc_document_actors`, `dossiers`, `accusations`, `dynamic_rules`, and `rule_config`.

```bash
# Standard local ingest
uv run --project app cortea --dataset practice --ingest --json

# Download from server and reset non-durable tables
uv run --project app cortea --dataset final ingest --remote --reset --json

# Ingest custom file paths
uv run --project app cortea --dataset practice ingest --ledger /path/to/ledger.csv --records /path/to/records --json
```

### `cortea sanity`

Runs structural, double-entry balance, entry sequence, and period cutoff sanity checks against the ingested ledger.

```bash
uv run --project app cortea --dataset practice sanity --json
```

---

## Stage 2 — Offline Static Rules & Scoring (`0` Metered Units)

### `cortea detect`

Runs all company-agnostic **Static Rules** (access rights, Segregation of Duties, Delegation of Authority, off-master counterparties, Trial Balance & schedule tie-outs), executes enabled **Dynamic Rules**, computes 3-bucket risk scores with synergy and resolution discounting, applies the **Preparer-Trap** guard, and builds ranked **Hypothesis Clusters**.

```bash
uv run --project app cortea --dataset practice detect --json
```

### `cortea findings`

Lists persisted deterministic findings sorted by severity and evidence.

| Flag | Choices / Default | Description |
| --- | --- | --- |
| `--severity LEVEL` | `INFO`, `LOW`, `MEDIUM`, `HIGH`, `CRITICAL` (default: all) | Filter findings by severity level. |

```bash
uv run --project app cortea --dataset practice findings --severity HIGH --json
```

---

## Stage 3 — Agent Discovery & Live Rules (`0` Metered Units)

Used by the **Discovery Agent** (or an auditor) to inspect unfamiliar schemas and policies on a new company and register live parameter overrides or SQL **Dynamic Rules** with zero Python code changes.

### `cortea schema`

Lists fixed and dynamically created `rec_*` tables in the dataset schema, or inspects one table in detail (columns, CSV preamble metadata, and sample rows).

| Flag | Default | Description |
| --- | --- | --- |
| `--table NAME` | none (lists all tables) | Inspect columns, preamble metadata, and sample rows for a specific table. |

```bash
uv run --project app cortea --dataset practice schema --json
uv run --project app cortea --dataset practice schema --table rec_schedule_fixed_assets --json
```

### `cortea docs`

Browse, search, and read extracted HTML/PDF **Company Records**.

| Subcommand | Arguments & Flags | Description |
| --- | --- | --- |
| `docs list` | `[--kind KIND]` | List extracted Company Records, optionally filtered by `doc_kind` (e.g., `policy`, `board_resolution`). |
| `docs search` | `<query> [--limit N]` | Full-text search across Company Records in the database on ClickHouse (`--limit` defaults to `20`). |
| `docs show` | `<doc_path>` | Read full extracted text, key-value metadata, and parsed tables for a relative `records/` path. |

```bash
uv run --project app cortea --dataset practice docs list --kind policy --json
uv run --project app cortea --dataset practice docs search "approval limit" --limit 10 --json
uv run --project app cortea --dataset practice docs show policy/POL-EXP.html --json
```

### `cortea query`

Executes a validated, read-only SQL `SELECT` or `WITH` query inside a `READ ONLY` transaction on the database on ClickHouse.

| Argument / Flag | Default | Description |
| --- | --- | --- |
| `sql` | required | Read-only `SELECT` or `WITH` statement. Write statements are rejected. |
| `--limit N` | `200` | Maximum number of rows returned. |

```bash
uv run --project app cortea --dataset practice query \
  "SELECT source, COUNT(*) FROM journal_entries GROUP BY 1 ORDER BY 2 DESC" \
  --limit 50 --json
```

### `cortea rules`

Manage live `rule_config` policy overrides and custom SQL **Dynamic Rules** persisted in the database on ClickHouse.

| Subcommand | Arguments & Flags | Description |
| --- | --- | --- |
| `rules list` | — | List active `rule_config` overrides and registered Dynamic Rules. |
| `rules set-config` | `<key> <value>` | Set a live policy parameter override in `rule_config` (parses JSON scalars/lists/objects, falling back to string). |
| `rules add-sql` | `--code CODE` `--bucket BUCKET` `--points FLOAT` `--severity SEV` `--sql SELECT_SQL` `[--description TEXT]` | Register or update a read-only SQL Dynamic Rule. SQL must return columns `entry_number`, `actor_id`, `summary`. |
| `rules disable` | `<code>` | Disable a registered Dynamic Rule by code. |
| `rules run` | — | Re-run Static Rules + enabled Dynamic Rules, refreshing findings, scores, suspects, and clusters. |

**Allowed enum values for `rules add-sql`:**
- `--bucket`: `B1_CONTROL`, `B2_CONCEALMENT`, `B3_TIMING`
- `--severity`: `INFO`, `LOW`, `MEDIUM`, `HIGH`, `CRITICAL`

```bash
# Override a company-specific receipt cap ($75.00 in cents)
uv run --project app cortea --dataset final rules set-config expense_receipt_cap_cents 7500 --json

# Register a custom SQL Dynamic Rule
uv run --project app cortea --dataset final rules add-sql \
  --code CUSTOM_WEEKEND_WIRE \
  --bucket B3_TIMING \
  --points 30 \
  --severity HIGH \
  --description "Outbound wires posted on Saturday or Sunday" \
  --sql "SELECT entry_number, preparer_id AS actor_id, memo AS summary FROM journal_entries WHERE EXTRACT(ISODOW FROM posting_date) IN (6, 7) AND source ILIKE '%wire%'" \
  --json

# Re-score the dataset with the updated rules
uv run --project app cortea --dataset final rules run --json
```

---

## Stage 4 — Clustering, Guarded PBC API, Dossiers & Accusations

### `cortea clusters`

Lists ranked **Hypothesis Clusters** grouping related anomalous **Journal Entries** by scheme (off-master wires, duplicate billing, rapid-paid insider suppliers, revenue cutoff, ghost payroll, expense abuse, inventory shrinkage, schedule variances, or Dynamic Rule clusters).

```bash
uv run --project app cortea --dataset practice clusters --json
```

### `cortea sample`

Proposes `1–3` decisive **Journal Entries** per **Hypothesis Cluster** along with net new **Metered Unit** cost (accounting for already-cached entries).

| Flag | Default | Description |
| --- | --- | --- |
| `--max-per-cluster N` | `3` | Maximum entry numbers proposed per cluster. |

```bash
uv run --project app cortea --dataset practice sample --max-per-cluster 2 --json
```

### `cortea suspects`

Lists ranked candidate **Actors** with composite score, **Confidence Tier** (`TIER_1_PROVEN`, `TIER_2_CORROBORATED`, `TIER_3_CIRCUMSTANTIAL`), `preparer_trap_likely`, `declared_interest`, and linked **PBC Document** counts.

| Flag | Default | Description |
| --- | --- | --- |
| `--limit N` | `25` | Maximum number of suspect actors to display. |

```bash
uv run --project app cortea --dataset practice suspects --limit 15 --json
```

### `cortea pbc`

Previews or fetches metered **PBC Documents** through the local deduplicating vault in the database on ClickHouse and automatically triggers actor extraction and blame re-attribution.

| Argument / Flag | Default | Description |
| --- | --- | --- |
| `entry_numbers...` | required (1 or more) | **Journal Entry** numbers (e.g., `GJ-2025-0000123`). **Journal Line** IDs (`JEL-*`) are rejected locally at zero cost. |
| `--dry-run` | `false` | Preview cache hits vs. net new **Metered Units** without contacting the Audit Clue server. |

> **Cost Guardrail:** Always run `--dry-run` before fetching live documents. Each uncached `Entry number` costs `1` **Metered Unit**; cached entries are served locally at `0` cost and survive `--ingest --reset`.

```bash
# Always preview cost first
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 GJ-2025-0000456 --dry-run --json

# Fetch uncached entries and auto-update suspect attribution
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 GJ-2025-0000456 --json
```

### `cortea usage`

Reports actual server **Metered Units** spent, remaining budget (if advertised), and local PBC vault entry/document cache counts.

```bash
uv run --project app cortea --dataset practice usage --json
```

### `cortea inspect`

Universal forensic drill-down view. Automatically resolves the target identifier or path across **Actors**, **Counterparties**, **Hypothesis Clusters**, **Journal Entries**, **Company Records**, and cached **PBC Documents**.

```bash
uv run --project app cortea --dataset practice inspect p-00101 --json
uv run --project app cortea --dataset practice inspect GJ-2025-0000123 --json
uv run --project app cortea --dataset practice inspect OFF_MASTER::ACME_LLC --json
```

### `cortea dossier`

Create, update, exonerate innocent bystanders, draft evidence-backed reasoning, inspect, and export **Case Dossiers**. Every update automatically re-evaluates the 3 blaming gates and **Confidence Tier**.

| Subcommand | Arguments & Flags | Description |
| --- | --- | --- |
| `dossier create` | `<slug> --name NAME --employee-id ID` | Create a new Case Dossier in `lead` state. |
| `dossier update` | `<slug> [--state STATE] [--entry GJ-...] [--doc DOC_ID] [--record PATH] [--reasoning TEXT]` | Attach validated citations (repeatable `--entry`, `--doc`, `--record`), update lifecycle state, or set plain-text reasoning (`50–4000` chars). |
| `dossier exonerate` | `<slug> --actor-id ID --reason TEXT` | Record an exonerated **Preparer Trap** or **Declared Look-Alike** (required to pass Gate 3 when innocent bystanders touch cited entries). |
| `dossier draft-reasoning` | `<slug>` | Draft plain-text reasoning grounded strictly in the dossier's local citations. |
| `dossier show` | `<slug>` | Display full dossier state, citations, Confidence Tier, and 3-gate status. |
| `dossier export` | `<slug> [--output PATH]` | Export a self-contained Markdown walkthrough report for judge/auditor review. |

**Allowed `--state` values:** `lead`, `investigating`, `cleared_innocent`, `ready_to_accuse`, `accused`, `withdrawn`.

```bash
uv run --project app cortea --dataset practice dossier create case-01 \
  --name "Jane Doe" --employee-id p-00101 --json

uv run --project app cortea --dataset practice dossier update case-01 \
  --state investigating \
  --entry GJ-2025-0000123 \
  --doc doc-9981 \
  --record policy/POL-AP.html --json

uv run --project app cortea --dataset practice dossier exonerate case-01 \
  --actor-id p-00042 \
  --reason "Routine AP clerk who entered approved paperwork; PBC doc-9981 shows p-00101 overrode the duplicate check." --json

uv run --project app cortea --dataset practice dossier draft-reasoning case-01 --json
uv run --project app cortea --dataset practice dossier show case-01 --json
uv run --project app cortea --dataset practice dossier export case-01 --output case-01.md --json
```

### `cortea accuse`

Submit, list, or withdraw formal **Accusations** against the Audit Clue server.

| Subcommand | Arguments & Flags | Description |
| --- | --- | --- |
| `accuse submit` | `<slug> --confirm` | Pre-validates all server rules and all 3 blaming gates locally, then submits the accusation. Refuses without `--confirm`. |
| `accuse list` | — | List submitted or standing accusations for the dataset. |
| `accuse withdraw` | `<accusation_id>` | Withdraw a standing accusation (in `final` mode). |

**Local pre-submission checks enforced before any network call:**
- Dossier is not `cleared_innocent`
- Name is `2–120` chars; reasoning is `50–4000` chars plain text (no HTML)
- `1–100` valid `GJ-*` Journal Entries (`JEL-*` rejected) and `1–20` granted PBC `document_id`s
- Confidence Tier is `TIER_1_PROVEN` or `TIER_2_CORROBORATED` (`TIER_3_CIRCUMSTANTIAL` blocked)
- Gate 1 (`gate_active_proof`), Gate 2 (`gate_exoneration_checked`), and Gate 3 (all adjacent innocent bystanders exonerated) all pass

```bash
uv run --project app cortea --dataset practice accuse submit case-01 --confirm --json
uv run --project app cortea --dataset practice accuse list --json
uv run --project app cortea --dataset final accuse withdraw acc-12345 --json
```

### `cortea eval`

Evaluates submitted accusation accuracy, Confidence Tier breakdown, and **Metered Unit** efficiency against the active dataset.

```bash
uv run --project app cortea --dataset practice eval --json
```
