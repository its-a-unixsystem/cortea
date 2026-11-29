# Product Requirements Document: Cortea Audit Clue Engine & Autonomous Investigation Pipeline

- **Status:** Approved
- **Target Release:** Final Competition Run (Sunday 09:00–14:00 CET)
- **In-Scope Ownership:**
  - `app/` — Remaining `cortea` CLI & PostgreSQL `InvestigationEngine` tickets (`05`, `06`, `08`, `09`, `10`, `11`) plus Ticket `07` concurrency & multimodal vision patch
  - `agents/` — Autonomous **Discovery Agent** and parallel **Cluster Investigator** batch runner operating strictly via `cortea --json`
- **Out of Scope:** External **Chat Agent** (`Abaidullah889`) and any graphical Web/Streamlit UI

---

## 1. Executive Summary

### Problem Statement
In Sunday's Final (`09:00–14:00`), an unseen company's General Ledger (`1,000,000` journal lines / `~420,000` Journal Entries) and Company Records must be investigated to accuse `20` responsible individuals under blind verdicts, a strict `60` HTTP requests/min (`4` concurrent) API cap, and metered PBC costs (`1` Metered Unit per requested `Entry number`). Per-transaction LLM inspection cannot scale across thousands of static findings and misses multi-entry schemes, company-specific prose policies, image-based receipts, and active culprits hidden behind clerical **Preparer Traps**.

### Proposed Solution
Complete Stages 3–4 of the PostgreSQL `cortea` CLI engine (`Tickets 05, 06, 08, 09, 10`) and pair it with an autonomous `google-genai` batch pipeline (**Discovery Agent** + parallel **Cluster Investigator** workers) that communicates strictly through `cortea --json`. PostgreSQL executes static controls, live-registered SQL **Dynamic Rules**, `0.05x` reversal discounting, and `1.5x/2.0x` 3-bucket synergy scoring to collapse `1,000,000` lines into `~40–80` **Hypothesis Clusters** in seconds; parallel investigators then sample `1–4` PBC entries per cluster (with multimodal vision extraction and `pbc_document_actors` re-attribution) and **autonomously submit accusations** whenever `TIER_1_PROVEN` and the 3-gate blame checks pass.

### Success Criteria
1. **Culprit Recall (Primary KPI):** Identify and accuse **`6/6` (`100%`)** culprits on `practice` and **`>= 19/20` (`>= 95%`)** culprits on `final`.
2. **Accusation Precision:** `0` false accusations of clerical **Preparer Traps** or valid **Declared Look-Alikes**; `<= 2` borderline (`TIER_2_CORROBORATED`) accusations on `final`.
3. **Metered Unit Budget:** Spend **`<= 25` Metered Units** on `practice` and **`80–120` Metered Units** on `final`, with **`0` duplicate server charges** enforced by `pbc_entry_cache`.
4. **End-to-End Runtime at `1M` Scale:** Finish Stage 1 ingest through Stage 4 autonomous `TIER_1_PROVEN` accusations on `1,000,000` lines in **`< 20 minutes`** (`< 90s` ingest + static detect, `< 3 min` discovery + dynamic SQL + clustering, `< 15 min` parallel PBC downloads and dossier/accusation execution).
5. **CLI & Live-Demo Traceability:** `100%` of CLI subcommands emit deterministic `--json` envelopes (consumable without changes by external callers) and `100%` of accusations generate self-contained Markdown dossiers (`cortea dossier export`) citing `1–100` valid `Entry number`s, `1–20` vault-verified `document_id`s, Company Record paths, exonerations, and `50–4,000` character plain-text reasoning.

---

## 2. User Experience & Functionality

### User Personas
1. **Autonomous Pipeline Operator (`Auditor` / Engineer):** Runs the headless CLI and autonomous agent batch runner during `practice` and Sunday's `09:00–14:00` `final` window, inspects text/Markdown `Case Dossier` exports, and manages any borderline `TIER_2_CORROBORATED` claims or withdrawals before `14:00`.
2. **External Consumer via CLI Seam (External Chat Agent — Out of Scope to Build):** Discovers commands via `cortea --help` and reads/queries persisted clusters, suspects, dossiers, and standing accusations via `cortea --dataset <ds> --json <cmd>`.

### User Stories & Acceptance Criteria

#### Story 1: 3-Bucket Scoring, Preparer-Trap Guard & Hypothesis Clustering (`Ticket 05`)
> **As an** Autonomous Pipeline Operator, **I want** `cortea detect` to compute 3-bucket synergy scores, discount reversed/voided clerical errors, damp dispersed **Preparer Traps**, and expose ranked `clusters`, `suspects`, and `sample` proposals, **so that** `1,000,000` ledger lines collapse into `~40–80` actionable schemes at `0` Metered Units.

- **Acceptance Criteria:**
  - Generalizes `.scratch/audit-clue-workbench/prototype/checks_track_b.py` and `rollup_and_sample.py` into `app/` with **zero hardcoded Anron strings** (replacing `'CASH 001'`, `'AP 001'`, `'SITE-06'`, and `$25k/$500` literals with `accounts.archetype` and `rule_config` lookups).
  - Evaluates statistical Static Rules across `B1_CONTROL`, `B2_CONCEALMENT`, and `B3_TIMING`: fuzzy-duplicate invoices (`-1`, `R`, `/2`, edit-distance `<= 1` transpositions) with net outflow `> 1x`, `[95%, 100%)` threshold proximity, 7-day split purchases/claims, supplier payment-speed outliers, H2-vs-H1 spend drift, direct GL cash wires bypassing AP, and post-period credit-note reversals.
  - Persists `entry_risk_signals` and `entry_risk_scores` using `synergy_mult = 2.0` (`3` buckets) / `1.5` (`2` buckets) / `1.0` (`1` bucket) and `resolution_disc = 0.05` when paired with a void, keying-error correction, refund, or expense repayment.
  - Applies `0.30x` **Preparer Trap** dispersion damping to clerical actors (`>= 200` entries across `>= 30` counterparties, `< 25%` single-counterparty concentration, `0` self-approvals or off-master wires) while keeping concentrated actors and override roles (`override duplicate check`, `edit payment bank details`, `release billing hold`) undamped.
  - `cortea clusters --json`, `cortea suspects --limit N --json`, and `cortea sample --max-per-cluster N --json` return deterministic JSON envelopes (`sample` deducts already-cached `pbc_entry_cache` entries from `net_new_unit_cost`).

#### Story 2: Live Dynamic Rules, Unknown-Doc Map-Reduce & Override Sync (`Ticket 02 Patch` + `Ticket 06` + `agents/`)
> **As a** Discovery Agent, **I want** every Company Record (including PDF tables, non-HTML/CSV extensions, and scanned/hybrid PDFs) indexed cleanly, global policy/governance docs distilled in parallel, and live `rule_config` / SQL `Dynamic Rules` synced immediately, **so that** an unknown `final` company with `300+` documents adapts in `< 3 minutes` with zero code edits.

- **Acceptance Criteria:**
  - **Stage 1 `records.py` Hardening (`Ticket 02 Patch`):**
    1. Any non-`.csv` entry in `records/index.csv` outside `{.html, .htm, .pdf}` (e.g. `.txt`, `.md`, `.json`, `.png`, `.jpg`) is routed through shared document extraction into `company_documents` instead of being silently skipped.
    2. `records.extract_pdf_document` uses `pypdf` `extraction_mode="layout"` table parsing (emitting `list[list[dict[str, str]]]` matching HTML `tables_json`) so [reconcilers.py](file:///home/thomas/src/cortea/app/src/cortea/reconcilers.py#L322-L345) reconciles PDF schedules identically to HTML schedules.
  - **Live Override Materialization (`Ticket 06`):** `cortea rules list | set-config <key> <val> | add-sql ... | disable <code> --json` persists overrides in `rule_config` and custom rules in `dynamic_rules(code, bucket, points, severity, sql, description, enabled)`. Setting `account_archetype_overrides` or `role_title_overrides` immediately updates `accounts.archetype` and `staff.role_code` in SQL without re-ingesting the ledger.
  - **Map-Reduce Document Triage (`agents/discovery_agent.py`):** Splits `cortea docs list --json` into **Global Rule/Governance Docs** (`policy`, `company` manuals, `board_resolution`, `meeting_minutes` — deduplicating `.pdf` copies when `.html` twins exist -> parallel `gemini-4-hydrogen` structured rule-card map pass -> `gemini-4-carbon` SQL rule compiler dry-tested via `cortea query`) vs. **Instance/Contract Docs** (`lease_agreement`, `loan_agreement`, `property_title`, vendor/customer contracts -> left in `search_tsv` for reconcilers and Stage 4 Cluster Investigators to pull on demand).
  - `rules add-sql` validates SQL inside a `READ ONLY` PostgreSQL transaction (`10,000ms` timeout), rejecting DDL/DML and verifying result columns `(entry_number, actor_id, summary)` before persisting; re-running `cortea detect --json` folds enabled `dynamic_rules` into `findings`, `entry_risk_signals`, actor attribution, and `hypothesis_clusters`.
  - On `practice`, `agents/discovery_agent.py` autonomously sets `payment_weekdays = [2, 4]` (`POL-PAY`) and expense thresholds `6000` / `50000` (`POL-EXP`) plus cohort SQL checks in `< 3 minutes` at `0` Metered Units.

#### Story 3: Concurrent PBC Vault, `gemini-4-hydrogen` Hybrid-PDF/Image OCR & Cluster Investigation (`Ticket 07 Patch` + `Ticket 08` + `agents/`)
> **As a** Cluster Investigator Agent, **I want** granted PBC documents downloaded concurrently, images and PDFs containing embedded pictures or scans OCR-extracted via `gemini-4-hydrogen`, actors linked in `pbc_document_actors`, and entities inspectable via `cortea inspect`, **so that** `80–120` Metered Units execute in `< 12 minutes` and shift blame from clerks onto true culprits.

- **Acceptance Criteria:**
  - `HttpAuditClueAdapter` reuses a persistent `httpx.Client` connection pool, and `pbc.py` downloads uncached document binaries with up to `4` concurrent workers gated by `PbcProtocol` (`<= 60` HTTP requests/min) without holding `db.lock_pbc` across network I/O.
  - **`gemini-4-hydrogen` Multimodal OCR Fallback (shared by `records.py` and `pbc.py` when `GEMINI_API_KEY` is set):** Triggered automatically on:
    1. Standalone `image/*` files (`.png`, `.jpg`, `.jpeg`, `.webp`, `.gif`, `.bmp`, `.tiff`), **OR**
    2. **Hybrid PDFs containing pictures:** Any PDF page whose `/Resources -> /XObject` contains a `/Subtype == '/Image'` stream with `width >= 100` and `height >= 100` px (catching selectable-text PDFs with embedded photos of receipts, stamps, or handwritten signatures; pure-vector company logos stay at `0` raster images and incur `0` LLM calls), **OR**
    3. **Scanned / Outlined PDFs:** Any PDF page where `pypdf` extracts `< 80` non-whitespace characters.
    - Sends raw image bytes or native `application/pdf` bytes (slicing only flagged pages via `pypdf.PdfWriter` when `page_count > 5`) via `google-genai` `Part.from_bytes` to `OCR_GEMINI_MODEL` (default `gemini-4-hydrogen`), merging structured `{raw_text, kv, tables, visual_notes}` into `company_documents` / `pbc_documents` (offline `pytest` without a key stays deterministic and pure-Python).
  - `pbc_document_actors` (`Ticket 08`) scans `pbc_documents` against `staff`, `suppliers`, `customers`, and bank/override cues to tag evidentiary roles (`requester`, `goods_receipt_signer`, `registry_owner`, `onboarder`, `bank_beneficiary`, `override_user`, `correspondence_author`), upgrading `suspects` confidence tiers (`TIER_1_PROVEN`, `TIER_2_CORROBORATED`, `TIER_3_CIRCUMSTANTIAL`).
  - `cortea inspect <target> --json` resolves all 6 entity kinds (`Actor`, `Counterparty`, `HypothesisCluster`, `JournalEntry`, `CompanyRecord`, `PbcDocument`).
  - `agents/investigator_agent.py` fans out across ranked clusters (`6–8` workers), follows the `0 -> 1 -> 2..4` PBC probe ladder, and stops requesting PBC for a cluster as soon as `TIER_1_PROVEN` proof is reached.

#### Story 4: 3-Gate Case Dossiers, Autonomous Tier-1 Accusations & Score Evaluation (`Tickets 09 & 10`)
> **As an** Autonomous Pipeline Operator, **I want** 3-gate verified `Case Dossiers` persisted in PostgreSQL, `TIER_1_PROVEN` dossiers submitted autonomously to `/api/{dataset}/accuse`, standing claims withdrawable on `final`, and Markdown walkthroughs exported on demand, **so that** we lock in `>= 19/20` culprits quickly while preserving full auditability and blind-mode safety.

- **Acceptance Criteria:**
  - `cortea dossier create | update | exonerate | draft-reasoning | show | export --json` persists dossiers in `dossiers`, validates `entry_numbers` against `journal_entries` and `document_ids` against granted `pbc_documents`, and computes 3-gate checks (`gate_active_proof`, `gate_exoneration_checked`, plus explicit `exonerated_actors` entries for adjacent clerks/look-alikes).
  - `LlmBriefingAdapter` ships both `StubLlmBriefingAdapter` (deterministic offline test default) and `LiveLlmBriefingAdapter` (`google-genai` grounded strictly in local dossier citations, `50..4,000` chars).
  - `HttpAuditClueAdapter` and `FakeAuditClueAdapter` implement `submit_accusation` (`POST`), `list_accusations` (`GET`), and `withdraw_accusation` (`DELETE`) with secret redaction and rate-limit slot reservation.
  - `cortea accuse submit <slug> --confirm --json` enforces `--confirm`, `name` (`2..120` chars), `employee_id`, `1..100` valid `Entry number`s, `1..20` granted `document_id`s, `50..4,000` char `reasoning`, and blocks `TIER_3_CIRCUMSTANTIAL` submissions.
  - The autonomous runner passes `--confirm` automatically whenever a dossier achieves `TIER_1_PROVEN` with all 3 gates passing, and queues `TIER_2_CORROBORATED` leads (with an optional `--allow-tier2` flag for the final recall sweep).
  - `cortea eval --json` reports `culprits_found / culprits_total`, `wrong_accusations`, `metered_units_used`, and tier counts on `practice`, and `standing_accusations / 20`, `remaining_slots`, tier counts, and `metered_units_used` on `final`.

### Non-Goals (Out of Scope)
- **External Chat Agent:** Building, modifying, or maintaining the conversational **Chat Agent** (`Abaidullah889`) is strictly out of scope; `app/` and `agents/` expose CLI commands and PostgreSQL state only.
- **Graphical UI / Web Frontend:** No Streamlit, React, or browser UI is included; outputs are `--json` stdout envelopes, terminal summaries, and exported Markdown dossier files.
- **Per-Transaction LLM Iteration:** Never run LLM calls row-by-row over `journal_entries` or unclustered static findings.
- **Database Engine Rewrite During Hackathon:** `app/` queries exclusively via PostgreSQL (`psycopg` v3, compatible with ClickHouse's PostgreSQL wire interface); `core/config.py` is left intact for post-hackathon native ClickHouse work.

---

## 3. AI System Requirements

### Agent Topology & Tool Boundaries

| Component | Model (`google-genai`) | Cardinality | Pre-Loaded Context | CLI / Tool Surface | Output |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Discovery Agent** (`agents/discovery_agent.py`) | **`gemini-4-hydrogen`** (parallel doc-card map pass) -> **`gemini-4-carbon`** (SQL rule synthesis & verification) | `1x` per dataset (`Map-Reduce` over Global Rule/Governance docs; skips reading bulk instance contracts upfront) | `cortea schema --json`, `cortea docs list --json` (deduping `.pdf` twins of `.html` docs), fraud-archetype SQL checklist | `cortea docs show|search`, `cortea query`, `cortea rules set-config|add-sql`, `cortea detect` | Live `rule_config` overrides (synced to `accounts`/`staff`) + `10–25` read-only SQL `Dynamic Rules` |
| **Cluster Investigator Pool** (`agents/investigator_agent.py`) | **`gemini-4-hydrogen`** / `gemini-3.8-flash` (fast loop) -> **`gemini-4-carbon`** (ambiguous `TIER_2` & final reasoning) | `1x` per ranked `HypothesisCluster` (`~40–80` clusters, `6–8` concurrent workers) | `cortea inspect <cluster_id> --json` packet: findings, `entry_risk_scores`, top `5` entries + lines, `staff` dispersion/trap flags, `suppliers`/`customers` terms, `disclosures`, matching `company_documents` | `cortea query`, `cortea docs search|show`, `cortea inspect`, `cortea pbc` (budget-capped), `cortea dossier create|update|exonerate|draft-reasoning|export`, `cortea accuse submit --confirm` | Persisted `Dossier` (`cleared_innocent`, `ready_to_accuse` at `TIER_2`, or auto-submitted `accused` at `TIER_1_PROVEN`) |
| **Multimodal OCR Fallback** (shared in `records.py` & `pbc.py`) | **`gemini-4-hydrogen`** (`OCR_GEMINI_MODEL`) | `1x` per `image/*`, scanned PDF page (`< 80` chars), or hybrid PDF page with raster `/Image` XObject (`>= 100x100` px) | Raw image bytes or native `application/pdf` page bytes (`Part.from_bytes`, zero OS binaries needed) | None (pure extraction fallback when `GEMINI_API_KEY` is set) | Merged `raw_text`, `kv_json`, and `tables_json` before `reconcilers` / `pbc_document_actors` run |

### Metered PBC Escalation Policy (`80–120` Unit Recall-Maximizing Budget)
1. **Gate 0 — Free SQL & Company-Record Check (`0` Units):** Confirm in SQL + `company_documents` that the cluster is not `100%` offset by reversals/voids (`is_resolved = true`) and not authorized by a board resolution, contract amendment, or pre-existing `disclosures` filing with clean controls.
2. **Probe 1 — Single Originating Entry (`1` Unit):** Fetch the top `sample` entry (preferring originating `INV-*`, expense claim, write-off, or manual revenue entry over batch payment/payroll runs). If `pbc_documents` establish active non-clerical culpability (`TIER_1_PROVEN`), **stop sampling this cluster immediately** and submit the accusation (`1` unit spent).
3. **Probe 2 — Companion Leg (`+1` Unit):** Fetch a 2nd entry when (a) Probe 1 was a payment leg lacking requisition/receipt sign-off, (b) the fraud requires two entries to prove (unvoided duplicate payment, bank-detail swap, Dec sale + Jan credit reversal, supplier price drift), or (c) Probe 1 returned `no_evidence` / `unavailable`.
4. **Probe 3–4 — High-Synergy Recall Escalation (`+1–2` Units):** Clusters with `buckets_hit >= 2` or schedule/TB variance `> $0` that remain `TIER_2_CORROBORATED` (e.g., missing stock/assets with thin paperwork) may spend up to `4` total units across distinct dates/items to isolate the recurring approver or site lead.
5. **Phase-2 Residual Sweep (Up to `120` Units Total):** If `< 20` culprits are confirmed after initial clusters finish and `units_used < 100`, run a secondary pass over unclustered singletons, `TB_MISMATCH` / `SCHEDULE_MISMATCH` / `OPENING_ITEM_MISMATCH` rows, and payroll/staff anomalies using remaining budget up to `120` units; surface remaining `TIER_2_CORROBORATED` dossiers (`<= 2` max auto-promotable via `--allow-tier2`).

### Evaluation Strategy & Clean-Slate Benchmarking

1. **Trimmed Offline `pytest` Suite (`Ticket 11`, `< 30s` target):**
   - Shared session/module PostgreSQL fixtures in `app/tests/conftest.py` + `FakeAuditClueAdapter` verifying Tickets `01–10` with `0` network calls.
2. **Step 1 — Live Oracle Ground-Truth Capture (`practice` Master Vault):**
   - Keep the `practice` PostgreSQL schema (`pbc_entry_cache`, `pbc_documents`) and `data/documents/practice/` as a permanent master cache, routing **all** manual and agent PBC calls through `cortea pbc` so zero server units go uncached.
   - Confirm all `6/6` `practice` culprits via `POST /api/practice/accuse` (`correct: true`, `entries_matched / entries_cited`) and record `(person_id, employee_no, name, valid_entry_numbers)` into gitignored `data/practice/ground_truth.json` *(read exclusively by the benchmark scorer — never imported by `app/` or `agents/`)*.
3. **Step 2 — `K = 5` Clean-Slate Cassette Benchmark (`scripts/bench_practice.py` + `CassetteAuditClueGateway`):**
   - **Why isolated runs are mandatory:** Re-running directly on `--dataset practice` leaks `rule_config` overrides, `dynamic_rules`, and cached `0`-cost PBC entries across trials, and `practice` accusations cannot be `DELETE`-withdrawn on the server.
   - **Fast cold-start schema clone (`< 2s` / trial):** Each trial `bench_p_01`..`bench_p_05` clones only Stage 1 tables (`journal_lines`, `journal_entries`, `company_documents`, `record_meta`, `rec_*`, master tables) from `practice` via SQL (`CREATE TABLE ... LIKE practice.X INCLUDING ALL`), resetting `rule_config` to defaults and leaving `dynamic_rules`, `pbc_entry_cache`, `dossiers`, and `accusations` empty.
   - **Read-through `CassetteAuditClueGateway`:** Replays cached entries/binaries from the master `practice` vault locally (`0` HTTP calls, `+1` simulated Metered Unit per uncached entry in that trial); on a cache miss (stochastic agent picks a new `GJ-...`), fetches once from live `audit-clue.exe.xyz`, persists to the master `practice` vault, and charges `+1` simulated unit. Scores accusations locally against `/openapi.json` constraints (`1..100` valid entries, `1..20` trial-granted `document_id`s, `50..4,000` char reasoning) and `ground_truth.json`.
4. **Step 3 — Iterative Rule-Improvement Loop & Scorecard (`Go / No-Go` Before Sunday `09:00`):**

| Benchmark Metric (`K = 5` Cold Runs) | Release Target | Rule-Tuning Action on Failure |
| :--- | :--- | :--- |
| **`Pass^5` Culprit Recall** | **`6/6` on `>= 4/5` runs** (`min >= 5/6`, `mean >= 5.8/6`) | Inspect any culprit missed in `>= 1/5` runs; promote brittle LLM-discovered SQL into a deterministic dataset-agnostic check in `Ticket 05` or harden the `Discovery Agent` archetype checklist. |
| **False Accusations (`Total` across `5` runs)** | **`0 / 30` accusations** *(hard gate)* | Tighten `Preparer Trap` dispersion/role checks, `Declared Look-Alike` (`disclosures`) date comparison, `0.05x` reversal pairing, or `Ticket 09` 3-gate active-proof rules. |
| **Simulated Metered Units (`mean` / `max`)** | **`mean <= 20`, `max <= 28`** *(scales to `~65–95` on `20`-culprit Final)* | Refine `cortea sample` entry-ranking heuristics (preferring originating `INV-*` / claim entries over payment runs) and prune noisy low-precision rules inflating cluster rank. |
| **Discovery Policy & SQL Reliability** | **`>= 95%` first-try valid SQL; `5/5` extract `POL-PAY` & `POL-EXP`** | Add schema/column hints to the `Discovery Agent` context packet and dry-run `EXPLAIN` validation in `rules add-sql`. |
| **`1x` Perturbed-Schema Generalization (`bench_perturbed`)** | **`6/6` culprits, `0` wrong** after renaming account codes (`CASH 001` -> `1010-BANK`), role titles, and shifting policy thresholds | Eliminate any residual Anron naming/threshold assumptions in `app/` Static Rules or `agents/` prompts. |

5. **Final Blind Readiness (`cortea --dataset final eval --json`):**
   - Tracks `standing_accusations / 20`, tier split (`TIER_1_PROVEN` vs `TIER_2_CORROBORATED`), `100%` 3-gate exoneration verification, Markdown dossier completeness, and instant withdrawal (`cortea accuse withdraw <id>`).

---

## 4. Technical Specifications

### Architecture Overview

```mermaid
flowchart TD
    ExtChat["External Chat Agent\n(OUT OF SCOPE — Consumer Only)"] -.->|"reads/calls cortea --json"| CLI["Cortea CLI (app/src/cortea/cli.py)"]
    Op["Operator / Autonomous Runner\n(agents/runner.py)"] -->|"subprocess: cortea --json"| CLI

    subgraph AppEngine["In Scope: app/ PostgreSQL Engine (Tickets 05, 06, 07-patch, 08, 09, 10)"]
        CLI --> IngestStatic["Stages 1-2: COPY Ingest, Static Controls & Reconcilers\n(Tickets 01-04, Done)"]
        CLI --> DynRules["Stage 3: rule_config & dynamic_rules\n(Ticket 06)"]
        CLI --> Scoring["Stage 2/4: 3-Bucket Synergy, 0.05x Resolution & Clustering\n(Ticket 05)"]
        CLI --> Vault["Stage 4: Concurrent PBC Vault + Vision OCR + Actor Re-Attribution\n(Ticket 07 Patch + Ticket 08)"]
        CLI --> DossierAccuse["Stage 4: 3-Gate Dossiers, Accusations & Eval\n(Tickets 09-10)"]
        IngestStatic & DynRules & Scoring & Vault & DossierAccuse --> PG[("PostgreSQL Per-Dataset Schema")]
    end

    subgraph AgentsLayer["In Scope: agents/ Autonomous Batch Layer"]
        Op --> Disc["Discovery Agent (Gemini 2.5 Pro)"]
        Disc -->|"schema / docs / query / rules / detect"| CLI
        Op -->|"fan-out ~40-80 clusters"| Inv["Cluster Investigator Pool (6-8x Gemini 2.5 Flash/Pro)"]
        Inv -->|"inspect / pbc / dossier / accuse submit --confirm"| CLI
    end

    Vault & DossierAccuse -->|"<=4 concurrent, <=60 req/min\nIdempotency-Key"| Server["Audit Clue HTTP API"]
```

### PostgreSQL Schema Specification (Aligned to `.scratch`)
All new Stage 3–4 tables live inside the isolated dataset schema alongside existing Stage 1–2 and `pbc_*` tables:

1. **`dynamic_rules` (`Ticket 06`)**:
   - `code TEXT PRIMARY KEY, bucket TEXT NOT NULL, points DOUBLE PRECISION NOT NULL, severity TEXT NOT NULL, sql TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', enabled BOOLEAN NOT NULL DEFAULT TRUE, created_at TIMESTAMPTZ NOT NULL DEFAULT now()`
2. **`entry_risk_signals` & `entry_risk_scores` (`Ticket 05`)**:
   - `entry_risk_signals(signal_id BIGSERIAL PRIMARY KEY, entry_number TEXT NOT NULL, bucket TEXT NOT NULL, rule_code TEXT NOT NULL, points DOUBLE PRECISION NOT NULL, explanation TEXT NOT NULL, linked_entry TEXT)`
   - `entry_risk_scores(entry_number TEXT PRIMARY KEY, raw_points DOUBLE PRECISION NOT NULL, buckets_hit INT NOT NULL, synergy_mult NUMERIC(4,2) NOT NULL, is_resolved BOOLEAN NOT NULL, resolved_by TEXT, final_score NUMERIC(10,2) NOT NULL, amount_cents BIGINT NOT NULL, risk_weighted_dollars NUMERIC(18,2) NOT NULL, rule_codes TEXT[] NOT NULL)`
3. **`hypothesis_clusters` (`Ticket 05`)**:
   - `cluster_id TEXT PRIMARY KEY, kind TEXT NOT NULL, title TEXT NOT NULL, score DOUBLE PRECISION NOT NULL, entry_numbers TEXT[] NOT NULL, candidate_actor_ids TEXT[] NOT NULL, counterparty_scope TEXT, sample_entry_numbers TEXT[] NOT NULL`
4. **`pbc_document_actors` (`Ticket 08`)**:
   - `document_id TEXT NOT NULL, entry_number TEXT NOT NULL, actor_id TEXT NOT NULL, evidence_role TEXT NOT NULL, active_proof BOOLEAN NOT NULL, excerpt TEXT NOT NULL DEFAULT '', PRIMARY KEY (document_id, actor_id, evidence_role)`
5. **`dossiers` (`Ticket 09`)**:
   - `slug TEXT PRIMARY KEY, dataset TEXT NOT NULL, state TEXT NOT NULL, actor_name TEXT NOT NULL, employee_id TEXT NOT NULL, confidence_tier TEXT NOT NULL, gate_active_proof BOOLEAN NOT NULL DEFAULT FALSE, gate_exoneration_checked BOOLEAN NOT NULL DEFAULT FALSE, entry_numbers TEXT[] NOT NULL, document_ids TEXT[] NOT NULL, record_paths TEXT[] NOT NULL, exonerated_actors JSONB NOT NULL DEFAULT '[]'::jsonb, reasoning TEXT NOT NULL DEFAULT '', updated_at TIMESTAMPTZ NOT NULL DEFAULT now()`
6. **`accusations` (`Ticket 10`)**:
   - `accusation_id TEXT PRIMARY KEY, slug TEXT REFERENCES dossiers(slug), actor_name TEXT NOT NULL, employee_id TEXT NOT NULL, status TEXT NOT NULL, correct BOOLEAN, metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb, submitted_at TIMESTAMPTZ NOT NULL DEFAULT now()`

### Canonical Scoring & Attribution Formulas (`.scratch` Parity)
```python
# 1. Entry 3-Bucket Synergy & Resolution Discounting (Ticket 05)
synergy_mult = 2.0 if buckets_hit == 3 else (1.5 if buckets_hit == 2 else 1.0)
resolution_disc = 0.05 if is_resolved else 1.0
final_entry_score = raw_points * synergy_mult * resolution_disc

# 2. Peer-Normalized Preparer Trap Guard (Ticket 05)
is_preparer_trap = (
    role_code in clerical_roles
    and total_ledger_entries >= 200
    and distinct_counterparties >= 30
    and top_counterparty_share < 0.25
    and not has_self_approval
    and not has_off_master_wire
    and not has_high_risk_override_right
)
actor_score = base_culpability_score * (0.30 if is_preparer_trap else 1.0)
```

### Integration Points
- **`cortea` CLI Subprocess Contract ([cli.py](file:///home/thomas/src/cortea/app/src/cortea/cli.py)):** Every command supports `--dataset <name> --json` (`{"ok": true, "dataset": ..., "command": ..., "data": ...}` on `stdout`, exit `0`; structured error JSON on `stderr`, exit `1`/`2`). Ensure `--json` works in **both** pre-subcommand (`cortea --json clusters`) and post-subcommand (`cortea clusters --json`) positions across all Stage 3–4 subparsers.
- **Unified `.env` Token Resolution ([core/config.py](file:///home/thomas/src/cortea/core/config.py) & [app/src/cortea/config.py](file:///home/thomas/src/cortea/app/src/cortea/config.py)):** Update `core/config.py` so `CORTEA_TOKEN` falls back to `BEARER_TOKEN` (`os.getenv("CORTEA_TOKEN") or os.getenv("BEARER_TOKEN", "")`), matching `app/` so `agents/` and benchmark scripts share the root `.env` without missing-token failures.
- **Audit Clue HTTP & Cassette Gateways ([gateway.py](file:///home/thomas/src/cortea/app/src/cortea/adapters/gateway.py)):** Persistent `httpx.Client(limits=httpx.Limits(max_connections=4, max_keepalive_connections=4))`, `pbc_batch_size = 1` for provenance, `Idempotency-Key` replay on `429`/`503`, `POST/GET/DELETE /api/{dataset}/accuse`, plus `CassetteAuditClueGateway` for read-through `practice` benchmarking.
- **PostgreSQL Index Coverage for `1,000,000` Lines ([ledger.py](file:///home/thomas/src/cortea/app/src/cortea/ledger.py)):** Ensure post-`COPY` indexes cover `journal_entries(posting_date)`, `(source)`, `(preparer_id)`, `(approver_id)`, `(extracted_party_norm)`, `(total_debit_cents)`, and `journal_lines(account_code, posting_date)`.

### Security & Privacy
- **Secret Redaction:** `AppConfig.redact_secrets` masks `BEARER_TOKEN`, `CORTEA_TOKEN`, `GEMINI_API_KEY`, and DB credentials in `repr()`, tracebacks, and `--json` error envelopes; credentials are never passed to LLM prompts.
- **Transport & File Integrity:** Origin-locked redirects on `HttpAuditClueAdapter`, mandatory `X-Content-SHA256` verification before saving or parsing PBC files, and `Path.is_relative_to` archive path validation.
- **SQL Read-Only Isolation:** `query` and `dynamic_rules` enforce lexical single-statement `SELECT`/`WITH` validation plus PostgreSQL `SET TRANSACTION READ ONLY` and `10,000ms` statement timeout.

---

## 5. Risks & Roadmap

### Phased Rollout (Mapped to `.scratch` Issues + `agents/` + Benchmarking)

| Phase | Scope / Tickets | Deliverables | Exit Gate |
| :--- | :--- | :--- | :--- |
| **Phase 1 — Engine Completion (`app/`)** | `Tickets 02-patch, 05, 06, 08, 09, 10` + `--json` subparser parity + `core/config.py` token fix | Fix `records.py` extra extensions + layout PDF tables (`02-patch`), generalize Track B & roll-ups (`05`), live `dynamic_rules` + SQL sync on archetype/role overrides (`06`), `pbc_document_actors` + `inspect` (`08`), 3-gate `dossiers` + `LiveLlmBriefingAdapter` (`09`), `accuse` HTTP/CLI + `eval` (`10`). | `uv run --project app pytest` green; `0` `NotImplementedError`s left in [engine.py](file:///home/thomas/src/cortea/app/src/cortea/engine.py). |
| **Phase 2 — Autonomous Agents, `gemini-4-hydrogen` OCR & Throughput** | `Ticket 07 Patch` + `agents/` | Persistent `httpx.Client` + `4`-worker unlocked PBC binary downloads, `gemini-4-hydrogen` OCR fallback for images + scanned/hybrid PDFs (`/Image` XObject `>= 100x100` px or `< 80` chars/page), Map-Reduce `discovery_agent.py`, `investigator_agent.py`, and `runner.py`. | First live oracle run on `practice` confirms **`6/6` culprits (`ground_truth.json` locked)** with all grants cached in master vault. |
| **Phase 3 — Cassette Benchmark, Rule Tuning & `1M` Hardening** | `CassetteAuditClueGateway` + `scripts/bench_practice.py` + `Ticket 11` | Run `K = 5` clean-slate cassette trials + `1x` perturbed-schema trial to iteratively tighten Static/Dynamic rules; trim `app/tests/` (`< 30s`); benchmark `1,000,000`-row synthetic ingest + detect (`< 120s`). | **`>= 4/5` cold runs hit `6/6`**, **`0/30` false accusations**, **`mean <= 20` units**, **`6/6` on `bench_perturbed`**. |

### Technical Risks & Mitigations

| Risk | Likelihood | Impact | Mitigation |
| :--- | :--- | :--- | :--- |
| **Prototype Anron constants leak into `Ticket 05`** | High | Critical | Audit port of `checks_track_b.py` and `rollup_and_sample.py` to ban literal account codes (`CASH 001`, `AP 001`), site IDs (`SITE-06`), and dollar thresholds (`2500000`); test against non-Anron account codes and titles. |
| **`80–120` PBC units (`~500+` HTTP calls) stall on sequential downloads & `db.lock_pbc`** | High | High | Narrow `db.lock_pbc` strictly to DB state transitions, reuse `httpx.Client` keep-alive connections, and run `4` concurrent download workers throttled by `PbcProtocol`'s `60 req/min` slot table (`~9–11 min` total for `120` units). |
| **Hybrid PDFs (selectable header text + embedded receipt/signature image) bypass simple `< 20` char OCR checks** | High | High | Inspect each PDF page's `/Resources -> /XObject` in `pypdf`: trigger `gemini-4-hydrogen` (`Part.from_bytes(..., mime_type="application/pdf")`) whenever a page has a `/Subtype == '/Image'` stream `>= 100x100` px **or** `< 80` extracted chars, slicing only flagged pages on `> 5`-page PDFs. |
| **Regex-only `pbc_document_actors` (`Ticket 08`) misses prose nuance or tags a bystander in an email** | Medium | High | Use `pbc_document_actors` as candidate enrichment, while requiring the Gemini `Cluster Investigator` to read full `pbc_documents.raw_text` and confirm active wrongdoing + exonerate clerks before `dossier update --state ready_to_accuse`. |
| **Subcommand `--json` placement error breaks agent CLI calls** *(currently `cortea status --json` fails if `--json` is passed after subcommand)* | High | Medium | Add `--json` (`default=argparse.SUPPRESS`) to **every** subparser in [cli.py](file:///home/thomas/src/cortea/app/src/cortea/cli.py#L200-L303), not just `detect`/`findings`/`pbc`/`usage`/`docs`/`schema`/`query`. |
