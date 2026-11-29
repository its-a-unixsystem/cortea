<p align="center">
  <img src="docs/assets/cortea-banner.svg" alt="Cortea — Audit Clue Forensic Investigation Engine" width="100%" />
</p>

<p align="center">
  <a href="#installation">Installation</a> ·
  <a href="#how-to-use">How to Use</a> ·
  <a href="#how-the-algorithm-works">How the Algorithm Works</a> ·
  <a href="docs/cli-reference.md">CLI Reference</a> ·
  <a href="GLOSSARY.md">Domain Glossary</a>
</p>

---

**Cortea** is an agent-driven forensic audit system built for **Big Berlin Hack 2026 — Audit Clue ("Who Cooked the Books?")**. It loads a company's entire General Ledger and Company Records into PostgreSQL, runs deterministic and live-discovered forensic rules at **zero metered cost**, requests only the few transaction documents needed to prove culpability, and systematically clears innocent clerks before any accusation is submitted.

> **Core principle: No proof, no accusation.**  
> Every dataset is isolated in its own PostgreSQL schema, every metered document fetch is cached locally so you never pay twice, and every accusation must pass three automated safety gates before leaving your machine.

### What's Inside

- **Investigation CLI Engine (`app/`):** Pure-Python + PostgreSQL forensic engine (`cortea`) that handles schema-adaptive ingestion, 3-bucket risk scoring, Preparer-Trap protection, Hypothesis Clustering, deduplicated PBC document caching, and 3-gate Case Dossiers.
- **Discovery Agent Workflow:** Inspects unfamiliar company schemas and prose policies (`schema`, `docs`, `query`) and registers live SQL **Dynamic Rules** and parameter overrides in PostgreSQL — **zero Python code changes** needed when moving from `practice` to an unseen `final` company.
- **Interactive Auditor Chat App (`agents/chat/`):** Calm forensic workbench built with Streamlit, Gemini, and optional Gradium voice I/O that drives the `cortea` CLI under the hood and always asks for confirmation before spending metered units or filing an accusation.

---

## Installation

### Prerequisites

- **Python 3.12+**
- **[`uv`](https://docs.astral.sh/uv/)** (manages the `app/` CLI environment cleanly)
- **PostgreSQL 14+** running locally or accessible via `DATABASE_URL`
- Optional: An **Audit Clue API token** (for live PBC fetches/accusations), a **Gemini API key** (for the Chat App), and a **Gradium API key** (for voice input/output)

### Step 1 — Clone the Repository

```bash
git clone <repository-url>
cd cortea
```

### Step 2 — Configure Environment Variables

Copy the example environment file and fill in your PostgreSQL connection and API keys (never commit `.env`):

```bash
cp .env.example .env
```

Key settings to review in `.env`:

```dotenv
# Audit Clue API (app/ accepts either CORTEA_TOKEN or BEARER_TOKEN)
CORTEA_TOKEN=
CORTEA_BASE_URL=https://audit-clue.exe.xyz
DATASET=practice

# PostgreSQL (set DATABASE_URL or individual PG* variables)
DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
# PGHOST=localhost
# PGPORT=5432
# PGUSER=postgres
# PGPASSWORD=
# PGDATABASE=postgres

# Optional: Chat App (agents/chat/)
GEMINI_API_KEY=
DATA_BACKEND=engine
GRADIUM_API_KEY=
```

### Step 3 — Install the Core CLI Engine (`app/`)

```bash
uv sync --project app
```

Verify the CLI is installed and discoverable:

```bash
uv run --project app cortea --help
```

### Step 4 — Verify Your Setup with Tests

```bash
uv run --project app pytest app/tests
```

### Step 5 — Run or Install the Interactive Chat App (Optional)

If you want to investigate through the Streamlit + Gemini + Gradium voice workbench, you can run it directly with `uv` (no manual virtualenv needed):

```bash
uv run --python 3.12 --with-requirements agents/chat/requirements.txt python agents/chat/run.py
```

Or install its dependencies with `pip`:

```bash
python -m pip install -r agents/chat/requirements.txt
python agents/chat/run.py
```

Check that your `.env` keys are detected (values are printed redacted):

```bash
python -m core.config
```

---

## How to Use

You can operate Cortea either through the **Interactive Chat Workbench** (best for guided audits and demos) or directly through the **`cortea` CLI** (best for agents, scripting, and full control).

### Option A — Interactive Auditor Chat App

1. **Ingest the dataset once** so PostgreSQL is populated:
   ```bash
   uv run --project app cortea --dataset practice --ingest --json
   ```
2. **Launch the workbench** (opens **http://localhost:8501**):
   ```bash
   # Recommended: run directly with uv (no manual venv needed; pass extra Streamlit flags at the end)
   uv run --python 3.12 --with-requirements agents/chat/requirements.txt python agents/chat/run.py

   # Or, if you installed with pip:
   python agents/chat/run.py
   ```
3. Open **http://localhost:8501** and ask questions in plain English (or by voice if `GRADIUM_API_KEY` is set):
   - *"Run detection and show me the top hypothesis clusters."*
   - *"Which suppliers are being paid unusually fast?"*
   - *"Preview the PBC cost for the top off-master wire cluster."*
   - The Chat Agent never touches the database directly — every query runs through the read-only `cortea` CLI, and metered PBC fetches or accusations always pop up a confirmation dialog showing the exact unit cost.

### Option B — End-to-End CLI Investigation Workflow

Every investigation follows **4 stages** (`0` Metered Units spent until Stage 4):

#### 1. Ingest & Sanity Check (`0` units)
Load the ledger and all Company Records (CSVs, HTML, PDFs including layout tables, text/JSON, images, and binaries) into an isolated PostgreSQL schema and check double-entry integrity:

```bash
uv run --project app cortea --dataset practice --ingest --json
uv run --project app cortea --dataset practice sanity --json
```

#### 2. Detect Anomalies & Adapt to Company Policies (`0` units)
Run the built-in Static Rules, inspect company policies/tables, and optionally add live company-specific parameters or SQL Dynamic Rules without editing code:

```bash
uv run --project app cortea --dataset practice detect --json
uv run --project app cortea --dataset practice docs search "approval limit" --json

# Example: tune a policy threshold live and re-run detection
uv run --project app cortea --dataset practice rules set-config expense_receipt_cap_cents 7500 --json
uv run --project app cortea --dataset practice rules run --json
```

#### 3. Cluster, Smart-Sample & Fetch Minimal PBC Evidence
Review ranked Hypothesis Clusters, see which `1–3` entries per cluster are most decisive, **always `--dry-run` first**, and fetch only what you need:

```bash
uv run --project app cortea --dataset practice clusters --json
uv run --project app cortea --dataset practice sample --json

# Preview net new cost (0 units spent)
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 --dry-run --json

# Fetch and cache in the local vault (automatically re-attributes blame!)
uv run --project app cortea --dataset practice pbc GJ-2025-0000123 --json

# Check updated suspect rankings and Confidence Tiers
uv run --project app cortea --dataset practice suspects --json
```

#### 4. Build a Case Dossier, Exonerate Innocent Clerks & Accuse
Create a dossier, attach verified citations, record any exonerated clerks, export a walkthrough, and submit only after all 3 safety gates pass:

```bash
uv run --project app cortea --dataset practice dossier create case-01 --name "Jane Doe" --employee-id p-00101 --json
uv run --project app cortea --dataset practice dossier update case-01 --entry GJ-2025-0000123 --doc <doc_id> --json
uv run --project app cortea --dataset practice dossier exonerate case-01 --actor-id <clerk_id> --reason "Routine AP clerk processing paperwork." --json
uv run --project app cortea --dataset practice dossier draft-reasoning case-01 --json
uv run --project app cortea --dataset practice accuse submit case-01 --confirm --json
uv run --project app cortea --dataset practice eval --json
```

> **Need every command, flag, and JSON contract?**  
> See the dedicated **[CLI Command Reference (`docs/cli-reference.md`)](docs/cli-reference.md)**.

---

## How the Algorithm Works

Finding corporate fraud in a 1,000,000-line ledger has two classic traps:
1. **Alert fatigue** — simple red-flag scripts fire thousands of noisy alerts on honest typos and routine end-of-month entries.
2. **Blaming the wrong person** — the person whose name shows up most often on bad invoices is usually an innocent Accounts Payable clerk who simply typed in paperwork handed to them by the real culprit.

Cortea solves both problems with a **two-phase pipeline**: first it screens the entire ledger offline for free, then it spends a tiny evidence budget to prove who actually pulled the strings.

<p align="center">
  <img src="docs/assets/algorithm-pipeline.svg" alt="Cortea Two-Phase Forensic Algorithm Pipeline" width="100%" />
</p>

### 1. Three Independent Risk Buckets (Free Offline Scan)

Instead of treating every warning sign equally, Cortea groups signals into three distinct forensic buckets:

| Bucket | What It Catches | Everyday Examples |
| --- | --- | --- |
| **`B1_CONTROL`**<br>Control Breaks | Someone broke a hard company rule | Paying an unregistered (off-master) payee, approving your own invoice or expense claim, exceeding your approval limit, or using an expired delegation |
| **`B2_CONCEALMENT`**<br>Concealment & Evasion | Someone tried to hide the transaction | Splitting bills just under the `95–100%` approval threshold within 7 days, paying fuzzy-duplicate invoice numbers (`INV-100` & `INV-100-R`), wiring cash straight from the GL to bypass AP, or unshipped manual product sales |
| **`B3_TIMING`**<br>Context & Timing | The timing or statistics look abnormal | Paying one supplier dramatically faster than normal (payment-speed z-score outlier), quarter-end manual entries, or late-period sales reversed by credit notes right after the period closes |

When Cortea encounters a brand-new company with custom policies, the **Discovery Agent** reads the company's prose policy docs and injects live SQL **Dynamic Rules** directly into `B1`, `B2`, or `B3` — no Python changes required.

### 2. Synergy Multiplier & Resolution Discount

A single weird signal is often harmless. **Multiple different kinds of signals on the same journal entry** are a huge red flag. Conversely, an error that was later voided or refunded is almost always an honest mistake.

Cortea combines every entry's signals with one transparent formula:

```text
Final Entry Score  =  Raw Signal Points  ×  Synergy Multiplier  ×  Resolution Factor
```

- **Synergy Multiplier:** Hitting **1 bucket** keeps the score at `1.0×`. Hitting **2 buckets** boosts it to **`1.5×`**. Hitting **all 3 buckets** doubles it to **`2.0×`**.
- **Resolution Discount:** If Cortea detects a matching void, keying-error correction, refund, or offsetting reversal within 45 days, the entry's score is multiplied by **`0.05×`** (a **95% reduction**) so fixed mistakes drop to the bottom.

> **Quick example:**  
> - *Honest mistake:* A clerk accidentally enters a duplicate bill (`35 pts`), then voids it the next day → `35 × 1.0 × 0.05 = 1.75 pts` (ignored).  
> - *Likely fraud:* An off-master wire (`50 pts`, B1) that bypasses AP (`25 pts`, B2) at quarter-end (`10 pts`, B3) → `85 × 2.0 × 1.0 = 170 pts` (top priority).

### 3. The Preparer-Trap Guard (Clearing Innocent Clerks)

When Cortea rolls entry scores up to individual employees, it checks whether an employee looks like a **high-volume routine clerk** (a *Preparer Trap*):

- Handled **`≥ 200` total ledger entries** across **`≥ 30` distinct counterparties**,
- Less than **`25%`** of their flagged risk comes from any single counterparty,
- **Zero** self-approvals, **zero** off-master wires, and **no** high-risk override permissions (like editing payment bank details or overriding duplicate checks).

Anyone matching that profile has their suspect score damped by **`0.30×`** and is tagged `preparer_trap_likely = true`. Meanwhile, someone whose flagged risk is concentrated (`≥ 50%` on a single counterparty) gets a **`+25`** concentration bonus so real insiders rise to the top.

### 4. Hypothesis Clustering & Smart PBC Sampling

Rather than auditing one isolated transaction at a time, Cortea groups related anomalies into **Hypothesis Clusters** (such as *Off-Master Wires*, *Unrecovered Duplicate Billing*, *Rapid-Paid Insider Suppliers*, *Revenue Cutoff*, *Expense Abuse*, or *Inventory Shrinkage*).

For each cluster, `cortea sample` picks just **`1–3` decisive Journal Entries** — for example, the original invoice plus its fuzzy duplicate partner, or a fast-paid invoice plus its cash disbursement. Fetching those few entries through `cortea pbc` stores the resulting **PBC Documents** permanently in a local PostgreSQL vault, guaranteeing **zero repeat charges**.

### 5. Document Re-Attribution & Three-Gate Blaming

Once a PBC document arrives (purchase order, registry extract, bank confirmation, goods receipt, email), Cortea parses its fields, tables, and text to distinguish **passive clerical mentions** (`Entered by:`, `To:`, `CC:`) from **active culpability roles**:

- `override_user` (released a billing hold or overrode a duplicate check)
- `bank_beneficiary` (diverted funds or matched an employee bank account)
- `registry_owner_or_director` (undisclosed beneficial owner of a supplier)
- `goods_receipt_signer`, `payment_terms_setter`, `supplier_onboarder`, `requester`, `correspondence_author`

When an active role appears on a document, blame **automatically shifts off the passive clerk** (damping the clerk further) and onto the real culprit (**`+160` points + role/document bonuses**, promoting them to **`TIER_1_PROVEN`**). Simultaneously, Cortea checks the company's conflict-of-interest register and board resolutions so properly disclosed relationships (*Declared Look-Alikes*) are cleared instead of accused.

Finally, `cortea accuse submit` enforces **three local safety gates** before any accusation can be sent:
1. **Gate 1 — Active Proof:** Suspect must be `TIER_1_PROVEN` (direct active PBC proof) or `TIER_2_CORROBORATED` (PBC + ≥ 2 independent company records). Purely circumstantial (`TIER_3`) leads are blocked.
2. **Gate 2 — Exoneration Checked:** Cited entries must not be excused by a disclosure, valid delegation, board resolution, or ledger reversal.
3. **Gate 3 — Innocent Bystanders Cleared:** Every adjacent Preparer Trap or Declared Look-Alike touching the cited entries must be explicitly exonerated on the Case Dossier.

---

## Project Layout

```text
cortea/
├── app/                     # Pure-Python PostgreSQL investigation CLI engine (`cortea`)
│   ├── src/cortea/          # Stages 1–4 engine, scoring, clustering, PBC vault, dossiers, accusations
│   ├── tests/               # pytest integration & unit test suite
│   └── README.md            # Internal engine notes & PostgreSQL schema summary
├── agents/
│   └── chat/                # Streamlit + Gemini + Gradium voice auditor workbench
├── core/                    # Root .env configuration checker (`python -m core.config`)
├── data/
│   ├── practice/            # Practice dataset: ledger.csv + records/ (committed)
│   ├── final/               # Final dataset (gitignored)
│   └── documents/           # Cached metered PBC binaries per dataset (gitignored)
├── docs/
│   ├── cli-reference.md     # Complete CLI command, flag & JSON contract reference
│   └── assets/              # Banner & algorithm pipeline SVGs
└── GLOSSARY.md              # Canonical domain vocabulary
```

## Further Reading

- **[CLI Command Reference (`docs/cli-reference.md`)](docs/cli-reference.md)** — Every `cortea` command, subcommand, flag, and JSON contract.
- **[Domain Glossary (`GLOSSARY.md`)](GLOSSARY.md)** — Canonical definitions for *Preparer Trap*, *Declared Look-Alike*, *Metered Unit*, *Case Dossier*, and more.
- **[Engine Notes (`app/README.md`)](app/README.md)** — PostgreSQL table layout, reconciliation semantics, and vault behavior.
- **[Chat App Guide (`agents/chat/README.md`)](agents/chat/README.md)** — Running and configuring the Streamlit + Gemini + Gradium workbench.
