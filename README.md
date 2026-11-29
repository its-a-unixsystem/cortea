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

Imagine you must find a few cheaters inside a company list of 1,000,000 money entries. Two big traps usually stop people:

1. **Too many false alarms.** Simple warning scripts flag thousands of honest typos.
2. **Blaming the wrong person.** The person whose name shows up most on bad bills is often an innocent clerk. That clerk only typed in the bills that someone else handed them.

Cortea avoids both traps in two phases. First, it checks the whole list offline for free (`0` budget points). Next, it buys only a few proof papers to prove who really did it.

<p align="center">
  <img src="docs/assets/algorithm-pipeline.svg" alt="How the Cortea Algorithm Works" width="100%" />
</p>

### Simple Word Guide

Here is what the main words mean in plain English:

| Word | Simple Meaning |
| --- | --- |
| **Ledger** | The company's big list of every dollar moving in or out. |
| **Entry** (*Journal Entry*) | One money event in the ledger, such as paying one bill. |
| **Counterparty** | The outside person or company on the other side of a payment (a supplier or customer). |
| **Bucket** | A group for one kind of warning sign. |
| **Synergy** | When different kinds of warning signs hit the same entry at once. Together they are much more suspicious than alone. |
| **Void / Reversal** | A later entry that cancels or fixes an earlier mistake. |
| **Preparer Trap** | An innocent clerk who types in hundreds of bills for other staff. Their name appears on bad entries only because typing bills is their daily job. |
| **Cluster** (*Hypothesis Cluster*) | A bundle of suspicious entries that look like the same trick (for example, five fake bills to the same supplier). |
| **PBC Document** | A proof paper from the company, such as an invoice, bank slip, email, or signed receipt. Asking for one entry's papers costs `1` **Metered Unit** (1 point from your budget). |
| **Re-attribution** | Moving blame off the clerk who typed the entry and onto the person who ordered or hid the trick. |
| **Declared Look-Alike** | An employee who has a link to a supplier, but already told the company about it honestly. |
| **Confidence Tier** | A grade (`Tier 1`, `Tier 2`, `Tier 3`) that shows how strong your proof is. |
| **Safety Gate** | An automatic check that stops an accusation unless the proof is complete. |

---

### Step 1 — Sort Clues into 3 Buckets (Free)

Cortea reads every entry in the ledger and gives it points for each warning sign. It sorts signs into three **buckets**:

| Bucket | What It Looks For | Simple Examples |
| --- | --- | --- |
| **Bucket 1 — Broken Rules** (`B1_CONTROL`) | Someone broke a clear company rule. | Paying a supplier not on the approved list. Approving your own bill. Approving more money than your limit allows. |
| **Bucket 2 — Hiding Tricks** (`B2_CONCEALMENT`) | Someone tried to hide what they did. | Splitting one big bill into small bills just under the review limit (`95%–100%`). Paying the same invoice twice with tiny name changes (`INV-100` and `INV-100-R`). Sending a bank wire straight from cash to skip normal bill checks. |
| **Bucket 3 — Odd Timing** (`B3_TIMING`) | The timing looks strange compared to normal work. | Paying one supplier much faster than every other supplier. Posting manual entries on the last days of a quarter. Recording a big sale right before the year ends, then cancelling it right after. |

When Cortea audits a brand-new company, the **Discovery Agent** reads that company's rule books. It adds new live SQL rules into Bucket 1, 2, or 3 with no code changes.

### Step 2 — Multiply Synergy and Cut Fixed Mistakes (Free)

One warning sign can be an accident. Two or three different kinds of signs on the same entry are a strong clue. At the same time, an error that someone fixed later is usually an honest mistake.

Cortea scores each entry with one simple formula:

```text
Entry Score  =  Clue Points  ×  Synergy  ×  Fix Check
```

- **Synergy:** Clues in **1 bucket** stay at `1.0×`. Clues in **2 buckets** multiply by **`1.5×`**. Clues in **all 3 buckets** double (**`2.0×`**).
- **Fix Check (Void / Reversal):** If Cortea finds a matching void, correction, or refund within 45 days, it multiplies the score by **`0.05×`**. That cuts the score by **95%**, so fixed typos fall to the bottom.

> **Example:**
> - **Honest typo:** A clerk enters the same bill twice (`35` points), then voids it the next day.  
>   Score: `35 × 1.0 × 0.05 = 1.75` points → ignored.
> - **Likely trick:** An unlisted bank wire (`50` points, Bucket 1) skips normal bill checks (`25` points, Bucket 2) at quarter-end (`10` points, Bucket 3).  
>   Score: `85 × 2.0 × 1.0 = 170` points → top priority.

### Step 3 — Protect Innocent Clerks (Free)

Next, Cortea adds up scores for each employee. Before ranking suspects, it runs the **Preparer-Trap Guard** to spot busy, innocent clerks.

An employee gets tagged as a likely **Preparer Trap** if all of these are true:
- They handled **`200` or more** entries across **`30` or more** counterparties.
- Less than **`25%`** of their flagged risk comes from any one counterparty.
- They have **zero** self-approvals, **zero** unlisted wires, and **no** special override powers (such as editing bank accounts or bypassing duplicate checks).

Cortea cuts their suspect score to **`0.30×`** so they do not get blamed by mistake. By contrast, if **`50%` or more** of someone's flagged risk points to one single counterparty, Cortea adds **`+25`** bonus points. Real insiders float to the top.

### Step 4 — Group Entries into Clusters and Pick 1–3 Samples

Looking at one entry at a time wastes budget. Instead, Cortea bundles related suspicious entries into **Clusters** — one cluster per suspected trick (such as *Unlisted Wires to Company X*, *Duplicate Bills*, or *Fast-Paid Supplier Y*).

For each cluster, `cortea sample` picks only the **`1` to `3` best entries** to inspect (for example, one original bill plus its look-alike duplicate). When you fetch those entries with `cortea pbc`, Cortea saves the **PBC Documents** in a local database vault. You never pay twice for the same entry.

### Step 5 — Read the Proof Papers and Move Blame

When a proof paper arrives (an invoice, email, bank slip, company registry, or signed receipt), Cortea reads who played an **active role**, not just who typed the form:

- **Passive mentions** (`Entered by:`, `To:`, `CC:`) do **not** prove guilt.
- **Active roles** point to the real culprit:
  - Someone who overrode a hold or duplicate check (`override_user`)
  - Someone whose bank account received the money (`bank_beneficiary`)
  - Someone listed as a hidden owner or director of a supplier (`registry_owner_or_director`)
  - Someone who signed a fake delivery receipt, changed payment terms, onboarded a fake supplier, or sent an email ordering staff to skip checks

When Cortea finds an active role in a proof paper, it runs **re-attribution**:
1. It pushes the innocent clerk's score even lower.
2. It adds **`+160` points** (plus bonuses) to the real culprit and upgrades them to **`TIER_1_PROVEN`**.
3. It checks the company's conflict-of-interest list and board approvals so honest **Declared Look-Alikes** are cleared, not accused.

### Step 6 — Pass All 3 Safety Gates Before Accusing

You cannot send an accusation until the case passes **three automatic Safety Gates**:

1. **Gate 1 — Strong Proof:** The suspect must reach **`TIER_1_PROVEN`** (direct active proof in a PBC Document) or **`TIER_2_CORROBORATED`** (PBC Document plus at least `2` independent company records). Weak guesses (`TIER_3_CIRCUMSTANTIAL`) are blocked.
2. **Gate 2 — No Honest Excuse:** The cited entries cannot be covered by a conflict-of-interest disclosure, a valid manager delegation, a board approval, or a void/refund.
3. **Gate 3 — Innocent Clerks Cleared:** Every innocent clerk (**Preparer Trap**) or honest **Declared Look-Alike** who touched those entries must be clearly marked as innocent on the Case Dossier.

If any gate fails, Cortea blocks the accusation locally. **No proof, no accusation.**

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
