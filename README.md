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

**Cortea** is an agent-driven forensic audit system built for **Big Berlin Hack 2026 — Audit Clue ("Who Cooked the Books?")**. It loads a company's entire General Ledger and Company Records into a database on ClickHouse, runs deterministic and live-discovered forensic rules at **zero metered cost**, requests only the few transaction documents needed to prove culpability, and systematically clears innocent clerks before any accusation is submitted.

> **Core principle: No proof, no accusation.**  
> Every dataset is isolated in its own schema in the database on ClickHouse, every metered document fetch is cached locally so you never pay twice, and every accusation must pass three automated safety gates before leaving your machine.

### What's Inside

- **Investigation CLI Engine (`app/`):** Pure-Python forensic engine (`cortea`) backed by a database on ClickHouse that handles schema-adaptive ingestion, 3-bucket risk scoring, Preparer-Trap protection, Hypothesis Clustering, deduplicated PBC document caching, and 3-gate Case Dossiers.
- **Discovery Agent Workflow:** Inspects unfamiliar company schemas and prose policies (`schema`, `docs`, `query`) and registers live SQL **Dynamic Rules** and parameter overrides in the database on ClickHouse — **zero Python code changes** needed when moving from `practice` to an unseen `final` company.
- **Interactive Auditor Chat App (`agents/chat/`):** Calm forensic workbench built with Streamlit, Gemini, and optional Gradium voice I/O that drives the `cortea` CLI under the hood and always asks for confirmation before spending metered units or filing an accusation.

---

## Installation

### Prerequisites

- **Python 3.12+**
- **[`uv`](https://docs.astral.sh/uv/)** (manages the `app/` CLI environment cleanly)
- A **database on ClickHouse** (running locally or on ClickHouse Cloud)
- Optional: An **Audit Clue API token** (for live PBC fetches/accusations), a **Gemini API key** (for the Chat App), and a **Gradium API key** (for voice input/output)

### Step 1 — Clone the Repository

```bash
git clone <repository-url>
cd cortea
```

### Step 2 — Configure Environment Variables

Copy the example environment file and fill in your database on ClickHouse connection and API keys (never commit `.env`):

```bash
cp .env.example .env
```

Key settings to review in `.env`:

```dotenv
# Audit Clue API (app/ accepts either CORTEA_TOKEN or BEARER_TOKEN)
CORTEA_TOKEN=
CORTEA_BASE_URL=https://audit-clue.exe.xyz
DATASET=practice

# Database on ClickHouse (ClickHouse Cloud or local Docker)
CLICKHOUSE_HOST=
CLICKHOUSE_PORT=8443
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=
CLICKHOUSE_DB=cortea
CLICKHOUSE_SECURE=true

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

1. **Ingest the dataset once** so the database on ClickHouse is populated:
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
Load the ledger and all Company Records (CSVs, HTML, PDFs including layout tables, text/JSON, images, and binaries) into an isolated schema in the database on ClickHouse and check double-entry integrity:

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

Imagine you must find a few cheaters inside a company list of 1,000,000 money entries. Two big problems usually stop people:

1. **Too many false alarms.** Simple scripts flag thousands of honest typos.
2. **Blaming the wrong person.** The person whose name shows up most on bad bills is often an innocent clerk. That clerk only typed in the bills that someone else handed them.

There is also a budget rule. Checking the company's ledger on your computer costs **0 server points**. Asking the Audit Clue server for transaction proof papers (such as a specific invoice, bank slip, or email) costs **1 server point per entry**.

Cortea solves all three problems in two phases. First, it checks the whole ledger on your computer using **0 server points**. Next, it spends only a few server points on the exact proof papers needed to prove who really did it.

<p align="center">
  <img src="docs/assets/algorithm-pipeline.svg" alt="How the Cortea Algorithm Works" width="100%" />
</p>

### Step 1 — Sort Clues into 3 Groups (0 Server Points)

Cortea reads every money entry in the ledger and gives it points for each warning sign. It sorts warning signs into three groups:

| Group | What It Looks For | Simple Examples |
| --- | --- | --- |
| **Group 1 — Broken Rules** | Someone broke a clear company rule. | Paying a supplier not on the approved list. Approving your own bill. Approving more money than your limit allows. |
| **Group 2 — Hiding Tricks** | Someone tried to hide what they did. | Splitting one big bill into small bills just under the review limit (`95%–100%`). Paying the same invoice twice with tiny name changes (`INV-100` and `INV-100-R`). Sending a bank wire straight from cash to skip normal bill checks. |
| **Group 3 — Odd Timing** | The timing looks strange compared to normal work. | Paying one supplier much faster than every other supplier. Posting manual entries on the last days of a quarter. Recording a big sale right before the year ends, then cancelling it right after. |

When Cortea audits a brand-new company, the Discovery Agent reads that company's rule books. It adds new live SQL rules into Group 1, 2, or 3 with no code changes.

### Step 2 — Add Combo Bonus and Cut Fixed Typos (0 Server Points)

One warning sign can be an accident. Two or three different kinds of signs on the same entry are a strong clue. At the same time, a mistake that someone fixed later is usually an honest typo.

Cortea scores each entry with one simple formula:

```text
Entry Score  =  Clue Points  ×  Combo Bonus  ×  Fix Check
```

- **Combo Bonus:** Clues in **1 group** stay at `1.0×`. Clues in **2 groups** multiply by **`1.5×`**. Clues in **all 3 groups** double (**`2.0×`**).
- **Fix Check:** If Cortea finds a matching cancellation, correction, or refund within 45 days, it multiplies the score by **`0.05×`**. That cuts the score by **95%**, so fixed typos fall to the bottom.

> **Example:**
> - **Honest typo:** A clerk enters the same bill twice (`35` points), then cancels it the next day.  
>   Score: `35 × 1.0 × 0.05 = 1.75` points → ignored.
> - **Likely trick:** An unlisted bank wire (`50` points, Group 1) skips normal bill checks (`25` points, Group 2) at quarter-end (`10` points, Group 3).  
>   Score: `85 × 2.0 × 1.0 = 170` points → top priority.

### Step 3 — Protect Busy Clerks (0 Server Points)

Next, Cortea adds up scores for each employee. Before ranking suspects, it checks whether an employee is just a busy office clerk typing bills all day.

Cortea shields an employee as a likely innocent clerk when all of these are true:
- They handled **`200` or more** entries across **`30` or more** suppliers or customers.
- Less than **`25%`** of their flagged risk comes from any single supplier or customer.
- They have **zero** self-approvals, **zero** unlisted wires, and **no** special override powers (such as editing bank details or bypassing duplicate checks).

Cortea cuts that clerk's suspect score to **`0.30×`** so they stay off the top suspect list. By contrast, if **`50%` or more** of someone's flagged risk points to one single supplier or customer, Cortea adds **`+25`** bonus points. Real insiders float to the top.

### Step 4 — Group Linked Entries and Pick 1–3 to Check

Checking one entry at a time wastes server points. Instead, Cortea bundles linked suspicious entries that look like one trick — for example, five unlisted wires to the same company, or a pair of duplicate bills.

For each bundle, `cortea sample` picks only the **`1` to `3` best entries** to check (such as the original bill plus its look-alike duplicate). When you fetch those entries with `cortea pbc`, Cortea saves the proof papers in a local database. You never spend a server point twice for the same entry.

### Step 5 — Read the Proof Papers and Move Blame

When a proof paper arrives (an invoice, email, bank slip, company record, or signed receipt), Cortea looks for who actually caused the trick — not just who typed the form:

- **Typing or copying** (`Entered by:`, `To:`, `CC:`) does **not** prove guilt.
- **Active actions** point to the real culprit:
  - Overriding a billing hold or duplicate check
  - Receiving the money in their own bank account
  - Secretly owning or directing the supplier company
  - Signing a fake delivery receipt, changing payment terms, setting up a fake supplier, or sending an email telling staff to skip checks

When Cortea finds one of those active actions on a proof paper, it moves blame automatically:
1. It lowers the innocent clerk's score even more.
2. It adds **`+160` points** (plus bonuses) to the real culprit and marks the case as **Proven (`Tier 1`)**.
3. It checks the company's conflict-of-interest list and board approvals so an employee who already disclosed their link honestly is cleared, not accused.

### Step 6 — Pass All 3 Final Checks Before Accusing

You cannot send an accusation until the case passes **three automatic checks**:

1. **Check 1 — Strong Proof:** You must have direct proof in a proof paper (**Tier 1**), or a proof paper backed by at least `2` independent company records (**Tier 2**). Weak guesses (**Tier 3**) are blocked.
2. **Check 2 — No Honest Excuse:** The entries cannot be covered by an honest conflict-of-interest disclosure, a valid manager permission, a board approval, or a cancellation/refund.
3. **Check 3 — Innocent Clerks Cleared:** Every busy clerk or honest employee who touched those entries must be explicitly marked as innocent on the case file.

If any check fails, Cortea stops the accusation on your computer. **No proof, no accusation.**

---

## Project Layout

```text
cortea/
├── app/                     # Pure-Python investigation CLI engine (`cortea`) on ClickHouse
│   ├── src/cortea/          # Stages 1–4 engine, scoring, clustering, PBC vault, dossiers, accusations
│   ├── tests/               # pytest integration & unit test suite
│   └── README.md            # Internal engine notes & database schema summary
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
- **[Engine Notes (`app/README.md`)](app/README.md)** — Database table layout on ClickHouse, reconciliation semantics, and vault behavior.
- **[Chat App Guide (`agents/chat/README.md`)](agents/chat/README.md)** — Running and configuring the Streamlit + Gemini + Gradium workbench.
