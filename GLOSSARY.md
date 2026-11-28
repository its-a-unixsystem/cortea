# Cortea Audit Clue

Forensic audit investigation domain for identifying individuals who perpetrated corporate accounting wrongdoing while exonerating innocent bystanders, using minimal metered document requests.

## Agents & Operators

**Auditor**:
The human investigator (or live-demo presenter) reviewing leads, inspecting primary evidence, and confirming formal **Accusations**.
_Avoid_: End user, client

**Chat Agent**:
The top-level conversational AI orchestrator that interacts with the **Auditor**, drives the investigation stages from **Dataset** ingestion through **Case Dossier** review, and coordinates **Accusations**.
_Avoid_: UI bot, wrapper agent, assistant

**Discovery Agent**:
The autonomous AI investigator that inspects newly ingested **Company Records** and **General Ledger** structures for an unfamiliar company, extracts company-specific policy rules, explores anomalies, and registers **Dynamic Rules** without modifying application code.
_Avoid_: Ingestion bot, rule hardcoder, scraper

## Data & Evidence

**Dataset**:
An isolated investigation case (practice or final) comprising one **General Ledger**, one archive of **Company Records**, and its own **Metered Unit** and **Accusation** state.
_Avoid_: Environment, tenant, instance

**General Ledger**:
The complete, free export of posted **Journal Lines** grouped into balanced **Journal Entries** for the company under audit.

**Journal Entry**:
A balanced accounting event grouping two or more **Journal Lines**, which is the unit of request, billing, and citation for **PBC Documents** and **Accusations**.
_Avoid_: Transaction row, line item

**Journal Line**:
An individual debit or credit leg within a **Journal Entry**, which is never valid as a standalone request unit for **PBC Documents**.

**Company Records**:
The free archive of general governance, master-data, policy, contractual, schedule, and financial-statement documents held by the company and listed in its index.
_Avoid_: Static attachments, PBC files

**PBC Document**:
A transaction-level Prepared-by-Client supporting record (such as a purchase order, supplier invoice, goods receipt, stores log, registry extract, bank confirmation, expense receipt, or correspondence) retrieved on demand for a **Journal Entry**.
_Avoid_: Free record, general record

**Metered Unit**:
The efficiency cost (one unit per **Journal Entry** requested in every served **PBC Document** call, charged again on repeat requests) tracked on the competition leaderboard.
_Avoid_: Token cost, API credit

## Detection & Attribution

**Actor**:
A person associated with the company (employee, manager, executive, preparer, approver, claimant, or sales representative) who may be either a **Culprit** or an innocent look-alike.

**Counterparty**:
An external organization or individual (supplier, customer, lessor, lender, insurer, tax authority, or unregistered payee) transacting with the company.
_Avoid_: Account, third party

**Static Rule**:
A dataset-agnostic accounting, internal-control, schedule-reconciliation, or statistical check that runs automatically after ingestion without knowing the company's custom prose policies.
_Avoid_: Hardcoded company check

**Dynamic Rule**:
A live parameter override or read-only analytical rule registered at runtime (typically by the **Discovery Agent**) after reading a new company's policies, contracts, and record schemas, requiring zero code changes.
_Avoid_: Patch, hotfix

**Hypothesis Cluster**:
A grouped set of related anomalous **Journal Entries** sharing a suspected wrongdoing pattern, **Counterparty**, or **Actor** cohort, used to select a minimal sample of **PBC Documents**.
_Avoid_: Raw alert list

**Preparer Trap**:
An innocent clerical **Actor** (such as an accounts payable or accounts receivable specialist) whose name appears frequently on flagged **Journal Entries** solely because entering or paying received paperwork is their routine job.
_Avoid_: False positive row

**Declared Look-Alike**:
An **Actor** whose outside relationship with a **Counterparty** appears suspicious in the **General Ledger** but is properly disclosed in the company's conflict-of-interest register.

## Blaming & Verdict

**Culprit**:
An **Actor** proven by **PBC Documents** and **Company Records** to bear knowing responsibility for cooking the books or misappropriating assets.
_Avoid_: Flagged user, top scorer

**Case Dossier**:
The structured evidentiary file for a candidate **Culprit**, linking their identity, involved **Journal Entries**, granted **PBC Documents**, cited **Company Records**, exonerated **Preparer Traps** or **Declared Look-Alikes**, evidentiary confidence score, and plain-text reasoning.
_Avoid_: Ticket, report blob

**Accusation**:
A formal claim submitted to the Audit Clue server naming one **Culprit** with supporting **Journal Entries**, granted **PBC Documents**, and written reasoning (scored immediately in `practice` and held as a withdrawable standing claim in `final`).
