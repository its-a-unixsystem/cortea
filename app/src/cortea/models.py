"""Public domain data structures returned across the InvestigationEngine interface."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any


class Severity(StrEnum):
    """Finding and rule severity levels."""

    INFO = "INFO"
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class RuleBucket(StrEnum):
    """Three-bucket synergy scoring categories for Static and Dynamic Rules."""

    B1_CONTROL = "B1_CONTROL"
    B2_CONCEALMENT = "B2_CONCEALMENT"
    B3_TIMING = "B3_TIMING"


class ConfidenceTier(StrEnum):
    """Stage 4 evidentiary blame confidence tiers."""

    TIER_1_PROVEN = "TIER_1_PROVEN"
    TIER_2_CORROBORATED = "TIER_2_CORROBORATED"
    TIER_3_CIRCUMSTANTIAL = "TIER_3_CIRCUMSTANTIAL"


class ClusterKind(StrEnum):
    """Built-in hypothesis cluster categories (custom Dynamic Rule kinds are also allowed as str)."""

    SHELL_OR_OFF_MASTER_WIRE = "SHELL_OR_OFF_MASTER_WIRE"
    RAPID_PAID_INSIDER_SUPPLIER = "RAPID_PAID_INSIDER_SUPPLIER"
    UNRECOVERED_DUPLICATE_BILLING = "UNRECOVERED_DUPLICATE_BILLING"
    REVENUE_CUTOFF_OR_FAKE_SALES = "REVENUE_CUTOFF_OR_FAKE_SALES"
    EXPENSE_REIMBURSEMENT_FRAUD = "EXPENSE_REIMBURSEMENT_FRAUD"
    INVENTORY_SHRINKAGE_OR_MISCOUNT = "INVENTORY_SHRINKAGE_OR_MISCOUNT"
    COVENANT_OR_TAX_VARIANCE = "COVENANT_OR_TAX_VARIANCE"
    GHOST_OR_LEAVER_PAYROLL = "GHOST_OR_LEAVER_PAYROLL"
    DYNAMIC_RULE = "DYNAMIC_RULE"


class DossierState(StrEnum):
    """Lifecycle states for a Case Dossier."""

    LEAD = "lead"
    INVESTIGATING = "investigating"
    CLEARED_INNOCENT = "cleared_innocent"
    READY_TO_ACCUSE = "ready_to_accuse"
    ACCUSED = "accused"
    WITHDRAWN = "withdrawn"


@dataclass(frozen=True, slots=True)
class DatasetStatus:
    """High-level status of an isolated PostgreSQL dataset schema."""

    dataset: str
    schema_exists: bool
    journal_entries_count: int = 0
    journal_lines_count: int = 0
    dynamic_tables_count: int = 0
    company_documents_count: int = 0
    dynamic_rules_count: int = 0
    findings_count: int = 0
    clusters_count: int = 0
    cached_pbc_entries_count: int = 0
    dossiers_count: int = 0


@dataclass(frozen=True, slots=True)
class IngestReport:
    """Summary of Stage 1 schema-adaptive PostgreSQL COPY ingestion."""

    dataset: str
    journal_entries_loaded: int
    journal_lines_loaded: int
    records_loaded: int
    dynamic_tables_created: tuple[str, ...] = ()
    company_documents_loaded: int = 0
    sanity_passed: bool = True


@dataclass(frozen=True, slots=True)
class SanityCheckItem:
    """Single structural or cutoff check outcome."""

    code: str
    passed: bool
    summary: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SanityReport:
    """Summary of Stage 1/2 structural and cutoff verification."""

    dataset: str
    passed: bool
    checks: tuple[SanityCheckItem, ...] = ()


@dataclass(frozen=True, slots=True)
class Finding:
    """Deterministic Static Rule or Dynamic Rule exception finding."""

    code: str
    severity: Severity
    summary: str
    entry_number: str | None = None
    actor_id: str | None = None
    record_ref: str | None = None


@dataclass(frozen=True, slots=True)
class Reconciliation:
    """Tie-out results for one period or schedule, in integer cents."""

    kind: str
    record_ref: str
    checked_rows: int
    variance_cents: int
    unmatched_rows: int = 0


@dataclass(frozen=True, slots=True)
class DetectionReport:
    """Summary of Stage 2 Static Rules, Stage 3 Dynamic Rules, and cluster roll-ups."""

    dataset: str
    static_findings_count: int
    dynamic_hits_count: int
    scored_entries_count: int
    clusters_count: int
    suspects_count: int
    reconciliations: tuple[Reconciliation, ...] = ()
    metered_units: int = 0


@dataclass(frozen=True, slots=True)
class TableSchemaInfo:
    """Stage 3 schema description for a fixed or dynamically ingested PostgreSQL table."""

    table_name: str
    kind: str
    row_count: int
    columns: tuple[tuple[str, str], ...] = ()
    source_path: str | None = None
    preamble: dict[str, Any] = field(default_factory=dict)
    sample_rows: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True, slots=True)
class CompanyDocumentSummary:
    """Stage 3 summary entry for an extracted HTML or PDF Company Record."""

    doc_path: str
    doc_kind: str
    title: str
    snippet: str = ""
    subject_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class CompanyDocumentDetail:
    """Stage 3 full extracted content of an HTML or PDF Company Record."""

    doc_path: str
    doc_kind: str
    title: str
    raw_text: str
    kv: dict[str, Any] = field(default_factory=dict)
    tables: tuple[Any, ...] = ()
    subject_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class QueryResult:
    """Stage 3 read-only SQL query result for the Discovery Agent."""

    dataset: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]
    row_count: int
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class DynamicRuleSpec:
    """Stage 3 live SQL detection rule persisted in PostgreSQL."""

    code: str
    bucket: RuleBucket
    points: float
    severity: Severity
    sql: str
    description: str = ""
    enabled: bool = True


@dataclass(frozen=True, slots=True)
class RulesCatalog:
    """Stage 3 view of live rule_config overrides and registered Dynamic Rules."""

    dataset: str
    config_overrides: dict[str, Any] = field(default_factory=dict)
    dynamic_rules: tuple[DynamicRuleSpec, ...] = ()


@dataclass(frozen=True, slots=True)
class HypothesisCluster:
    """Ranked Hypothesis Cluster grouping related anomalous Journal Entries."""

    cluster_id: str
    kind: str
    title: str
    score: float
    entry_numbers: tuple[str, ...] = ()
    candidate_actor_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SampleProposal:
    """Stage 4 Smart-Sample PBC proposal for a Hypothesis Cluster."""

    cluster_id: str
    kind: str
    proposed_entry_numbers: tuple[str, ...]
    net_new_unit_cost: int
    cached_entry_numbers: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ActorSuspect:
    """Stage 4 ranked Actor blame summary with Preparer Trap and Confidence Tier tags."""

    actor_id: str
    name: str
    role_code: str | None
    score: float
    confidence_tier: ConfidenceTier = ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    preparer_trap_likely: bool = False
    declared_interest: bool = False
    pbc_documents_linked: int = 0


@dataclass(frozen=True, slots=True)
class PbcDocumentRef:
    """Metadata for a granted and cached PBC Document."""

    document_id: str
    entry_number: str
    filename: str
    sha256: str
    local_path: Path | None = None


@dataclass(frozen=True, slots=True)
class PbcRequestResult:
    """Result or dry-run preview of a Stage 4 guarded PBC request."""

    dataset: str
    dry_run: bool
    requested_entries: tuple[str, ...]
    cached_entries: tuple[str, ...]
    net_new_units: int
    documents: tuple[PbcDocumentRef, ...] = ()


@dataclass(frozen=True, slots=True)
class UsageSummary:
    """Metered Unit budget and local PBC vault cache summary."""

    dataset: str
    units_used: int
    units_limit: int | None
    cached_entries_count: int
    cached_documents_count: int


@dataclass(frozen=True, slots=True)
class InspectionView:
    """Structured inspection payload for an Actor, Counterparty, Cluster, Entry, or Document."""

    target: str
    kind: str
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Dossier:
    """Stage 4 Case Dossier linking Culprit proof, exonerations, and confidence gates."""

    slug: str
    dataset: str
    state: DossierState
    actor_name: str
    employee_id: str
    confidence_tier: ConfidenceTier = ConfidenceTier.TIER_3_CIRCUMSTANTIAL
    gate_active_proof: bool = False
    gate_exoneration_checked: bool = False
    entry_numbers: tuple[str, ...] = ()
    document_ids: tuple[str, ...] = ()
    record_paths: tuple[str, ...] = ()
    exonerated_actors: tuple[tuple[str, str], ...] = ()
    reasoning: str = ""


@dataclass(frozen=True, slots=True)
class AccusationResult:
    """Outcome of submitting, listing, or withdrawing a formal Accusation."""

    dataset: str
    accusation_id: str | None
    actor_name: str
    employee_id: str
    status: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ScoreEvaluation:
    """Stage 4 evaluation of Accusation accuracy, confidence tiers, and Metered Unit efficiency."""

    dataset: str
    accusations_submitted: int
    culprits_found: int | None
    culprits_total: int
    wrong_accusations: int | None
    standing_accusations: int
    remaining_slots: int | None
    metered_units_used: int
    tier_counts: dict[str, int] = field(default_factory=dict)
    details: tuple[dict[str, Any], ...] = ()
