"""Deep InvestigationEngine module skeleton across the 4 live-adaptable stages."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from cortea.adapters.briefing import LlmBriefingAdapter
from cortea.adapters.gateway import AuditClueGateway
from cortea.config import AppConfig
from cortea.models import (
    AccusationResult,
    ActorSuspect,
    CompanyDocumentDetail,
    CompanyDocumentSummary,
    DatasetStatus,
    DetectionReport,
    Dossier,
    DossierState,
    DynamicRuleSpec,
    Finding,
    HypothesisCluster,
    IngestReport,
    InspectionView,
    PbcRequestResult,
    QueryResult,
    RuleBucket,
    RulesCatalog,
    SampleProposal,
    SanityReport,
    ScoreEvaluation,
    Severity,
    TableSchemaInfo,
    UsageSummary,
)


class InvestigationEngine:
    """Single deep module coordinating the 4-stage PostgreSQL investigation pipeline.

    - Stage 1: Schema-adaptive ingest (`ingest`, `run_sanity`)
    - Stage 2: Universal Static Rules & scoring (`run_detection`, `list_findings`)
    - Stage 3: Discovery Agent surface (`list_schema`, `*_company_docs`, `run_readonly_query`, `*_rule*`)
    - Stage 4: Blaming, guarded PBC API, dossiers & score evaluation (`request_pbc`, `dossier`, `accuse`, `evaluate_score`)
    """

    def __init__(
        self,
        config: AppConfig,
        *,
        gateway: AuditClueGateway | None = None,
        briefing: LlmBriefingAdapter | None = None,
    ) -> None:
        self.config = config
        self.gateway = gateway
        self.briefing = briefing

    def get_status(self) -> DatasetStatus:
        """Return schema and investigation status for the active dataset."""
        raise NotImplementedError("InvestigationEngine.get_status is not implemented yet.")

    # -------------------------------------------------------------------------
    # Stage 1: Schema-Adaptive Ingest & Structural Sanity
    # -------------------------------------------------------------------------

    def ingest(
        self,
        *,
        ledger_path: Path | None = None,
        records_dir: Path | None = None,
        from_remote: bool = False,
        reset_schema: bool = False,
    ) -> IngestReport:
        """Stage 1: Bulk-ingest General Ledger and Company Records into an isolated PostgreSQL schema."""
        raise NotImplementedError("Stage 1 ingestion is not implemented yet.")

    def run_sanity(self) -> SanityReport:
        """Stage 1/2: Run structural, double-entry, sequence, and cutoff sanity checks."""
        raise NotImplementedError("Sanity checks are not implemented yet.")

    # -------------------------------------------------------------------------
    # Stage 2: Universal Static Rules (+ Active Dynamic Rules Execution)
    # -------------------------------------------------------------------------

    def run_detection(self) -> DetectionReport:
        """Stage 2: Execute Static Rules, active Dynamic Rules, 3-bucket scoring, and clustering."""
        raise NotImplementedError("Stage 2 detection pipeline is not implemented yet.")

    def list_findings(self, *, severity: Severity | None = None) -> list[Finding]:
        """Stage 2: List persisted Static Rule and Dynamic Rule findings."""
        raise NotImplementedError("InvestigationEngine.list_findings is not implemented yet.")

    # -------------------------------------------------------------------------
    # Stage 3: Agent Discovery Surface (for the Discovery Agent)
    # -------------------------------------------------------------------------

    def list_schema(self, *, table_name: str | None = None) -> list[TableSchemaInfo]:
        """Stage 3: Inspect core and dynamically created `rec_*` PostgreSQL tables."""
        raise NotImplementedError("Stage 3 schema inspection is not implemented yet.")

    def list_company_docs(self, *, kind: str | None = None) -> list[CompanyDocumentSummary]:
        """Stage 3: List extracted HTML and PDF Company Records."""
        raise NotImplementedError("Stage 3 company document listing is not implemented yet.")

    def search_company_docs(
        self,
        query: str,
        *,
        limit: int = 20,
    ) -> list[CompanyDocumentSummary]:
        """Stage 3: Full-text search extracted HTML and PDF Company Records."""
        raise NotImplementedError("Stage 3 company document search is not implemented yet.")

    def get_company_doc(self, doc_path: str) -> CompanyDocumentDetail:
        """Stage 3: Retrieve full extracted text, key-values, and tables for one Company Record."""
        raise NotImplementedError("Stage 3 company document retrieval is not implemented yet.")

    def run_readonly_query(self, sql: str, *, limit: int = 200) -> QueryResult:
        """Stage 3: Execute a read-only SELECT/WITH SQL query against the dataset schema."""
        raise NotImplementedError("Stage 3 read-only SQL query execution is not implemented yet.")

    def list_rules(self) -> RulesCatalog:
        """Stage 3: Return active `rule_config` overrides and registered Dynamic Rules."""
        raise NotImplementedError("Stage 3 rules listing is not implemented yet.")

    def set_rule_config(self, key: str, value: Any) -> RulesCatalog:
        """Stage 3: Persist a live parameter override in PostgreSQL `rule_config`."""
        raise NotImplementedError("Stage 3 rule_config update is not implemented yet.")

    def add_sql_rule(
        self,
        *,
        code: str,
        bucket: RuleBucket,
        points: float,
        severity: Severity,
        sql: str,
        description: str = "",
    ) -> DynamicRuleSpec:
        """Stage 3: Validate and persist a live read-only SQL Dynamic Rule in PostgreSQL."""
        raise NotImplementedError("Stage 3 dynamic SQL rule registration is not implemented yet.")

    def disable_rule(self, code: str) -> RulesCatalog:
        """Stage 3: Disable a registered Dynamic Rule by code."""
        raise NotImplementedError("Stage 3 rule disabling is not implemented yet.")

    # -------------------------------------------------------------------------
    # Stage 4: Blaming, Guarded PBC API & Score Evaluation (for the Chat Agent)
    # -------------------------------------------------------------------------

    def list_clusters(self) -> list[HypothesisCluster]:
        """Stage 4: List ranked Hypothesis Clusters."""
        raise NotImplementedError("Stage 4 cluster listing is not implemented yet.")

    def propose_sample(self, *, max_per_cluster: int = 3) -> list[SampleProposal]:
        """Stage 4: Propose 1-3 decisive Journal Entries per Hypothesis Cluster."""
        raise NotImplementedError("Stage 4 smart-sample proposal is not implemented yet.")

    def list_suspects(self, *, limit: int = 25) -> list[ActorSuspect]:
        """Stage 4: List ranked suspect Actors with Preparer Trap, look-alike, and tier tags."""
        raise NotImplementedError("Stage 4 suspect ranking is not implemented yet.")

    def request_pbc(
        self,
        entry_numbers: Sequence[str],
        *,
        dry_run: bool = False,
    ) -> PbcRequestResult:
        """Stage 4: Preview or fetch metered PBC Documents through the deduplicated vault."""
        raise NotImplementedError("Stage 4 PBC vault is not implemented yet.")

    def get_usage(self) -> UsageSummary:
        """Stage 4: Return Metered Unit consumption and local vault cache counts."""
        raise NotImplementedError("Stage 4 usage reporting is not implemented yet.")

    def inspect(self, target: str) -> InspectionView:
        """Stage 4: Inspect an Actor, Counterparty, Cluster, Journal Entry, Record, or PBC Document."""
        raise NotImplementedError("Stage 4 entity/document inspection is not implemented yet.")

    def create_dossier(self, *, slug: str, actor_name: str, employee_id: str) -> Dossier:
        """Stage 4: Create a new Case Dossier."""
        raise NotImplementedError("Stage 4 dossier creation is not implemented yet.")

    def update_dossier(
        self,
        slug: str,
        *,
        state: DossierState | None = None,
        add_entries: Sequence[str] = (),
        add_documents: Sequence[str] = (),
        add_records: Sequence[str] = (),
        reasoning: str | None = None,
    ) -> Dossier:
        """Stage 4: Update citations, state, or reasoning on an existing Case Dossier."""
        raise NotImplementedError("Stage 4 dossier update is not implemented yet.")

    def exonerate_actor(self, slug: str, *, actor_id: str, reason: str) -> Dossier:
        """Stage 4: Record an exonerated Preparer Trap or Declared Look-Alike on a Case Dossier."""
        raise NotImplementedError("Stage 4 dossier exoneration tracking is not implemented yet.")

    def draft_dossier_reasoning(self, slug: str) -> str:
        """Stage 4: Draft plain-text Accusation reasoning strictly from local dossier citations."""
        raise NotImplementedError("Stage 4 dossier reasoning draft is not implemented yet.")

    def get_dossier(self, slug: str) -> Dossier:
        """Stage 4: Load a persisted Case Dossier."""
        raise NotImplementedError("Stage 4 dossier retrieval is not implemented yet.")

    def export_dossier(self, slug: str, *, output_path: Path | None = None) -> str:
        """Stage 4: Export a self-contained Markdown walkthrough report."""
        raise NotImplementedError("Stage 4 dossier Markdown export is not implemented yet.")

    def submit_accusation(self, slug: str, *, confirm: bool = False) -> AccusationResult:
        """Stage 4: Validate Case Dossier gates locally and submit an Accusation."""
        raise NotImplementedError("Stage 4 accusation submission is not implemented yet.")

    def list_accusations(self) -> list[AccusationResult]:
        """Stage 4: List submitted or standing Accusations."""
        raise NotImplementedError("Stage 4 accusation listing is not implemented yet.")

    def withdraw_accusation(self, accusation_id: str) -> AccusationResult:
        """Stage 4: Withdraw a standing Accusation in final mode."""
        raise NotImplementedError("Stage 4 accusation withdrawal is not implemented yet.")

    def evaluate_score(self) -> ScoreEvaluation:
        """Stage 4: Evaluate Accusation accuracy, confidence tiers, and Metered Unit efficiency."""
        raise NotImplementedError("Stage 4 score evaluation is not implemented yet.")
