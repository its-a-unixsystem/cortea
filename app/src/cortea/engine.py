"""Deep InvestigationEngine module skeleton across the 4 live-adaptable stages."""

from __future__ import annotations

import io
import os
import shutil
import tempfile
import uuid
import zipfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from cortea import (
    accusations,
    clustering,
    db,
    discovery,
    dossiers,
    dynamic_rules,
    inspection,
    ledger,
    pbc,
    records,
    static_rules,
)
from cortea.adapters.briefing import (
    LiveLlmBriefingAdapter,
    LlmBriefingAdapter,
    StubLlmBriefingAdapter,
)
from cortea.adapters.gateway import (
    AuditClueGateway,
    CassetteAuditClueGateway,
    FakeAuditClueAdapter,
    HttpAuditClueAdapter,
    validate_accusation_id,
)
from cortea.adapters.ocr import (
    GeminiHydrogenOcrAdapter,
    NoopOcrAdapter,
    OcrAdapter,
)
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
        ocr: OcrAdapter | None = None,
    ) -> None:
        self.config = config
        self.gateway = gateway
        if briefing is None:
            briefing = (
                LiveLlmBriefingAdapter(api_key=config.gemini_api_key, model=config.gemini_model)
                if config.gemini_api_key
                else StubLlmBriefingAdapter()
            )
        self.briefing: LlmBriefingAdapter = briefing
        if ocr is None:
            disable_live_ocr = (
                os.environ.get("CORTEA_DISABLE_LIVE_OCR", "").strip().lower() in {"1", "true", "yes"}
            )
            if (
                config.gemini_api_key
                and not isinstance(gateway, FakeAuditClueAdapter)
                and not disable_live_ocr
            ):
                ocr = GeminiHydrogenOcrAdapter(
                    api_key=config.gemini_api_key,
                    model=config.ocr_gemini_model,
                )
            else:
                ocr = NoopOcrAdapter()
        self.ocr: OcrAdapter = ocr

    def get_status(self) -> DatasetStatus:
        """Return schema and investigation status for the active dataset."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            if not db.schema_exists(conn, schema_name):
                return DatasetStatus(dataset=schema_name, schema_exists=False)

            tables = db.existing_tables(conn, schema_name)

            def _count(tbl: str) -> int:
                return db.table_row_count(conn, schema_name, tbl) if tbl in tables else 0

            dynamic_tables_count = sum(1 for t in tables if t.startswith("rec_"))
            dynamic_rules_count = (
                dynamic_rules.count_enabled_rules(conn, schema_name)
                if "dynamic_rules" in tables
                else 0
            )
            return DatasetStatus(
                dataset=schema_name,
                schema_exists=True,
                journal_entries_count=_count("journal_entries"),
                journal_lines_count=_count("journal_lines"),
                dynamic_tables_count=dynamic_tables_count,
                company_documents_count=_count("company_documents"),
                dynamic_rules_count=dynamic_rules_count,
                findings_count=_count("findings"),
                clusters_count=_count("hypothesis_clusters"),
                cached_pbc_entries_count=_count("pbc_entry_cache"),
                dossiers_count=_count("dossiers"),
            )

    # -------------------------------------------------------------------------
    # Stage 1: Schema-Adaptive Ingest & Structural Sanity
    # -------------------------------------------------------------------------

    def _get_gateway(self) -> AuditClueGateway:
        if self.gateway is not None:
            return self.gateway
        if os.environ.get("CORTEA_GATEWAY_MODE", "").strip().lower() == "cassette":
            source_schema = (
                os.environ.get("CORTEA_CASSETTE_SOURCE_SCHEMA", "practice").strip() or "practice"
            )
            state_file_env = os.environ.get("CORTEA_CASSETTE_STATE_FILE")
            if not state_file_env:
                raise ValueError(
                    "CORTEA_CASSETTE_STATE_FILE environment variable is required in cassette mode."
                )
            state_file = Path(state_file_env)
            gt_env = os.environ.get("CORTEA_GROUND_TRUTH_PATH")
            ground_truth_path = Path(gt_env) if gt_env and gt_env.strip() else None
            live_fb = (
                os.environ.get("CORTEA_CASSETTE_LIVE_FALLBACK", "true").strip().lower()
                not in {"0", "false", "no"}
            )
            return CassetteAuditClueGateway(
                config=self.config,
                source_schema=source_schema,
                state_file=state_file,
                ground_truth_path=ground_truth_path,
                live_fallback=live_fb,
            )
        return HttpAuditClueAdapter(
            base_url=self.config.base_url,
            bearer_token=self.config.bearer_token,
        )

    def _download_remote_dataset(
        self,
        *,
        dataset: str,
        target_ledger: Path,
        target_records: Path,
    ) -> None:
        gateway = self._get_gateway()
        ledger_bytes = gateway.download_dataset_archive(dataset, "ledger.csv")
        records_zip_bytes = gateway.download_dataset_archive(dataset, "records.zip")

        target_ledger.parent.mkdir(parents=True, exist_ok=True)
        target_records.parent.mkdir(parents=True, exist_ok=True)

        stage_ledger: Path | None = None
        stage_records: Path | None = None
        backup_ledger: Path | None = None
        backup_records: Path | None = None
        ledger_published = False
        records_published = False

        try:
            fd, tmp_ledger = tempfile.mkstemp(
                prefix=".ledger_stage_", dir=str(target_ledger.parent)
            )
            stage_ledger = Path(tmp_ledger)
            with os.fdopen(fd, "wb") as fh:
                fh.write(ledger_bytes)

            stage_records = Path(
                tempfile.mkdtemp(prefix=".records_stage_", dir=str(target_records.parent))
            )
            resolved_stage_root = stage_records.resolve()

            with zipfile.ZipFile(io.BytesIO(records_zip_bytes)) as zf:
                infos = [info for info in zf.infolist() if not info.is_dir()]
                strip_records_prefix = bool(infos) and all(
                    info.filename.startswith("records/") for info in infos
                )
                for info in infos:
                    rel_name = (
                        info.filename.removeprefix("records/")
                        if strip_records_prefix
                        else info.filename
                    )
                    if not rel_name:
                        continue
                    dest = (stage_records / rel_name).resolve()
                    if not dest.is_relative_to(resolved_stage_root):
                        raise ValueError(f"Unsafe path in records.zip archive: {info.filename!r}")
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(zf.read(info))

            # Publish both artifacts together, restoring the previous pair if publication fails.
            token = uuid.uuid4().hex[:12]
            if target_ledger.exists():
                backup_ledger = target_ledger.parent / f".ledger_bak_{token}"
                os.replace(target_ledger, backup_ledger)
            if target_records.exists():
                backup_records = target_records.parent / f".records_bak_{token}"
                os.rename(target_records, backup_records)

            os.replace(stage_ledger, target_ledger)
            ledger_published = True
            stage_ledger = None

            os.rename(stage_records, target_records)
            records_published = True
            stage_records = None
        except Exception:
            if records_published and target_records.exists():
                shutil.rmtree(target_records, ignore_errors=True)
            if backup_records is not None and backup_records.exists():
                os.rename(backup_records, target_records)
            if ledger_published and target_ledger.exists():
                target_ledger.unlink(missing_ok=True)
            if backup_ledger is not None and backup_ledger.exists():
                os.replace(backup_ledger, target_ledger)
            raise
        else:
            if backup_ledger is not None and backup_ledger.exists():
                backup_ledger.unlink(missing_ok=True)
            if backup_records is not None and backup_records.exists():
                shutil.rmtree(backup_records, ignore_errors=True)
        finally:
            if stage_ledger is not None and stage_ledger.exists():
                stage_ledger.unlink(missing_ok=True)
            if stage_records is not None and stage_records.exists():
                shutil.rmtree(stage_records, ignore_errors=True)

    def ingest(
        self,
        *,
        ledger_path: Path | None = None,
        records_dir: Path | None = None,
        from_remote: bool = False,
        reset_schema: bool = False,
    ) -> IngestReport:
        """Stage 1: Bulk-ingest General Ledger and Company Records into an isolated PostgreSQL schema."""
        schema_name = db.validate_schema_name(self.config.dataset)
        target_ledger = ledger_path or self.config.ledger_path
        target_records = records_dir or self.config.records_dir
        assert target_ledger is not None
        assert target_records is not None

        if from_remote:
            self._download_remote_dataset(
                dataset=schema_name,
                target_ledger=target_ledger,
                target_records=target_records,
            )

        with db.connect(self.config) as conn:
            db.ensure_schema(conn, schema_name, reset=reset_schema)
            static_rules.ensure_storage(conn)
            static_rules.clear_findings(conn)
            records_summary = records.ingest_records(
                conn, schema_name, target_records, ocr=self.ocr,
            )
            entries_loaded, lines_loaded = ledger.ingest_ledger(conn, schema_name, target_ledger)
            records.classify_account_archetypes(conn, schema_name)
            sanity_report = ledger.run_ledger_sanity(conn, schema_name)
            conn.commit()

        return IngestReport(
            dataset=schema_name,
            journal_entries_loaded=entries_loaded,
            journal_lines_loaded=lines_loaded,
            records_loaded=records_summary.records_loaded,
            dynamic_tables_created=records_summary.dynamic_tables_created,
            company_documents_loaded=records_summary.company_documents_loaded,
            sanity_passed=sanity_report.passed,
        )

    def run_sanity(self) -> SanityReport:
        """Stage 1/2: Run structural, double-entry, sequence, and cutoff sanity checks."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            if not db.schema_exists(conn, schema_name):
                raise ValueError(
                    f"Dataset {schema_name!r} has not been ingested yet. "
                    f"Run 'cortea --dataset {schema_name} --ingest' first."
                )
            tables = db.existing_tables(conn, schema_name)
            if "journal_lines" not in tables or "journal_entries" not in tables:
                raise ValueError(
                    f"Dataset {schema_name!r} has not been ingested yet (missing ledger tables). "
                    f"Run 'cortea --dataset {schema_name} --ingest' first."
                )
            db.set_search_path(conn, schema_name)
            return ledger.run_ledger_sanity(conn, schema_name)

    # -------------------------------------------------------------------------
    # Stage 2: Universal Static Rules (+ Active Dynamic Rules Execution)
    # -------------------------------------------------------------------------

    def run_detection(self) -> DetectionReport:
        """Run deterministic Static Rules offline and replace the current findings."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return static_rules.detect(conn, schema_name)

    def list_findings(self, *, severity: Severity | None = None) -> list[Finding]:
        """Return persisted findings in severity order, optionally filtered by severity."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return static_rules.list_findings(conn, schema_name, severity)

    # -------------------------------------------------------------------------
    # Stage 3: Agent Discovery Surface (for the Discovery Agent)
    # -------------------------------------------------------------------------

    def list_schema(self, *, table_name: str | None = None) -> list[TableSchemaInfo]:
        """Stage 3: Inspect core and dynamically created `rec_*` PostgreSQL tables."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return discovery.list_schema(conn, schema_name, table_name=table_name)

    def list_company_docs(self, *, kind: str | None = None) -> list[CompanyDocumentSummary]:
        """Stage 3: List extracted HTML and PDF Company Records."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return discovery.list_company_docs(conn, schema_name, kind=kind)

    def search_company_docs(
        self,
        query: str,
        *,
        limit: int = 20,
    ) -> list[CompanyDocumentSummary]:
        """Stage 3: Full-text search extracted HTML and PDF Company Records."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return discovery.search_company_docs(conn, schema_name, query, limit=limit)

    def get_company_doc(self, doc_path: str) -> CompanyDocumentDetail:
        """Stage 3: Retrieve full extracted text, key-values, and tables for one Company Record."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return discovery.get_company_doc(conn, schema_name, doc_path)

    def run_readonly_query(self, sql: str, *, limit: int = 200) -> QueryResult:
        """Stage 3: Execute a read-only SELECT/WITH SQL query against the dataset schema."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return discovery.run_readonly_query(conn, schema_name, sql, limit=limit)

    def list_rules(self) -> RulesCatalog:
        """Stage 3: Return active `rule_config` overrides and registered Dynamic Rules."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dynamic_rules.list_rules(conn, schema_name)

    def set_rule_config(self, key: str, value: Any) -> RulesCatalog:
        """Stage 3: Persist a live parameter override in PostgreSQL `rule_config`."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dynamic_rules.set_rule_config(conn, schema_name, key, value)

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
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dynamic_rules.add_sql_rule(
                conn,
                schema_name,
                code=code,
                bucket=bucket,
                points=points,
                severity=severity,
                rule_sql=sql,
                description=description,
            )

    def disable_rule(self, code: str) -> RulesCatalog:
        """Stage 3: Disable a registered Dynamic Rule by code."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dynamic_rules.disable_rule(conn, schema_name, code)

    # -------------------------------------------------------------------------
    # Stage 4: Blaming, Guarded PBC API & Score Evaluation (for the Chat Agent)
    # -------------------------------------------------------------------------

    def list_clusters(self) -> list[HypothesisCluster]:
        """Stage 4: List ranked Hypothesis Clusters."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return clustering.list_clusters(conn, schema_name)

    def propose_sample(self, *, max_per_cluster: int = 3) -> list[SampleProposal]:
        """Stage 4: Propose 1-3 decisive Journal Entries per Hypothesis Cluster."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return clustering.propose_sample(conn, schema_name, max_per_cluster=max_per_cluster)

    def list_suspects(self, *, limit: int = 25) -> list[ActorSuspect]:
        """Stage 4: List ranked suspect Actors with Preparer Trap, look-alike, and tier tags."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return clustering.list_suspects(conn, schema_name, limit=limit)

    def request_pbc(
        self,
        entry_numbers: Sequence[str],
        *,
        dry_run: bool = False,
    ) -> PbcRequestResult:
        """Stage 4: Preview or fetch metered PBC Documents through the deduplicated vault."""
        schema_name = db.validate_schema_name(self.config.dataset)
        gateway = None if dry_run else self._get_gateway()
        with db.connect(self.config) as conn:
            return pbc.execute_pbc_request(
                conn,
                schema_name=schema_name,
                entry_numbers=entry_numbers,
                dry_run=dry_run,
                gateway=gateway,
                vault_dir=self.config.vault_dir,
                config=self.config,
                ocr=self.ocr,
            )

    def get_usage(self) -> UsageSummary:
        """Stage 4: Return Metered Unit consumption and local vault cache counts."""
        schema_name = db.validate_schema_name(self.config.dataset)
        gateway = self._get_gateway()
        with db.connect(self.config) as conn:
            return pbc.get_usage_summary(
                conn, schema_name=schema_name, gateway=gateway, config=self.config,
            )

    def inspect(self, target: str) -> InspectionView:
        """Stage 4: Inspect an Actor, Counterparty, Cluster, Journal Entry, Record, or PBC Document."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return inspection.inspect_target(conn, schema_name, target)

    def create_dossier(self, *, slug: str, actor_name: str, employee_id: str) -> Dossier:
        """Stage 4: Create a new Case Dossier."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.create_dossier(
                conn,
                schema_name,
                slug=slug,
                actor_name=actor_name,
                employee_id=employee_id,
            )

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
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.update_dossier(
                conn,
                schema_name,
                slug,
                state=state,
                add_entries=add_entries,
                add_documents=add_documents,
                add_records=add_records,
                reasoning=reasoning,
            )

    def exonerate_actor(self, slug: str, *, actor_id: str, reason: str) -> Dossier:
        """Stage 4: Record an exonerated Preparer Trap or Declared Look-Alike on a Case Dossier."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.exonerate_actor(
                conn,
                schema_name,
                slug,
                actor_id=actor_id,
                reason=reason,
            )

    def draft_dossier_reasoning(self, slug: str) -> str:
        """Stage 4: Draft plain-text Accusation reasoning strictly from local dossier citations."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.draft_dossier_reasoning(
                conn,
                schema_name,
                slug,
                briefing=self.briefing,
            )

    def get_dossier(self, slug: str) -> Dossier:
        """Stage 4: Load a persisted Case Dossier."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.get_dossier(conn, schema_name, slug)

    def export_dossier(self, slug: str, *, output_path: Path | None = None) -> str:
        """Stage 4: Export a self-contained Markdown walkthrough report."""
        schema_name = db.validate_schema_name(self.config.dataset)
        with db.connect(self.config) as conn:
            return dossiers.export_dossier(
                conn,
                schema_name,
                slug,
                output_path=output_path,
            )

    def submit_accusation(self, slug: str, *, confirm: bool = False) -> AccusationResult:
        """Stage 4: Validate Case Dossier gates locally and submit an Accusation."""
        schema_name = db.validate_schema_name(self.config.dataset)
        if not confirm:
            raise ValueError(
                "Refusing to submit Accusation without explicit confirmation. "
                "Re-run with --confirm (confirm=True)."
            )
        gateway = self._get_gateway()
        with db.connect(self.config) as conn:
            return accusations.submit_accusation(
                conn,
                schema_name,
                slug,
                confirm=confirm,
                gateway=gateway,
                config=self.config,
            )

    def list_accusations(self) -> list[AccusationResult]:
        """Stage 4: List submitted or standing Accusations."""
        schema_name = db.validate_schema_name(self.config.dataset)
        gateway = self._get_gateway()
        with db.connect(self.config) as conn:
            return accusations.list_accusations(
                conn, schema_name, gateway=gateway, config=self.config,
            )

    def withdraw_accusation(self, accusation_id: str) -> AccusationResult:
        """Stage 4: Withdraw a standing Accusation in final mode."""
        schema_name = db.validate_schema_name(self.config.dataset)
        safe_id = validate_accusation_id(accusation_id)
        gateway = self._get_gateway()
        with db.connect(self.config) as conn:
            return accusations.withdraw_accusation(
                conn,
                schema_name,
                safe_id,
                gateway=gateway,
                config=self.config,
            )

    def evaluate_score(self) -> ScoreEvaluation:
        """Stage 4: Evaluate Accusation accuracy, confidence tiers, and Metered Unit efficiency."""
        schema_name = db.validate_schema_name(self.config.dataset)
        gateway = self._get_gateway()
        with db.connect(self.config) as conn:
            return accusations.evaluate_score(
                conn,
                schema_name,
                gateway=gateway,
                config=self.config,
            )
