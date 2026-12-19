# applications/rag/pipelines/rag_ingestion/wrapper.py
# Wrappt die gesamte RAG Ingestion pipeline, so dass sie über eine Registry
# mit einer factory gebaut werden kann und über eine generische FastAPIBridge
# bereitgestellt werden kann.
# 1. RagIngestionSingleWrapper: Erwartet {"source_path": "Pfad"}
# 2. RagIngestionStreamingWrapper: Erwartet bucket name / directory und führt einen scan durch

# applications/rag/pipelines/rag_ingestion/wrapper.py
# Wrappt die gesamte RAG Ingestion pipeline, so dass sie über eine Registry
# mit einer factory gebaut werden kann und über eine generische FastAPIBridge
# bereitgestellt werden kann.
# 1. RagIngestionSingleWrapper: Erwartet {"source_path": "Pfad"}
# 2. RagIngestionStreamingWrapper: Erwartet bucket name / directory und führt einen scan durch

import logging
from typing import Any, Dict, List, Literal, Optional, Tuple, Type

from pydantic import BaseModel, ConfigDict, Field
from pipeline.runner import BasePipelineRunner
from pipeline.wrapper import BasePipelineWrapper
from rag.pipelines.rag_ingestion.config import RagIngestionConfig
from rag.pipelines.rag_ingestion.contracts import DiagnosticIssue
from rag.pipelines.rag_ingestion.pipeline import RagIngestionPipeline

logger = logging.getLogger(__name__)


class StepTimelineEntry(BaseModel):
    """Einzelner Eintrag im Ausführungs-Zeitstrahl eines Pipeline-Laufs."""

    model_config = ConfigDict(extra="forbid")

    step_name: str
    enabled: bool = True
    upstream_allowed: bool = True
    executed: bool = False
    duration_ms: Optional[float] = None
    outcome: Optional[str] = None
    reason_code: Optional[str] = None
    continue_pipeline: Optional[bool] = None
    metrics: Dict[str, Any] = Field(default_factory=dict)
    summary: Dict[str, Any] = Field(default_factory=dict)


class PipelineControlSummary(BaseModel):
    """Steuerungs- und Fehlerzustand des Gesamtlaufs für Engine, Decision Table & Ledger."""

    model_config = ConfigDict(extra="forbid")

    continue_pipeline: bool = True
    stopped_by_step: Optional[str] = None
    stop_reason_code: Optional[str] = None
    has_errors: bool = False
    has_retryable_error: bool = False
    error_codes: List[str] = Field(default_factory=list)
    retryable_error_codes: List[str] = Field(default_factory=list)


class ProjectedDocumentObservability(BaseModel):
    """Verbindlicher Projektionsvertrag eines Single-Ingestion-Laufs für Engine & Ledger."""

    model_config = ConfigDict(extra="forbid")

    runner_run_id: Optional[str] = None
    run_id: Optional[str] = None
    original_path: Optional[str] = None
    source_path: Optional[str] = None
    asset_id: Optional[str] = None
    collection_name: Optional[str] = None
    status: Optional[str] = None
    outcome: Optional[str] = None
    stage_statuses: Dict[str, Any] = Field(default_factory=dict)
    control: PipelineControlSummary = Field(default_factory=PipelineControlSummary)
    counts: Dict[str, Any] = Field(default_factory=dict)
    steps: List[StepTimelineEntry] = Field(default_factory=list)
    issues: List[Dict[str, Any]] = Field(default_factory=list)


class SingleIngestionProjectionResponse(BaseModel):
    """Äußeres Ergebnisformat von RagIngestionSingleWrapper.process_results."""

    model_config = ConfigDict(extra="forbid")

    results: List[ProjectedDocumentObservability] = Field(default_factory=list)
    status: str = "empty"


class RagIngestionSingleWrapper(BasePipelineWrapper):
    """
    Wrapper für die RAG Ingestion Pipeline im Single-Modus.
    Projiziert den serialisierten history_pool auf einen stabilen Pydantic-Vertrag.
    """

    CANONICAL_STAGES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
        ("Extract", ("Extract", "extract")),
        ("Chunk", ("Chunk", "chunk")),
        ("Contextualize", ("Contextualize", "contextualize")),
        ("Embeddings", ("Embeddings", "embeddings", "embed")),
        ("StoreQdrant", ("StoreQdrant", "store_qdrant", "store")),
    )

    @property
    def pipeline_id(self) -> str:
        return "rag_ingestion_single"

    @property
    def pipeline_class(self) -> Type[RagIngestionPipeline]:
        return RagIngestionPipeline

    @property
    def config_class(self) -> Type[RagIngestionConfig]:
        return RagIngestionConfig

    @property
    def mode(self) -> Literal["single", "streaming"]:
        return "single"

    async def prepare_payloads(
        self,
        runner: BasePipelineRunner,
        config: RagIngestionConfig,
        incoming_payload: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        if not incoming_payload or "source_path" not in incoming_payload:
            logger.error(
                "❌ [SingleWrapper] Kein Payload übergeben. "
                "Im Single-Modus wird ein initialer Input benötigt."
            )
            return []
        return [incoming_payload]

    @staticmethod
    def _enum_or_value(val: Any) -> Any:
        return val.value if hasattr(val, "value") else val

    @staticmethod
    def _read_field(obj: Any, field: str, default: Any = None) -> Any:
        if not isinstance(obj, dict):
            return default
        return obj.get(field, default)

    @classmethod
    def _extract_from_history_pool(
        cls,
        history_pool: Any,
    ) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any], Optional[str]]:
        """
        Liest (trace_dict, final_step_dict, stage_statuses, runner_run_id)
        direkt aus den serialisierten Step-Snapshots des `history_pool`.
        """
        stage_statuses: Dict[str, Any] = {}
        trace_dict: Dict[str, Any] = {}
        final_step: Dict[str, Any] = {}
        runner_run_id: Optional[str] = None

        if not isinstance(history_pool, dict):
            return trace_dict, final_step, stage_statuses, None

        meta = history_pool.get("_meta")
        if isinstance(meta, dict):
            runner_run_id = meta.get("run_id")

        matched_keys: set[str] = {"_meta"}

        for canonical_name, aliases in cls.CANONICAL_STAGES:
            for key in aliases:
                step_snapshot = history_pool.get(key)
                if isinstance(step_snapshot, dict):
                    matched_keys.add(key)
                    final_step = step_snapshot

                    status_val = cls._read_field(step_snapshot, "status")
                    if status_val is not None:
                        stage_statuses[canonical_name] = cls._enum_or_value(status_val)

                    step_trace = cls._read_field(step_snapshot, "trace")
                    if isinstance(step_trace, dict):
                        trace_dict = step_trace
                    break

        for key, step_snapshot in history_pool.items():
            if key in matched_keys or not isinstance(step_snapshot, dict):
                continue
            final_step = step_snapshot
            status_val = cls._read_field(step_snapshot, "status")
            if status_val is not None:
                stage_statuses[key] = cls._enum_or_value(status_val)
            step_trace = cls._read_field(step_snapshot, "trace")
            if isinstance(step_trace, dict):
                trace_dict = step_trace

        return trace_dict, final_step, stage_statuses, runner_run_id

    @staticmethod
    def _serialize_issue(issue: Any) -> Dict[str, Any]:
        if isinstance(issue, DiagnosticIssue):
            return issue.model_dump(mode="json")
        if isinstance(issue, dict):
            return dict(issue)
        return {
            "code": "UNKNOWN_ISSUE",
            "severity": "error",
            "step": None,
            "message": str(issue),
            "retryable": False,
            "details": {},
        }

    @staticmethod
    def _collect_error_codes(
        issues_serialized: List[Dict[str, Any]],
        *,
        retryable_only: bool = False,
    ) -> List[str]:
        codes: List[str] = []
        for issue in issues_serialized:
            if issue.get("severity") != "error":
                continue
            if retryable_only and not bool(issue.get("retryable")):
                continue
            code = issue.get("code")
            if code:
                code_str = str(code).strip()
                if code_str and code_str not in codes:
                    codes.append(code_str)
        return codes

    @classmethod
    def _project_doc_observability(
        cls,
        history_pool: Any,
    ) -> ProjectedDocumentObservability:
        """Projiziert einen Single-Pipeline-Lauf auf das verbindliche Pydantic-Vertragsmodell."""
        trace_dict, final_step, stage_statuses, runner_run_id = cls._extract_from_history_pool(
            history_pool
        )

        collected_by_step = (
            trace_dict.get("collected_by_step")
            if isinstance(trace_dict.get("collected_by_step"), dict)
            else {}
        )
        step_records = (
            trace_dict.get("step_records")
            if isinstance(trace_dict.get("step_records"), list)
            else []
        )
        raw_issues = (
            trace_dict.get("issues")
            if isinstance(trace_dict.get("issues"), list)
            else (
                cls._read_field(final_step, "issues", [])
                if isinstance(cls._read_field(final_step, "issues", []), list)
                else []
            )
        )

        steps_timeline: List[StepTimelineEntry] = []

        for rec in step_records:
            if not isinstance(rec, dict):
                continue
            step_name = str(rec.get("step_name") or "unknown")
            eval_dict = rec.get("evaluation") if isinstance(rec.get("evaluation"), dict) else {}

            art_dict = collected_by_step.get(step_name)
            raw_summary = art_dict.get("summary_data") if isinstance(art_dict, dict) else None
            step_summary = dict(raw_summary) if isinstance(raw_summary, dict) else {}

            outcome_val = cls._enum_or_value(eval_dict.get("outcome"))
            raw_metrics = eval_dict.get("metrics")

            steps_timeline.append(
                StepTimelineEntry(
                    step_name=step_name,
                    enabled=bool(rec.get("enabled", True)),
                    upstream_allowed=bool(rec.get("upstream_allowed", True)),
                    executed=bool(rec.get("executed", False)),
                    duration_ms=rec.get("duration_ms"),
                    outcome=str(outcome_val) if outcome_val is not None else None,
                    reason_code=eval_dict.get("reason_code"),
                    continue_pipeline=eval_dict.get("continue_pipeline"),
                    metrics=dict(raw_metrics) if isinstance(raw_metrics, dict) else {},
                    summary=step_summary,
                )
            )

        issues_serialized = [cls._serialize_issue(i) for i in raw_issues]
        error_codes = cls._collect_error_codes(issues_serialized, retryable_only=False)
        retryable_error_codes = cls._collect_error_codes(
            issues_serialized, retryable_only=True
        )

        final_status = cls._enum_or_value(cls._read_field(final_step, "status"))
        final_outcome = (
            cls._enum_or_value(cls._read_field(final_step, "outcome")) or final_status
        )

        source_path = trace_dict.get("source_path") or cls._read_field(final_step, "source_path")
        original_path = trace_dict.get("original_path") or cls._read_field(
            final_step, "original_path"
        )
        doc_run_id = (
            trace_dict.get("run_id")
            or cls._read_field(final_step, "run_id")
            or original_path
        )

        continue_pipeline = bool(
            trace_dict.get(
                "continue_pipeline",
                cls._read_field(final_step, "continue_pipeline", True),
            )
        )
        stopped_by_step = trace_dict.get("stopped_by_step") or cls._read_field(
            final_step, "stopped_by_step"
        )
        stop_reason_code = trace_dict.get("stop_reason_code") or cls._read_field(
            final_step, "stop_reason_code"
        )

        raw_counts = {
            "chunks_total": cls._read_field(final_step, "chunks_total"),
            "chunks_stored": cls._read_field(final_step, "chunks_stored"),
            "parent_chunks_total": cls._read_field(final_step, "parent_chunks_total"),
            "parent_chunks_stored": cls._read_field(final_step, "parent_chunks_stored"),
        }
        counts = {k: v for k, v in raw_counts.items() if v is not None}

        # Bei Bedarf für Diagnose auskommentierbar:
        # logger.info(
        #     "🧭 [SingleWrapper] run_id=%s status=%s err_codes=%s retry_codes=%s",
        #     doc_run_id,
        #     final_status or final_outcome,
        #     error_codes,
        #     retryable_error_codes,
        # )

        return ProjectedDocumentObservability(
            runner_run_id=runner_run_id,
            run_id=doc_run_id,
            original_path=original_path,
            source_path=source_path,
            asset_id=trace_dict.get("asset_id"),
            collection_name=cls._read_field(final_step, "collection_name"),
            status=str(final_status or final_outcome) if (final_status or final_outcome) else None,
            outcome=str(final_outcome) if final_outcome is not None else None,
            stage_statuses=stage_statuses,
            control=PipelineControlSummary(
                continue_pipeline=continue_pipeline,
                stopped_by_step=stopped_by_step,
                stop_reason_code=stop_reason_code,
                has_errors=len(error_codes) > 0,
                has_retryable_error=len(retryable_error_codes) > 0,
                error_codes=error_codes,
                retryable_error_codes=retryable_error_codes,
            ),
            counts=counts,
            steps=steps_timeline,
            issues=issues_serialized,
        )

    async def process_results(
        self,
        raw_results: Any,
        config: RagIngestionConfig,
    ) -> dict[str, Any]:
        projected_items: List[ProjectedDocumentObservability] = (
            [self._project_doc_observability(raw_results)] if raw_results else []
        )
        overall_status = projected_items[0].status or "empty" if projected_items else "empty"

        # Bei Bedarf für Diagnose auskommentierbar:
        # logger.info(
        #     "📦 [SingleWrapper] process_results stages=%s overall_status=%s",
        #     list(raw_results.keys()) if isinstance(raw_results, dict) else type(raw_results).__name__,
        #     overall_status,
        # )

        response = SingleIngestionProjectionResponse(
            results=projected_items,
            status=overall_status,
        )
        return response.model_dump(mode="json")
            
class RagIngestionStreamingWrapper(BasePipelineWrapper):
    """
    Spezifischer Wrapper für die RAG Ingestion Pipeline.
    Implementiert das Dateiscan-Intro über das Runner-Environment.
    """

    @property
    def pipeline_id(self) -> str:
        return "rag_ingestion_streaming"

    @property
    def pipeline_class(self) -> Type[RagIngestionPipeline]:
        return RagIngestionPipeline

    @property
    def config_class(self) -> Type[RagIngestionConfig]:
        return RagIngestionConfig

    @property
    def mode(self) -> Literal["single", "streaming"]:
        return "streaming"

    async def prepare_payloads(
        self,
        runner: BasePipelineRunner,
        config: RagIngestionConfig,
        incoming_payload: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        
        # Im Streaming-Modus ist der Bucket Pflicht im Payload
        if not incoming_payload or "s3_bucket" not in incoming_payload:
            logger.error("❌ [Streaming] Es wird zwingend ein Payload mit 's3_bucket' benötigt.")
            return []
            
        target_bucket = incoming_payload["s3_bucket"]

        # INTRO: S3/Dateiscan über das im Runner gekapselte Environment
        if hasattr(runner.env, "scan_source_files"):
            # Prüfen, ob in der Config/im Environment ein dynamischer Bucket-Override liegt
            # (Alternativ kann man hier auch direkt aus einem Standard-Dictionary greifen)
            pdf_paths = runner.env.scan_source_files(override_bucket=target_bucket)
            if not pdf_paths:
                logger.error(
                    "❌ Keine Dateien (%s) auf S3/Quelle gefunden.",
                    config.env.s3_glob_pattern,
                    target_bucket
                )
                return []
            return [{"source_path": path} for path in pdf_paths]

        return []

        
    async def process_results(
        self,
        raw_results: list[Any],
        config: RagIngestionConfig,
    ) -> dict[str, Any]:
        """
        OUTRO: Individuelle Aggregation und Projektion der Ingestion-Ergebnisse.
        Reduziert massive Pipeline-States (Chunks/Vectors) auf eine schlanke API-Antwort.
        """
        
        # DEBUG
        #from libs.observability.helper import format_dict_tree
        #print("\nDEBUG (process_results / raw_results):","="*60)
        #print(format_dict_tree(raw_results))
        #print("\n", "="*60)
        # DEBUG

        total_files = len(raw_results)
        total_chunks_stored = 0
        total_parent_chunks_stored = 0        
        
        first_item = raw_results[0] if raw_results else None
        run_id = self._get_by_path(first_item, "_meta.run_id") if first_item else None
        collection_name = self._get_by_path(first_item, "StoreQdrant.extras.collection") if first_item else None
        
        file_reports: list[dict[str, Any]] = []
        file_statuses: list[str] = []

        # Relevante Step-Pfade für jede Datei
        status_paths = [
            "Extract.status",
            "Chunk.status",
            "Contextualize.status",
            "Embeddings.status",
            "StoreQdrant.status",
        ]

        for item in raw_results:
            # 1. Detaillierten Status-Report für das Listenelement erstellen (Punkt 2)
            # Nutzt direkt den Eintrag (Egal ob Dict, Pydantic-Model etc.)
            status_report = self.aggregate_statuses_from_paths(item, status_paths)
            file_status = status_report["status"]
            file_statuses.append(file_status)

            # Meta-Infos auslesen
            source_path = (
                self._get_by_path(item, "Extract.source_path")
                or self._get_by_path(item, "StoreQdrant.source_path")
                or "unknown"
            )

            chunks_count = self._get_by_path(item, "StoreQdrant.chunks_stored") or 0
            parents_count = self._get_by_path(item, "StoreQdrant.parent_chunks_stored") or 0

            # Metrics für erfolgreiche Chunks summieren
            if file_status == "success":
                total_chunks_stored += chunks_count
                total_parent_chunks_stored += parents_count

            # 2. File-Report aufbauen (Punkt 2)
            file_reports.append({
                "source_path": source_path,
                "status": status_report,  # Enthält jetzt {"status": "...", "steps": {...}}
                "chunks_stored": chunks_count,
                "parent_chunks_stored": parents_count,
            })

        # 3. Globale Metriken berechnen (Punkte 3, 4, 5)
        pipeline_status = self.aggregate_status(file_statuses)
        successful_files = sum(1 for s in file_statuses if s == "success")
        failed_files = total_files - successful_files

        # 4. Der neue schlanke Output (ohne 'errors'-Sammlung)
        return {
            "pipeline_status": pipeline_status,
            "run_id": run_id,
            "summary": {
                "total_files": total_files,
                "successful_files": successful_files,
                "failed_files": failed_files,
                "total_chunks_stored": total_chunks_stored,
                "total_parents_stored": total_parent_chunks_stored,
                "collection_name": collection_name,
            },
            "processed_files": file_reports,
        }    