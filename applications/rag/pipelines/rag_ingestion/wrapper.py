# applications/rag/pipelines/rag_ingestion/wrapper.py
# Wrappt die gesamte RAG Ingestion pipeline, so dass sie über eine Registry
# mit einer factory gebaut werden kann und über eine generische FastAPIBridge
# bereitgestellt werden kann 
# 1. RagIngestionSingleWrapper: Erwartet {"source_path": "Pfad"}
# 2. RagIngestionStreamingWarapper: Erwartet bucket name / directory und führt einen scan durch

import logging
from typing import Any, Dict, List, Literal, Optional, Type

from rag.pipelines.rag_ingestion.config import RagIngestionConfig
from rag.pipelines.rag_ingestion.pipeline import RagIngestionPipeline

from pipeline.runner import BasePipelineRunner
from pipeline.wrapper import BasePipelineWrapper

logger = logging.getLogger(__name__)


class RagIngestionSingleWrapper(BasePipelineWrapper):
    """
    Spezifischer Wrapper für die RAG Ingestion Pipeline.
    """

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
        
        if not incoming_payload or "source_path" not in incoming_payload :
            logger.error("❌ [SingleWrapper] Kein Payload übergeben. Im Single-Modus wird ein initialer Input benötigt.")
            return []
        return [incoming_payload]

    @staticmethod
    def _get_attr_or_key(obj: Any, name: str, default: Any = None) -> Any:
        if obj is None:
            return default
        if isinstance(obj, dict):
            return obj.get(name, default)
        return getattr(obj, name, default)

    @classmethod
    def _extract_from_history_pool(
        cls,
        history_pool: Any,
    ) -> tuple[Optional[Any], Optional[Any], Dict[str, Any], Optional[str]]:
        """
        Extrahiert (trace, final_step_obj, stage_statuses, runner_run_id)
        aus dem `history_pool`-Dict eines Single-Pipeline-Laufs.
        """
        stage_statuses: Dict[str, Any] = {}
        trace: Optional[Any] = None
        final_obj: Optional[Any] = None
        runner_run_id: Optional[str] = None

        if not isinstance(history_pool, dict):
            return None, history_pool, stage_statuses, None

        meta = history_pool.get("_meta")
        if isinstance(meta, dict):
            runner_run_id = meta.get("run_id")

        # Bekannte Stage-Namen in Pipeline-Reihenfolge (inkl. Fallback auf Kleinschreibung)
        canonical_stages = (
            ("Extract", ("Extract", "extract")),
            ("Chunk", ("Chunk", "chunk")),
            ("Contextualize", ("Contextualize", "contextualize")),
            ("Embeddings", ("Embeddings", "embeddings", "embed")),
            ("StoreQdrant", ("StoreQdrant", "store_qdrant", "store")),
        )

        seen_keys: set[str] = {"_meta"}

        for canonical_name, candidates in canonical_stages:
            for key in candidates:
                if key in history_pool and history_pool[key] is not None:
                    seen_keys.add(key)
                    step_obj = history_pool[key]
                    final_obj = step_obj

                    status_val = cls._get_attr_or_key(step_obj, "status")
                    if status_val is not None:
                        stage_statuses[canonical_name] = status_val

                    step_trace = cls._get_attr_or_key(step_obj, "trace")
                    if step_trace is not None:
                        trace = step_trace

        # Falls weitere Step-Keys im history_pool liegen
        for key, step_obj in history_pool.items():
            if key not in seen_keys and step_obj is not None:
                final_obj = step_obj
                status_val = cls._get_attr_or_key(step_obj, "status")
                if status_val is not None:
                    stage_statuses[key] = status_val
                step_trace = cls._get_attr_or_key(step_obj, "trace")
                if step_trace is not None:
                    trace = step_trace

        return trace, final_obj, stage_statuses, runner_run_id

    @staticmethod
    def _serialize_issue(issue: Any) -> Dict[str, Any]:
        if hasattr(issue, "model_dump") and callable(issue.model_dump):
            return issue.model_dump(mode="json")
        if isinstance(issue, dict):
            return dict(issue)
        return {
            "code": getattr(issue, "code", "UNKNOWN_ISSUE"),
            "severity": getattr(issue, "severity", "error"),
            "step": getattr(issue, "step", None),
            "message": getattr(issue, "message", str(issue)),
            "retryable": bool(getattr(issue, "retryable", False)),
            "details": dict(getattr(issue, "details", {}) or {}),
        }

    @classmethod
    def _project_doc_observability(cls, history_pool: Any) -> Dict[str, Any]:
        """Projiziert einen Single-Pipeline-Lauf auf ein schlankes Observability- & Steuerungs-Dict."""
        trace, final_obj, stage_statuses, runner_run_id = cls._extract_from_history_pool(
            history_pool
        )

        collected_by_step: Dict[str, Any] = (
            dict(cls._get_attr_or_key(trace, "collected_by_step", {}) or {})
            if trace is not None
            else {}
        )
        step_records: List[Any] = (
            list(cls._get_attr_or_key(trace, "step_records", []) or [])
            if trace is not None
            else []
        )
        raw_issues: List[Any] = (
            list(cls._get_attr_or_key(trace, "issues", []) or [])
            if trace is not None
            else list(cls._get_attr_or_key(final_obj, "issues", []) or [])
        )

        steps_timeline: List[Dict[str, Any]] = []
        summary_by_step: Dict[str, Any] = {}

        for rec in step_records:
            step_name = cls._get_attr_or_key(rec, "step_name", "unknown")
            eval_obj = cls._get_attr_or_key(rec, "evaluation")

            art_obj = collected_by_step.get(step_name)
            step_summary = (
                dict(cls._get_attr_or_key(art_obj, "summary_data", {}) or {})
                if art_obj is not None
                else {}
            )
            if step_summary:
                summary_by_step[step_name] = step_summary

            outcome_val = cls._get_attr_or_key(eval_obj, "outcome")
            outcome_str = outcome_val.value if hasattr(outcome_val, "value") else outcome_val

            steps_timeline.append(
                {
                    "step_name": step_name,
                    "enabled": bool(cls._get_attr_or_key(rec, "enabled", True)),
                    "upstream_allowed": bool(cls._get_attr_or_key(rec, "upstream_allowed", True)),
                    "executed": bool(cls._get_attr_or_key(rec, "executed", False)),
                    "duration_ms": cls._get_attr_or_key(rec, "duration_ms"),
                    "outcome": outcome_str,
                    "reason_code": cls._get_attr_or_key(eval_obj, "reason_code"),
                    "continue_pipeline": cls._get_attr_or_key(eval_obj, "continue_pipeline"),
                    "metrics": dict(cls._get_attr_or_key(eval_obj, "metrics", {}) or {}),
                    "summary": step_summary,
                }
            )

        issues_serialized = [cls._serialize_issue(i) for i in raw_issues]
        error_issues = [i for i in issues_serialized if i.get("severity") == "error"]
        retryable_errors = [i for i in error_issues if bool(i.get("retryable"))]

        final_status = cls._get_attr_or_key(final_obj, "status")
        final_outcome_val = cls._get_attr_or_key(final_obj, "outcome")
        final_outcome = (
            final_outcome_val.value
            if hasattr(final_outcome_val, "value")
            else (final_outcome_val or final_status)
        )

        continue_pipeline = (
            bool(cls._get_attr_or_key(trace, "continue_pipeline", True))
            if trace is not None
            else bool(cls._get_attr_or_key(final_obj, "continue_pipeline", True))
        )
        stopped_by_step = (
            cls._get_attr_or_key(trace, "stopped_by_step")
            if trace is not None
            else cls._get_attr_or_key(final_obj, "stopped_by_step")
        )
        stop_reason_code = (
            cls._get_attr_or_key(trace, "stop_reason_code")
            if trace is not None
            else cls._get_attr_or_key(final_obj, "stop_reason_code")
        )

        source_path = (
            cls._get_attr_or_key(trace, "source_path")
            if trace is not None
            else cls._get_attr_or_key(final_obj, "source_path")
        )
        original_path = (
            cls._get_attr_or_key(trace, "original_path")
            if trace is not None
            else cls._get_attr_or_key(final_obj, "original_path")
        )
        doc_run_id = (
            cls._get_attr_or_key(trace, "run_id")
            if trace is not None
            else cls._get_attr_or_key(final_obj, "run_id")
        ) or original_path

        counts = {
            "chunks_total": cls._get_attr_or_key(final_obj, "chunks_total"),
            "chunks_stored": cls._get_attr_or_key(final_obj, "chunks_stored"),
            "parent_chunks_total": cls._get_attr_or_key(final_obj, "parent_chunks_total"),
            "parent_chunks_stored": cls._get_attr_or_key(final_obj, "parent_chunks_stored"),
        }
        counts = {k: v for k, v in counts.items() if v is not None}

        return {
            "runner_run_id": runner_run_id,
            "run_id": doc_run_id,
            "original_path": original_path,
            "source_path": source_path,
            "asset_id": cls._get_attr_or_key(trace, "asset_id") if trace is not None else None,
            "collection_name": cls._get_attr_or_key(final_obj, "collection_name"),
            "status": final_status or final_outcome,
            "outcome": final_outcome,
            "stage_statuses": stage_statuses,
            "control": {
                "continue_pipeline": continue_pipeline,
                "stopped_by_step": stopped_by_step,
                "stop_reason_code": stop_reason_code,
                "has_errors": len(error_issues) > 0,
                "has_retryable_error": len(retryable_errors) > 0,
                "error_codes": [i.get("code") for i in error_issues if i.get("code")],
                "retryable_error_codes": [
                    i.get("code") for i in retryable_errors if i.get("code")
                ],
            },
            "counts": counts,
            "steps": steps_timeline,
            "summary_by_step": summary_by_step,
            "issues": issues_serialized,
        }

    async def process_results(
        self,
        raw_results: Any,
        config: RagIngestionConfig,
    ) -> dict[str, Any]:
        
        # DEBUG
        # from observability.helper import format_dict_tree
        # print("\nDEBUG (process_results / RagIngestionSingleWrapper):", "=" * 60)
        # print(format_dict_tree(result, max_list_items=20))
        # print("\n", "=" * 60)
        
        status_paths = [
            "Extract.status",
            "Chunk.status",
            "Contextualize.status",
            "Embeddings.status",
            "StoreQdrant.status",
        ]

        status_report = self.aggregate_statuses_from_paths(raw_results, status_paths)
        projected_results = (
            [self._project_doc_observability(raw_results)] if raw_results else []
        )

        return {
            "results": projected_results,
            "status": status_report,
        }
            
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