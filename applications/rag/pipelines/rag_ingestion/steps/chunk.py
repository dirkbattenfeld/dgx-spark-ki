# applications/rag/pipelines/rag_ingestion/steps/chunk.py

import logging
import os
from typing import Any, Callable, Dict, List, Optional

from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepExecutionRecord,
    StepOutcome,
    utc_now,
)
from rag.pipelines.rag_ingestion.steps.chunk_models import (
    Chunk,
    ChunkConfig,
    ChunkedDocument,
    ParentChunk,
)
from rag.pipelines.rag_ingestion.steps.extract_models import RawDocument

logger = logging.getLogger(__name__)

STEP_NAME = "chunk"


def _parse_chunks(api_children: Any) -> List[Chunk]:
    if not isinstance(api_children, list):
        return []
    parsed: List[Chunk] = []
    for item in api_children:
        if isinstance(item, dict):
            meta = item.get("meta")
            parsed.append(
                Chunk(
                    text=str(item.get("text") or ""),
                    meta=dict(meta) if isinstance(meta, dict) else {},
                    parent_id=item.get("parent_id"),
                )
            )
    return parsed


def _parse_parents(api_parents: Any) -> List[ParentChunk]:
    if not isinstance(api_parents, list):
        return []
    parsed: List[ParentChunk] = []
    for item in api_parents:
        if isinstance(item, dict):
            meta = item.get("meta")
            parsed.append(
                ParentChunk(
                    id=str(item.get("id") or ""),
                    text=str(item.get("text") or ""),
                    meta=dict(meta) if isinstance(meta, dict) else {},
                )
            )
    return parsed


# ---------------------------------------------------------------------------
# TEIL 1: EVALUATION (Muster A: Step-/Dokument-Gate, alle oder keiner)
# Wertet Chunk-Anzahl, Antwort/Fehler und Schwellenwerte aus.
# ---------------------------------------------------------------------------
def evaluate_chunk_result(
    *,
    raw_response: Optional[Dict[str, Any]],
    chunks: List[Chunk],
    parent_chunks: List[ParentChunk],
    config: ChunkConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    issues: List[DiagnosticIssue] = []
    metrics: Dict[str, Any] = {
        "has_response": bool(raw_response),
        "total_children": len(chunks),
        "total_parents": len(parent_chunks),
    }

    # 1. Technischer Fehler aus dem Client-/Action-Aufruf
    if action_error is not None:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler beim Chunking über Docling: {action_error}",
                retryable=True,
                details={"exception_type": type(action_error).__name__},
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code="chunk_exception",
            metrics=metrics,
            issues=issues,
        )

    # 2. Leere / fehlende Antwort
    if not raw_response:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_EMPTY_RESPONSE",
                severity="error",
                step=STEP_NAME,
                message="Docling hat keine Chunk-Antwort geliefert.",
                retryable=True,
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code="empty_chunk_response",
            metrics=metrics,
            issues=issues,
        )

    # 3. Muster-A-Gate auf Dokument-/Step-Ebene: Mindestanzahl Chunks prüfen
    if len(chunks) < config.min_chunks_required:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_INSUFFICIENT_COUNT",
                severity="warning",
                step=STEP_NAME,
                message=(
                    f"Erzeugte Chunk-Anzahl ({len(chunks)}) liegt unter "
                    f"min_chunks_required ({config.min_chunks_required})."
                ),
                retryable=False,
                details={
                    "actual_chunks": len(chunks),
                    "min_chunks_required": config.min_chunks_required,
                },
            )
        )
        if config.skip_downstream_on_empty_chunks:
            return StepEvaluation(
                step_name=STEP_NAME,
                continue_pipeline=False,
                outcome=StepOutcome.FAILED,
                reason_code="insufficient_chunks",
                metrics=metrics,
                issues=issues,
            )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=True,
            outcome=StepOutcome.DEGRADED,
            reason_code="insufficient_chunks_continued",
            metrics=metrics,
            issues=issues,
        )

    # 4. Regulärer Erfolgsfall (alle Chunks gehen gemeinsam weiter)
    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=StepOutcome.SUCCESS,
        reason_code="chunk_ok",
        metrics=metrics,
        issues=issues,
    )


# ---------------------------------------------------------------------------
# TEIL 2: COLLECT
# Bündelt Informationen aus Input, Chunks und Evaluation für Qdrant & Trace/Ledger.
# ---------------------------------------------------------------------------
def collect_chunk_data(
    *,
    raw_doc: RawDocument,
    chunks: List[Chunk],
    parent_chunks: List[ParentChunk],
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    qdrant_doc_payload: Dict[str, Any] = {
        "chunk_outcome": evaluation.outcome.value,
        "chunk_reason_code": evaluation.reason_code,
        "chunk_count": len(chunks),
        "parent_chunk_count": len(parent_chunks),
    }

    summary_data: Dict[str, Any] = {
        "run_id": raw_doc.original_path,
        "source_path": raw_doc.source_path,
        "original_path": raw_doc.original_path,
        "total_children": len(chunks),
        "total_parents": len(parent_chunks),
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "issue_count": len(evaluation.issues),
    }

    return CollectedStepArtifacts(
        step_name=STEP_NAME,
        qdrant_doc_payload=qdrant_doc_payload,
        qdrant_chunk_overrides={},
        summary_data=summary_data,
    )


# ---------------------------------------------------------------------------
# TEIL 3: RUN
# Steuert Upstream-Gate, Config-Flag, Ausführung, Evaluation, Collect & Trace.
# ---------------------------------------------------------------------------
EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _build_skipped_chunk_document(
    *,
    raw_doc: RawDocument,
    trace: PipelineTrace,
    started_at: Any,
    enabled: bool,
    upstream_allowed: bool,
    reason_code: str,
    continue_pipeline: bool,
    collect_fn: CollectFn,
) -> ChunkedDocument:
    evaluation = StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=continue_pipeline,
        outcome=StepOutcome.SKIPPED,
        reason_code=reason_code,
        metrics={"total_children": 0, "total_parents": 0},
        issues=[],
    )
    artifacts = collect_fn(
        raw_doc=raw_doc,
        chunks=[],
        parent_chunks=[],
        evaluation=evaluation,
    )
    finished_at = utc_now()
    record = StepExecutionRecord(
        step_name=STEP_NAME,
        enabled=enabled,
        upstream_allowed=upstream_allowed,
        executed=False,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=(finished_at - started_at).total_seconds() * 1000.0,
        evaluation=evaluation,
        collected_summary=artifacts.summary_data,
    )
    trace.record_step(record, artifacts)

    return ChunkedDocument(
        source=raw_doc,
        chunks=[],
        parent_chunks=[],
        raw_response={},
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=[],
        trace=trace,
        extras=dict(raw_doc.extras),
    )


async def run_chunk_step(
    raw_doc: RawDocument,
    docling_client: Any,
    config: ChunkConfig,
    *,
    evaluate_fn: EvaluateFn = evaluate_chunk_result,
    collect_fn: CollectFn = collect_chunk_data,
) -> ChunkedDocument:
    started_at = utc_now()
    trace: PipelineTrace = raw_doc.trace or PipelineTrace(
        run_id=raw_doc.original_path,
        source_path=raw_doc.source_path,
        original_path=raw_doc.original_path,
        continue_pipeline=True,
    )
    filename = os.path.basename(raw_doc.source_path)

    upstream_allowed = bool(trace.continue_pipeline)
    enabled = bool(config.enabled)

    # Gate A: Upstream hat Pipeline bereits gestoppt
    if not upstream_allowed:
        return _build_skipped_chunk_document(
            raw_doc=raw_doc,
            trace=trace,
            started_at=started_at,
            enabled=enabled,
            upstream_allowed=False,
            reason_code="upstream_stopped",
            continue_pipeline=False,
            collect_fn=collect_fn,
        )

    # Gate B: Step per Config deaktiviert -> Pipeline läuft weiter
    if not enabled:
        logger.info(f"⏭️ [Chunk] Übersprungen (enabled=False): {filename}")
        return _build_skipped_chunk_document(
            raw_doc=raw_doc,
            trace=trace,
            started_at=started_at,
            enabled=False,
            upstream_allowed=True,
            reason_code="disabled_by_config",
            continue_pipeline=True,
            collect_fn=collect_fn,
        )

    # Reguläre Ausführung des Steps
    logger.info(f"🔄 [Chunk] Leite extrahiertes Dokument weiter: {filename}...")
    raw_response: Dict[str, Any] = {}
    chunks: List[Chunk] = []
    parent_chunks: List[ParentChunk] = []
    action_error: Optional[Exception] = None

    try:
        res = await docling_client.call_async(
            endpoint_name="chunk",
            json_path=raw_doc.json_path,
            source_path=raw_doc.source_path,
            config=config.model_dump(exclude={"extras"}),
        )
        if isinstance(res, dict):
            raw_response = res
            chunks = _parse_chunks(res.get("children"))
            parent_chunks = _parse_parents(res.get("parents"))
    except Exception as exc:
        action_error = exc
        logger.error(f"💥 [Chunk] Fehler beim Chunking für {filename}: {exc}")

    evaluation = evaluate_fn(
        raw_response=raw_response,
        chunks=chunks,
        parent_chunks=parent_chunks,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
        raw_doc=raw_doc,
        chunks=chunks,
        parent_chunks=parent_chunks,
        evaluation=evaluation,
    )

    finished_at = utc_now()
    record = StepExecutionRecord(
        step_name=STEP_NAME,
        enabled=True,
        upstream_allowed=True,
        executed=True,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=(finished_at - started_at).total_seconds() * 1000.0,
        evaluation=evaluation,
        collected_summary=artifacts.summary_data,
    )
    trace.record_step(record, artifacts)

    return ChunkedDocument(
        source=raw_doc,
        chunks=chunks,
        parent_chunks=parent_chunks,
        raw_response=raw_response,
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=list(evaluation.issues),
        trace=trace,
        extras=dict(raw_doc.extras),
    )
