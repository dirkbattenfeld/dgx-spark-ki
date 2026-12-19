# applications/rag/pipelines/rag_ingestion/steps/chunk.py

import logging
import os
from datetime import datetime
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

EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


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


def _chunk_observation(
    raw_response: Dict[str, Any],
    chunks: List[Chunk],
    parent_chunks: List[ParentChunk],
) -> Dict[str, Any]:
    """
    Normalisiert die Roh-/Mapping-Ausgabe des /chunk-Endpunkts in:
    - Basis-/Ankerfelder für Bewertung und Gate-Entscheidung
    - das kanonische `chunk_metrics`-Dict aus Docling
    """
    response_meta = (
        dict(raw_response["metadata"])
        if isinstance(raw_response.get("metadata"), dict)
        else {}
    )
    chunk_metrics: Dict[str, Any] = {}
    if isinstance(raw_response.get("chunk_metrics"), dict):
        chunk_metrics = dict(raw_response["chunk_metrics"])
    elif isinstance(response_meta.get("chunk_metrics"), dict):
        chunk_metrics = dict(response_meta["chunk_metrics"])

    total_children = len(chunks)
    total_parents = len(parent_chunks)
    non_empty_children = sum(1 for c in chunks if c.text and c.text.strip())
    empty_children_count = total_children - non_empty_children
    empty_chunks_skipped = int(chunk_metrics.get("empty_chunks_skipped") or 0)
    has_usable_chunks = non_empty_children > 0

    return {
        "has_response": bool(raw_response),
        "total_children": total_children,
        "total_parents": total_parents,
        "non_empty_children": non_empty_children,
        "empty_children_count": empty_children_count,
        "empty_chunks_skipped": empty_chunks_skipped,
        "has_usable_chunks": has_usable_chunks,
        "tokenizer": response_meta.get("tokenizer"),
        "chunks_path": raw_response.get("chunks_path"),
        "chunk_metrics": chunk_metrics,
    }


def evaluate_chunk_result(
    *,
    raw_response: Optional[Dict[str, Any]],
    chunks: List[Chunk],
    parent_chunks: List[ParentChunk],
    observation: Optional[Dict[str, Any]] = None,
    config: ChunkConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    obs = observation or _chunk_observation(
        raw_response=raw_response or {},
        chunks=chunks,
        parent_chunks=parent_chunks,
    )

    chunk_metrics = (
        dict(obs["chunk_metrics"])
        if isinstance(obs.get("chunk_metrics"), dict)
        else {}
    )
    total_children = int(obs.get("total_children") or 0)
    total_parents = int(obs.get("total_parents") or 0)
    non_empty_children = int(obs.get("non_empty_children") or 0)
    empty_children_count = int(obs.get("empty_children_count") or 0)
    empty_chunks_skipped = int(obs.get("empty_chunks_skipped") or 0)
    has_usable_chunks = bool(obs.get("has_usable_chunks"))

    # Bewertungs-Metriken inkl. Service-Rohmetriken ohne doppelte Verschachtelung
    metrics: Dict[str, Any] = {
        "has_response": bool(raw_response),
        "total_children": total_children,
        "total_parents": total_parents,
        "non_empty_children": non_empty_children,
        "empty_children_count": empty_children_count,
        "empty_chunks_skipped": empty_chunks_skipped,
        "has_usable_chunks": has_usable_chunks,
        "tokenizer": obs.get("tokenizer"),
        "chunks_path": obs.get("chunks_path"),
        "chunk_metrics": chunk_metrics,
    }

    issues: List[DiagnosticIssue] = []

    # 1. Technischer Fehler beim Aufruf des Microservices
    if action_error is not None:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler beim Chunking über Docling: {action_error}",
                retryable=True,
                details={
                    "reasons": ["chunk_exception"],
                    "exception_type": type(action_error).__name__,
                },
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED,
            reason_code="chunk_exception",
            metrics=metrics,
            issues=issues,
        )

    # 2. Komplett leere Antwort
    if not raw_response:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_EMPTY_RESPONSE",
                severity="error",
                step=STEP_NAME,
                message="Docling hat keine Chunk-Antwort geliefert.",
                retryable=True,
                details={"reasons": ["empty_chunk_response"]},
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED,
            reason_code="empty_chunk_response",
            metrics=metrics,
            issues=issues,
        )

    # 3. Grundlegender Abbruch: keine Chunks oder nur leere Chunks erzeugt
    no_result_reasons: List[str] = []
    if total_children == 0:
        no_result_reasons.append("no_chunks_generated")
    elif not has_usable_chunks:
        no_result_reasons.append("only_empty_chunks_generated")

    if no_result_reasons:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_NO_USABLE_CHUNKS",
                severity="error",
                step=STEP_NAME,
                message=(
                    f"Chunking lieferte keine verwertbaren Chunks "
                    f"({', '.join(no_result_reasons)})."
                ),
                retryable=False,
                details={
                    "reasons": no_result_reasons,
                    "total_children": total_children,
                    "non_empty_children": non_empty_children,
                    "empty_children_count": empty_children_count,
                    "empty_chunks_skipped": empty_chunks_skipped,
                },
            )
        )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=False,
            outcome=StepOutcome.FAILED,
            reason_code=no_result_reasons[0],
            metrics=metrics,
            issues=issues,
        )

    # 4. Optionale Mindestanzahl an Chunks (konfigurierbar)
    if non_empty_children < config.min_chunks_required:
        issues.append(
            DiagnosticIssue(
                code="CHUNK_INSUFFICIENT_COUNT",
                severity="warning",
                step=STEP_NAME,
                message=(
                    f"Erzeugte verwertbare Chunk-Anzahl ({non_empty_children}) liegt unter "
                    f"min_chunks_required ({config.min_chunks_required})."
                ),
                retryable=False,
                details={
                    "reasons": ["insufficient_chunks"],
                    "actual_chunks": total_children,
                    "non_empty_children": non_empty_children,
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

    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=StepOutcome.SUCCESS,
        reason_code="chunk_ok",
        metrics=metrics,
        issues=issues,
    )


def collect_chunk_data(
    *,
    chunks: List[Chunk],
    parent_chunks: List[ParentChunk],
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    non_empty_children = int(
        evaluation.metrics.get(
            "non_empty_children", sum(1 for c in chunks if c.text and c.text.strip())
        )
    )
    empty_children_count = int(
        evaluation.metrics.get("empty_children_count", len(chunks) - non_empty_children)
    )
    has_usable_chunks = bool(
        evaluation.metrics.get("has_usable_chunks", non_empty_children > 0)
    )

    qdrant_doc_payload: Dict[str, Any] = {
        "chunk_outcome": evaluation.outcome.value,
        "chunk_reason_code": evaluation.reason_code,
        "chunk_count": len(chunks),
        "parent_chunk_count": len(parent_chunks),
        "chunk_has_usable_chunks": has_usable_chunks,
    }

    # Verdichtete Kurzfassung für Trace/Ledger (ohne Vollkopie von chunk_metrics)
    summary_data: Dict[str, Any] = {
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "issue_count": len(evaluation.issues),
        "total_children": len(chunks),
        "total_parents": len(parent_chunks),
        "non_empty_children": non_empty_children,
        "empty_children_count": empty_children_count,
        "has_usable_chunks": has_usable_chunks,
        "tokenizer": evaluation.metrics.get("tokenizer"),
        "chunks_path": evaluation.metrics.get("chunks_path"),
    }

    return CollectedStepArtifacts(
        step_name=STEP_NAME,
        qdrant_doc_payload=qdrant_doc_payload,
        qdrant_chunk_overrides={},
        summary_data=summary_data,
    )


def _build_skipped_chunk_document(
    *,
    raw_doc: RawDocument,
    trace: PipelineTrace,
    started_at: datetime,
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

    observation = _chunk_observation(
        raw_response=raw_response,
        chunks=chunks,
        parent_chunks=parent_chunks,
    )

    evaluation = evaluate_fn(
        raw_response=raw_response,
        chunks=chunks,
        parent_chunks=parent_chunks,
        observation=observation,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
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
