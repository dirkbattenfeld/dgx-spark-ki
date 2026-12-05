# applications/rag/pipelines/rag_ingestion/steps/embed.py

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
from rag.pipelines.rag_ingestion.steps.chunk_models import Chunk, ChunkedDocument
from rag.pipelines.rag_ingestion.steps.embed_models import (
    EmbedConfig,
    EmbeddedChunk,
    EmbedOutput,
)

logger = logging.getLogger(__name__)

STEP_NAME = "embed"


def _build_embedding_texts(chunks: List[Chunk]) -> List[str]:
    texts: List[str] = []
    for chunk in chunks:
        preamble = (chunk.meta or {}).get("context_preamble") or ""
        if preamble:
            texts.append(f"{preamble}\n\n{chunk.text}")
        else:
            texts.append(chunk.text)
    return texts


# ---------------------------------------------------------------------------
# TEIL 1: EVALUATION
# Wertet Chunk-Vorhandensein, Vektor-Vollständigkeit und Fehler/Schwellenwerte aus.
# ---------------------------------------------------------------------------
def evaluate_embed_result(
    *,
    chunks: List[Chunk],
    embedded_chunks: List[EmbeddedChunk],
    config: EmbedConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    expected_count = len(chunks)
    actual_count = len(embedded_chunks)
    vector_dim = len(embedded_chunks[0].dense_vector) if actual_count > 0 else 0

    metrics: Dict[str, Any] = {
        "model": config.model,
        "batch_size": config.batch_size,
        "expected_chunks": expected_count,
        "embedded_chunks": actual_count,
        "vector_dim": vector_dim,
    }
    issues: List[DiagnosticIssue] = []

    if action_error is not None:
        issues.append(
            DiagnosticIssue(
                code="EMBED_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler beim Embedding über Infinity: {action_error}",
                retryable=True,
                details={
                    "exception_type": type(action_error).__name__,
                    "model": config.model,
                    "embedded_chunks": actual_count,
                    "expected_chunks": expected_count,
                },
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code="embed_exception",
            metrics=metrics,
            issues=issues,
        )

    if actual_count != expected_count:
        issues.append(
            DiagnosticIssue(
                code="EMBED_COUNT_MISMATCH",
                severity="error",
                step=STEP_NAME,
                message=(
                    f"Vektoranzahl ({actual_count}) stimmt nicht mit Chunk-Anzahl "
                    f"({expected_count}) überein."
                ),
                retryable=True,
                details={
                    "expected_chunks": expected_count,
                    "embedded_chunks": actual_count,
                },
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code="embed_count_mismatch",
            metrics=metrics,
            issues=issues,
        )

    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=StepOutcome.SUCCESS,
        reason_code="embed_ok",
        metrics=metrics,
        issues=issues,
    )


# ---------------------------------------------------------------------------
# TEIL 2: COLLECT
# Bündelt Embedding-Kennzahlen für Qdrant-Payload sowie Trace / Decision Table / Ledger.
# ---------------------------------------------------------------------------
def collect_embed_data(
    *,
    chunked_doc: ChunkedDocument,
    embedded_chunks: List[EmbeddedChunk],
    config: EmbedConfig,
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    vector_dim = len(embedded_chunks[0].dense_vector) if embedded_chunks else 0

    qdrant_doc_payload: Dict[str, Any] = {
        "embed_model": config.model,
        "embed_vector_dim": vector_dim,
        "embed_outcome": evaluation.outcome.value,
        "embed_reason_code": evaluation.reason_code,
    }

    summary_data: Dict[str, Any] = {
        "run_id": chunked_doc.source.original_path,
        "source_path": chunked_doc.source.source_path,
        "original_path": chunked_doc.source.original_path,
        "model": config.model,
        "embedded_chunks": len(embedded_chunks),
        "vector_dim": vector_dim,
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
# Steuert Upstream-Gate, Config-Flag, Chunk-Vorbedingung, Batch-Embedding & Trace.
# ---------------------------------------------------------------------------
EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _build_skipped_embed_output(
    *,
    chunked_doc: ChunkedDocument,
    trace: PipelineTrace,
    config: EmbedConfig,
    started_at: Any,
    enabled: bool,
    upstream_allowed: bool,
    reason_code: str,
    continue_pipeline: bool,
    issue: Optional[DiagnosticIssue],
    collect_fn: CollectFn,
) -> EmbedOutput:
    issues: List[DiagnosticIssue] = [issue] if issue is not None else []
    evaluation = StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=continue_pipeline,
        outcome=StepOutcome.SKIPPED,
        reason_code=reason_code,
        metrics={
            "model": config.model,
            "available_chunks": len(chunked_doc.chunks),
            "min_chunks_required": config.min_chunks_required,
            "embedded_chunks": 0,
        },
        issues=issues,
    )
    artifacts = collect_fn(
        chunked_doc=chunked_doc,
        embedded_chunks=[],
        config=config,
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

    return EmbedOutput(
        source_path=chunked_doc.source.source_path,
        original_path=chunked_doc.source.original_path,
        source=chunked_doc.source,
        embedded_chunks=[],
        parent_chunks=list(chunked_doc.parent_chunks),
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=list(evaluation.issues),
        trace=trace,
        extras=dict(chunked_doc.extras),
    )


async def run_embed_step(
    chunked_doc: ChunkedDocument,
    infinity_client: Any,
    config: EmbedConfig,
    *,
    evaluate_fn: EvaluateFn = evaluate_embed_result,
    collect_fn: CollectFn = collect_embed_data,
) -> EmbedOutput:
    started_at = utc_now()
    trace: PipelineTrace = chunked_doc.trace or PipelineTrace(
        run_id=chunked_doc.source.original_path,
        source_path=chunked_doc.source.source_path,
        original_path=chunked_doc.source.original_path,
        continue_pipeline=True,
    )
    filename = os.path.basename(chunked_doc.source.source_path)

    upstream_allowed = bool(trace.continue_pipeline)
    enabled = bool(config.enabled)

    # Gate A: Upstream hat Pipeline bereits gestoppt
    if not upstream_allowed:
        return _build_skipped_embed_output(
            chunked_doc=chunked_doc,
            trace=trace,
            config=config,
            started_at=started_at,
            enabled=enabled,
            upstream_allowed=False,
            reason_code="upstream_stopped",
            continue_pipeline=False,
            issue=None,
            collect_fn=collect_fn,
        )

    # Gate B: Step per Config deaktiviert -> Pipeline läuft weiter
    if not enabled:
        logger.info(f"⏭️ [Embed] Übersprungen (enabled=False): {filename}")
        return _build_skipped_embed_output(
            chunked_doc=chunked_doc,
            trace=trace,
            config=config,
            started_at=started_at,
            enabled=False,
            upstream_allowed=True,
            reason_code="disabled_by_config",
            continue_pipeline=True,
            issue=None,
            collect_fn=collect_fn,
        )

    # Gate C: Keine ausreichenden Chunks vorhanden -> alles skippen (continue_pipeline=False)
    chunks: List[Chunk] = list(chunked_doc.chunks)
    if len(chunks) < max(1, config.min_chunks_required):
        logger.info(
            f"⏭️ [Embed] Keine validen Chunks ({len(chunks)} < {config.min_chunks_required}) "
            f"für {filename} -> alles skippen."
        )
        no_chunks_issue = DiagnosticIssue(
            code="EMBED_NO_VALID_CHUNKS",
            severity="warning",
            step=STEP_NAME,
            message=(
                f"Kein Embedding möglich: {len(chunks)} Chunks verfügbar "
                f"(benötigt: {max(1, config.min_chunks_required)})."
            ),
            retryable=False,
            details={
                "available_chunks": len(chunks),
                "min_chunks_required": max(1, config.min_chunks_required),
            },
        )
        return _build_skipped_embed_output(
            chunked_doc=chunked_doc,
            trace=trace,
            config=config,
            started_at=started_at,
            enabled=True,
            upstream_allowed=True,
            reason_code="no_valid_chunks",
            continue_pipeline=False,
            issue=no_chunks_issue,
            collect_fn=collect_fn,
        )

    # Reguläre Batch-Ausführung
    texts = _build_embedding_texts(chunks)
    total_chunks = len(texts)
    batch_size = max(1, config.batch_size)
    logger.info(
        f"🧬 [Embed] Starte Embedding für {total_chunks} Chunks von {filename} "
        f"(model={config.model}, batch_size={batch_size})..."
    )

    vectors: List[List[float]] = []
    action_error: Optional[Exception] = None

    try:
        for i in range(0, total_chunks, batch_size):
            batch_texts = texts[i : i + batch_size]
            logger.debug(
                f"   📥 Sende Batch {i // batch_size + 1} ({len(batch_texts)} Chunks) an Infinity..."
            )
            batch_vectors = await infinity_client.embeddings_async(
                texts=batch_texts,
                model=config.model,
            )
            if not isinstance(batch_vectors, list):
                raise TypeError("Infinity lieferte keine Liste von Vektoren.")
            vectors.extend(batch_vectors)
    except Exception as exc:
        action_error = exc
        logger.error(
            f"❌ [Embed] Fehler bei Batch-Embedding für {filename}: "
            f"{type(exc).__name__}: {exc}"
        )

    embedded_chunks: List[EmbeddedChunk] = []
    if action_error is None and len(vectors) == total_chunks:
        for chunk, vec in zip(chunks, vectors):
            embedded_chunks.append(
                EmbeddedChunk(
                    chunk=chunk,
                    dense_vector=vec,
                    context_preamble=(chunk.meta or {}).get("context_preamble"),
                )
            )

    evaluation = evaluate_fn(
        chunks=chunks,
        embedded_chunks=embedded_chunks,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
        chunked_doc=chunked_doc,
        embedded_chunks=embedded_chunks,
        config=config,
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

    return EmbedOutput(
        source_path=chunked_doc.source.source_path,
        original_path=chunked_doc.source.original_path,
        source=chunked_doc.source,
        embedded_chunks=embedded_chunks,
        parent_chunks=list(chunked_doc.parent_chunks),
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=list(evaluation.issues),
        trace=trace,
        extras=dict(chunked_doc.extras),
    )
