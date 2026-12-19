# applications/rag/pipelines/rag_ingestion/steps/embed.py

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
from rag.pipelines.rag_ingestion.steps.chunk_models import Chunk, ChunkedDocument
from rag.pipelines.rag_ingestion.steps.embed_models import (
    EmbedConfig,
    EmbeddedChunk,
    EmbedOutput,
)

logger = logging.getLogger(__name__)

STEP_NAME = "embed"

EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _build_embedding_texts(chunks: List[Chunk]) -> List[str]:
    texts: List[str] = []
    for chunk in chunks:
        preamble = (chunk.meta or {}).get("context_preamble") or ""
        if preamble:
            texts.append(f"{preamble}\n\n{chunk.text}")
        else:
            texts.append(chunk.text)
    return texts


def _embed_observation(
    *,
    chunks: List[Chunk],
    embedded_chunks: List[EmbeddedChunk],
    config: EmbedConfig,
) -> Dict[str, Any]:
    """
    Normalisiert das Ergebnis des Embedding-Laufs in:
    - Basis-/Ankerfelder für Bewertung und Gate-Entscheidung
    - ein kanonisches `embed_metrics`-Dict
    """
    expected_count = len(chunks)
    actual_count = len(embedded_chunks)
    non_empty_vectors = sum(
        1
        for item in embedded_chunks
        if isinstance(item.dense_vector, list) and len(item.dense_vector) > 0
    )
    empty_vectors_count = max(0, actual_count - non_empty_vectors)
    vector_dim = (
        len(embedded_chunks[0].dense_vector)
        if actual_count > 0 and isinstance(embedded_chunks[0].dense_vector, list)
        else 0
    )
    has_embeddings = non_empty_vectors > 0 and vector_dim > 0

    embed_metrics: Dict[str, Any] = {
        "model": config.model,
        "batch_size": config.batch_size,
        "expected_chunks": expected_count,
        "embedded_chunks": actual_count,
        "non_empty_vectors": non_empty_vectors,
        "empty_vectors_count": empty_vectors_count,
        "vector_dim": vector_dim,
        "has_embeddings": has_embeddings,
    }

    return {
        "model": config.model,
        "batch_size": config.batch_size,
        "expected_chunks": expected_count,
        "embedded_chunks": actual_count,
        "non_empty_vectors": non_empty_vectors,
        "empty_vectors_count": empty_vectors_count,
        "vector_dim": vector_dim,
        "has_embeddings": has_embeddings,
        "embed_metrics": embed_metrics,
    }


# ---------------------------------------------------------------------------
# TEIL 1: EVALUATION
# Wertet Chunk-Vorhandensein, Vektor-Vollständigkeit und Fehler/Schwellenwerte aus.
# ---------------------------------------------------------------------------
def evaluate_embed_result(
    *,
    chunks: List[Chunk],
    embedded_chunks: List[EmbeddedChunk],
    observation: Optional[Dict[str, Any]] = None,
    config: EmbedConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    obs = observation or _embed_observation(
        chunks=chunks,
        embedded_chunks=embedded_chunks,
        config=config,
    )

    expected_count = int(obs.get("expected_chunks") or 0)
    actual_count = int(obs.get("embedded_chunks") or 0)
    non_empty_vectors = int(obs.get("non_empty_vectors") or 0)
    empty_vectors_count = int(obs.get("empty_vectors_count") or 0)
    vector_dim = int(obs.get("vector_dim") or 0)
    has_embeddings = bool(obs.get("has_embeddings"))
    embed_metrics = (
        dict(obs["embed_metrics"])
        if isinstance(obs.get("embed_metrics"), dict)
        else {}
    )

    # Bewertungs-Metriken inkl. embed_metrics ohne doppelte step_metrics-Kopie
    metrics: Dict[str, Any] = {
        "model": config.model,
        "batch_size": config.batch_size,
        "expected_chunks": expected_count,
        "embedded_chunks": actual_count,
        "non_empty_vectors": non_empty_vectors,
        "empty_vectors_count": empty_vectors_count,
        "vector_dim": vector_dim,
        "has_embeddings": has_embeddings,
        "embed_metrics": embed_metrics,
    }
    issues: List[DiagnosticIssue] = []

    # 1. Technischer Fehler beim Aufruf des Embedding-Services
    if action_error is not None:
        issues.append(
            DiagnosticIssue(
                code="EMBED_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler beim Embedding über Infinity: {action_error}",
                retryable=True,
                details={
                    "reasons": ["embed_exception"],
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

    # 2. Grundlegender Abbruch: keine brauchbaren Embeddings erzeugt
    no_embeddings_reasons: List[str] = []
    if actual_count == 0:
        no_embeddings_reasons.append("no_embeddings_generated")
    elif not has_embeddings:
        no_embeddings_reasons.append("empty_or_zero_dim_vectors")

    if no_embeddings_reasons:
        issues.append(
            DiagnosticIssue(
                code="EMBED_NO_EMBEDDINGS",
                severity="error",
                step=STEP_NAME,
                message=(
                    f"Embedding lieferte keine nutzbaren Vektoren "
                    f"({', '.join(no_embeddings_reasons)})."
                ),
                retryable=False,
                details={
                    "reasons": no_embeddings_reasons,
                    "model": config.model,
                    "expected_chunks": expected_count,
                    "embedded_chunks": actual_count,
                    "non_empty_vectors": non_empty_vectors,
                    "empty_vectors_count": empty_vectors_count,
                },
            )
        )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=False,
            outcome=StepOutcome.FAILED,
            reason_code=no_embeddings_reasons[0],
            metrics=metrics,
            issues=issues,
        )

    # 3. Teilweise oder inkonsistente Vektoranzahl
    if actual_count != expected_count or empty_vectors_count > 0:
        issues.append(
            DiagnosticIssue(
                code="EMBED_COUNT_MISMATCH",
                severity="error",
                step=STEP_NAME,
                message=(
                    f"Vektoranzahl ({non_empty_vectors}/{actual_count}) stimmt nicht mit "
                    f"Chunk-Anzahl ({expected_count}) überein."
                ),
                retryable=True,
                details={
                    "reasons": ["embed_count_or_vector_mismatch"],
                    "expected_chunks": expected_count,
                    "embedded_chunks": actual_count,
                    "non_empty_vectors": non_empty_vectors,
                    "empty_vectors_count": empty_vectors_count,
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
    embedded_chunks: List[EmbeddedChunk],
    config: EmbedConfig,
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    vector_dim = int(
        evaluation.metrics.get(
            "vector_dim",
            len(embedded_chunks[0].dense_vector) if embedded_chunks else 0,
        )
    )
    non_empty_vectors = int(
        evaluation.metrics.get(
            "non_empty_vectors",
            sum(
                1
                for item in embedded_chunks
                if isinstance(item.dense_vector, list) and len(item.dense_vector) > 0
            ),
        )
    )
    has_embeddings = bool(
        evaluation.metrics.get("has_embeddings", non_empty_vectors > 0 and vector_dim > 0)
    )

    qdrant_doc_payload: Dict[str, Any] = {
        "embed_model": config.model,
        "embed_vector_dim": vector_dim,
        "embed_has_embeddings": has_embeddings,
        "embed_outcome": evaluation.outcome.value,
        "embed_reason_code": evaluation.reason_code,
    }

    # Verdichtete Kurzfassung für Trace/Ledger ohne Vollkopie von embed_metrics
    summary_data: Dict[str, Any] = {
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "issue_count": len(evaluation.issues),
        "model": config.model,
        "embedded_chunks": len(embedded_chunks),
        "non_empty_vectors": non_empty_vectors,
        "vector_dim": vector_dim,
        "has_embeddings": has_embeddings,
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
def _build_skipped_embed_output(
    *,
    chunked_doc: ChunkedDocument,
    trace: PipelineTrace,
    config: EmbedConfig,
    started_at: datetime,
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
            "has_embeddings": False,
        },
        issues=issues,
    )
    artifacts = collect_fn(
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

    observation = _embed_observation(
        chunks=chunks,
        embedded_chunks=embedded_chunks,
        config=config,
    )

    evaluation = evaluate_fn(
        chunks=chunks,
        embedded_chunks=embedded_chunks,
        observation=observation,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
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
