# applications/rag/pipelines/rag_ingestion/steps/contextualize.py

import asyncio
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
    ChunkedDocument,
)
from rag.pipelines.rag_ingestion.steps.contextualize_models import (
    ContextualizeConfig,
)

logger = logging.getLogger(__name__)

STEP_NAME = "contextualize"


def _build_prompt(document_window: str, chunk: Chunk, config: ContextualizeConfig) -> str:
    meta = chunk.meta or {}
    headings = " > ".join(meta.get("headings") or [])
    pages = meta.get("page_numbers") or []

    location_hint = ""
    if headings:
        location_hint += f"Abschnittsebene: {headings}\n"
    if pages:
        location_hint += f"Seite(n): {', '.join(str(p) for p in pages)}\n"

    no_think_suffix = " /no_think" if config.no_think else ""

    return (
        f"Hier ist ein Auszug aus dem Dokument als Kontext:\n"
        f"<document>\n{document_window}\n</document>\n\n"
        f"{location_hint}"
        f"Hier ist der Chunk:\n"
        f"<chunk>\n{chunk.text}\n</chunk>\n\n"
        f"Formuliere einen kurzen Kontext (1-2 Sätze) der erklärt, "
        f"wo im Dokument dieser Chunk steht und welchem Zweck er dient.{no_think_suffix}"
    )


# ---------------------------------------------------------------------------
# TEIL 1: EVALUATION
# Wertet Chunk-Abdeckung, Teilausfälle, Schwellenwerte und stop_after_step aus.
# ---------------------------------------------------------------------------
def evaluate_contextualize_result(
    *,
    chunks: List[Chunk],
    failed_chunk_indices: List[int],
    config: ContextualizeConfig,
) -> StepEvaluation:
    total = len(chunks)
    failed_count = len(failed_chunk_indices)
    succeeded_count = max(0, total - failed_count)
    error_ratio = (failed_count / total) if total > 0 else 0.0

    metrics: Dict[str, Any] = {
        "total_chunks": total,
        "succeeded_chunks": succeeded_count,
        "failed_chunks": failed_count,
        "error_ratio": round(error_ratio, 4),
        "document_window_chars": config.document_window_chars,
        "no_think": config.no_think,
    }
    issues: List[DiagnosticIssue] = []

    if failed_count > 0:
        issues.append(
            DiagnosticIssue(
                code="CONTEXTUALIZE_CHUNK_FAILURES",
                severity="warning" if error_ratio <= config.max_error_ratio else "error",
                step=STEP_NAME,
                message=(
                    f"{failed_count} von {total} Chunks ohne Kontext-Preamble "
                    f"(Fehlerquote: {error_ratio:.1%})."
                ),
                retryable=True,
                details={
                    "failed_chunk_indices": failed_chunk_indices,
                    "max_error_ratio": config.max_error_ratio,
                },
            )
        )

    # Hohe Fehlerquote über Schwellenwert auswerten
    if total > 0 and error_ratio > config.max_error_ratio:
        if not config.continue_on_error:
            return StepEvaluation(
                step_name=STEP_NAME,
                continue_pipeline=False,
                outcome=StepOutcome.FAILED,
                reason_code="contextualize_error_ratio_exceeded",
                metrics=metrics,
                issues=issues,
            )
        outcome = StepOutcome.DEGRADED
        reason_code = "contextualize_degraded_high_error_ratio"
    elif failed_count > 0:
        outcome = StepOutcome.DEGRADED
        reason_code = "contextualize_partial_failure"
    else:
        outcome = StepOutcome.SUCCESS
        reason_code = "contextualize_ok"

    # Planmäßiges Ende nach diesem Step (z. B. Extraktionsmodus ohne Embed/Store)
    if config.stop_after_step:
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=False,
            outcome=outcome,
            reason_code="stop_after_contextualize",
            metrics=metrics,
            issues=issues,
        )

    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=outcome,
        reason_code=reason_code,
        metrics=metrics,
        issues=issues,
    )


# ---------------------------------------------------------------------------
# TEIL 2: COLLECT
# Bündelt Chunk-Preambles / Overrides für Qdrant sowie Kennzahlen für Trace/Ledger.
# ---------------------------------------------------------------------------
def collect_contextualize_data(
    *,
    chunked_doc: ChunkedDocument,
    chunks: List[Chunk],
    failed_chunk_indices: List[int],
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    chunk_overrides: Dict[str, Dict[str, Any]] = {}
    for idx, chunk in enumerate(chunks):
        preamble = chunk.meta.get("context_preamble")
        if preamble:
            chunk_overrides[str(idx)] = {"context_preamble": preamble}

    qdrant_doc_payload: Dict[str, Any] = {
        "contextualize_outcome": evaluation.outcome.value,
        "contextualize_reason_code": evaluation.reason_code,
        "contextualize_has_preambles": len(chunk_overrides) > 0,
    }

    summary_data: Dict[str, Any] = {
        "run_id": chunked_doc.source.original_path,
        "source_path": chunked_doc.source.source_path,
        "original_path": chunked_doc.source.original_path,
        "total_chunks": len(chunks),
        "preambles_created": len(chunk_overrides),
        "failed_chunks": len(failed_chunk_indices),
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "issue_count": len(evaluation.issues),
    }

    return CollectedStepArtifacts(
        step_name=STEP_NAME,
        qdrant_doc_payload=qdrant_doc_payload,
        qdrant_chunk_overrides=chunk_overrides,
        summary_data=summary_data,
    )


# ---------------------------------------------------------------------------
# TEIL 3: RUN
# Steuert Upstream-Gate, Config-Flag, vLLM-Batch, Evaluation, Collect & Trace.
# ---------------------------------------------------------------------------
EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _build_skipped_contextualize_doc(
    *,
    chunked_doc: ChunkedDocument,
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
        metrics={"total_chunks": len(chunked_doc.chunks), "failed_chunks": 0},
        issues=[],
    )
    artifacts = collect_fn(
        chunked_doc=chunked_doc,
        chunks=chunked_doc.chunks,
        failed_chunk_indices=[],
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
        source=chunked_doc.source,
        chunks=chunked_doc.chunks,
        parent_chunks=chunked_doc.parent_chunks,
        raw_response=chunked_doc.raw_response,
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=[],
        trace=trace,
        extras=dict(chunked_doc.extras),
    )


async def run_contextualize_step(
    chunked_doc: ChunkedDocument,
    vllm_client: Any,
    config: ContextualizeConfig,
    *,
    evaluate_fn: EvaluateFn = evaluate_contextualize_result,
    collect_fn: CollectFn = collect_contextualize_data,
) -> ChunkedDocument:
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
        return _build_skipped_contextualize_doc(
            chunked_doc=chunked_doc,
            trace=trace,
            started_at=started_at,
            enabled=enabled,
            upstream_allowed=False,
            reason_code="upstream_stopped",
            continue_pipeline=False,
            collect_fn=collect_fn,
        )

    # Gate B: Step per Config deaktiviert -> Pipeline läuft weiter (z. B. initialer Fast-Run)
    if not enabled:
        logger.info(f"⏭️ [Contextualize] Übersprungen (enabled=False): {filename}")
        continue_after_skip = not bool(config.stop_after_step)
        reason_code = (
            "stop_after_contextualize_disabled"
            if config.stop_after_step
            else "disabled_by_config"
        )
        return _build_skipped_contextualize_doc(
            chunked_doc=chunked_doc,
            trace=trace,
            started_at=started_at,
            enabled=False,
            upstream_allowed=True,
            reason_code=reason_code,
            continue_pipeline=continue_after_skip,
            collect_fn=collect_fn,
        )

    # Reguläre Ausführung
    document_window = (chunked_doc.source.markdown_content or "")[: config.document_window_chars]
    chunks: List[Chunk] = list(chunked_doc.chunks)
    total = len(chunks)
    logger.info(
        f"🤖 [Contextualize] Starte vLLM für {total} Chunks "
        f"(max_concurrent={config.max_concurrent}) von {filename}..."
    )

    sem = asyncio.Semaphore(max(1, config.max_concurrent))
    failed_indices: List[int] = []

    async def process_one(chunk: Chunk, idx: int) -> Chunk:
        async with sem:
            prompt = _build_prompt(document_window, chunk, config)
            try:
                response = await vllm_client.chat_async(
                    prompt=prompt,
                    system_prompt="Du bist ein präziser Dokumentanalyst. Maximal 2 Sätze.",
                    max_tokens=config.max_tokens,
                    temperature=config.temperature,
                )
                preamble = (response.get("text") or "").strip() if isinstance(response, dict) else ""
                if not preamble:
                    failed_indices.append(idx)
            except Exception as exc:
                logger.error(f"💥 vLLM Fehler bei Chunk {idx}: {exc}")
                failed_indices.append(idx)
                preamble = ""

            updated_meta = dict(chunk.meta or {})
            updated_meta["context_preamble"] = preamble
            return Chunk(
                text=chunk.text,
                meta=updated_meta,
                parent_id=chunk.parent_id,
                annotations=dict(chunk.annotations or {}),
            )

    tasks = [process_one(c, i) for i, c in enumerate(chunks)]
    processed_chunks = list(await asyncio.gather(*tasks))
    failed_indices.sort()

    evaluation = evaluate_fn(
        chunks=processed_chunks,
        failed_chunk_indices=failed_indices,
        config=config,
    )
    artifacts = collect_fn(
        chunked_doc=chunked_doc,
        chunks=processed_chunks,
        failed_chunk_indices=failed_indices,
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
        source=chunked_doc.source,
        chunks=processed_chunks,
        parent_chunks=chunked_doc.parent_chunks,
        raw_response=chunked_doc.raw_response,
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=list(evaluation.issues),
        trace=trace,
        extras=dict(chunked_doc.extras),
    )

