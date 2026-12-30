# applications/rag/pipelines/rag_ingestion/steps/store.py

import logging
import os
import traceback
import uuid
from datetime import datetime
from typing import Any, Callable, Dict, Generator, List, Optional, Tuple, TypeVar

from qdrant_client.http.exceptions import UnexpectedResponse
from qdrant_client.models import (
    Distance,
    FieldCondition,
    Filter,
    MatchValue,
    PointStruct,
    VectorParams,
)
from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepExecutionRecord,
    StepOutcome,
    utc_now,
)
from rag.pipelines.rag_ingestion.steps.embed_models import EmbedOutput
from rag.pipelines.rag_ingestion.steps.store_models import IngestionResult, StoreConfig

logger = logging.getLogger(__name__)

STEP_NAME = "store"

T = TypeVar("T")

EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _chunk_batch(data: List[T], batch_size: int) -> Generator[List[T], None, None]:
    size = max(1, batch_size)
    for i in range(0, len(data), size):
        yield data[i : i + size]


def _collect_doc_enrichment(trace: PipelineTrace) -> Dict[str, Any]:
    """Führt die qdrant_doc_payload-Beiträge der Steps in Ausführungsreihenfolge zusammen."""
    ordered_steps: List[str] = [rec.step_name for rec in trace.step_records]
    for step_name in trace.collected_by_step:
        if step_name not in ordered_steps:
            ordered_steps.append(step_name)

    enrichment: Dict[str, Any] = {}
    for step_name in ordered_steps:
        artifacts = trace.collected_by_step.get(step_name)
        if artifacts and artifacts.qdrant_doc_payload:
            enrichment.update(artifacts.qdrant_doc_payload)
    return enrichment


def _collect_chunk_overrides_by_step(trace: PipelineTrace) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """Sammelt chunk-spezifische Overrides pro Step in Ausführungsreihenfolge."""
    ordered_steps: List[str] = [rec.step_name for rec in trace.step_records]
    for step_name in trace.collected_by_step:
        if step_name not in ordered_steps:
            ordered_steps.append(step_name)

    overrides_by_step: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for step_name in ordered_steps:
        artifacts = trace.collected_by_step.get(step_name)
        if artifacts and artifacts.qdrant_chunk_overrides:
            overrides_by_step[step_name] = artifacts.qdrant_chunk_overrides
    return overrides_by_step


async def _create_collection_if_missing(
    client: Any,
    collection_name: str,
    label: str,
    create_fn,
) -> None:
    try:
        await create_fn()
        logger.info(f"🆕 [Qdrant] {label} '{collection_name}' automatisch angelegt.")
    except UnexpectedResponse as exc:
        msg = str(exc).lower()
        if exc.status_code == 409 or "already exists" in msg:
            logger.debug(
                f"ℹ️ [Qdrant] {label} '{collection_name}' wurde parallel bereits angelegt."
            )
            return
        raise

async def _ensure_collections(client: Any, config: StoreConfig) -> str:
    parent_col = config.parent_collection_name or f"{config.collection_name}_parents"

    collections_response = await client.get_collections()
    existing = {c.name for c in collections_response.collections}

    if config.collection_name not in existing:
        dist = Distance.COSINE if config.distance == "Cosine" else Distance.DOT
        await _create_collection_if_missing(
            client=client,
            collection_name=config.collection_name,
            label="Kollektion",
            create_fn=lambda: client.create_collection(
                collection_name=config.collection_name,
                vectors_config={"dense": VectorParams(size=config.vector_size, distance=dist)},
            ),
        )
        logger.info(f"🆕 [Qdrant] Kollektion '{config.collection_name}' automatisch angelegt.")

    if parent_col not in existing:
        await _create_collection_if_missing(
            client=client,
            collection_name=parent_col,
            label="Parent-Kollektion",
            create_fn=lambda: client.create_collection(
                collection_name=parent_col,
                vectors_config={},
            ),
        )
        logger.info(f"🆕 [Qdrant] Parent-Kollektion '{parent_col}' automatisch angelegt.")

    return parent_col


def _build_qdrant_points(
    *,
    embed_output: EmbedOutput,
    trace: PipelineTrace,
    config: StoreConfig,
    original_path: str,
    doc_id: str,
    filename: str,
) -> Tuple[List[PointStruct], List[PointStruct]]:
    """Bereitet Parent- und Child-Points inklusive gesammelter Step-Beiträge vor."""
    chunk_overrides_by_step = _collect_chunk_overrides_by_step(trace)
    doc_enrichment = _collect_doc_enrichment(trace)

    parent_points: List[PointStruct] = []
    for p_idx, p in enumerate(embed_output.parent_chunks):
        if not p.id or not str(p.id).strip():
            raise ValueError(
                f"Parent-Chunk bei Index {p_idx} hat eine ungültige oder leere ID "
                f"(Datei: {filename})."
            )

        parent_payload: Dict[str, Any] = {
            **(p.meta or {}),
            "text": p.text,
            "source_path": original_path,
        }
        if doc_enrichment:
            parent_payload[config.enrichment_payload_key] = dict(doc_enrichment)

        parent_points.append(
            PointStruct(
                id=str(p.id),
                vector={},
                payload=parent_payload,
            )
        )

    child_points: List[PointStruct] = []
    for idx, ec in enumerate(embed_output.embedded_chunks):
        chunk = ec.chunk
        if config.require_valid_parent_id and (not chunk.parent_id or not str(chunk.parent_id).strip()):
            raise ValueError(
                f"Child-Chunk bei Index {idx} hat keine verknüpfte parent_id "
                f"(Datei: {filename})."
            )

        per_chunk_extra: Dict[str, Any] = {}
        for _, overrides in chunk_overrides_by_step.items():
            if str(idx) in overrides:
                per_chunk_extra.update(overrides[str(idx)])

        payload: Dict[str, Any] = {
            **(chunk.meta or {}),
            "text": chunk.text,
            "source_path": original_path,
        }
        if chunk.parent_id:
            payload["parent_doc_id"] = str(chunk.parent_id)
        if ec.context_preamble:
            payload["context_preamble"] = ec.context_preamble

        combined_enrichment: Dict[str, Any] = {
            **doc_enrichment,
            **per_chunk_extra,
        }
        if combined_enrichment:
            payload[config.enrichment_payload_key] = combined_enrichment

        deterministic_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{doc_id}_{idx}"))
        child_points.append(
            PointStruct(
                id=deterministic_id,
                vector={"dense": ec.dense_vector},
                payload=payload,
            )
        )

    return parent_points, child_points


def _store_observation(
    *,
    chunks_total: int,
    chunks_stored: int,
    parent_chunks_total: int,
    parent_chunks_stored: int,
    config: StoreConfig,
) -> Dict[str, Any]:
    """
    Normalisiert das Ergebnis des Qdrant-Speicherlaufs in:
    - Basis-/Ankerfelder für Bewertung und Gate-Entscheidung
    - ein kanonisches `store_metrics`-Dict
    """
    all_children_stored = chunks_stored >= chunks_total
    all_parents_stored = parent_chunks_stored >= parent_chunks_total
    has_stored_anything = (chunks_stored + parent_chunks_stored) > 0

    store_metrics: Dict[str, Any] = {
        "collection_name": config.collection_name,
        "chunks_total": chunks_total,
        "chunks_stored": chunks_stored,
        "parent_chunks_total": parent_chunks_total,
        "parent_chunks_stored": parent_chunks_stored,
        "all_children_stored": all_children_stored,
        "all_parents_stored": all_parents_stored,
        "has_stored_anything": has_stored_anything,
    }

    return {
        "collection_name": config.collection_name,
        "chunks_total": chunks_total,
        "chunks_stored": chunks_stored,
        "parent_chunks_total": parent_chunks_total,
        "parent_chunks_stored": parent_chunks_stored,
        "all_children_stored": all_children_stored,
        "all_parents_stored": all_parents_stored,
        "has_stored_anything": has_stored_anything,
        "store_metrics": store_metrics,
    }


# ---------------------------------------------------------------------------
# TEIL 1: EVALUATION
# Wertet Child-/Parent-Schreibzahlen, Fehler und Config-Flags aus.
# ---------------------------------------------------------------------------
def evaluate_store_result(
    *,
    chunks_total: int,
    chunks_stored: int,
    parent_chunks_total: int,
    parent_chunks_stored: int,
    observation: Optional[Dict[str, Any]] = None,
    config: StoreConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    obs = observation or _store_observation(
        chunks_total=chunks_total,
        chunks_stored=chunks_stored,
        parent_chunks_total=parent_chunks_total,
        parent_chunks_stored=parent_chunks_stored,
        config=config,
    )

    c_total = int(obs.get("chunks_total") or 0)
    c_stored = int(obs.get("chunks_stored") or 0)
    p_total = int(obs.get("parent_chunks_total") or 0)
    p_stored = int(obs.get("parent_chunks_stored") or 0)
    all_children_stored = bool(obs.get("all_children_stored", c_stored >= c_total))
    all_parents_stored = bool(obs.get("all_parents_stored", p_stored >= p_total))
    has_stored_anything = bool(obs.get("has_stored_anything", (c_stored + p_stored) > 0))
    store_metrics = (
        dict(obs["store_metrics"])
        if isinstance(obs.get("store_metrics"), dict)
        else {}
    )

    # Bewertungs-Metriken inkl. store_metrics ohne doppelte step_metrics-Kopie
    metrics: Dict[str, Any] = {
        "collection_name": config.collection_name,
        "chunks_total": c_total,
        "chunks_stored": c_stored,
        "parent_chunks_total": p_total,
        "parent_chunks_stored": p_stored,
        "all_children_stored": all_children_stored,
        "all_parents_stored": all_parents_stored,
        "has_stored_anything": has_stored_anything,
        "store_metrics": store_metrics,
    }
    issues: List[DiagnosticIssue] = []

    if action_error is not None:
        is_validation_error = isinstance(action_error, ValueError)
        reason_code = (
            "store_validation_error" if is_validation_error else "store_exception"
        )
        issues.append(
            DiagnosticIssue(
                code="STORE_VALIDATION_ERROR" if is_validation_error else "STORE_QDRANT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler beim Schreiben nach Qdrant: {action_error}",
                retryable=not is_validation_error,
                details={
                    "reasons": [reason_code],
                    "exception_type": type(action_error).__name__,
                    "collection_name": config.collection_name,
                    "chunks_stored": c_stored,
                    "parent_chunks_stored": p_stored,
                },
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code=reason_code,
            metrics=metrics,
            issues=issues,
        )

    if not all_children_stored or not all_parents_stored:
        issues.append(
            DiagnosticIssue(
                code="STORE_INCOMPLETE_UPSERT",
                severity="warning",
                step=STEP_NAME,
                message=(
                    f"Unvollständiges Speichern in '{config.collection_name}': "
                    f"Childs {c_stored}/{c_total}, Parents {p_stored}/{p_total}."
                ),
                retryable=True,
                details={
                    "reasons": ["store_incomplete_upsert"],
                    "collection_name": config.collection_name,
                    "chunks_total": c_total,
                    "chunks_stored": c_stored,
                    "parent_chunks_total": p_total,
                    "parent_chunks_stored": p_stored,
                    "all_children_stored": all_children_stored,
                    "all_parents_stored": all_parents_stored,
                    "has_stored_anything": has_stored_anything,
                },
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED,
            reason_code="store_incomplete_upsert",
            metrics=metrics,
            issues=issues,
        )

    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=StepOutcome.SUCCESS,
        reason_code="store_ok",
        metrics=metrics,
        issues=issues,
    )


# ---------------------------------------------------------------------------
# TEIL 2: COLLECT
# Bündelt finale Speichermetriken & Informationen für Trace / Decision Table / Ledger.
# ---------------------------------------------------------------------------
def collect_store_data(
    *,
    embed_output: EmbedOutput,
    config: StoreConfig,
    chunks_stored: int,
    parent_chunks_stored: int,
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    chunks_total = len(embed_output.embedded_chunks)
    parent_chunks_total = len(embed_output.parent_chunks)
    has_stored_anything = bool(
        evaluation.metrics.get("has_stored_anything", (chunks_stored + parent_chunks_stored) > 0)
    )

    # Nur der eigene Step-Beitrag; das Gesamtdokument-Payload wird aus collected_by_step verdichtet
    qdrant_doc_payload: Dict[str, Any] = {
        "store_collection": config.collection_name,
        "store_chunks_stored": chunks_stored,
        "store_parent_chunks_stored": parent_chunks_stored,
        "store_has_stored_anything": has_stored_anything,
        "store_outcome": evaluation.outcome.value,
        "store_reason_code": evaluation.reason_code,
    }

    # Verdichtete Kurzfassung für Trace/Ledger ohne Vollkopie von store_metrics
    summary_data: Dict[str, Any] = {
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "issue_count": len(evaluation.issues),
        "collection_name": config.collection_name,
        "chunks_total": chunks_total,
        "chunks_stored": chunks_stored,
        "parent_chunks_total": parent_chunks_total,
        "parent_chunks_stored": parent_chunks_stored,
        "has_stored_anything": has_stored_anything,
    }

    return CollectedStepArtifacts(
        step_name=STEP_NAME,
        qdrant_doc_payload=qdrant_doc_payload,
        qdrant_chunk_overrides={},
        summary_data=summary_data,
    )


# ---------------------------------------------------------------------------
# TEIL 3: RUN
# Steuert Upstream-Gate, Config-Flag, Child-Point-Bedingung, Qdrant-Upsert & Result.
# ---------------------------------------------------------------------------
def _build_ingestion_result(
    *,
    embed_output: EmbedOutput,
    trace: PipelineTrace,
    config: StoreConfig,
    chunks_stored: int,
    parent_chunks_stored: int,
    evaluation: StepEvaluation,
    artifacts: CollectedStepArtifacts,
    errors: List[str],
) -> IngestionResult:
    if evaluation.outcome == StepOutcome.FAILED:
        final_outcome = StepOutcome.FAILED
    elif evaluation.outcome == StepOutcome.DEGRADED:
        final_outcome = StepOutcome.DEGRADED
    elif trace.stopped_by_step is not None and trace.stopped_by_step != STEP_NAME:
        earlier_records = [r for r in trace.step_records if r.step_name == trace.stopped_by_step]
        final_outcome = earlier_records[-1].evaluation.outcome if earlier_records else evaluation.outcome
    else:
        has_earlier_degraded = any(
            r.evaluation.outcome == StepOutcome.DEGRADED for r in trace.step_records
        )
        final_outcome = StepOutcome.DEGRADED if has_earlier_degraded else evaluation.outcome

    all_issues: List[DiagnosticIssue] = list(trace.issues)
    combined_errors: List[str] = list(errors)
    for issue in all_issues:
        if issue.severity == "error" and issue.message not in combined_errors:
            combined_errors.append(issue.message)

    return IngestionResult(
        source_path=str(embed_output.source_path),
        original_path=trace.original_path,
        run_id=trace.run_id,
        chunks_total=len(embed_output.embedded_chunks),
        chunks_stored=chunks_stored,
        parent_chunks_total=len(embed_output.parent_chunks),
        parent_chunks_stored=parent_chunks_stored,
        collection_name=config.collection_name,
        errors=combined_errors,
        issues=all_issues,
        step_records=list(trace.step_records),
        status=final_outcome.value,
        outcome=final_outcome,
        continue_pipeline=trace.continue_pipeline,
        stopped_by_step=trace.stopped_by_step,
        stop_reason_code=trace.stop_reason_code,
        qdrant_doc_payload=_collect_doc_enrichment(trace),
        evaluation=evaluation,
        artifacts=artifacts,
        trace=trace,
        extras=dict(embed_output.extras),
    )


def _finalize_skipped_store(
    *,
    embed_output: EmbedOutput,
    trace: PipelineTrace,
    config: StoreConfig,
    started_at: datetime,
    enabled: bool,
    upstream_allowed: bool,
    reason_code: str,
    continue_pipeline: bool,
    issue: Optional[DiagnosticIssue],
    collect_fn: CollectFn,
) -> IngestionResult:
    issues: List[DiagnosticIssue] = [issue] if issue is not None else []
    evaluation = StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=continue_pipeline,
        outcome=StepOutcome.SKIPPED,
        reason_code=reason_code,
        metrics={
            "collection_name": config.collection_name,
            "chunks_total": len(embed_output.embedded_chunks),
            "chunks_stored": 0,
            "parent_chunks_total": len(embed_output.parent_chunks),
            "parent_chunks_stored": 0,
            "has_stored_anything": False,
        },
        issues=issues,
    )
    artifacts = collect_fn(
        embed_output=embed_output,
        config=config,
        chunks_stored=0,
        parent_chunks_stored=0,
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

    return _build_ingestion_result(
        embed_output=embed_output,
        trace=trace,
        config=config,
        chunks_stored=0,
        parent_chunks_stored=0,
        evaluation=evaluation,
        artifacts=artifacts,
        errors=[],
    )


async def run_store_step(
    embed_output: EmbedOutput,
    qdrant_service: Any,
    config: StoreConfig,
    *,
    evaluate_fn: EvaluateFn = evaluate_store_result,
    collect_fn: CollectFn = collect_store_data,
) -> IngestionResult:
    started_at = utc_now()
    original_path = str(embed_output.original_path or embed_output.source_path)
    trace: PipelineTrace = embed_output.trace or PipelineTrace(
        run_id=original_path,
        source_path=str(embed_output.source_path),
        original_path=original_path,
        continue_pipeline=True,
    )
    doc_id = str(embed_output.source_path)
    filename = os.path.basename(original_path or doc_id)

    upstream_allowed = bool(trace.continue_pipeline)
    enabled = bool(config.enabled)

    if not upstream_allowed:
        return _finalize_skipped_store(
            embed_output=embed_output,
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
        logger.info(f"⏭️ [Store] Übersprungen (enabled=False): {filename}")
        return _finalize_skipped_store(
            embed_output=embed_output,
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

    if len(embed_output.embedded_chunks) < 1:
        logger.info(f"⏭️ [Store] Keine validen Child-Points für {filename} -> kein Qdrant-Schreiben.")
        no_child_issue = DiagnosticIssue(
            code="STORE_NO_CHILD_POINTS",
            severity="warning",
            step=STEP_NAME,
            message=f"Keine Child-Points zum Speichern in '{config.collection_name}' vorhanden.",
            retryable=False,
        )
        return _finalize_skipped_store(
            embed_output=embed_output,
            trace=trace,
            config=config,
            started_at=started_at,
            enabled=True,
            upstream_allowed=True,
            reason_code="no_child_points",
            continue_pipeline=False,
            issue=no_child_issue,
            collect_fn=collect_fn,
        )

    parent_chunks_stored = 0
    child_chunks_stored = 0
    errors: List[str] = []
    action_error: Optional[Exception] = None

    qdrant_client = qdrant_service.client
    parent_col = config.parent_collection_name or f"{config.collection_name}_parents"
    b_size_child = max(1, int(config.batch_size_child))
    b_size_parent = max(1, int(config.batch_size_parent))

    try:
        parent_col = await _ensure_collections(qdrant_client, config)

        purge_filter = Filter(
            must=[FieldCondition(key="source_path", match=MatchValue(value=original_path))]
        )
        await qdrant_client.delete(collection_name=config.collection_name, points_selector=purge_filter)
        await qdrant_client.delete(collection_name=parent_col, points_selector=purge_filter)

        parent_points, child_points = _build_qdrant_points(
            embed_output=embed_output,
            trace=trace,
            config=config,
            original_path=original_path,
            doc_id=doc_id,
            filename=filename,
        )

        for batch in _chunk_batch(child_points, b_size_child):
            await qdrant_client.upsert(collection_name=config.collection_name, points=batch)
            child_chunks_stored += len(batch)

        for batch in _chunk_batch(parent_points, b_size_parent):
            await qdrant_client.upsert(collection_name=parent_col, points=batch)
            parent_chunks_stored += len(batch)

        logger.info(
            f"💾 [Store] '{filename}' in '{config.collection_name}' gespeichert: "
            f"{child_chunks_stored} Childs, {parent_chunks_stored} Parents."
        )
    except Exception as exc:
        action_error = exc
        err_detail = (
            f"[Store Error] '{filename}' in '{config.collection_name}': {exc}\n"
            f"{traceback.format_exc()}"
        )
        errors.append(err_detail)
        logger.error(err_detail)

    chunks_total = len(embed_output.embedded_chunks)
    parent_chunks_total = len(embed_output.parent_chunks)

    observation = _store_observation(
        chunks_total=chunks_total,
        chunks_stored=child_chunks_stored,
        parent_chunks_total=parent_chunks_total,
        parent_chunks_stored=parent_chunks_stored,
        config=config,
    )

    evaluation = evaluate_fn(
        chunks_total=chunks_total,
        chunks_stored=child_chunks_stored,
        parent_chunks_total=parent_chunks_total,
        parent_chunks_stored=parent_chunks_stored,
        observation=observation,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
        embed_output=embed_output,
        config=config,
        chunks_stored=child_chunks_stored,
        parent_chunks_stored=parent_chunks_stored,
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

    return _build_ingestion_result(
        embed_output=embed_output,
        trace=trace,
        config=config,
        chunks_stored=child_chunks_stored,
        parent_chunks_stored=parent_chunks_stored,
        evaluation=evaluation,
        artifacts=artifacts,
        errors=errors,
    )
