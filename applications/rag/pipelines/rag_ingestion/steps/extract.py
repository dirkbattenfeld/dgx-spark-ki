# applications/rag/pipelines/rag_ingestion/steps/extract.py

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
from rag.pipelines.rag_ingestion.steps.extract_models import (
    ExtractConfig,
    ExtractInput,
    RawDocument,
)

logger = logging.getLogger(__name__)

STEP_NAME = "extract"

EvaluateFn = Callable[..., StepEvaluation]
CollectFn = Callable[..., CollectedStepArtifacts]


def _build_docling_json_path(source_path: str) -> str:
    base_dir = source_path.rsplit(".", 1)[0]
    return f"{base_dir}.docling.json"


def evaluate_extract_result(
    *,
    raw_response: Optional[Dict[str, Any]],
    markdown_content: str,
    metadata: Dict[str, Any],
    confidence: Optional[float] = None,
    config: ExtractConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    issues: List[DiagnosticIssue] = []
    metrics: Dict[str, Any] = {
        "has_response": bool(raw_response),
        "markdown_chars": len(markdown_content),
        "metadata_keys": sorted(list(metadata.keys())),
        "confidence": confidence,
    }

    if action_error is not None:
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler bei Docling-Extraktion: {action_error}",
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
            reason_code="extract_exception",
            metrics=metrics,
            issues=issues,
        )

    if not raw_response:
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_EMPTY_RESPONSE",
                severity="error",
                step=STEP_NAME,
                message="Docling hat keine verwertbare Antwort geliefert.",
                retryable=True,
            )
        )
        continue_pipeline = bool(config.continue_on_error)
        outcome = StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=outcome,
            reason_code="empty_docling_response",
            metrics=metrics,
            issues=issues,
        )

    if config.min_markdown_chars > 0 and len(markdown_content.strip()) < config.min_markdown_chars:
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_LOW_TEXT_VOLUME",
                severity="warning",
                step=STEP_NAME,
                message=(
                    f"Extrahierter Textumfang ({len(markdown_content.strip())}) liegt unter "
                    f"min_markdown_chars ({config.min_markdown_chars})."
                ),
                retryable=False,
                details={
                    "actual_chars": len(markdown_content.strip()),
                    "min_markdown_chars": config.min_markdown_chars,
                },
            )
        )
        if config.skip_downstream_on_low_quality:
            return StepEvaluation(
                step_name=STEP_NAME,
                continue_pipeline=False,
                outcome=StepOutcome.FAILED,
                reason_code="below_min_markdown_chars",
                metrics=metrics,
                issues=issues,
            )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=True,
            outcome=StepOutcome.DEGRADED,
            reason_code="below_min_markdown_chars_continued",
            metrics=metrics,
            issues=issues,
        )

    return StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=True,
        outcome=StepOutcome.SUCCESS,
        reason_code="extract_ok",
        metrics=metrics,
        issues=issues,
    )


def collect_extract_data(
    *,
    markdown_content: str,
    json_path: str,
    metadata: Dict[str, Any],
    confidence: Optional[float] = None,
    evaluation: StepEvaluation,
) -> CollectedStepArtifacts:
    qdrant_doc_payload: Dict[str, Any] = {
        "extract_outcome": evaluation.outcome.value,
        "extract_reason_code": evaluation.reason_code,
    }
    if confidence is not None:
        qdrant_doc_payload["extract_confidence"] = confidence
        
    # run_id, source_path und original_path liegen zentral auf PipelineTrace
    summary_data: Dict[str, Any] = {
        "json_path": json_path,
        "markdown_length": len(markdown_content),
        "metadata_present": bool(metadata),
        "confidence": confidence,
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


def _finalize_skipped_extract(
    *,
    input_data: ExtractInput,
    trace: PipelineTrace,
    docling_json_path: str,
    started_at: Any,
    enabled: bool,
    upstream_allowed: bool,
    reason_code: str,
    continue_pipeline: bool,
    collect_fn: CollectFn,
) -> RawDocument:
    evaluation = StepEvaluation(
        step_name=STEP_NAME,
        continue_pipeline=continue_pipeline,
        outcome=StepOutcome.SKIPPED,
        reason_code=reason_code,
        metrics={},
        issues=[],
    )
    artifacts = collect_fn(
        markdown_content="",
        json_path=docling_json_path,
        metadata={},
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

    return RawDocument(
        source_path=input_data.source_path,
        original_path=input_data.original_path,
        markdown_content="",
        json_path=docling_json_path,
        metadata={},
        raw_response={},
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=[],
        trace=trace,
        extras=dict(input_data.extras),
    )


def _extract_confidence(res: Dict[str, Any], metadata: Dict[str, Any]) -> Optional[float]:
    raw_conf = res.get("confidence")
    if raw_conf is None:
        raw_conf = metadata.get("confidence")
    if isinstance(raw_conf, (int, float)):
        return float(raw_conf)
    return None


async def run_extract_step(
    input_data: ExtractInput,
    docling_client: Any,
    config: ExtractConfig,
    *,
    evaluate_fn: EvaluateFn = evaluate_extract_result,
    collect_fn: CollectFn = collect_extract_data,
) -> RawDocument:
    started_at = utc_now()
    trace: PipelineTrace = input_data.get_or_init_trace()
    filename = os.path.basename(input_data.source_path)
    docling_json_path = _build_docling_json_path(input_data.source_path)

    upstream_allowed = bool(trace.continue_pipeline)
    enabled = bool(config.enabled)

    if not upstream_allowed:
        return _finalize_skipped_extract(
            input_data=input_data,
            trace=trace,
            docling_json_path=docling_json_path,
            started_at=started_at,
            enabled=enabled,
            upstream_allowed=False,
            reason_code="upstream_stopped",
            continue_pipeline=False,
            collect_fn=collect_fn,
        )

    if not enabled:
        logger.info(f"⏭️ [Extract] Übersprungen (enabled=False): {filename}")
        return _finalize_skipped_extract(
            input_data=input_data,
            trace=trace,
            docling_json_path=docling_json_path,
            started_at=started_at,
            enabled=False,
            upstream_allowed=True,
            reason_code="disabled_by_config",
            continue_pipeline=True,
            collect_fn=collect_fn,
        )

    logger.info(f"🛫 [Extract] Sende S3-Pfad an Docling: {filename}...")
    raw_response: Dict[str, Any] = {}
    markdown_content = ""
    metadata: Dict[str, Any] = {}
    action_error: Optional[Exception] = None

    try:
        res = await docling_client.call_async(
            endpoint_name="extract",
            source_doc=input_data.source_path,
            detailed_tables=config.detailed_tables,
            ocr_enabled=config.ocr_enabled,
        )
        if isinstance(res, dict):
            raw_response = res
            markdown_content = str(
                res.get("markdown") or res.get("markdown_content") or ""
            )
            raw_meta = res.get("meta_processed") or res.get("metadata")
            metadata = dict(raw_meta) if isinstance(raw_meta, dict) else {}
                        
    except Exception as exc:
        action_error = exc
        logger.error(f"💥 [Extract] Fehler bei Docling-Aufruf für {filename}: {exc}")

    confidence = _extract_confidence(raw_response, metadata)

    evaluation = evaluate_fn(
        raw_response=raw_response,
        markdown_content=markdown_content,
        metadata=metadata,
        confidence=confidence,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
        markdown_content=markdown_content,
        json_path=docling_json_path,
        metadata=metadata,
        confidence=confidence,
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

    return RawDocument(
        source_path=input_data.source_path,
        original_path=input_data.original_path,
        markdown_content=markdown_content,
        json_path=docling_json_path,
        metadata=metadata,
        raw_response=raw_response,
        status=evaluation.outcome.value,
        evaluation=evaluation,
        artifacts=artifacts,
        issues=list(evaluation.issues),
        trace=trace,
        extras=dict(input_data.extras),
    )
