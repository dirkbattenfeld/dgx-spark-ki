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


def _extract_observation(
    raw_response: Dict[str, Any],
    metadata: Dict[str, Any],
    markdown_content: str,
) -> Dict[str, Any]:
    """
    Normalisiert die Roh-/Mapping-Ausgabe des /extract-Endpunkts in:
    - Basis-/Ankerfelder für Bewertung und Gate-Entscheidung
    - das kanonische `extract_metrics`-Dict aus Docling
    """
    extract_metrics: Dict[str, Any] = (
        dict(raw_response["extract_metrics"])
        if isinstance(raw_response.get("extract_metrics"), dict)
        else {}
    )

    raw_conf = raw_response.get("confidence")
    if raw_conf is None and isinstance(metadata, dict):
        raw_conf = metadata.get("confidence")
    confidence = float(raw_conf) if isinstance(raw_conf, (int, float)) else None

    raw_md_chars = extract_metrics.get("markdown_chars")
    markdown_chars = (
        int(raw_md_chars)
        if isinstance(raw_md_chars, (int, float))
        else len(markdown_content)
    )

    extracted_tables_count = int(extract_metrics.get("extracted_tables_count") or 0)
    table_export_errors = int(extract_metrics.get("table_export_errors") or 0)
    conversion_errors_count = int(extract_metrics.get("conversion_errors_count") or 0)
    conversion_status = extract_metrics.get("conversion_status")
    has_usable_content = bool(markdown_content.strip()) or extracted_tables_count > 0

    return {
        "has_response": bool(raw_response),
        "confidence": confidence,
        "markdown_chars": markdown_chars,
        "extracted_tables_count": extracted_tables_count,
        "table_export_errors": table_export_errors,
        "conversion_status": conversion_status,
        "conversion_errors_count": conversion_errors_count,
        "has_usable_content": has_usable_content,
        "extract_metrics": extract_metrics,
    }


def evaluate_extract_result(
    *,
    raw_response: Optional[Dict[str, Any]],
    markdown_content: str,
    metadata: Dict[str, Any],
    observation: Optional[Dict[str, Any]] = None,
    config: ExtractConfig,
    action_error: Optional[Exception] = None,
) -> StepEvaluation:
    obs = observation or _extract_observation(
        raw_response=raw_response or {},
        metadata=metadata or {},
        markdown_content=markdown_content,
    )

    extract_metrics = (
        dict(obs["extract_metrics"])
        if isinstance(obs.get("extract_metrics"), dict)
        else {}
    )
    confidence = obs.get("confidence")
    markdown_chars = int(obs.get("markdown_chars") or 0)
    extracted_tables_count = int(obs.get("extracted_tables_count") or 0)
    table_export_errors = int(obs.get("table_export_errors") or 0)
    conversion_errors_count = int(obs.get("conversion_errors_count") or 0)
    conversion_status = obs.get("conversion_status")
    has_usable_content = bool(obs.get("has_usable_content"))

    # Bewertungs-Metriken inkl. Service-Rohmetriken ohne doppelte Verschachtelung
    metrics: Dict[str, Any] = {
        "has_response": bool(raw_response),
        "markdown_chars": markdown_chars,
        "extracted_tables_count": extracted_tables_count,
        "table_export_errors": table_export_errors,
        "conversion_status": conversion_status,
        "conversion_errors_count": conversion_errors_count,
        "has_usable_content": has_usable_content,
        "confidence": confidence,
        "extract_metrics": extract_metrics,
    }

    issues: List[DiagnosticIssue] = []

   # 1. Technischer Fehler beim Aufruf des Microservices
    if action_error is not None:
        continue_pipeline = bool(config.continue_on_error)
        metrics["retryable"] = True
        metrics["non_retryable"] = False
        metrics["unsuitable_content"] = False
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_CLIENT_ERROR",
                severity="error",
                step=STEP_NAME,
                message=f"Fehler bei Docling-Extraktion: {action_error}",
                retryable=True,
                details={
                    "reasons": ["extract_exception"],
                    "exception_type": type(action_error).__name__,
                },
            )
        )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED,
            reason_code="extract_exception",
            metrics=metrics,
            issues=issues,
        )

    # 2. Komplett leere Antwort
    if not raw_response:
        continue_pipeline = bool(config.continue_on_error)
        metrics["retryable"] = True
        metrics["non_retryable"] = False
        metrics["unsuitable_content"] = False
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_EMPTY_RESPONSE",
                severity="error",
                step=STEP_NAME,
                message="Docling hat keine verwertbare Antwort geliefert.",
                retryable=True,
                details={"reasons": ["empty_docling_response"]},
            )
        )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=continue_pipeline,
            outcome=StepOutcome.DEGRADED if continue_pipeline else StepOutcome.FAILED,
            reason_code="empty_docling_response",
            metrics=metrics,
            issues=issues,
        )

    # 3. Grundlegender Abbruch: Extraktion liefert kein verwertbares Ergebnis
    status_norm = str(conversion_status).lower() if conversion_status is not None else ""
    has_no_markdown_or_tables = (
        status_norm not in {"failure", "failed", "error"}
        and not markdown_content.strip()
        and extracted_tables_count == 0
    )
    if has_no_markdown_or_tables:
        has_usable_content = False
        metrics["has_usable_content"] = False
        metrics["no_markdown_or_tables"] = True

    no_result_reasons: List[str] = []
    if not has_usable_content:
        no_result_reasons.append("no_markdown_and_no_tables")
    if status_norm in {"failure", "failed", "error"}:
        no_result_reasons.append(f"conversion_status={conversion_status}")
    if conversion_errors_count > 0 and not has_usable_content:
        no_result_reasons.append(f"conversion_errors={conversion_errors_count}")

    if no_result_reasons:
        is_unsuitable_content = has_no_markdown_or_tables and status_norm not in {
            "failure",
            "failed",
            "error",
        }
        metrics["retryable"] = False
        metrics["non_retryable"] = True
        metrics["unsuitable_content"] = is_unsuitable_content
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_NO_RESULT",
                severity="error",
                step=STEP_NAME,
                message=(
                    f"Extraktion lieferte kein verwertbares Ergebnis "
                    f"({', '.join(no_result_reasons)})."
                ),
                retryable=False,
                details={
                    "reasons": no_result_reasons,
                    "markdown_chars": markdown_chars,
                    "extracted_tables_count": extracted_tables_count,
                    "conversion_status": conversion_status,
                    "conversion_errors_count": conversion_errors_count,
                    "unsuitable_content": is_unsuitable_content,
                },
            )
        )
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=False,
            outcome=StepOutcome.FAILED,
            reason_code="no_markdown_and_no_tables" if is_unsuitable_content else no_result_reasons[0],
            metrics=metrics,
            issues=issues,
        )

    # 4. Optionale Mindesttextlänge (konfigurierbar)
    stripped_len = len(markdown_content.strip())
    if config.min_markdown_chars > 0 and stripped_len < config.min_markdown_chars:
        issues.append(
            DiagnosticIssue(
                code="EXTRACT_LOW_TEXT_VOLUME",
                severity="warning",
                step=STEP_NAME,
                message=(
                    f"Extrahierter Textumfang ({stripped_len}) liegt unter "
                    f"min_markdown_chars ({config.min_markdown_chars})."
                ),
                retryable=False,
                details={
                    "reasons": ["below_min_markdown_chars"],
                    "actual_chars": stripped_len,
                    "min_markdown_chars": config.min_markdown_chars,
                },
            )
        )
        if config.skip_downstream_on_low_quality:
            metrics["retryable"] = False
            metrics["non_retryable"] = True
            metrics["unsuitable_content"] = True
            return StepEvaluation(
                step_name=STEP_NAME,
                continue_pipeline=False,
                outcome=StepOutcome.FAILED,
                reason_code="below_min_markdown_chars",
                metrics=metrics,
                issues=issues,
            )
        metrics["retryable"] = True
        metrics["non_retryable"] = False
        metrics["unsuitable_content"] = False
        return StepEvaluation(
            step_name=STEP_NAME,
            continue_pipeline=True,
            outcome=StepOutcome.DEGRADED,
            reason_code="below_min_markdown_chars_continued",
            metrics=metrics,
            issues=issues,
        )

    metrics["retryable"] = True
    metrics["non_retryable"] = False
    metrics["unsuitable_content"] = False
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
    has_usable_content = bool(
        evaluation.metrics.get("has_usable_content", bool(markdown_content.strip()))
    )
    extracted_tables_count = int(evaluation.metrics.get("extracted_tables_count") or 0)
    conversion_errors_count = int(evaluation.metrics.get("conversion_errors_count") or 0)

    qdrant_doc_payload: Dict[str, Any] = {
        "extract_outcome": evaluation.outcome.value,
        "extract_reason_code": evaluation.reason_code,
        "extract_has_usable_content": has_usable_content,
    }
    if confidence is not None:
        qdrant_doc_payload["extract_confidence"] = confidence

    # Verdichtete Kurzfassung für Trace/Ledger (ohne Vollkopie von extract_metrics)
    summary_data: Dict[str, Any] = {
        "outcome": evaluation.outcome.value,
        "reason_code": evaluation.reason_code,
        "continue_pipeline": evaluation.continue_pipeline,
        "retryable": evaluation.metrics.get("retryable", True),
        "non_retryable": evaluation.metrics.get("non_retryable", False),
        "unsuitable_content": evaluation.metrics.get("unsuitable_content", False),
        "issue_count": len(evaluation.issues),
        "json_path": json_path,
        "markdown_length": len(markdown_content),
        "has_usable_content": has_usable_content,
        "extracted_tables_count": extracted_tables_count,
        "conversion_errors_count": conversion_errors_count,
        "metadata_present": bool(metadata),
        "confidence": confidence,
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

    observation = _extract_observation(
        raw_response=raw_response,
        metadata=metadata,
        markdown_content=markdown_content,
    )

    evaluation = evaluate_fn(
        raw_response=raw_response,
        markdown_content=markdown_content,
        metadata=metadata,
        observation=observation,
        config=config,
        action_error=action_error,
    )
    artifacts = collect_fn(
        markdown_content=markdown_content,
        json_path=docling_json_path,
        metadata=metadata,
        confidence=observation.get("confidence"),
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
