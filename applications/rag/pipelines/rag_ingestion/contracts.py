# applications/rag/pipelines/rag_ingestion/contracts.py

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, ConfigDict, Field


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class StepOutcome(str, Enum):
    SUCCESS = "success"
    DEGRADED = "degraded"
    SKIPPED = "skipped"
    FAILED = "failed"


IssueSeverity = Literal["info", "warning", "error"]


class DiagnosticIssue(BaseModel):
    """Strukturierter Befund für Decision Tables, Ledger und Analyse-Dashboard."""

    model_config = ConfigDict(extra="forbid")

    code: str
    severity: IssueSeverity
    step: str
    message: str
    retryable: bool = False
    details: Dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=utc_now)


class StepEvaluation(BaseModel):
    """Ergebnis der Auswertungsfunktion eines Steps inkl. Gate-Entscheidung."""

    model_config = ConfigDict(extra="forbid")

    step_name: str
    continue_pipeline: bool
    outcome: StepOutcome
    reason_code: str
    metrics: Dict[str, Any] = Field(default_factory=dict)
    issues: List[DiagnosticIssue] = Field(default_factory=list)


class CollectedStepArtifacts(BaseModel):
    """
    Gesammelte Informationen eines Steps zur Weiterverteilung:
    - qdrant_doc_payload: Metadaten/Signale für Qdrant-Chunk-Payloads
    - qdrant_chunk_overrides: optionale chunk-spezifische Ergänzungen (Key = Chunk-Index/ID)
    - summary_data: verdichtete Kennzahlen/Kontext für Trace, Decision Table & Ledger
    """

    model_config = ConfigDict(extra="forbid")

    step_name: str
    qdrant_doc_payload: Dict[str, Any] = Field(default_factory=dict)
    qdrant_chunk_overrides: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    summary_data: Dict[str, Any] = Field(default_factory=dict)


class StepExecutionRecord(BaseModel):
    """Protokolleintrag eines Steps für Audit-Trail, Decision Table und Ledger."""

    model_config = ConfigDict(extra="forbid")

    step_name: str
    enabled: bool
    upstream_allowed: bool
    executed: bool
    started_at: datetime
    finished_at: datetime
    duration_ms: float
    evaluation: StepEvaluation
    collected_summary: Dict[str, Any] = Field(default_factory=dict)


class PipelineTrace(BaseModel):
    """
    Durchgängiger Laufzeit-, Diagnose- und Sammelkontext über alle Steps.
    `run_id` entspricht hier fachlich `original_path`.
    """

    model_config = ConfigDict(extra="forbid")

    run_id: str
    source_path: str
    original_path: str
    asset_id: Optional[str] = None
    continue_pipeline: bool = True
    stopped_by_step: Optional[str] = None
    stop_reason_code: Optional[str] = None
    step_records: List[StepExecutionRecord] = Field(default_factory=list)
    issues: List[DiagnosticIssue] = Field(default_factory=list)
    collected_by_step: Dict[str, CollectedStepArtifacts] = Field(default_factory=dict)
    qdrant_doc_payload: Dict[str, Any] = Field(default_factory=dict)
    context_data: Dict[str, Any] = Field(default_factory=dict)

    def record_step(
        self,
        record: StepExecutionRecord,
        artifacts: Optional[CollectedStepArtifacts] = None,
    ) -> None:
        self.step_records.append(record)
        if record.evaluation.issues:
            self.issues.extend(record.evaluation.issues)

        if artifacts is not None:
            self.collected_by_step[record.step_name] = artifacts
            if artifacts.qdrant_doc_payload:
                self.qdrant_doc_payload.update(artifacts.qdrant_doc_payload)
            if artifacts.summary_data:
                self.context_data[record.step_name] = artifacts.summary_data

        self.continue_pipeline = record.evaluation.continue_pipeline
        if not self.continue_pipeline and self.stopped_by_step is None:
            self.stopped_by_step = record.step_name
            self.stop_reason_code = record.evaluation.reason_code

