# applications/rag/pipelines/rag_ingestion/steps/store_models.py

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field
from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepExecutionRecord,
    StepOutcome,
)


class StoreConfig(BaseModel):
    """Konfiguration für Step 5 (Store in Qdrant) inkl. Gate- und Batch-Parametern."""

    model_config = ConfigDict(extra="forbid")

    # Fachliche Parameter (Qdrant)
    collection_name: str
    parent_collection_name: str = ""
    vector_size: int = 1024
    distance: str = "Cosine"
    batch_size_child: int = 400
    batch_size_parent: int = 64
    enrichment_payload_key: str = "pipeline_enrichment"

    # Steuerungs-Flags (Execution & Gatekeeping)
    enabled: bool = True
    continue_on_error: bool = False
    require_valid_parent_id: bool = True

    # Erweiterungspunkte für spätere Schwellenwerte / Prototyping
    thresholds: Dict[str, float] = Field(default_factory=dict)
    extras: Dict[str, Any] = Field(default_factory=dict)


class IngestionResult(BaseModel):
    """Finales Ergebnis der Ingestion-Pipeline für Worker, Decision Table, Ledger & Qdrant."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    source_path: str
    original_path: Optional[str] = None
    run_id: Optional[str] = None

    chunks_total: int
    chunks_stored: int
    parent_chunks_total: int = 0
    parent_chunks_stored: int = 0
    collection_name: str

    # Abwärtskompatible Fehlerliste + strukturierte Diagnose & Trace
    errors: List[str] = Field(default_factory=list)
    issues: List[DiagnosticIssue] = Field(default_factory=list)
    step_records: List[StepExecutionRecord] = Field(default_factory=list)

    # Steuerungs- & Auswertungsstatus für Decision Table & Ledger
    status: str = StepOutcome.SUCCESS.value
    outcome: StepOutcome = StepOutcome.SUCCESS
    continue_pipeline: bool = True
    stopped_by_step: Optional[str] = None
    stop_reason_code: Optional[str] = None

    # Gesammelte Qdrant-Dokumentmetadaten & Step-Artefakte
    qdrant_doc_payload: Dict[str, Any] = Field(default_factory=dict)
    evaluation: Optional[StepEvaluation] = None
    artifacts: Optional[CollectedStepArtifacts] = None
    trace: Optional[PipelineTrace] = None

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)
