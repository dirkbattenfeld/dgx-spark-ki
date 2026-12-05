# applications/rag/pipelines/rag_ingestion/steps/chunk_models.py

from typing import Any, Dict, List, Optional

from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepOutcome,
)
from rag.pipelines.rag_ingestion.steps.extract_models import RawDocument
from pydantic import BaseModel, ConfigDict, Field


class ChunkConfig(BaseModel):
    """Konfiguration für Step 2 (Chunk) inkl. Gate-Flags und Muster-A-Schwellenwerten."""

    model_config = ConfigDict(extra="forbid")

    # Fachliche Parameter (Docling / HybridChunker)
    tokenizer_name: str = "BAAI/bge-m3"
    child_max_tokens: int = 512
    max_child_chunks_per_parent: int = 3
    parent_overlap_chunks: int = 0
    merge_peers: bool = True

    # Steuerungs-Flags (Execution & Gatekeeping)
    enabled: bool = True
    skip_downstream_on_empty_chunks: bool = True
    continue_on_error: bool = False

    # Erweiterungspunkte für spätere Schwellenwerte / Muster B/C
    min_chunks_required: int = 1
    thresholds: Dict[str, float] = Field(default_factory=dict)

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)


class Chunk(BaseModel):
    """Einzelner Child-Chunk mit Roh-/HybridChunker-Metadaten und Hook-Feld für spätere Prüfungen."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    text: str
    meta: Dict[str, Any] = Field(default_factory=dict)
    parent_id: Optional[str] = None
    # Erweiterungspunkt für spätere Chunk-Metriken / (aktuell ungenutzt/schlank)
    annotations: Dict[str, Any] = Field(default_factory=dict)


class ParentChunk(BaseModel):
    """Übergeordneter Parent-Chunk."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    id: str
    text: str
    meta: Dict[str, Any] = Field(default_factory=dict)


class ChunkedDocument(BaseModel):
    """Ausgangszustand aus Step 2 (Chunk) mit Evaluation, Diagnose und Trace."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    source: RawDocument
    chunks: List[Chunk] = Field(default_factory=list)
    parent_chunks: List[ParentChunk] = Field(default_factory=list)
    raw_response: Dict[str, Any] = Field(default_factory=dict)

    # Einheitliche Step-Ergebnisse & Steuerungsinformationen
    status: str = StepOutcome.SUCCESS.value
    evaluation: Optional[StepEvaluation] = None
    artifacts: Optional[CollectedStepArtifacts] = None
    issues: List[DiagnosticIssue] = Field(default_factory=list)
    trace: Optional[PipelineTrace] = None

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)
