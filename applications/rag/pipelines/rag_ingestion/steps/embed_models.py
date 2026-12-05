# applications/rag/pipelines/rag_ingestion/steps/embed_models.py

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field
from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepOutcome,
)
from rag.pipelines.rag_ingestion.steps.chunk_models import (
    Chunk,
    ChunkedDocument,
    ParentChunk,
)
from rag.pipelines.rag_ingestion.steps.extract_models import RawDocument


class EmbedConfig(BaseModel):
    """Konfiguration für Step 4 (Embed) inkl. Gate- und Batch-Parametern."""

    model_config = ConfigDict(extra="forbid")

    # Fachliche Parameter (Infinity Embeddings)
    batch_size: int = 32
    model: str = "BAAI/bge-m3"

    # Steuerungs-Flags (Execution & Gatekeeping)
    enabled: bool = True
    continue_on_error: bool = False
    min_chunks_required: int = 1

    # Erweiterungspunkte für spätere Schwellenwerte / Prototyping
    thresholds: Dict[str, float] = Field(default_factory=dict)
    extras: Dict[str, Any] = Field(default_factory=dict)


class EmbeddedChunk(BaseModel):
    """Einzelner Chunk mit berechnetem Dense-Vektor und optionalem Kontext-Preamble."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    chunk: Chunk
    dense_vector: List[float]
    context_preamble: Optional[str] = None


class EmbedOutput(BaseModel):
    """Ausgangszustand aus Step 4 (Embed) mit Evaluation, Diagnose, Trace und Herkunft."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    source_path: str
    original_path: str
    source: Optional[RawDocument] = None
    embedded_chunks: List[EmbeddedChunk] = Field(default_factory=list)
    parent_chunks: List[ParentChunk] = Field(default_factory=list)

    # Einheitliche Step-Ergebnisse & Steuerungsinformationen
    status: str = StepOutcome.SUCCESS.value
    evaluation: Optional[StepEvaluation] = None
    artifacts: Optional[CollectedStepArtifacts] = None
    issues: List[DiagnosticIssue] = Field(default_factory=list)
    trace: Optional[PipelineTrace] = None

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)
