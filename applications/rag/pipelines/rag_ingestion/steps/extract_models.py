# applications/rag/pipelines/rag_ingestion/steps/extract_models.py

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field
from rag.pipelines.rag_ingestion.contracts import (
    CollectedStepArtifacts,
    DiagnosticIssue,
    PipelineTrace,
    StepEvaluation,
    StepOutcome,
)


class ExtractConfig(BaseModel):
    """Konfiguration für Step 1 (Extract) inkl. Gate-Flags und Schwellenwerten."""

    model_config = ConfigDict(extra="forbid")

    # Fachliche Parameter
    detailed_tables: bool = True
    ocr_enabled: bool = True

    # Steuerungs-Flags (Execution & Gatekeeping)
    enabled: bool = True
    skip_downstream_on_low_quality: bool = True
    continue_on_error: bool = False

    # Qualitäts- und Auswertungsschwellenwerte (initial optional / erweiterbar)
    min_confidence: Optional[float] = None
    min_markdown_chars: int = 0
    thresholds: Dict[str, float] = Field(default_factory=dict)

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)


class ExtractInput(BaseModel):
    """Eingangszustand für Step 1 (Extract)."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    source_path: str
    original_path: str
    asset_id: Optional[str] = None
    trace: Optional[PipelineTrace] = None
    extras: Dict[str, Any] = Field(default_factory=dict)

    def get_or_init_trace(self) -> PipelineTrace:
        if self.trace is None:
            self.trace = PipelineTrace(
                run_id=self.original_path,
                source_path=self.source_path,
                original_path=self.original_path,
                asset_id=self.asset_id,
                continue_pipeline=True,
            )
        return self.trace

class RawDocument(BaseModel):
    """Ausgangszustand aus Step 1 (Extract) mit Evaluation, Diagnose und Trace."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    source_path: str
    original_path: str
    markdown_content: str = ""
    json_path: str = ""
    metadata: Dict[str, Any] = Field(default_factory=dict)
    raw_response: Dict[str, Any] = Field(default_factory=dict)

    # Einheitliche Step-Ergebnisse & Steuerungsinformationen
    status: str = StepOutcome.SUCCESS.value
    evaluation: Optional[StepEvaluation] = None
    artifacts: Optional[CollectedStepArtifacts] = None
    issues: List[DiagnosticIssue] = Field(default_factory=list)
    trace: Optional[PipelineTrace] = None

    # Nur für schnelles Prototyping
    extras: Dict[str, Any] = Field(default_factory=dict)
