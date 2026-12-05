# applications/rag/pipelines/rag_ingestion/steps/contextualize_models.py

from typing import Any, Dict
from pydantic import BaseModel, ConfigDict, Field


class ContextualizeConfig(BaseModel):
    """Konfiguration für Step 3 (Contextualize) inkl. Gate- und Ablaufsteuerung."""

    model_config = ConfigDict(extra="forbid")

    # Fachliche Parameter (vLLM-Kontextgenerierung)
    max_tokens: int = 256
    temperature: float = 0.0
    document_window_chars: int = 6000
    max_concurrent: int = 16
    no_think: bool = True

    # Steuerungs-Flags (Execution & Gatekeeping)
    enabled: bool = True
    stop_after_step: bool = False  # z. B. bei eigenständigem Extraktionslauf ohne Embed/Store
    continue_on_error: bool = True
    max_error_ratio: float = 0.5  # Anteil fehlgeschlagener/leerer Chunks vor hartem Abbruch

    # Erweiterungspunkte für spätere Schwellenwerte / Prototyping
    thresholds: Dict[str, float] = Field(default_factory=dict)
    extras: Dict[str, Any] = Field(default_factory=dict)
    
