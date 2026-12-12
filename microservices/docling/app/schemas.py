from typing import Optional
from pydantic import BaseModel, Field


class ExtractRequest(BaseModel):
    source_doc: str
    start_page: Optional[int] = Field(None, description="Erste zu ladende Seite (1-basiert)")
    end_page: Optional[int] = Field(None, description="Letzte zu ladende Seite (inklusive)")
    detailed_tables: bool = Field(True, description="True = ACCURATE Mode (TableFormer), False = FAST Mode")
    ocr_enabled: bool = Field(True, description="Schaltet die Tesseract-Texterkennung ein/aus")


class ChunkConfig(BaseModel):
    tokenizer_name: str = "BAAI/bge-m3"
    child_max_tokens: int = Field(1024, description="Großzügiges Limit für semantische Child-Einheiten")
    max_child_chunks_per_parent: int = Field(6, description="Das absolute Maximum an Childs pro Parent")
    parent_overlap_chunks: int = Field(1, description="Wie viele Child-Chunks sich zwischen zwei Parents überlappen sollen")
    merge_peers: bool = True


class ChunkRequest(BaseModel):
    json_path: str = Field(..., description="Pfad zur generierten *.docling.json Datei (s3:// oder lokaler Pfad)")
    source_path: str = Field(..., description="Originalpfad der Quell-PDF (für das Source-Metadatum)")
    config: ChunkConfig = Field(default_factory=ChunkConfig)


class ServiceError(Exception):
    """Basisklasse für fachliche Fehler in Core- und Service-Modulen."""


class ServiceNotFoundError(ServiceError):
    """Eingabedatei oder Artefakt existiert nicht."""


class ServiceInputError(ServiceError):
    """Ungültige Eingabeparameter oder nicht unterstütztes Format."""


class ChunkLimitExceededError(ServiceError):
    """Ein einzelnes Chunk-Element überschreitet das zulässige Token-Limit."""