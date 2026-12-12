import logging
from typing import Any

from chunk_service import run_normalized_chunking
from extract_service import run_extraction
from fastapi import FastAPI, HTTPException
from runtime import lifespan
from schemas import (
    ChunkLimitExceededError,
    ChunkRequest,
    ExtractRequest,
    ServiceInputError,
    ServiceNotFoundError,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("docling-service")

app = FastAPI(title="Docling Microservice (Optimized)", lifespan=lifespan)


@app.post("/extract")
async def extract_document(request: ExtractRequest) -> dict[str, Any]:
    """
    Konvertiert PDF, DOCX, PPTX oder XLSX -> JSON (Struktur), Markdown,
    Tabellen-JSON und Extract-Log über den StorageClient.
    """
    try:
        return run_extraction(request)
    except ServiceNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ServiceInputError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Kritischer Fehler im Extract-Endpunkt: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/chunk")
async def chunk_document_normalized(request: ChunkRequest) -> dict[str, Any]:
    """
    Erzeugt strikt getrennte Parent- und Child-Strukturen für ein
    normalisiertes Zwei-Kollektionen-Modell in Qdrant.
    """
    try:
        return run_normalized_chunking(request)
    except ServiceNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ServiceInputError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except ChunkLimitExceededError as exc:
        logger.error("Token-Limit im Chunking überschritten: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Fehler beim normalisierten Hierarchie-Chunking: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8889)