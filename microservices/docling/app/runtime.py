import logging
import sys
from contextlib import asynccontextmanager
from typing import Optional

import torch
from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions, TableFormerMode
from docling.document_converter import (
    DocumentConverter,
    ExcelFormatOption,
    PdfFormatOption,
    PowerpointFormatOption,
    WordFormatOption,
)
from docling.models.stages.ocr.tesseract_ocr_model import TesseractOcrOptions
from fastapi import FastAPI
from storage.client import StorageClient
from transformers import AutoTokenizer, PreTrainedTokenizerBase

logger = logging.getLogger("docling-service")

DEFAULT_TOKENIZER_NAME = "BAAI/bge-m3"
DEFAULT_MAX_MODEL_LENGTH = 8192
OCR_LANGUAGES = ["deu", "eng"]


def _build_pdf_format_option(
    device: str,
    detailed_tables: bool,
    ocr_enabled: bool,
) -> PdfFormatOption:
    pipeline_options = PdfPipelineOptions()
    pipeline_options.do_table_structure = True
    pipeline_options.table_structure_options.mode = (
        TableFormerMode.ACCURATE if detailed_tables else TableFormerMode.FAST
    )
    if ocr_enabled:
        pipeline_options.ocr_options = TesseractOcrOptions(lang=list(OCR_LANGUAGES))
    else:
        pipeline_options.ocr_options = TesseractOcrOptions(lang=list(OCR_LANGUAGES))
        pipeline_options.ocr_options.enabled = False

    return PdfFormatOption(
        pipeline_options=pipeline_options,
        backend_constraints={"device": device},
    )


def _build_converter(
    device: str,
    detailed_tables: bool = True,
    ocr_enabled: bool = True,
) -> DocumentConverter:
    return DocumentConverter(
        allowed_formats=[
            InputFormat.PDF,
            InputFormat.DOCX,
            InputFormat.PPTX,
            InputFormat.XLSX,
        ],
        format_options={
            InputFormat.PDF: _build_pdf_format_option(
                device=device,
                detailed_tables=detailed_tables,
                ocr_enabled=ocr_enabled,
            ),
            InputFormat.DOCX: WordFormatOption(),
            InputFormat.PPTX: PowerpointFormatOption(),
            InputFormat.XLSX: ExcelFormatOption(),
        },
    )


class RuntimeState:
    """Hält Storage, Device, Converter-Registry und Tokenizer-Cache."""

    def __init__(self) -> None:
        self.storage: Optional[StorageClient] = None
        self.device: str = "cpu"
        self._converters: dict[tuple[bool, bool], DocumentConverter] = {}
        self._tokenizers: dict[str, PreTrainedTokenizerBase] = {}

    def require_storage(self) -> StorageClient:
        if self.storage is None:
            raise RuntimeError("StorageClient ist nicht initialisiert.")
        return self.storage

    def get_converter(
        self,
        detailed_tables: bool = True,
        ocr_enabled: bool = True,
    ) -> DocumentConverter:
        key = (bool(detailed_tables), bool(ocr_enabled))
        converter = self._converters.get(key)
        if converter is None:
            logger.info(
                "Initialisiere DocumentConverter (device=%s, detailed_tables=%s, ocr_enabled=%s)",
                self.device.upper(),
                key[0],
                key[1],
            )
            converter = _build_converter(
                device=self.device,
                detailed_tables=key[0],
                ocr_enabled=key[1],
            )
            self._converters[key] = converter
        return converter

    def get_tokenizer(self, tokenizer_name: str) -> PreTrainedTokenizerBase:
        tokenizer = self._tokenizers.get(tokenizer_name)
        if tokenizer is None:
            logger.info("Lade Tokenizer '%s' in den Cache...", tokenizer_name)
            tokenizer = AutoTokenizer.from_pretrained(tokenizer_name)
            self._tokenizers[tokenizer_name] = tokenizer
        return tokenizer

    @staticmethod
    def resolve_max_model_length(
        tokenizer: PreTrainedTokenizerBase,
        ceiling: int = DEFAULT_MAX_MODEL_LENGTH,
    ) -> int:
        raw_max = getattr(tokenizer, "model_max_length", ceiling)
        if not isinstance(raw_max, int) or raw_max <= 0 or raw_max > ceiling:
            return ceiling
        return raw_max


runtime = RuntimeState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialisiert StorageClient, Device, Standard-Converter und Tokenizer beim Start."""
    logger.info("Starte Docling Microservice ...")
    try:
        runtime.storage = StorageClient()
        runtime.device = "cpu" #"cuda" if torch.cuda.is_available() else "cpu"
        logger.info("Starte Initialisierung auf Device: %s", runtime.device.upper())

        # Standard-Converter (ACCURATE + OCR aktiv) und Standard-Tokenizer vorwärmen
        runtime.get_converter(detailed_tables=True, ocr_enabled=True)
        runtime.get_tokenizer(DEFAULT_TOKENIZER_NAME)

        logger.info(
            "Initialisierung abgeschlossen (Device=%s, Standard-Tokenizer=%s)",
            runtime.device.upper(),
            DEFAULT_TOKENIZER_NAME,
        )
    except Exception as exc:
        logger.critical("FATAL: Fehler bei der Initialisierung des Lifespans: %s", exc, exc_info=True)
        sys.exit(1)

    yield
    logger.info("Fahre Service herunter...")