import io
import json
import logging
import os
from pathlib import Path
from typing import Any

from docling.datamodel.base_models import DocumentStream, InputFormat
import torch

from extract_core import (
    build_extract_metrics,
    build_meta_processed,
    extract_docling_confidence,
    format_extract_metrics_log,
    render_document_content,
    resolve_input_format,
    resolve_page_range,
)
from runtime import runtime
from schemas import ExtractRequest, ServiceNotFoundError

logger = logging.getLogger("docling-service")


def run_extraction(request: ExtractRequest) -> dict[str, Any]:
    storage = runtime.require_storage()

    if not storage.exists(request.source_doc):
        raise ServiceNotFoundError(f"Datei nicht gefunden: {request.source_doc}")

    input_format = resolve_input_format(request.source_doc)
    page_range = resolve_page_range(
        input_format=input_format,
        start_page=request.start_page,
        end_page=request.end_page,
    )

    if input_format == InputFormat.PDF:
        if not request.ocr_enabled:
            logger.info("OCR für diesen Request deaktiviert (Nativ-Text-Modus).")
    else:
        logger.info("Nutze Standard-Pipeline für Office-Format: %s", input_format)

    converter = runtime.get_converter(
        detailed_tables=request.detailed_tables,
        ocr_enabled=request.ocr_enabled,
    )

    with storage.open(request.source_doc, mode="rb") as file_stream:
        file_bytes = io.BytesIO(file_stream.read())

    file_name = Path(request.source_doc).name
    docling_stream = DocumentStream(name=file_name, stream=file_bytes)

    convert_kwargs: dict[str, Any] = {"source": docling_stream}
    if page_range is not None:
        convert_kwargs["page_range"] = page_range
        if request.start_page is not None and request.end_page is not None and request.start_page != request.end_page:
            logger.info(
                "Native Seiteneinschränkung aktiv: Seiten %s bis %s",
                request.start_page,
                request.end_page,
            )
        else:
            logger.info("Native Seiteneinschränkung aktiv: Nur Seite %s", page_range[0])

    result = converter.convert(**convert_kwargs)

    docling_confidence = extract_docling_confidence(result)
    (
        hybrid_markdown_content,
        extracted_tables_json,
        table_counter,
        table_export_errors,
    ) = render_document_content(result.document)

    extract_metrics = build_extract_metrics(
        result=result,
        markdown_content=hybrid_markdown_content,
        table_counter=table_counter,
        table_export_errors=table_export_errors,
    )

    cuda_device_name = (
        torch.cuda.get_device_name(0) if runtime.device == "cuda" and torch.cuda.is_available() else None
    )
    meta_processed = build_meta_processed(
        request=request,
        input_format=input_format,
        device=runtime.device,
        cuda_device_name=cuda_device_name,
        page_range=page_range,
        table_counter=table_counter,
        docling_confidence=docling_confidence,
        extract_metrics=extract_metrics,
    )

    doc_dict = result.document.export_to_dict()

    base_path, _ = os.path.splitext(request.source_doc)
    json_output_path = f"{base_path}.docling.json"
    md_output_path = f"{base_path}.md"
    tables_output_path = f"{base_path}.tables.json"
    log_output_path = f"{base_path}.extract.log.json"

    with storage.open(json_output_path, mode="w") as f:
        json.dump(doc_dict, f, ensure_ascii=False)

    with storage.open(md_output_path, mode="w") as f:
        f.write(hybrid_markdown_content)

    with storage.open(tables_output_path, mode="w") as f:
        json.dump(extracted_tables_json, f, ensure_ascii=False, indent=2)

    with storage.open(log_output_path, mode="w") as f:
        json.dump(meta_processed, f, ensure_ascii=False, indent=2)

    logger.info(
        "%s",
        format_extract_metrics_log(
            file_name=file_name,
            meta_processed=meta_processed,
            extract_metrics=extract_metrics,
        ),
    )

    return {
        "json_path": json_output_path,
        "markdown_path": md_output_path,
        "tables_path": tables_output_path,
        "log_path": log_output_path,
        "status": "extracted",
        "confidence": docling_confidence,
        "extract_metrics": extract_metrics,
        "meta_processed": meta_processed,
        "markdown": hybrid_markdown_content,
    }
