import json
import logging
import math
from pathlib import Path
from typing import Any, Optional

from docling.datamodel.base_models import InputFormat

from schemas import ExtractRequest, ServiceInputError

logger = logging.getLogger("docling-service")

EXTENSION_TO_FORMAT: dict[str, InputFormat] = {
    ".pdf": InputFormat.PDF,
    ".docx": InputFormat.DOCX,
    ".pptx": InputFormat.PPTX,
    ".xlsx": InputFormat.XLSX,
}


def resolve_input_format(source_doc: str) -> InputFormat:
    file_extension = Path(source_doc).suffix.lower()
    input_format = EXTENSION_TO_FORMAT.get(file_extension)
    if input_format is None:
        raise ServiceInputError(
            f"Nicht unterstütztes Dateiformat: {file_extension}. Erlaubt sind PDF, DOCX, PPTX, XLSX."
        )
    return input_format


def resolve_page_range(
    input_format: InputFormat,
    start_page: Optional[int],
    end_page: Optional[int],
) -> Optional[tuple[int, int]]:
    if start_page is None and end_page is None:
        return None

    if input_format != InputFormat.PDF:
        raise ServiceInputError(
            "Seiteneinschränkungen (page_range) werden nur für PDF-Dokumente unterstützt."
        )

    if start_page is not None and end_page is not None:
        if start_page < 1 or end_page < start_page:
            raise ServiceInputError("Ungültige Seitenspezifikation.")
        return (start_page, end_page)

    if start_page is not None:
        if start_page < 1:
            raise ServiceInputError("Ungültige Seitenspezifikation.")
        return (start_page, start_page)

    raise ServiceInputError("Ungültige Seitenspezifikation.")


def _finite_float(obj: Any, attr: str) -> Optional[float]:
    val = getattr(obj, attr, None)
    if isinstance(val, (int, float)) and math.isfinite(float(val)):
        return round(float(val), 4)
    return None


def _enum_value(obj: Any, attr: str) -> Optional[str]:
    val = getattr(obj, attr, None)
    if val is None:
        return None
    return val.value if hasattr(val, "value") else str(val)


def extract_docling_confidence(result: Any) -> Optional[float]:
    conf_obj = getattr(result, "confidence", None)
    docling_confidence = _finite_float(conf_obj, "mean_score")
    if docling_confidence is None:
        docling_confidence = _finite_float(conf_obj, "layout_score")
    if docling_confidence is None:
        docling_confidence = _finite_float(conf_obj, "parse_score")
    return docling_confidence


def render_document_content(document: Any) -> tuple[str, dict[str, Any], int, int]:
    hybrid_markdown_lines: list[str] = []
    extracted_tables_json: dict[str, Any] = {}
    table_counter = 0
    table_export_errors = 0

    for element, level in document.iterate_items():
        if getattr(element, "label", None) == "table" or hasattr(element, "export_to_dataframe"):
            table_counter += 1
            table_id = f"table_{table_counter:03d}"

            try:
                df = element.export_to_dataframe()
                table_dict = df.to_dict(orient="records")
            except Exception as table_err:
                table_export_errors += 1
                logger.warning("Fehler beim Tabellenexport (%s): %s", table_id, table_err)
                table_dict = {
                    "error": f"Konnte Tabellenstruktur nicht extrahieren: {str(table_err)}"
                }

            page_no = None
            if hasattr(element, "prov") and element.prov:
                page_no = getattr(element.prov[0], "page_no", None)

            extracted_tables_json[table_id] = {
                "page_index": page_no,
                "data": table_dict,
            }

            if hasattr(element, "export_to_markdown"):
                table_md = element.export_to_markdown()
                hybrid_markdown_lines.append(f"\n{table_md}\n")
            else:
                hybrid_markdown_lines.append("")
                hybrid_markdown_lines.append(json.dumps(table_dict, ensure_ascii=False))
                hybrid_markdown_lines.append("")
        else:
            if hasattr(element, "text") and element.text:
                if getattr(element, "label", None) == "heading":
                    prefix = "#" * min(level + 1, 6)
                    hybrid_markdown_lines.append(f"{prefix} {element.text}")
                else:
                    hybrid_markdown_lines.append(element.text)

    hybrid_markdown_content = "\n\n".join(hybrid_markdown_lines)
    return (
        hybrid_markdown_content,
        extracted_tables_json,
        table_counter,
        table_export_errors,
    )


def build_extract_metrics(
    result: Any,
    markdown_content: str,
    table_counter: int,
    table_export_errors: int,
) -> dict[str, Any]:
    conf_obj = getattr(result, "confidence", None)

    page_mean_scores: list[float] = []
    page_low_scores: list[float] = []
    poor_or_fair_pages_count = 0

    pages_conf = getattr(conf_obj, "pages", None) if conf_obj is not None else None
    if isinstance(pages_conf, dict):
        for page_score_obj in pages_conf.values():
            p_mean = _finite_float(page_score_obj, "mean_score")
            p_low = _finite_float(page_score_obj, "low_score")
            if p_mean is not None:
                page_mean_scores.append(p_mean)
            if p_low is not None:
                page_low_scores.append(p_low)

            p_mean_grade = (_enum_value(page_score_obj, "mean_grade") or "").lower()
            p_low_grade = (_enum_value(page_score_obj, "low_grade") or "").lower()
            if p_mean_grade in {"poor", "fair"} or p_low_grade in {"poor", "fair"}:
                poor_or_fair_pages_count += 1

    document = getattr(result, "document", None)
    doc_pages = getattr(document, "pages", None)
    page_count = len(doc_pages) if hasattr(doc_pages, "__len__") else None
    doc_texts = getattr(document, "texts", None)
    doc_tables = getattr(document, "tables", None)
    doc_pictures = getattr(document, "pictures", None)
    result_errors = getattr(result, "errors", None)

    md_chars = len(markdown_content)

    return {
        "mean_score": _finite_float(conf_obj, "mean_score"),
        "low_score": _finite_float(conf_obj, "low_score"),
        "parse_score": _finite_float(conf_obj, "parse_score"),
        "layout_score": _finite_float(conf_obj, "layout_score"),
        "table_score": _finite_float(conf_obj, "table_score"),
        "ocr_score": _finite_float(conf_obj, "ocr_score"),
        "mean_grade": _enum_value(conf_obj, "mean_grade"),
        "low_grade": _enum_value(conf_obj, "low_grade"),
        "min_page_mean_score": min(page_mean_scores) if page_mean_scores else None,
        "min_page_low_score": min(page_low_scores) if page_low_scores else None,
        "poor_or_fair_pages_count": poor_or_fair_pages_count,
        "page_count": page_count,
        "text_items_count": len(doc_texts) if hasattr(doc_texts, "__len__") else None,
        "doc_tables_count": len(doc_tables) if hasattr(doc_tables, "__len__") else None,
        "pictures_count": len(doc_pictures) if hasattr(doc_pictures, "__len__") else None,
        "conversion_status": _enum_value(result, "status"),
        "conversion_errors_count": len(result_errors) if hasattr(result_errors, "__len__") else 0,
        "markdown_chars": md_chars,
        "extracted_tables_count": table_counter,
        "table_export_errors": table_export_errors,
        "chars_per_page": (
            round(md_chars / page_count, 1) if page_count and page_count > 0 else None
        ),
    }


def build_meta_processed(
    request: ExtractRequest,
    input_format: InputFormat,
    device: str,
    cuda_device_name: Optional[str],
    page_range: Optional[tuple[int, int]],
    table_counter: int,
    docling_confidence: Optional[float],
    extract_metrics: dict[str, Any],
) -> dict[str, Any]:
    return {
        "table_mode": "ACCURATE" if request.detailed_tables else "FAST",
        "ocr_active": request.ocr_enabled,
        "cuda_device": cuda_device_name if device == "cuda" else "CPU",
        "input_format": str(input_format),
        "extracted_tables_count": table_counter,
        "pages": page_range if page_range is not None else "All",
        "confidence": docling_confidence,
        "quality_metrics": extract_metrics,
    }


def format_extract_metrics_log(
    file_name: str,
    meta_processed: dict[str, Any],
    extract_metrics: dict[str, Any],
) -> str:
    return (
        "\n"
        "====================================================================\n"
        "[DOCLING /extract METRICS] %s\n"
        "--------------------------------------------------------------------\n"
        "  Status & Format : status=%s | format=%s | pages=%s (count=%s)\n"
        "  Scores          : mean=%s | low=%s | parse=%s | layout=%s\n"
        "  Modal-Scores    : table=%s | ocr=%s | grades=(mean=%s, low=%s)\n"
        "  Seiten-Risiko   : min_page_mean=%s | min_page_low=%s | poor/fair_pages=%s\n"
        "  Inhalt & Fehler : md_chars=%s | chars/page=%s | tables=%s (err=%s) | conv_err=%s\n"
        "====================================================================\n"
    ) % (
        file_name,
        extract_metrics["conversion_status"],
        meta_processed["input_format"],
        meta_processed["pages"],
        extract_metrics["page_count"],
        extract_metrics["mean_score"],
        extract_metrics["low_score"],
        extract_metrics["parse_score"],
        extract_metrics["layout_score"],
        extract_metrics["table_score"],
        extract_metrics["ocr_score"],
        extract_metrics["mean_grade"],
        extract_metrics["low_grade"],
        extract_metrics["min_page_mean_score"],
        extract_metrics["min_page_low_score"],
        extract_metrics["poor_or_fair_pages_count"],
        extract_metrics["markdown_chars"],
        extract_metrics["chars_per_page"],
        extract_metrics["extracted_tables_count"],
        extract_metrics["table_export_errors"],
        extract_metrics["conversion_errors_count"],
    )