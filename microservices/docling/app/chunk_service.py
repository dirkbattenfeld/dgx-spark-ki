import json
import logging
import os
from pathlib import Path
from typing import Any

from docling.chunking import HybridChunker
from docling_core.types.doc import DoclingDocument

from chunk_core import (
    annotate_chunk_quality,
    build_chunk_metrics,
    build_normalized_hierarchy,
    format_chunk_metrics_log,
    prepare_child_chunks,
)
from runtime import runtime
from schemas import ChunkRequest, ServiceNotFoundError

logger = logging.getLogger("docling-service")


def run_normalized_chunking(request: ChunkRequest) -> dict[str, Any]:
    storage = runtime.require_storage()

    if not storage.exists(request.json_path):
        raise ServiceNotFoundError("Docling-JSON nicht gefunden.")

    with storage.open(request.json_path, mode="r") as f:
        doc_data = json.load(f)

    doc = DoclingDocument.model_validate(doc_data)

    tokenizer = runtime.get_tokenizer(request.config.tokenizer_name)
    max_model_length = runtime.resolve_max_model_length(tokenizer)

    active_chunker = HybridChunker(
        tokenizer=tokenizer,
        max_tokens=request.config.child_max_tokens,
        merge_peers=request.config.merge_peers,
    )

    prepared_children, base_chunks_total, empty_chunks_skipped = prepare_child_chunks(
        doc=doc,
        active_chunker=active_chunker,
        tokenizer=tokenizer,
        max_model_length=max_model_length,
    )

    output_parents, output_children = build_normalized_hierarchy(
        prepared_children=prepared_children,
        source_path=request.source_path,
        config=request.config,
        tokenizer=tokenizer,
        max_model_length=max_model_length,
    )
    
    quality_summary = annotate_chunk_quality(
        output_parents=output_parents,
        output_children=output_children,
    )

    chunk_metrics = build_chunk_metrics(
        base_chunks_total=base_chunks_total,
        empty_chunks_skipped=empty_chunks_skipped,
        prepared_children=prepared_children,
        output_parents=output_parents,
        max_model_length=max_model_length,
    )
    chunk_metrics.update(quality_summary)

    base_path, _ = os.path.splitext(request.json_path)
    chunks_output_path = f"{base_path}.chunks.json"

    response_payload = {
        "parents": output_parents,
        "children": output_children,
        "chunk_metrics": chunk_metrics,
        "chunks_path": chunks_output_path,
        "metadata": {
            "total_parents": len(output_parents),
            "total_children": len(output_children),
            "tokenizer": request.config.tokenizer_name,
            "chunk_metrics": chunk_metrics,
        },
    }

    with storage.open(chunks_output_path, mode="w") as f:
        json.dump(response_payload, f, ensure_ascii=False, indent=2)

    logger.info("Normalisierte Chunks erfolgreich exportiert: %s", chunks_output_path)
    logger.info(
        "%s",
        format_chunk_metrics_log(
            file_name=Path(request.json_path).name,
            output_children_count=len(output_children),
            output_parents_count=len(output_parents),
            chunk_metrics=chunk_metrics,
            max_model_length=max_model_length,
        ),
    )

    return response_payload