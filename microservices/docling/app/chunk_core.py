import logging
from typing import Any
import uuid

from docling.chunking import HybridChunker
from docling_core.types.doc import DoclingDocument
from transformers import PreTrainedTokenizerBase

from schemas import ChunkConfig, ChunkLimitExceededError

logger = logging.getLogger("docling-service")


def prepare_child_chunks(
    doc: DoclingDocument,
    active_chunker: HybridChunker,
    tokenizer: PreTrainedTokenizerBase,
    max_model_length: int,
) -> tuple[list[dict[str, Any]], int, int]:
    base_chunks = list(active_chunker.chunk(dl_doc=doc))

    prepared_children: list[dict[str, Any]] = []
    global_child_counter = 1
    empty_chunks_skipped = 0

    for dl_chunk in base_chunks:
        raw_text = active_chunker.contextualize(chunk=dl_chunk)
        if not raw_text.strip():
            empty_chunks_skipped += 1
            continue

        page_numbers: set[int] = set()
        headings_path: list[str] = []
        extracted_footnotes: list[str] = []
        main_chapter = "Hauptdokument"

        for source_item in dl_chunk.meta.doc_items:
            if hasattr(source_item, "prov") and source_item.prov:
                for p in source_item.prov:
                    page_numbers.add(p.page_no)
            try:
                path_nodes = doc.get_heading_path(item=source_item)
                if path_nodes:
                    headings_path = [node.text for node in path_nodes if hasattr(node, "text")]
                    if headings_path:
                        main_chapter = headings_path[0]
            except Exception:
                pass

            if getattr(source_item, "label", None) == "footnote" and hasattr(source_item, "text"):
                extracted_footnotes.append(source_item.text)

        child_text_lines: list[str] = []
        if headings_path:
            child_text_lines.append(f"Kontext: {' > '.join(headings_path)}\n")
        child_text_lines.append(raw_text)

        if extracted_footnotes:
            child_text_lines.append("\n[Anmerkungen / Fußnoten im Abschnitt]:")
            for fn in extracted_footnotes:
                child_text_lines.append(f"- {fn}")

        final_child_text = "\n".join(child_text_lines)

        child_tokens = tokenizer.encode(final_child_text, add_special_tokens=False)
        exact_child_token_count = len(child_tokens)

        if exact_child_token_count > max_model_length:
            raise ChunkLimitExceededError(
                f"Kritischer Fehler: Ein einzelnes Child-Element überschreitet das "
                f"Modell-Limit ({exact_child_token_count} > {max_model_length})."
            )

        prepared_children.append(
            {
                "dl_chunk_obj": dl_chunk,
                "final_child_text": final_child_text,
                "headings": headings_path if headings_path else ["Hauptdokument"],
                "main_chapter": main_chapter,
                "page_numbers": sorted(list(page_numbers)),
                "global_index": global_child_counter,
                "exact_token_count": exact_child_token_count,
            }
        )
        global_child_counter += 1

    return prepared_children, len(base_chunks), empty_chunks_skipped


def build_normalized_hierarchy(
    prepared_children: list[dict[str, Any]],
    source_path: str,
    config: ChunkConfig,
    tokenizer: PreTrainedTokenizerBase,
    max_model_length: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    output_parents: list[dict[str, Any]] = []
    output_children: list[dict[str, Any]] = []
    exported_child_indices: set[int] = set()

    total_children = len(prepared_children)
    window_size = config.max_child_chunks_per_parent
    overlap = config.parent_overlap_chunks

    current_parent_index = 1
    i = 0

    while i < total_children:
        current_window: list[dict[str, Any]] = []
        start_child = prepared_children[i]
        current_chapter = start_child["main_chapter"]

        for j in range(i, min(i + window_size, total_children)):
            candidate_child = prepared_children[j]
            if candidate_child["main_chapter"] != current_chapter:
                break
            current_window.append(candidate_child)

        if not current_window:
            break

        parent_page_numbers: set[int] = set()
        for child in current_window:
            parent_page_numbers.update(child["page_numbers"])

        raw_text_blocks = [
            child["dl_chunk_obj"].text for child in current_window if child["dl_chunk_obj"].text
        ]

        if current_chapter != "Hauptdokument":
            parent_text = f"# {current_chapter}\n\n" + "\n\n".join(raw_text_blocks)
        else:
            parent_text = "\n\n".join(raw_text_blocks)

        tokens = tokenizer.encode(parent_text, add_special_tokens=False)
        token_count = len(tokens)

        if token_count > max_model_length:
            logger.info(
                "Parent %s hat (%s Tokens). Text wird vollständig übernommen.",
                current_parent_index,
                token_count,
            )

        parent_uuid = str(
            uuid.uuid5(uuid.NAMESPACE_DNS, f"{source_path}_parent_{current_parent_index}")
        )

        output_parents.append(
            {
                "id": parent_uuid,
                "text": parent_text,
                "meta": {
                    "heading": current_chapter,
                    "headings": current_window[0]["headings"],
                    "page_numbers": sorted(list(parent_page_numbers)),
                    "source_path": source_path,
                    "token_estimate": token_count,
                },
            }
        )

        for child in current_window:
            g_idx = child["global_index"]
            if g_idx in exported_child_indices:
                continue
            exported_child_indices.add(g_idx)

            child_uuid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{source_path}_child_{g_idx}"))

            output_children.append(
                {
                    "id": child_uuid,
                    "parent_id": parent_uuid,
                    "text": child["final_child_text"],
                    "meta": {
                        "headings": child["headings"],
                        "page_numbers": child["page_numbers"],
                        "source_path": source_path,
                        "token_estimate": child["exact_token_count"],
                    },
                }
            )

        actual_processed = len(current_window)
        next_global_idx = i + actual_processed

        if (
            next_global_idx < total_children
            and prepared_children[next_global_idx]["main_chapter"] != current_chapter
        ):
            i = next_global_idx
        else:
            step = max(1, window_size - overlap)
            if actual_processed < window_size:
                i += actual_processed
            else:
                i += step

        current_parent_index += 1

    return output_parents, output_children


def build_chunk_metrics(
    base_chunks_total: int,
    empty_chunks_skipped: int,
    prepared_children: list[dict[str, Any]],
    output_parents: list[dict[str, Any]],
    max_model_length: int,
) -> dict[str, Any]:
    child_token_counts = [c["exact_token_count"] for c in prepared_children]
    parent_token_counts = [p["meta"]["token_estimate"] for p in output_parents]
    oversized_parents_count = sum(
        1 for tok_len in parent_token_counts if tok_len > max_model_length
    )
    chunks_without_headings = sum(
        1 for c in prepared_children if c["headings"] == ["Hauptdokument"]
    )
    chunks_without_pages = sum(1 for c in prepared_children if not c["page_numbers"])

    n_children = len(prepared_children)
    n_parents = len(output_parents)

    return {
        "base_chunks_total": base_chunks_total,
        "empty_chunks_skipped": empty_chunks_skipped,
        "children_count": n_children,
        "parents_count": n_parents,
        "child_tokens_min": min(child_token_counts) if child_token_counts else 0,
        "child_tokens_avg": round(sum(child_token_counts) / n_children, 1) if n_children else 0.0,
        "child_tokens_max": max(child_token_counts) if child_token_counts else 0,
        "parent_tokens_min": min(parent_token_counts) if parent_token_counts else 0,
        "parent_tokens_avg": round(sum(parent_token_counts) / n_parents, 1) if n_parents else 0.0,
        "parent_tokens_max": max(parent_token_counts) if parent_token_counts else 0,
        "chunks_without_headings_count": chunks_without_headings,
        "chunks_without_headings_ratio": (
            round(chunks_without_headings / n_children, 3) if n_children else 0.0
        ),
        "chunks_without_pages_count": chunks_without_pages,
        "oversized_parents_count": oversized_parents_count,
    }


def format_chunk_metrics_log(
    file_name: str,
    output_children_count: int,
    output_parents_count: int,
    chunk_metrics: dict[str, Any],
    max_model_length: int,
) -> str:
    return (
        "\n"
        "====================================================================\n"
        "[DOCLING /chunk METRICS] %s\n"
        "--------------------------------------------------------------------\n"
        "  Chunks & Parents : children=%s | parents=%s | base=%s | empty_skipped=%s\n"
        "  Child-Tokens     : min=%s | avg=%s | max=%s (limit=%s)\n"
        "  Parent-Tokens    : min=%s | avg=%s | max=%s | oversized=%s\n"
        "  Struktur & Provenance: no_heading=%s (ratio=%s) | no_pages=%s\n"
        "====================================================================\n"
    ) % (
        file_name,
        output_children_count,
        output_parents_count,
        chunk_metrics["base_chunks_total"],
        chunk_metrics["empty_chunks_skipped"],
        chunk_metrics["child_tokens_min"],
        chunk_metrics["child_tokens_avg"],
        chunk_metrics["child_tokens_max"],
        max_model_length,
        chunk_metrics["parent_tokens_min"],
        chunk_metrics["parent_tokens_avg"],
        chunk_metrics["parent_tokens_max"],
        chunk_metrics["oversized_parents_count"],
        chunk_metrics["chunks_without_headings_count"],
        chunk_metrics["chunks_without_headings_ratio"],
        chunk_metrics["chunks_without_pages_count"],
    )
