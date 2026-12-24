# pipeline_executor/app/pipelines/ingestion_engine/services/effect_handlers.py

import asyncio
import hashlib
import logging
import random
from pathlib import Path
from typing import Any, Callable, Dict

from qdrant_client.models import FieldCondition, Filter, MatchValue
from rag.pipelines.rag_ingestion.wrapper import RagIngestionSingleWrapper

from pipelines.ingestion_engine.core.infrastructure import InfrastructureContext
from pipelines.ingestion_engine.core.models import (
    AssetContext,
    JobCommand,
    JobContext,
    JobStatus,
    OperationType,
    PipelineCommand,
)

logger = logging.getLogger(__name__)


class EffectExecutionRunner:
    """Universeller Effekt-Dispatcher für alle Context-Typen (Functional Core -> Imperative Shell)."""

    @staticmethod
    async def execute_command(
        context: Any, registry: Dict[Any, Callable], **kwargs: Any
    ) -> None:
        command = getattr(context, "active_command", None)
        handler = registry.get(command)
        if handler:
            logger.debug("⚡ [Effect Runner] Führe Command aus: %s", command)
            await handler(context, **kwargs)
            setattr(context, "active_command", None)


def extract_client(client_name: str, **kwargs: Any) -> Any:
    """Zentrale Hilfsfunktion, um Clients typsicher aus dem shared_env zu fischen."""
    shared_env: InfrastructureContext = kwargs.get("shared_env")
    if not shared_env:
        raise RuntimeError(
            "InfrastructureContext (shared_env) wurde nicht im Execution-Kontext übergeben!"
        )

    client = getattr(shared_env, client_name, None)
    if not client:
        raise RuntimeError(
            f"Client '{client_name}' wurde im InfrastructureContext nicht gefunden!"
        )
    return client


# --- EFFECTS FÜR RECONCILER ---

async def effect_compute_hash(context: AssetContext, **kwargs: Any) -> None:
    storage = extract_client("storage_client", **kwargs)

    if context.snapshot_item:
        file_path_str = str(context.snapshot_item.path)
        logger.info("📦 [Effect] Berechne Hash für: %s", file_path_str)
        sha256_hash = hashlib.sha256()
        try:
            full_path = storage._get_full_path(file_path_str)
            fs = storage._get_fs(full_path)
            with fs.open(full_path, "rb") as f:
                for byte_block in iter(lambda: f.read(65536), b""):
                    sha256_hash.update(byte_block)
            context.snapshot_item.file_hash = sha256_hash.hexdigest()
        except Exception as e:
            logger.error("❌ Fehler bei Hash-Berechnung für '%s': %s", file_path_str, e)
            raise


async def effect_upload_s3(context: AssetContext, **kwargs: Any) -> None:
    """Führt den S3-Upload für neue oder modifizierte Dateien aus."""
    storage = extract_client("storage_client", **kwargs)

    local_path: Any = "unknown"
    try:
        snapshot = getattr(context, "snapshot_item", None)
        if not snapshot or not snapshot.file_hash:
            raise ValueError(
                "❌ [S3-Path] Kann keinen S3-Pfad generieren: snapshot_item oder file_hash fehlt."
            )

        local_path = snapshot.path
        file_hash = snapshot.file_hash
        hash_prefix = file_hash[:16]

        filename = Path(local_path).name
        bucket_name = "ingestion"
        s3_path = f"s3://{bucket_name}/{context.tenant_id}/{context.project_id}/{hash_prefix}-{filename}"

        await asyncio.to_thread(storage.ensure_bucket_exists, bucket_name)

        src_uri = local_path if "://" in str(local_path) else f"file://{local_path}"
        await asyncio.to_thread(storage.copy_file, src_uri, s3_path)

        context.s3_path = s3_path
        context.upload_error = None
        logger.info(
            "☁️ [Reconciler Effect] S3-Upload erfolgreich: %s -> %s", local_path, s3_path
        )

    except Exception as e:
        logger.error(
            "❌ [Reconciler Effect] S3-Upload fehlgeschlagen für %s: %s",
            local_path,
            e,
            exc_info=True,
        )
        context.upload_error = str(e)
        context.s3_path = None


PIPELINE_EFFECT_REGISTRY = {
    PipelineCommand.COMPUTE_HASH: effect_compute_hash,
    PipelineCommand.UPLOAD_S3: effect_upload_s3,
}


# --- EFFECTS FÜR JOB WORKER ---

async def mock_delete_job_payload(context: JobContext, **kwargs: Any) -> None:
    """Mock für Qdrant Vektor-Löschung bei DELETE-Jobs."""
    job_id = context.job.job_id
    logger.info("🧹 [Job Mock Shell] Qdrant: Lösche Vektoren für Job ID: %s", job_id)
    context.execution_error = None


crash_counter = 0


async def mock_create_job_payload(context: JobContext, **kwargs: Any) -> None:
    """Mock für Ingestion-Pipeline (Docling, Embedding, Qdrant Upsert) bei CREATE/UPDATE-Jobs."""
    global crash_counter
    crash_counter += 1

    if crash_counter == -1:
        logger.error(
            "💀 [HARD CRASH] OOM / SIGKILL / Prozess stirbt hart bei Job: %s",
            context.job.job_id,
        )
        import sys

        sys.exit(42)

    job_id = context.job.job_id
    logger.info(
        "🚀 [Job Mock Shell] Ingestion Pipeline: Starte Voll-Indexierung (Docling/Embedding) für Job ID: %s",
        job_id,
    )
    _ = random.random()
    context.execution_error = None


async def delete_job_payload(context: JobContext, **kwargs: Any) -> None:
    """Qdrant Vektor-Löschung bei DELETE-Jobs und UPDATE-Jobs."""
    qdrant_service = extract_client("qdrant_client", **kwargs)
    qdrant_client = qdrant_service.client

    job = context.job
    collection = job.target_collection
    parents_collection = f"{collection}_parents"

    logger.info(
        "🧹 [Delete Vectors Qdrant]: Lösche Vektoren für Job ID: %s aus Collection '%s'",
        job.job_id,
        collection,
    )

    try:
        purge_filter = Filter(
            must=[FieldCondition(key="source_path", match=MatchValue(value=str(job.original_path)))]
        )
        await qdrant_client.delete(collection_name=collection, points_selector=purge_filter)
        await qdrant_client.delete(
            collection_name=parents_collection, points_selector=purge_filter
        )
    except Exception as e:
        logger.error(
            "[Ingestion Pipeline]: Fehler während der Ausführung von Job ID: %s: %s",
            job.job_id,
            e,
        )
        context.execution_error = e


async def create_job_payload(context: JobContext, **kwargs: Any) -> None:
    """Ingestion-Pipeline für CREATE/UPDATE-Jobs."""
    job = context.job
    logger.info(
        "🚀 [Ingestion Pipeline]: Starte Voll-Indexierung für Job ID: %s (Collection: %s)",
        job.job_id,
        job.target_collection,
    )
    try:
        payload = {"source_path": job.s3_path,
                   "original_path": str(job.original_path)
                   }
        overrides = {
            "Contextualize": {"enabled": False},     # config/pydantic_settings
            "Embed": {"batch_size": 128},            # Warum kommt das nicht an und es wird dennoch mit dem default (64) gearbeitet?
            "StoreQdrant": {"collection_name": job.target_collection}
            }
        result = await RagIngestionSingleWrapper().execute(
            incoming_payload=payload, overrides=overrides
        )
        context.ingestion_result = result
        
        # DEBUG (bei Bedarf aktivieren, wenn Nutzdaten/Bäume inspiziert werden sollen)
        # from observability.helper import format_dict_tree
        # print("\nDEBUG (incoming results engine):", "=" * 60)
        # print(format_dict_tree(result, max_list_items=20))
        # print("\n", "=" * 60)
        
        status = result.get("status")
        if status == "failed":
            first_doc = (result.get("results") or [{}])[0]
            stop_info = first_doc.get("control") or {}
            context.execution_error = RuntimeError(
                f"Ingestion fehlgeschlagen (status={status}, "
                f"stopped_by={stop_info.get('stopped_by_step')}, "
                f"reason={stop_info.get('stop_reason_code')})"
            )
        logger.info("[Ingestion Pipeline]: result status = %s", status)
    except Exception as e:
        logger.error(
            "[Ingestion Pipeline]: Fehler während der Ausführung von Job ID: %s: %s",
            job.job_id,
            e,
        )
        context.execution_error = e


async def effect_execute_job_payload(context: JobContext, **kwargs: Any) -> None:
    """Dispatcher-Weiche für Job-Payloads."""
    try:
        operation = context.job.operation
        logger.info(
            "🚀 [Worker Effect] Führe Payload für Job ID aus: %s [Typ: %s]",
            context.job.job_id,
            operation,
        )

        if operation == OperationType.DELETE:
            await delete_job_payload(context, **kwargs)
        elif operation == OperationType.CREATE:
            await create_job_payload(context, **kwargs)
        elif operation == OperationType.UPDATE:
            await delete_job_payload(context, **kwargs)
            if context.execution_error is None:
                await create_job_payload(context, **kwargs)
        else:
            raise ValueError(f"Unbekannter Operationstyp im Job: {operation}")

    except Exception as e:
        logger.error("❌ [Worker Effect] Fehler bei Payload-Ausführung: %s", e)
        context.execution_error = e
        context.new_job_status = JobStatus.FAILED


async def effect_analyze_error(context: JobContext, **kwargs: Any) -> None:
    """Extrahiert die Fehlermeldung, wenn ein Fehler aufgetreten ist (Shell-Operation)."""
    if context.execution_error:
        raw_msg = str(context.execution_error).strip()
        context.error_message = raw_msg or f"{type(context.execution_error).__name__} (ohne Nachricht)"
        logger.warning(
            "⚠️ [Worker Effect] Fehler analysiert und extrahiert: %s", context.error_message
        )


async def effect_delete_artifact_s3(context: JobContext, **kwargs: Any) -> None:
    """Löscht alle Artefakte zu einem S3-Pfad."""  
    storage = extract_client("storage_client", **kwargs)
    s3_path_to_delete = getattr(context.job, "s3_path", None)  

    try:
        if not s3_path_to_delete:  
            logger.warning(
                "⚠️ [Worker Effect] Kein S3-Pfad für Job ID %s vorhanden, überspringe Cleanup.",
                context.job.job_id,
            )
            return

        deleted_uris = await asyncio.to_thread(
            storage.delete_artifacts_for_uri,
            s3_path_to_delete,
        )

        logger.info(
            "☁️ [Worker Effect] S3-Delete erfolgreich für %s (gelöscht: %d)",
            s3_path_to_delete,
            len(deleted_uris) if deleted_uris is not None else 0,
        )
    except Exception as e:
        logger.error(
            "❌ [Worker Effect] Fehler bei S3-Delete für '%s': %s",
            s3_path_to_delete,
            e,
        )
        if context.execution_error is None:
            logger.warning(
                "⚠️ [Worker Effect] S3-Cleanup-Fehler bei erfolgreichem Job %s wird nur geloggt.",
                context.job.job_id,
            )
    finally:
        setattr(context, "artifact_cleanup_done", True)


WORKER_EFFECT_REGISTRY = {
    JobCommand.EXECUTE_PAYLOAD: effect_execute_job_payload,
    JobCommand.ANALYZE_ERROR: effect_analyze_error,
    JobCommand.DELETE_ARTIFACT: effect_delete_artifact_s3
}
