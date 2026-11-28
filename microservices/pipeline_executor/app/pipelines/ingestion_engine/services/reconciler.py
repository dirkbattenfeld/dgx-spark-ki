# pipeline_executor/app/pipelines/ingestion_engine/services/reconciler.py

import logging
from typing import List

from pipelines.ingestion_engine.core.config import settings
from pipelines.ingestion_engine.core.decision_tables import (
    STAGE_1_RULES,
    STAGE_2_RULES,
    STAGE_3_RULES,
    DecisionTableRunner,
)
from pipelines.ingestion_engine.core.infrastructure import InfrastructureContext
from pipelines.ingestion_engine.core.models import (
    AssetContext,
    FileSnapshot,
    PipelineCommand,
)
from pipelines.ingestion_engine.db.uow import AsyncUnitOfWork
from pipelines.ingestion_engine.services.effect_handlers import (
    PIPELINE_EFFECT_REGISTRY,
    EffectExecutionRunner,
)

logger = logging.getLogger(__name__)

DEFAULT_TENANT_ID = "default-tenant"
DEFAULT_PROJECT_ID = "default-project"
DEFAULT_TARGET_COLLECTION = "default_collection"


class ReconciliationService:
    def __init__(self, uow: AsyncUnitOfWork, shared_env: "InfrastructureContext"):
        self.uow = uow
        self.shared_env = shared_env
        self.batch_size = settings.ingestion_batch_size

    async def reconcile(
        self,
        snapshots: List[FileSnapshot],
        tenant_id: str = DEFAULT_TENANT_ID,
        project_id: str = DEFAULT_PROJECT_ID,
        target_collection: str = DEFAULT_TARGET_COLLECTION,
    ) -> int:
        logger.info(
            "🔄 Starte Chunked Reconciler (Tenant: %s, Project: %s, Collection: %s, Batchgröße: %d, Total Snapshots: %d)",
            tenant_id,
            project_id,
            target_collection,
            self.batch_size,
            len(snapshots),
        )

        # --- ENGINE-START HOUSEKEEPING (Tabula Rasa & Pruning) ---
        async with self.uow as cleanup_uow:
            stats = await cleanup_uow.repo.reconciler_startup_housekeeping(
                success_retention_days=1,
                dead_letter_retention_days=30,
            )
            logger.info(
                "🧹 Reconciler Startup Housekeeping: %d aktive Jobs gelöscht | %d Success geprunt | %d Dead-Letter geprunt.",
                stats["deleted_active_jobs"],
                stats["pruned_success_jobs"],
                stats["pruned_dead_letter_jobs"],
            )

        snapshot_map = {str(s.path): s for s in snapshots}

        async with self.uow as uow:
            db_assets = await uow.repo.get_active_assets(
                tenant_id=tenant_id,
                project_id=project_id,
            )
            ledger_map = {asset.asset_path: asset for asset in db_assets}

        all_paths = sorted(list(set(snapshot_map.keys()) | set(ledger_map.keys())))

        total_processed = 0

        for i in range(0, len(all_paths), self.batch_size):
            chunk_paths = all_paths[i : i + self.batch_size]
            logger.info(
                "📦 Verarbeite Transaktions-Chunk %d bis %d von %d...",
                i + 1,
                i + len(chunk_paths),
                len(all_paths),
            )

            ledger_mutations = []
            job_mutations = []

            async with self.uow as chunk_uow:
                for path in chunk_paths:
                    snap = snapshot_map.get(path)
                    ledger = ledger_map.get(path)

                    ctx = AssetContext(
                        tenant_id=tenant_id,
                        project_id=project_id,
                        target_collection=target_collection,
                        path=path,
                        snapshot_item=snap,
                        ledger_record=ledger,
                    )

                    # Stage 1
                    ctx = DecisionTableRunner.evaluate(ctx, STAGE_1_RULES)
                    if ctx.active_command != PipelineCommand.NONE:
                        await EffectExecutionRunner.execute_command(
                            ctx, PIPELINE_EFFECT_REGISTRY, shared_env=self.shared_env
                        )

                    # Stage 2
                    ctx = DecisionTableRunner.evaluate(ctx, STAGE_2_RULES)
                    if ctx.active_command != PipelineCommand.NONE:
                        await EffectExecutionRunner.execute_command(
                            ctx, PIPELINE_EFFECT_REGISTRY, shared_env=self.shared_env
                        )

                    # Stage 3
                    ctx = DecisionTableRunner.evaluate(ctx, STAGE_3_RULES)
                    if ctx.ledger_mutation:
                        ledger_mutations.append(ctx.ledger_mutation)
                    if ctx.job_mutation:
                        job_mutations.append(ctx.job_mutation)

                    total_processed += 1

                if ledger_mutations or job_mutations:
                    await chunk_uow.repo.bulk_persist_chunk(ledger_mutations, job_mutations)

                logger.debug("DEBUG (ledger_mutations): %s", ledger_mutations)
                logger.debug("DEBUG (job_mutations): %s", job_mutations)

        logger.info("✨ Chunked Reconciler beendet. Total verarbeitet: %d", total_processed)
        return total_processed
