# pipeline_executor/app/pipelines/ingestion_engine/services/job_worker.py

import asyncio
import logging

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pipelines.ingestion_engine.core.decision_tables import (
    WORKER_STAGE_1_RULES,
    WORKER_STAGE_2_RULES,
    WORKER_STAGE_3_RULES,
    DecisionTableRunner,
)
from pipelines.ingestion_engine.core.infrastructure import InfrastructureContext
from pipelines.ingestion_engine.core.models import JobContext, JobStatus
from pipelines.ingestion_engine.db.uow import AsyncUnitOfWork
from pipelines.ingestion_engine.services.effect_handlers import (
    WORKER_EFFECT_REGISTRY,
    EffectExecutionRunner,
)

logger = logging.getLogger(__name__)


class JobWorkerService:
    def __init__(
        self,
        shared_env: "InfrastructureContext",
        max_concurrency: int = 2,
    ):
        self.shared_env = shared_env
        self.async_session_maker: async_sessionmaker[AsyncSession] = (
            self.shared_env.async_session_maker
        )
        self.max_concurrency = max_concurrency

    async def run_worker_loop(self) -> int:
        logger.info(
            "⚙️ Starte Job Worker Service mit %d parallelen Lanes...", self.max_concurrency
        )

        async with AsyncUnitOfWork(self.async_session_maker) as cleanup_uow:
            stats = await cleanup_uow.repo.worker_resume_housekeeping()
            logger.info(
                "🧹 Worker Housekeeping: %d Zombie-Jobs zu Pending zurückgesetzt | %d ins Dead-Letter verschoben.",
                stats["zombies_reset_to_pending"],
                stats["zombies_moved_to_dead_letter"],
            )

        worker_tasks = [
            self._worker_lane_loop(worker_id=i + 1)
            for i in range(self.max_concurrency)
        ]

        results = await asyncio.gather(*worker_tasks)
        total_processed = sum(results)

        logger.info(
            "✨ Job Worker Pool beendet. Gesamte verarbeitete Jobs: %d", total_processed
        )
        return total_processed


    async def _worker_lane_loop(self, worker_id: int) -> int:
        """Einzelne Worker-Lane mit eigener, isolierter UoW-Instanz."""
        processed = 0
        logger.debug("👷 [Worker Lane %d] Gestartet und bereit für Jobs.", worker_id)

        while True:
            # --- TRANSAKTION A: Job holen & sperren (Frische UoW für diesen Fetch) ---
            uow_fetch = AsyncUnitOfWork(self.async_session_maker)
            async with uow_fetch as uow:
                job = await uow.repo.fetch_next_pending_job_with_skip_locked()
                if not job:
                    break
                job_id = job.job_id

            logger.info(
                "👷 [Worker Lane %d] Hat Job übernommen: %s [Op: %s]",
                worker_id,
                job_id,
                job.operation,
            )
            ctx = JobContext(job=job)

            # [HARDENING] Merker, ob bereits im Stage-Block ein Crash aufgetreten ist.
            stage_crashed = False

            try:
                # --- STAGE 1: Payload ausführen ---
                ctx = DecisionTableRunner.evaluate(ctx, WORKER_STAGE_1_RULES)
                await EffectExecutionRunner.execute_command(
                    ctx,
                    WORKER_EFFECT_REGISTRY,
                    shared_env=self.shared_env,
                )

                # --- STAGE 2: Post-Execution Weiche ---
                ctx = DecisionTableRunner.evaluate(ctx, WORKER_STAGE_2_RULES)
                await EffectExecutionRunner.execute_command(
                    ctx,
                    WORKER_EFFECT_REGISTRY,
                    shared_env=self.shared_env,
                )

                # DEBUG (bei Bedarf aktivieren, wenn Nutzdaten/Bäume inspiziert werden sollen)
                from observability.helper import format_dict_tree
                print("\nDEBUG (JobWorkerService JobContext):", "=" * 100)
                print(format_dict_tree(ctx, max_list_items=20))
                print("\n", "=" * 60)

                # --- STAGE 3: Retry vs. DeadLetter Entscheidung ---
                ctx = DecisionTableRunner.evaluate(ctx, WORKER_STAGE_3_RULES)
                await EffectExecutionRunner.execute_command(
                    ctx,
                    WORKER_EFFECT_REGISTRY,
                    shared_env=self.shared_env,
                )

            except Exception as e:
                # [HARDENING] Crash in den Stages abfangen:
                # JobStatus und AssetStatus auf DEAD_LETTER setzen, Retry erhöhen
                # und den Fehler im Job/Ledger hinterlegen (zur manuellen Prüfung,
                # bevor ggf. künftig auf FILE_UNSUITABLE geschärft wird).
                stage_crashed = True
                error_text = f"{type(e).__name__}: {e}"
                logger.error(
                    "❌ [Worker Lane %d] Stage-Crash bei Job %s -> setze Job & Asset auf DEAD_LETTER: %s",
                    worker_id,
                    job_id,
                    error_text,
                    exc_info=True,
                )

                ctx.new_job_status = JobStatus.DEAD_LETTER
                ctx.increment_retry = True
                ctx.error_message = error_text

                # [HARDENING] LedgerFieldDelta passend zu deinen Feldern aufbauen
                # (nur bei CREATE/UPDATE; bei DELETE kein Asset überschreiben).
                if job.operation in {OperationType.CREATE, OperationType.UPDATE}:
                    ctx.ledger_mutation = LedgerFieldDelta(
                        tenant_id=job.tenant_id,
                        project_id=job.project_id,
                        asset_path=job.asset_path,
                        delta_operation="update_strict",
                        status=AssetStatus.DEAD_LETTER,
                        last_error=error_text,
                        apply_pipeline_observability=False,
                        clear_last_error=False,
                    )
                else:
                    ctx.ledger_mutation = None

            # --- TRANSAKTION B: Atomare Persistenz (Frische UoW für den Commit) ---
            # [HARDENING] Eigener try/except-Block um Transaktion B:
            # AsyncUnitOfWork rollt bei Exception automatisch zurück; danach wird
            # in einer frischen UoW der Fallback auf DEAD_LETTER versucht.
            try:
                uow_persist = AsyncUnitOfWork(self.async_session_maker)
                async with uow_persist as persist_uow:
                    await persist_uow.repo.apply_job_and_ledger_mutation(
                        job_id=job_id,
                        new_job_status=ctx.new_job_status,
                        increment_retry=ctx.increment_retry,
                        error_message=ctx.error_message,
                        ledger_mutation=ctx.ledger_mutation,
                        ingestion_result=ctx.ingestion_result,
                    )
            except Exception as persist_exc:
                # [HARDENING] Persistenz-Crash abfangen: Job und (falls möglich)
                # Asset in einer frischen UoW auf DEAD_LETTER setzen und Fehler loggen.
                persist_error_text = (
                    f"Persist-Crash (stage_crashed={stage_crashed}): "
                    f"{type(persist_exc).__name__}: {persist_exc}"
                )
                logger.error(
                    "💥 [Worker Lane %d] DB-Persistenzfehler bei Job %s -> Fallback auf DEAD_LETTER: %s",
                    worker_id,
                    job_id,
                    persist_error_text,
                    exc_info=True,
                )

                try:
                    uow_fallback = AsyncUnitOfWork(self.async_session_maker)
                    async with uow_fallback as fallback_uow:
                        fallback_ledger_mutation = None
                        if job.operation in {OperationType.CREATE, OperationType.UPDATE}:
                            fallback_ledger_mutation = LedgerFieldDelta(
                                tenant_id=job.tenant_id,
                                project_id=job.project_id,
                                asset_path=job.asset_path,
                                delta_operation="update_strict",
                                status=AssetStatus.DEAD_LETTER,
                                last_error=persist_error_text,
                                apply_pipeline_observability=False,
                                clear_last_error=False,
                            )

                        await fallback_uow.repo.apply_job_and_ledger_mutation(
                            job_id=job_id,
                            new_job_status=JobStatus.DEAD_LETTER,
                            increment_retry=True,
                            error_message=persist_error_text,
                            ledger_mutation=fallback_ledger_mutation,
                            ingestion_result=None,
                        )
                except Exception as fallback_exc:
                    # [HARDENING] Letzte Sicherheitsstufe: Worker-Lane läuft weiter.
                    logger.critical(
                        "🛑 [Worker Lane %d] Auch Fallback-DEAD_LETTER für Job %s fehlgeschlagen: %s",
                        worker_id,
                        job_id,
                        fallback_exc,
                        exc_info=True,
                    )

            processed += 1

        logger.info(
            "🏁 [Worker Lane %d] Beendet. Verarbeitete Jobs: %d", worker_id, processed
        )
        return processed
