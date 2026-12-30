# pipeline_executor/app/pipelines/ingestion_engine/db/repository.py

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional
from uuid import UUID, uuid4

from sqlalchemy import and_, delete, select, tuple_
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from pipelines.ingestion_engine.core.models import (
    AssetRecord,
    AssetStatus,
    IngestionJob,
    JobFieldDelta,
    JobStatus,
    LedgerFieldDelta,
)
from pipelines.ingestion_engine.db.models import AssetRecordModel, IngestionJobModel

logger = logging.getLogger(__name__)

AssetKey = tuple[str, str, str]


class IngestionRepository:
    """Kapselt PostgreSQL-Zugriffe und übersetzt ORM-Objekte in Pydantic-Fachmodelle."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    @staticmethod
    def _to_asset_record(orm_asset: AssetRecordModel) -> AssetRecord:
        return AssetRecord.model_validate(orm_asset)

    @staticmethod
    def _to_ingestion_job(orm_job: IngestionJobModel) -> IngestionJob:
        return IngestionJob.model_validate(orm_job)

    async def _get_orm_asset(
        self, tenant_id: str, project_id: str, asset_path: str
    ) -> Optional[AssetRecordModel]:
        stmt = select(AssetRecordModel).where(
            and_(
                AssetRecordModel.tenant_id == tenant_id,
                AssetRecordModel.project_id == project_id,
                AssetRecordModel.asset_path == asset_path,
            )
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def _get_orm_assets_by_keys(self, keys: list[AssetKey]) -> list[AssetRecordModel]:
        if not keys:
            return []
        unique_keys = list(dict.fromkeys(keys))
        composite_col = tuple_(
            AssetRecordModel.tenant_id,
            AssetRecordModel.project_id,
            AssetRecordModel.asset_path,
        )
        stmt = select(AssetRecordModel).where(composite_col.in_(unique_keys))
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    # --- BASIS LOOKUPS (LIEFERN NUR PYDANTIC-FACHMODELLE) ---

    async def get_by_path(
        self, tenant_id: str, project_id: str, asset_path: str
    ) -> Optional[AssetRecord]:
        orm_asset = await self._get_orm_asset(tenant_id, project_id, asset_path)
        return self._to_asset_record(orm_asset) if orm_asset else None

    async def get_assets_by_paths(self, keys: list[AssetKey]) -> list[AssetRecord]:
        orm_assets = await self._get_orm_assets_by_keys(keys)
        return [self._to_asset_record(asset) for asset in orm_assets]

    async def get_active_assets(
        self,
        tenant_id: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> list[AssetRecord]:
        stmt = select(AssetRecordModel)
        if tenant_id is not None:
            stmt = stmt.where(AssetRecordModel.tenant_id == tenant_id)
        if project_id is not None:
            stmt = stmt.where(AssetRecordModel.project_id == project_id)
        result = await self.session.execute(stmt)
        return [self._to_asset_record(asset) for asset in result.scalars().all()]

    # --- PHASE 2: REINER CRUD-DELTA-INTERPRETER ---

    async def bulk_persist_chunk(
        self,
        ledger_mutations: list[LedgerFieldDelta],
        job_mutations: list[JobFieldDelta],
    ) -> None:
        """Wendet Ledger- und Job-Deltas rein mechanisch auf die DB an."""
        if not ledger_mutations and not job_mutations:
            return

        ledger_keys: list[AssetKey] = [
            (mut.tenant_id, mut.project_id, mut.asset_path)
            for mut in ledger_mutations
            if mut
        ]
        existing_assets = await self._get_orm_assets_by_keys(ledger_keys)
        existing_map: dict[AssetKey, AssetRecordModel] = {
            (str(a.tenant_id), str(a.project_id), str(a.asset_path)): a
            for a in existing_assets
        }

        now = datetime.now(timezone.utc)

        for mut in ledger_mutations:
            if not mut:
                continue

            key: AssetKey = (mut.tenant_id, mut.project_id, mut.asset_path)
            existing = existing_map.get(key)

            match mut.delta_operation:
                case "insert":
                    if existing:
                        raise ValueError(
                            f"Invarianten-Verletzung: Asset {key} existiert bereits."
                        )
                    asset = AssetRecordModel(
                        tenant_id=mut.tenant_id,
                        project_id=mut.project_id,
                        asset_path=mut.asset_path,
                        last_success_hash=mut.last_success_hash or "",
                        last_success_mtime=mut.last_success_mtime or now,
                        status=mut.status or AssetStatus.PENDING,
                        last_error=mut.last_error,
                    )
                    self.session.add(asset)
                    existing_map[key] = asset

                case "update_strict":
                    if not existing:
                        raise ValueError(
                            f"Invarianten-Verletzung: Asset {key} existiert nicht für Update."
                        )
                    if mut.status is not None:
                        existing.status = mut.status
                    if mut.last_success_hash is not None:
                        existing.last_success_hash = mut.last_success_hash
                    if mut.last_success_mtime is not None:
                        existing.last_success_mtime = mut.last_success_mtime
                    if mut.last_error is not None:
                        existing.last_error = mut.last_error

                case "delete":
                    if existing:
                        await self.session.delete(existing)
                        existing_map.pop(key, None)

        for j_mut in job_mutations:
            match j_mut.delta_operation:
                case "insert":
                    job = IngestionJobModel(
                        job_id=j_mut.job_id or uuid4(),
                        tenant_id=j_mut.tenant_id,
                        project_id=j_mut.project_id,
                        target_collection=j_mut.target_collection,
                        asset_path=j_mut.asset_path,
                        original_path=str(j_mut.original_path),
                        s3_path=j_mut.s3_path,
                        operation=j_mut.operation,
                        status=j_mut.status or JobStatus.PENDING,
                        retry_count=j_mut.retry_count or 0,
                        stacktrace=j_mut.stacktrace,
                        target_hash=j_mut.target_hash,
                        target_mtime=j_mut.target_mtime,
                    )
                    self.session.add(job)

                case "update_strict":
                    stmt = select(IngestionJobModel).where(
                        IngestionJobModel.job_id == j_mut.job_id
                    )
                    res = await self.session.execute(stmt)
                    target_job = res.scalar_one_or_none()
                    if not target_job:
                        raise ValueError(
                            f"Invarianten-Verletzung: Job {j_mut.job_id} existiert nicht für Update."
                        )
                    if j_mut.status is not None:
                        target_job.status = j_mut.status
                    if j_mut.retry_count is not None:
                        target_job.retry_count = j_mut.retry_count
                    if j_mut.stacktrace is not None:
                        target_job.stacktrace = j_mut.stacktrace
                    if j_mut.s3_path is not None:
                        target_job.s3_path = j_mut.s3_path
                    if j_mut.target_hash is not None:
                        target_job.target_hash = j_mut.target_hash
                    if j_mut.target_mtime is not None:
                        target_job.target_mtime = j_mut.target_mtime

                case "delete":
                    stmt = delete(IngestionJobModel).where(
                        and_(
                            IngestionJobModel.tenant_id == j_mut.tenant_id,
                            IngestionJobModel.project_id == j_mut.project_id,
                            IngestionJobModel.asset_path == j_mut.asset_path,
                        )
                    )
                    await self.session.execute(stmt)

        await self.session.flush()

    # --- JOB WORKER INTERPRETER ---

    async def fetch_next_pending_job_with_skip_locked(self) -> Optional[IngestionJob]:
        stmt = (
            select(IngestionJobModel)
            .where(IngestionJobModel.status == JobStatus.PENDING)
            .order_by(IngestionJobModel.created_at.asc())
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        result = await self.session.execute(stmt)
        job = result.scalar_one_or_none()
        if not job:
            return None

        job.status = JobStatus.RUNNING
        job.updated_at = datetime.now(timezone.utc)
        await self.session.flush()
        return self._to_ingestion_job(job)

    # Liste der expliziten Ledger Spalten in der AssetDB
    _OBSERVABILITY_COLUMNS: tuple[str, ...] = (  
        "target_collection",
        "last_run_id",
        "runner_run_id",
        "last_pipeline_status",
        "last_doc_status",
        "last_stopped_by_step",
        "last_stop_reason_code",
        "last_has_errors",
        "chunks_total",
        "chunks_stored",
        "parent_chunks_total",
        "parent_chunks_stored",
        "page_count",
        "extract_confidence",
        "extract_mean_score",
        "extract_mean_grade",
        "chunk_plausibility_avg",
        "chunk_low_quality_ratio",
    )
     
    # Extrahiert die observability Daten aus dem ingestion_result und bereitet die Dict vor 
    # für die expliziten Spalten und das jsonB    
    @classmethod
    def _extract_ledger_observability(  
        cls,
        ingestion_result: Optional[Dict[str, Any]],
    ) -> tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
        """Extrahiert explizite Basis-Spalten (inkl. None) und den JSONB-Snapshot aus dem Pipeline-Ergebnis."""
        if not isinstance(ingestion_result, dict):
            columns = {col: None for col in cls._OBSERVABILITY_COLUMNS}
            return columns, None

        results = ingestion_result.get("results") or []
        doc = results[0] if results and isinstance(results[0], dict) else {}
        steps = doc.get("steps") or []

        steps_by_name: Dict[str, Dict[str, Any]] = {}
        for step in steps:
            if isinstance(step, dict) and step.get("step_name"):
                steps_by_name[str(step["step_name"])] = step

        control = doc.get("control") if isinstance(doc.get("control"), dict) else {}
        counts = doc.get("counts") if isinstance(doc.get("counts"), dict) else {}

        extract_step_metrics = (steps_by_name.get("extract") or {}).get("metrics")
        extract_step_metrics = extract_step_metrics if isinstance(extract_step_metrics, dict) else {}
        extract_nested = extract_step_metrics.get("extract_metrics")
        extract_nested = extract_nested if isinstance(extract_nested, dict) else extract_step_metrics

        chunk_step_metrics = (steps_by_name.get("chunk") or {}).get("metrics")
        chunk_step_metrics = chunk_step_metrics if isinstance(chunk_step_metrics, dict) else {}
        chunk_nested = chunk_step_metrics.get("chunk_metrics")
        chunk_nested = chunk_nested if isinstance(chunk_nested, dict) else chunk_step_metrics

        contextualize_step_metrics = (steps_by_name.get("contextualize") or {}).get("metrics")
        contextualize_step_metrics = (
            contextualize_step_metrics if isinstance(contextualize_step_metrics, dict) else {}
        )
        contextualize_nested = contextualize_step_metrics.get("contextualize_metrics")
        contextualize_nested = (
            contextualize_nested
            if isinstance(contextualize_nested, dict)
            else contextualize_step_metrics
        )

        embed_step_metrics = (steps_by_name.get("embed") or {}).get("metrics")
        embed_step_metrics = embed_step_metrics if isinstance(embed_step_metrics, dict) else {}
        embed_nested = embed_step_metrics.get("embed_metrics")
        embed_nested = embed_nested if isinstance(embed_nested, dict) else embed_step_metrics

        store_step_metrics = (steps_by_name.get("store") or {}).get("metrics")
        store_step_metrics = store_step_metrics if isinstance(store_step_metrics, dict) else {}
        store_nested = store_step_metrics.get("store_metrics")
        store_nested = store_nested if isinstance(store_nested, dict) else store_step_metrics

        columns: Dict[str, Any] = {  # [NEU: explizite Basis-Spalten, fehlende Werte bleiben None]
            "target_collection": doc.get("collection_name"),
            "last_run_id": doc.get("run_id"),
            "runner_run_id": doc.get("runner_run_id"),
            "last_pipeline_status": ingestion_result.get("status"),
            "last_doc_status": doc.get("status"),
            "last_stopped_by_step": control.get("stopped_by_step"),
            "last_stop_reason_code": control.get("stop_reason_code"),
            "last_has_errors": control.get("has_errors"),
            "chunks_total": counts.get("chunks_total"),
            "chunks_stored": counts.get("chunks_stored"),
            "parent_chunks_total": counts.get("parent_chunks_total"),
            "parent_chunks_stored": counts.get("parent_chunks_stored"),
            "page_count": extract_nested.get("page_count"),
            "extract_confidence": extract_step_metrics.get("confidence"),
            "extract_mean_score": extract_nested.get("mean_score"),
            "extract_mean_grade": extract_nested.get("mean_grade"),
            "chunk_plausibility_avg": chunk_nested.get("child_plausibility_avg"),
            "chunk_low_quality_ratio": chunk_nested.get("low_quality_children_ratio"),
        }

        observability_metrics: Dict[str, Any] = {  # [NEU: JSONB-Snapshot inkl. None-Werte & neuer Sammel-Keys]
            "pipeline_status": ingestion_result.get("status"),
            "doc_status": doc.get("status"),
            "collection_name": doc.get("collection_name"),
            "run_id": doc.get("run_id"),
            "runner_run_id": doc.get("runner_run_id"),
            "stage_statuses": doc.get("stage_statuses") or {},
            "control": control,
            "counts": counts,
            "extract_metrics": extract_nested,
            "chunk_metrics": chunk_nested,
            "contextualize_metrics": contextualize_nested,
            "embed_metrics": embed_nested,
            "store_metrics": store_nested,
        }

        return columns, observability_metrics


    # gemeinsamer Helper für insert & update_strict
    @classmethod
    def _apply_observability_to_orm_asset(  
        cls,
        orm_asset: AssetRecordModel,
        columns: Dict[str, Any],
        observability_metrics: Optional[Dict[str, Any]],
        *,
        overwrite_none: bool = False,
    ) -> None:
        """
        Schreibt ausschließlich Pipeline-Observability-Spalten und den JSONB-Snapshot
        auf das ORM-Objekt. Kernfelder des Ledgers werden hier nie berührt.
        """
        allowed_cols = set(cls._OBSERVABILITY_COLUMNS)
        
        for col_name, value in columns.items():
            if col_name not in allowed_cols:  
                continue
            if value is not None or overwrite_none:  
                setattr(orm_asset, col_name, value)
                
        if observability_metrics is not None:  
            orm_asset.observability_metrics = observability_metrics
        

    async def apply_job_and_ledger_mutation(
        self,
        job_id: UUID,
        new_job_status: Optional[JobStatus],
        increment_retry: bool,
        error_message: Optional[str],
        ledger_mutation: Optional[LedgerFieldDelta],
        error_code: Optional[str] = None,
        ingestion_result: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Wendet Worker-Statusänderung und optionales Ledger-Delta an.
        Fängt die wahrscheinlichsten Programmlogik-/Invariantenfehler vor dem DB-Flush ab,
        protokolliert sie als ERROR und führt bei kritischen Defekten auf DEAD_LETTER,
        damit der Worker-Loop weiterlaufen kann.
        """
        job = await self.session.get(IngestionJobModel, job_id)
        if not job:
            logger.warning("⚠️ [Repository] Job %s nicht in ingestion_jobs gefunden; überspringe.", job_id)
            return

        now = datetime.now(timezone.utc)
        logic_fault_reasons: list[str] = []

        # 1. Guard: new_job_status darf bei NOT NULL nie None sein
        if new_job_status is None:
            logic_fault_reasons.append("new_job_status ist None (fehlender Regel-Match oder Logikfehler)")
            new_job_status = JobStatus.DEAD_LETTER
            increment_retry = True

        # 2. Guard: Retry-Zähler sauber halten
        if job.retry_count is None:
            logic_fault_reasons.append("job.retry_count war None; auf 0 normalisiert")
            job.retry_count = 0

        if ledger_mutation is not None:
            # 3. Guard: Pflichtschlüssel für Ledger-Operationen prüfen
            if not (
                ledger_mutation.tenant_id
                and ledger_mutation.project_id
                and ledger_mutation.asset_path
            ):
                logic_fault_reasons.append("ledger_mutation hat unvollständigen Asset-Schlüssel")
                ledger_mutation = None

            # 4. Guard: Bei update_strict darf status nicht None sein, wenn ein Asset-Status gesetzt werden soll
            elif ledger_mutation.delta_operation == "update_strict" and ledger_mutation.status is None:
                logic_fault_reasons.append(
                    f"ledger_mutation.status ist None bei update_strict für Asset {ledger_mutation.asset_path}"
                )

        if logic_fault_reasons:
            fault_summary = "; ".join(logic_fault_reasons)
            logger.error(
                "🚨 [Logic Guard] Programmlogik-Defekt bei job_id=%s abgefangen -> setze %s: %s",
                job_id,
                new_job_status,
                fault_summary,
            )
            if not error_message:
                error_message = f"Logic Guard abgefangener Fehler: {fault_summary}"
            if not error_code:
                error_code = "LOGIC_INVARIANT_GUARD"

        # Job-Felder anwenden
        job.status = new_job_status
        job.updated_at = now

        if new_job_status in (JobStatus.SUCCESS, JobStatus.DEAD_LETTER):
            job.finished_at = now

        if increment_retry:
            job.retry_count = (job.retry_count or 0) + 1

        if error_message is not None:
            job.stacktrace = error_message

        if error_code is not None:
            job.error_code = error_code

        # Ledger-Mutation anwenden (mit Schutz vor fehlendem/vorhandenem Asset)
        if ledger_mutation is not None:
            asset = await self._get_orm_asset(
                ledger_mutation.tenant_id,
                ledger_mutation.project_id,
                ledger_mutation.asset_path,
            )

            obs_columns: Optional[Dict[str, Any]] = None
            obs_metrics: Optional[Dict[str, Any]] = None
            has_ingestion_payload = isinstance(ingestion_result, dict)

            if ledger_mutation.apply_pipeline_observability:
                try:
                    obs_columns, obs_metrics = self._extract_ledger_observability(ingestion_result)
                except Exception as obs_exc:
                    logger.error(
                        "🚨 [Observability Guard] Fehler beim Extrahieren der Observability für job_id=%s: %s",
                        job_id,
                        obs_exc,
                    )
                    obs_columns, obs_metrics = None, None

            match ledger_mutation.delta_operation:
                case "insert":
                    if asset:
                        logger.error(
                            "🚨 [Ledger Guard] Asset (%s, %s, %s) existiert bei 'insert' bereits; "
                            "wechsle auf Aktualisierung statt Crash.",
                            ledger_mutation.tenant_id,
                            ledger_mutation.project_id,
                            ledger_mutation.asset_path,
                        )
                        if ledger_mutation.status is not None:
                            asset.status = ledger_mutation.status
                        if ledger_mutation.last_error is not None:
                            asset.last_error = ledger_mutation.last_error
                    else:
                        new_asset = AssetRecordModel(
                            tenant_id=ledger_mutation.tenant_id,
                            project_id=ledger_mutation.project_id,
                            asset_path=ledger_mutation.asset_path,
                            last_success_hash=ledger_mutation.last_success_hash or "",
                            last_success_mtime=ledger_mutation.last_success_mtime or now,
                            status=ledger_mutation.status or AssetStatus.PENDING,
                            last_error=ledger_mutation.last_error,
                        )
                        if ledger_mutation.apply_pipeline_observability and obs_columns is not None:
                            self._apply_observability_to_orm_asset(
                                new_asset,
                                obs_columns,
                                obs_metrics,
                                overwrite_none=has_ingestion_payload,
                            )
                        self.session.add(new_asset)

                case "delete":
                    if asset:
                        await self.session.delete(asset)

                case "update_strict":
                    if not asset:
                        logger.error(
                            "🚨 [Ledger Guard] Asset (%s, %s, %s) fehlt bei 'update_strict' für job_id=%s; "
                            "überspringe Ledger-Update statt Crash.",
                            ledger_mutation.tenant_id,
                            ledger_mutation.project_id,
                            ledger_mutation.asset_path,
                            job_id,
                        )
                    else:
                        if ledger_mutation.status is not None:
                            asset.status = ledger_mutation.status
                        if ledger_mutation.last_success_hash is not None:
                            asset.last_success_hash = ledger_mutation.last_success_hash
                        if ledger_mutation.last_success_mtime is not None:
                            asset.last_success_mtime = ledger_mutation.last_success_mtime
                        if getattr(ledger_mutation, "clear_last_error", False):
                            asset.last_error = None
                        elif ledger_mutation.last_error is not None:
                            asset.last_error = ledger_mutation.last_error
                        if ledger_mutation.apply_pipeline_observability and obs_columns is not None:
                            self._apply_observability_to_orm_asset(
                                asset,
                                obs_columns,
                                obs_metrics,
                                overwrite_none=has_ingestion_payload,
                            )

                case other_op:
                    logger.error(
                        "🚨 [Ledger Guard] Unbekannte delta_operation='%s' für job_id=%s; überspringe Ledger-Delta.",
                        other_op,
                        job_id,
                    )

            if ledger_mutation.apply_pipeline_observability:
                logger.info(
                    "📊 [Ledger Observability] Persistiert für Asset (%s, %s, %s) [doc_status=%s, chunks=%s/%s].",
                    ledger_mutation.tenant_id,
                    ledger_mutation.project_id,
                    ledger_mutation.asset_path,
                    obs_columns.get("last_doc_status") if obs_columns is not None else None,
                    obs_columns.get("chunks_stored") if obs_columns is not None else None,
                    obs_columns.get("chunks_total") if obs_columns is not None else None,
                )

        # 5. Savepoint rund um den Flush, damit DB-/Constraint-Fehler die äußere Session nicht vergiften
        try:
            async with self.session.begin_nested():
                await self.session.flush()
        except SQLAlchemyError as db_exc:
            logger.error(
                "💥 [DB Flush Fehler] Konnte Mutation für job_id=%s nicht flushen: %s",
                job_id,
                db_exc,
            )
            raise


    async def reconciler_startup_housekeeping(
        self,
        success_retention_days: int = 1,
        dead_letter_retention_days: int = 30,
    ) -> dict[str, int]:
        """Bereinigt offene Restjobs und abgelaufene Historien-Jobs beim Reconciler-Start."""
        now = datetime.now(timezone.utc)

        active_delete_stmt = delete(IngestionJobModel).where(
            IngestionJobModel.status.in_(
                [JobStatus.PENDING, JobStatus.RUNNING, JobStatus.FAILED]
            )
        )
        active_res = await self.session.execute(active_delete_stmt)

        cutoff_success = now - timedelta(days=success_retention_days)
        success_delete_stmt = delete(IngestionJobModel).where(
            IngestionJobModel.status == JobStatus.SUCCESS,
            IngestionJobModel.updated_at < cutoff_success,
        )
        success_res = await self.session.execute(success_delete_stmt)

        cutoff_deadletter = now - timedelta(days=dead_letter_retention_days)
        dl_delete_stmt = delete(IngestionJobModel).where(
            IngestionJobModel.status == JobStatus.DEAD_LETTER,
            IngestionJobModel.updated_at < cutoff_deadletter,
        )
        dl_res = await self.session.execute(dl_delete_stmt)

        await self.session.flush()

        return {
            "deleted_active_jobs": active_res.rowcount or 0,
            "pruned_success_jobs": success_res.rowcount or 0,
            "pruned_dead_letter_jobs": dl_res.rowcount or 0,
        }


    async def worker_resume_housekeeping(self, max_retries: int = 3) -> dict[str, int]:
        """Reiht nach einem Crash im RUNNING-Zustand verbliebene Jobs neutral wieder ein."""
        stmt = select(IngestionJobModel).where(IngestionJobModel.status == JobStatus.RUNNING)
        result = await self.session.execute(stmt)
        running_zombies = result.scalars().all()

        reset_count = 0
        dead_letter_count = 0
        now = datetime.now(timezone.utc)

        for job in running_zombies:
            if job.retry_count < max_retries:
                job.status = JobStatus.PENDING
                job.updated_at = now
                job.stacktrace = (
                    "Worker-Restart: Job lief bei Systemcrash (Zombie) und wird neutral neu eingereiht."
                )
                reset_count += 1
            else:
                job.status = JobStatus.DEAD_LETTER
                job.updated_at = now
                job.stacktrace = (
                    "Worker-Restart: Maximale Retries nach wiederholten Crashs überschritten."
                )
                dead_letter_count += 1

        await self.session.flush()

        return {
            "zombies_reset_to_pending": reset_count,
            "zombies_moved_to_dead_letter": dead_letter_count,
        }

