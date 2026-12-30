# pipeline_executor/app/pipelines/ingestion_engine/core/decision_tables.py

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List

from pipelines.ingestion_engine.core.models import (
    AssetStatus,
    DiffStatus,
    JobCommand,
    JobFieldDelta,
    JobStatus,
    LedgerFieldDelta,
    OperationType,
    PipelineCommand,
    PlannedAction,
)

logger = logging.getLogger(__name__)


@dataclass
class DecisionRule:
    name: str
    conditions: List[Callable[[Any], bool]]
    actions: Dict[str, Any] = field(default_factory=dict)


class DecisionTableRunner:
    @staticmethod
    # ToDo: Hilfsfunktion bis das Dict ingestion_result sauber in Pydantic geparst wird 
    def has_retryable_error(context: Any) -> bool:
        ingestion_result = getattr(context, "ingestion_result", None)
        if isinstance(ingestion_result, dict):
            results = ingestion_result.get("results")
            if not isinstance(results, list) or not results:
                return False
            first_result = results[0]
            if not isinstance(first_result, dict):
                return False
            control = first_result.get("control")
            if not isinstance(control, dict):
                return False
            return bool(control.get("has_retryable_error", False))

        # Falls ingestion_result doch einmal als Objekt statt Dict vorliegt
        results = getattr(ingestion_result, "results", None)
        if not isinstance(results, list) or not results:
            return False
        control = getattr(results[0], "control", None)
        if isinstance(control, dict):
            return bool(control.get("has_retryable_error", False))
        return bool(getattr(control, "has_retryable_error", False))
    
    @staticmethod
    def evaluate(context: Any, rules: List[DecisionRule]) -> Any:
        for rule in rules:
            try:
                match = all(cond(context) for cond in rule.conditions)
                if match:
                    logger.debug("🎯 [Decision Table] Regel greift: %s", rule.name)
                    for key, value in rule.actions.items():
                        if callable(value):
                            mutation_result = value(context)
                            setattr(context, key, mutation_result)
                        else:
                            setattr(context, key, value)
                    break
            except Exception as e:
                logger.error("❌ Fehler bei Auswertung von Regel '%s': %s", rule.name, e)
                raise
        return context


# --- RULES FÜR RECONCILER ---

STAGE_1_RULES = [
    DecisionRule(
            name="FileUnsuitable",
            conditions=[
                lambda ctx: (
                    ctx.snapshot_item is not None
                    and ctx.ledger_record is not None
                    and ctx.ledger_record.status == AssetStatus.FILE_UNSUITABLE
                )
            ],
            actions={
                "active_command": PipelineCommand.NONE,
                "diff_status": DiffStatus.UNCHANGED,
                "planned_action": PlannedAction.SKIP,
            },
        ),
    DecisionRule(
        name="PathAndMtimeUnchanged",
        conditions=[
            lambda ctx: (
                ctx.snapshot_item is not None
                and ctx.ledger_record is not None
                and ctx.snapshot_item.mtime == ctx.ledger_record.last_success_mtime
            )
        ],
        actions={
            "active_command": PipelineCommand.NONE,
            "diff_status": DiffStatus.UNCHANGED,
            "planned_action": PlannedAction.SKIP,
        },
    ),
    DecisionRule(
        name="TriggerHashComputation",
        conditions=[
            lambda ctx: ctx.snapshot_item is not None and ctx.snapshot_item.file_hash is None
        ],
        actions={"active_command": PipelineCommand.COMPUTE_HASH},
    ),
    DecisionRule(
        name="FileDeleted_Synced",
        conditions=[
            lambda ctx: (
                ctx.snapshot_item is None
                and ctx.ledger_record is not None
                and ctx.ledger_record.status == AssetStatus.SYNCED
            )
        ],
        actions={
            "active_command": PipelineCommand.NONE,
            "diff_status": DiffStatus.DELETED,
            "planned_action": PlannedAction.REMOVE_VECTORS,
        },
    ),
    DecisionRule(
        name="FileDeleted_PendingGhost",
        conditions=[
            lambda ctx: (
                ctx.snapshot_item is None
                and ctx.ledger_record is not None
                and ctx.ledger_record.status == AssetStatus.PENDING
            )
        ],
        actions={
            "active_command": PipelineCommand.NONE,
            "diff_status": DiffStatus.DELETED,
            "planned_action": PlannedAction.CANCEL_PENDING_CREATE,
        },
    ),
]


STAGE_2_RULES = [
    DecisionRule(
        name="PassThroughIfSkipOrDeleted",
        conditions=[
            lambda ctx: ctx.planned_action
            in [PlannedAction.SKIP, PlannedAction.REMOVE_VECTORS, PlannedAction.CANCEL_PENDING_CREATE]
        ],
        actions={},
    ),
    DecisionRule(
        name="FileIsSyncedFalseAlarm",
        conditions=[
            lambda ctx: (
                ctx.snapshot_item is not None
                and ctx.ledger_record is not None
                and ctx.snapshot_item.file_hash == ctx.ledger_record.last_success_hash
            )
        ],
        actions={
            "diff_status": DiffStatus.UNCHANGED,
            "planned_action": PlannedAction.SYNCED,
        },
    ),
    DecisionRule(
        name="FileIsTrulyNew",
        conditions=[
            lambda ctx: ctx.snapshot_item is not None and ctx.ledger_record is None
        ],
        actions={
            "diff_status": DiffStatus.NEW,
            "planned_action": PlannedAction.INDEX_NEW,
            "active_command": PipelineCommand.UPLOAD_S3,
        },
    ),
    DecisionRule(
        name="FileIsModifiedInPlace",
        conditions=[
            lambda ctx: (
                ctx.snapshot_item is not None
                and ctx.ledger_record is not None
                and ctx.snapshot_item.file_hash is not None
                and ctx.snapshot_item.file_hash != ctx.ledger_record.last_success_hash
            )
        ],
        actions={
            "diff_status": DiffStatus.MODIFIED,
            "planned_action": PlannedAction.INDEX_MODIFIED,
            "active_command": PipelineCommand.UPLOAD_S3,
        },
    ),
]


STAGE_3_RULES = [
    DecisionRule(
        name="PrepUploadFailedNew",
        conditions=[
            lambda ctx: ctx.upload_error is not None and ctx.planned_action == PlannedAction.INDEX_NEW
        ],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="insert",
                status=AssetStatus.FAILED,
                last_error=ctx.upload_error,
            ),
            "job_mutation": None,
        },
    ),
    DecisionRule(
        name="PrepUploadFailedModified",
        conditions=[
            lambda ctx: (
                ctx.upload_error is not None and ctx.planned_action == PlannedAction.INDEX_MODIFIED
            )
        ],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="update_strict",
                status=AssetStatus.FAILED,
                last_error=ctx.upload_error,
            ),
            "job_mutation": None,
        },
    ),
    DecisionRule(
        name="PrepFullIndexNew",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.INDEX_NEW],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="insert",
                status=AssetStatus.PENDING,
            ),
            "job_mutation": lambda ctx: JobFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                target_collection=ctx.target_collection,
                asset_path=str(ctx.path),
                original_path=ctx.snapshot_item.path,
                s3_path=ctx.s3_path,
                operation=OperationType.CREATE,
                delta_operation="insert",
                status=JobStatus.PENDING,
                target_hash=ctx.snapshot_item.file_hash,
                target_mtime=ctx.snapshot_item.mtime,
            ),
        },
    ),
    DecisionRule(
        name="PrepFullIndexModified",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.INDEX_MODIFIED],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="update_strict",
                status=AssetStatus.PENDING,
            ),
            "job_mutation": lambda ctx: JobFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                target_collection=ctx.target_collection,
                asset_path=str(ctx.path),
                original_path=ctx.snapshot_item.path,
                s3_path=ctx.s3_path,
                operation=OperationType.UPDATE,
                delta_operation="insert",
                status=JobStatus.PENDING,
                target_hash=ctx.snapshot_item.file_hash,
                target_mtime=ctx.snapshot_item.mtime,
            ),
        },
    ),
    DecisionRule(
        name="PrepSynced",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.SYNCED],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="update_strict",
                status=AssetStatus.SYNCED,
                last_success_mtime=ctx.snapshot_item.mtime,
                clear_last_error=True,
            ),
            "job_mutation": None,
        },
    ),
    DecisionRule(
        name="PrepDeletion",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.REMOVE_VECTORS],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="update_strict",
                status=AssetStatus.PENDING,
            ),
            "job_mutation": lambda ctx: JobFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                target_collection=ctx.target_collection,
                asset_path=str(ctx.path),
                original_path=Path(ctx.path),
                s3_path=ctx.s3_path,
                operation=OperationType.DELETE,
                delta_operation="insert",
                status=JobStatus.PENDING,
            ),
        },
    ),
    DecisionRule(
        name="PrepSkipNoMutation",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.SKIP],
        actions={
            "ledger_mutation": None,
            "job_mutation": None,
        },
    ),
    DecisionRule(
        name="PrepCancelPendingCreate",
        conditions=[lambda ctx: ctx.planned_action == PlannedAction.CANCEL_PENDING_CREATE],
        actions={
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                asset_path=str(ctx.path),
                delta_operation="delete",
            ),
            "job_mutation": lambda ctx: JobFieldDelta(
                tenant_id=ctx.tenant_id,
                project_id=ctx.project_id,
                target_collection=ctx.target_collection,
                asset_path=str(ctx.path),
                original_path=Path(ctx.path),
                s3_path=None,
                operation=OperationType.DELETE,
                delta_operation="delete",
            ),
        },
    ),
]


# --- RULES FÜR WORKER ---

WORKER_STAGE_1_RULES = [
    DecisionRule(
        name="TriggerPayloadExecution",
        conditions=[
            lambda ctx: ctx.job.status == JobStatus.RUNNING
            and ctx.execution_error is None
        ],
        actions={"active_command": JobCommand.EXECUTE_PAYLOAD},
    )
]

WORKER_STAGE_2_RULES = [
    DecisionRule(
        name="Path_HasError",
        conditions=[lambda ctx: ctx.execution_error is not None],
        actions={
            "active_command": JobCommand.ANALYZE_ERROR,
            "error_classified": True,
        },
    ),
    DecisionRule(
        name="Path_Success_CreateOrUpdate",
        conditions=[
            lambda ctx: (
                ctx.execution_error is None
                and ctx.job.operation in {OperationType.CREATE, OperationType.UPDATE}
            )
        ],
        actions={
            "active_command": JobCommand.DELETE_ARTIFACT,
            "error_classified": True,
            "new_job_status": JobStatus.SUCCESS,
            "increment_retry": False,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="update_strict",
                status=AssetStatus.SYNCED,
                last_success_hash=ctx.job.target_hash,
                last_success_mtime=ctx.job.target_mtime,
                clear_last_error=True,
                apply_pipeline_observability=True,
            ),
        },
    ),
    DecisionRule(
        name="Path_Success_Delete",
        conditions=[
            lambda ctx: ctx.execution_error is None 
            and ctx.job.operation == OperationType.DELETE
        ],
        actions={
            "active_command": JobCommand.NONE,
            "error_classified": True,
            "new_job_status": JobStatus.SUCCESS,
            "increment_retry": False,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="delete",
            ),
        },
    ),
]

WORKER_STAGE_3_RULES = [
        DecisionRule(
        name="Error_Not_Retryable",
        conditions=[
            lambda ctx: (
                # Klarer machen über explizites Signal der ingestion pipeline bzw. hier mit analyze_error
                ctx.execution_error is not None 
                and DecisionTableRunner.has_retryable_error(ctx) == False  
            )
        ],
        actions={
            "active_command": JobCommand.NONE,
            "new_job_status": JobStatus.DEAD_LETTER,
            "increment_retry": True,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="update_strict",
                status=AssetStatus.FILE_UNSUITABLE,
                last_error=ctx.error_message or str(ctx.execution_error),
                apply_pipeline_observability=True,
            )
        },
    ),
    DecisionRule(
        name="Error_Retry",
        conditions=[
            lambda ctx: (
                # Klarer machen über explizites Signal der ingestion pipeline bzw. hier mit analyze_error
                ctx.execution_error is not None 
                and DecisionTableRunner.has_retryable_error(ctx)
                and (ctx.job.retry_count + 1) < ctx.job.max_retries
            )
        ],
        actions={
            "active_command": JobCommand.NONE,
            "new_job_status": JobStatus.PENDING,
            "increment_retry": True,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="update_strict",
                status=AssetStatus.PENDING,
                last_error=ctx.error_message or str(ctx.execution_error),
                apply_pipeline_observability=True,
            )
        },
    ),
    DecisionRule(
        name="Error_DeadLetter_CreateOrUpdate",
        conditions=[
            lambda ctx: (
                ctx.execution_error is not None
                and (ctx.job.retry_count + 1) >= ctx.job.max_retries
                and ctx.job.operation in {OperationType.CREATE, OperationType.UPDATE}
            ),
        ],
        actions={
            "active_command": JobCommand.DELETE_ARTIFACT,
            "new_job_status": JobStatus.DEAD_LETTER,
            "increment_retry": True,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="update_strict",
                status=AssetStatus.FAILED,
                last_error=ctx.error_message or str(ctx.execution_error),
                apply_pipeline_observability=True,
            ),
        },
    ),
    DecisionRule(
        name="Error_DeadLetter",
        conditions=[
            lambda ctx: (
                ctx.execution_error is not None
                and (ctx.job.retry_count + 1) >= ctx.job.max_retries
            )
        ],
        actions={
            "active_command": JobCommand.NONE,
            "new_job_status": JobStatus.DEAD_LETTER,
            "increment_retry": True,
            "ledger_mutation": lambda ctx: LedgerFieldDelta(
                tenant_id=ctx.job.tenant_id,
                project_id=ctx.job.project_id,
                asset_path=ctx.job.asset_path,
                delta_operation="update_strict",
                status=AssetStatus.FAILED,
                last_error=ctx.error_message or str(ctx.execution_error),
                apply_pipeline_observability=True,
            ),
        },
    ),
    DecisionRule(
        name="Success_PassThrough",
        conditions=[lambda ctx: ctx.execution_error is None],
        actions={
            "active_command": JobCommand.NONE,
        },
    ),
]