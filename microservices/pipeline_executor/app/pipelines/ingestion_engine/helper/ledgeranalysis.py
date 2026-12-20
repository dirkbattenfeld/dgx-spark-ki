# pipeline_executor/app/pipelines/ingestion_engine/helpers/ledgeranalysis.py

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import Select, and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pipelines.ingestion_engine.core.models import AssetStatus
from pipelines.ingestion_engine.db.models import AssetRecordModel

# --- Schwellenwerte (später in pydantic_settings überführbar) ---
QUALITY_MIN_EXTRACT_MEAN_SCORE: float = 0.70
QUALITY_MIN_CHUNK_PLAUSIBILITY_AVG: float = 0.75
QUALITY_MAX_CHUNK_LOW_QUALITY_RATIO: float = 0.20
QUALITY_POOR_GRADES: tuple[str, ...] = ("poor",)

FilterMode = Literal["all", "errors", "quality"]

FILTER_SHORTCODES: dict[FilterMode, str] = {
    "all": "all",
    "errors": "err",
    "quality": "quality",
}

EXPLICIT_COLUMNS: tuple[str, ...] = (
    "tenant_id",
    "project_id",
    "asset_path",
    "status",
    "last_success_hash",
    "last_success_mtime",
    "last_error",
    "updated_at",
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


@dataclass(slots=True)
class LedgerAnalysisResult:
    tenant_id: str
    project_id: str
    filter_mode: FilterMode
    created_at: datetime
    rows: list[dict[str, Any]]
    columns: list[str] = field(default_factory=list)
    target_collection: str | None = None

    @property
    def row_count(self) -> int:
        return len(self.rows)


def _flatten_jsonb(
    data: Any,
    prefix: str = "obs",
    out: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Zieht verschachtelte JSONB-Strukturen flach und bewahrt None-Werte."""
    if out is None:
        out = {}

    if isinstance(data, dict):
        for key, value in data.items():
            next_key = f"{prefix}_{key}" if prefix else str(key)
            _flatten_jsonb(value, prefix=next_key, out=out)
    elif isinstance(data, list):
        # Listen (z. B. error_codes, failed_chunk_indices) kompakt serialisieren
        out[prefix] = ",".join(str(item) for item in data) if data else ""
    else:
        out[prefix] = data

    return out


def _asset_to_flat_row(asset: AssetRecordModel) -> dict[str, Any]:
    row: dict[str, Any] = {}
    for col in EXPLICIT_COLUMNS:
        val = getattr(asset, col)
        row[col] = val.value if isinstance(val, AssetStatus) else val

    if isinstance(asset.observability_metrics, dict):
        obs_flat = _flatten_jsonb(asset.observability_metrics, prefix="obs")
        for k, v in obs_flat.items():
            # Kollision mit expliziten Spalten vermeiden
            target_key = k if k not in row else f"json_{k}"
            row[target_key] = v

    return row


class LedgerAnalysisRunner:
    """Schlanker Analyse-Runner auf Basis von asset_registry."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self.session_factory = session_factory

    def _build_query(
        self,
        tenant_id: str,
        project_id: str,
        filter_mode: FilterMode,
        target_collection: str | None = None,
        limit: int | None = None,
    ) -> Select[tuple[AssetRecordModel]]:
        conditions = [
            AssetRecordModel.tenant_id == tenant_id,
            AssetRecordModel.project_id == project_id,
        ]
        if target_collection is not None:
            conditions.append(AssetRecordModel.target_collection == target_collection)

        if filter_mode == "errors":
            error_conds = [
                AssetRecordModel.last_has_errors.is_(True),
                AssetRecordModel.last_error.is_not(None),
                AssetRecordModel.last_stop_reason_code.is_not(None),
                AssetRecordModel.last_stopped_by_step.is_not(None),
                AssetRecordModel.last_doc_status.in_(["failed", "error"]),
                AssetRecordModel.last_pipeline_status.in_(["failed", "error"]),
            ]
            if hasattr(AssetStatus, "FAILED"):
                error_conds.append(AssetRecordModel.status == AssetStatus.FAILED)
            conditions.append(or_(*error_conds))

        elif filter_mode == "quality":
            quality_conds = [
                AssetRecordModel.extract_mean_grade.in_(QUALITY_POOR_GRADES),
                AssetRecordModel.extract_mean_score < QUALITY_MIN_EXTRACT_MEAN_SCORE,
                AssetRecordModel.chunk_plausibility_avg < QUALITY_MIN_CHUNK_PLAUSIBILITY_AVG,
                AssetRecordModel.chunk_low_quality_ratio > QUALITY_MAX_CHUNK_LOW_QUALITY_RATIO,
            ]
            conditions.append(or_(*quality_conds))

        stmt = (
            select(AssetRecordModel)
            .where(and_(*conditions))
            .order_by(AssetRecordModel.updated_at.desc())
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return stmt

    async def run(
        self,
        tenant_id: str,
        project_id: str,
        filter_mode: FilterMode = "all",
        target_collection: str | None = None,
        limit: int | None = None,
    ) -> LedgerAnalysisResult:
        stmt = self._build_query(
            tenant_id=tenant_id,
            project_id=project_id,
            filter_mode=filter_mode,
            target_collection=target_collection,
            limit=limit,
        )

        async with self.session_factory() as session:
            result = await session.execute(stmt)
            assets = list(result.scalars().all())

        rows = [_asset_to_flat_row(asset) for asset in assets]

        # Einheitliche Spaltenreihenfolge über alle Zeilen bilden
        ordered_cols: list[str] = list(EXPLICIT_COLUMNS)
        seen = set(ordered_cols)
        for r in rows:
            for key in r.keys():
                if key not in seen:
                    seen.add(key)
                    ordered_cols.append(key)

        return LedgerAnalysisResult(
            tenant_id=tenant_id,
            project_id=project_id,
            filter_mode=filter_mode,
            created_at=datetime.now(timezone.utc),
            rows=rows,
            columns=ordered_cols,
            target_collection=target_collection,
        )

    @staticmethod
    def export_csv(
        analysis_result: LedgerAnalysisResult,
        base_dir: str | Path,
        delimiter: str = ",",
    ) -> Path:
        """Schreibt ein LedgerAnalysisResult als CSV-Datei und gibt den Zielpfad zurück."""
        base_path = Path(base_dir)
        base_path.mkdir(parents=True, exist_ok=True)

        timestamp = analysis_result.created_at.strftime("%Y%m%d_%H%M%S")
        shortcode = FILTER_SHORTCODES[analysis_result.filter_mode]
        filename = (
            f"{analysis_result.tenant_id}_"
            f"{analysis_result.project_id}_"
            f"{timestamp}_"
            f"{shortcode}.csv"
        )
        output_path = base_path / filename

        with output_path.open("w", newline="", encoding="utf-8-sig") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=analysis_result.columns,
                delimiter=delimiter,
                extrasaction="ignore",
                restval="",
            )
            writer.writeheader()
            for row in analysis_result.rows:
                csv_row: dict[str, Any] = {}
                for col in analysis_result.columns:
                    val = row.get(col)
                    if val is None:
                        csv_row[col] = ""
                    elif isinstance(val, datetime):
                        csv_row[col] = val.isoformat()
                    else:
                        csv_row[col] = val
                writer.writerow(csv_row)

        return output_path
    