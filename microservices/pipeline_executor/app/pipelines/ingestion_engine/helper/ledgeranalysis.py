# pipeline_executor/app/pipelines/ingestion_engine/helpers/ledgeranalysis.py

from __future__ import annotations

import csv
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import Select, and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pipelines.ingestion_engine.core.models import AssetStatus
from pipelines.ingestion_engine.db.models import AssetRecordModel

FilterMode = Literal["all", "errors", "file_unsuitable", "quality"]
GroupSpec = str | Sequence[str]

DEFAULT_GROUP_BY: tuple[GroupSpec, ...] = (
    "status",
    "last_doc_status",
    ("extract_mean_grade", "obs_extract_metrics_low_grade"),
)


class LedgerAnalysisSettings(BaseSettings):
    """
    Zentrale Admin-/Env-Konfiguration für den LedgerAnalysisRunner.
    Alle Werte haben sinnvolle Defaults und können über ENV-Variablen
    (Präfix LEDGER_ANALYSIS_) überschrieben werden.
    """

    model_config = SettingsConfigDict(
        env_prefix="LEDGER_ANALYSIS_",
        extra="ignore",
    )

    export_base_dir: Path = Field(
        default=Path("/workspace/projects/rag02/ledger_analysis"),
        description="Basisverzeichnis für CSV-Exporte",
    )
    csv_delimiter: str = Field(
        default=",",
        description="Trennzeichen für CSV-Exporte",
    )
    csv_encoding: str = Field(
        default="utf-8-sig",
        description="Zeichencodierung für CSV-Exporte",
    )

    quality_min_extract_mean_score: float = Field(
        default=0.70,
        description="Untergrenze für extract_mean_score (darunter = auffällig)",
    )
    quality_min_chunk_plausibility_avg: float = Field(
        default=0.75,
        description="Untergrenze für chunk_plausibility_avg (darunter = auffällig)",
    )
    quality_max_chunk_low_quality_ratio: float = Field(
        default=0.20,
        description="Obergrenze für chunk_low_quality_ratio (darüber = auffällig)",
    )
    quality_poor_grades: tuple[str, ...] = Field(
        default=("poor",),
        description="Ausprägungen von extract_mean_grade, die als schlechte Qualität gelten",
    )

    excluded_columns: tuple[str, ...] = Field(
        default=(
            "tenant_id",
            "project_id",
            "last_success_hash",
            "last_run_id",
            "runner_run_id",
            "obs_run_id",
            "obs_embed_metrics_model",
            "obs_embed_metrics_batch_size",
            "obs_embed_metrics_vector_dim",
            "obs_runner_run_id",
        ),
        description="Immer aus der Ausgabestruktur entfernte Spaltennamen",
    )


FILTER_SHORTCODES: dict[FilterMode, str] = {
    "all": "all",
    "errors": "err",
    "file_unsuitable": "file_unsuitable",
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


def _normalize_group_fields(group_spec: GroupSpec) -> tuple[str, ...]:
    """Normalisiert ein einzelnes Feld oder eine Feldliste/-tupel auf ein Tuple von Feldnamen."""
    if isinstance(group_spec, str):
        return (group_spec,)
    return tuple(group_spec)


def _make_hashable(value: Any) -> Any:
    """Stellt sicher, dass Werte als Dict-Keys nutzbar sind (auch bei None oder Collections)."""
    if isinstance(value, dict):
        return tuple(
            (str(k), _make_hashable(v))
            for k, v in sorted(value.items(), key=lambda item: str(item[0]))
        )
    if isinstance(value, list):
        return tuple(_make_hashable(item) for item in value)
    if isinstance(value, set):
        return tuple(sorted((_make_hashable(item) for item in value), key=str))
    return value


def _format_cell_value(value: Any, none_label: str = "<none>") -> str:
    if value is None:
        return none_label
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _render_ascii_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    """Formatiert Kopfzeile und Zeilen als kompakte, ausgerichtete Tabelle."""
    col_count = len(headers)
    widths = [len(h) for h in headers]
    for r in rows:
        for idx in range(col_count):
            cell_str = r[idx] if idx < len(r) else ""
            if len(cell_str) > widths[idx]:
                widths[idx] = len(cell_str)

    def fmt_row(vals: Sequence[str]) -> str:
        return " | ".join(vals[i].ljust(widths[i]) for i in range(col_count))

    separator = "-+-".join("-" * w for w in widths)
    lines = [fmt_row(headers), separator]
    for r in rows:
        padded = [r[i] if i < len(r) else "" for i in range(col_count)]
        lines.append(fmt_row(padded))
    return "\n".join(lines)


def group_count_rows(
    rows: list[dict[str, Any]],
    group_specs: Sequence[GroupSpec],
) -> dict[tuple[str, ...], dict[Any, int]]:
    """
    Zählt Zeilen nach beliebigen Einzel- oder Kombinationsfeldern.
    Fehlende Felder oder None-Werte werden als eigene Ausprägung gezählt.
    """
    normalized_specs: list[tuple[str, ...]] = [_normalize_group_fields(spec) for spec in group_specs]
    counters: dict[tuple[str, ...], Counter[Any]] = {spec: Counter() for spec in normalized_specs}

    for row in rows:
        for spec in normalized_specs:
            if len(spec) == 1:
                key: Any = _make_hashable(row.get(spec[0]))
            else:
                key = tuple(_make_hashable(row.get(field_name)) for field_name in spec)
            counters[spec][key] += 1

    return {spec: dict(counter) for spec, counter in counters.items()}


@dataclass(slots=True)
class LedgerMonitoringSummary:
    """Kompakte Monitoring-Auswertung über die geladenen Ledger-Zeilen."""

    total_assets: int
    grouped_counts: dict[tuple[str, ...], dict[Any, int]] = field(default_factory=dict)

    def by_field(self, group_spec: GroupSpec) -> dict[Any, int]:
        """Liefert die Auszählung für ein einzelnes Feld oder eine Feldkombination."""
        spec = _normalize_group_fields(group_spec)
        return self.grouped_counts.get(spec, {})

    @property
    def by_status(self) -> dict[Any, int]:
        return self.by_field("status")

    @property
    def by_last_doc_status(self) -> dict[Any, int]:
        return self.by_field("last_doc_status")

    @property
    def by_grade_and_low_grade(self) -> dict[Any, int]:
        return self.by_field(("extract_mean_grade", "obs_extract_metrics_low_grade"))

    def format_group_table(
        self,
        group_spec: GroupSpec,
        count_header: str = "count",
        none_label: str = "<none>",
        sort_descending: bool = True,
    ) -> str:
        """
        Gibt eine Auswertung als Tabelle mit Spaltennamen (Gruppierungsfelder + Anzahl)
        und Zeilenwerten (Ausprägungen + Zähler) zurück.
        """
        spec = _normalize_group_fields(group_spec)
        counts = self.grouped_counts.get(spec, {})
        headers = [*spec, count_header]

        items = list(counts.items())
        if sort_descending:
            items.sort(key=lambda kv: (-kv[1], str(kv[0])))
        else:
            items.sort(key=lambda kv: str(kv[0]))

        table_rows: list[list[str]] = []
        for key, cnt in items:
            if len(spec) == 1:
                field_cells = [_format_cell_value(key, none_label=none_label)]
            else:
                key_tuple = key if isinstance(key, tuple) else (key,)
                field_cells = [
                    _format_cell_value(key_tuple[i] if i < len(key_tuple) else None, none_label=none_label)
                    for i in range(len(spec))
                ]
            table_rows.append([*field_cells, str(cnt)])

        if not table_rows:
            table_rows.append([none_label for _ in spec] + ["0"])

        return _render_ascii_table(headers=headers, rows=table_rows)


@dataclass(slots=True)
class LedgerAnalysisResult:
    tenant_id: str
    project_id: str
    filter_mode: FilterMode
    created_at: datetime
    rows: list[dict[str, Any]]
    columns: list[str] = field(default_factory=list)
    summary: LedgerMonitoringSummary | None = None
    target_collection: str | None = None

    @property
    def row_count(self) -> int:
        return len(self.rows)

    def format_group_table(
        self,
        group_spec: GroupSpec,
        count_header: str = "count",
        none_label: str = "<none>",
        sort_descending: bool = True,
    ) -> str:
        """Delegiert die Tabellenformatierung direkt auf das Summary-Objekt."""
        if self.summary is None:
            return _render_ascii_table(
                headers=[*_normalize_group_fields(group_spec), count_header],
                rows=[],
            )
        return self.summary.format_group_table(
            group_spec=group_spec,
            count_header=count_header,
            none_label=none_label,
            sort_descending=sort_descending,
        )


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
            target_key = k if k not in row else f"json_{k}"
            row[target_key] = v

    return row


class LedgerAnalysisRunner:
    """Schlanker Analyse-Runner auf Basis von asset_registry."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: LedgerAnalysisSettings | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.settings = settings or LedgerAnalysisSettings()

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
            error_conds=[]
            #error_conds = [
            #    AssetRecordModel.last_has_errors.is_(True),
            #    AssetRecordModel.last_error.is_not(None),
            #    AssetRecordModel.last_stop_reason_code.is_not(None),
            #    AssetRecordModel.last_stopped_by_step.is_not(None),
            #    AssetRecordModel.last_doc_status.in_(["failed", "error"]),
            #    AssetRecordModel.last_pipeline_status.in_(["failed", "error"]),
            #]
            if hasattr(AssetStatus, "FAILED"):
                error_conds.append(AssetRecordModel.status == AssetStatus.FAILED)
            conditions.append(or_(*error_conds))

        elif filter_mode == "file_unsuitable":
                    unsuitable_conds = [
                        AssetRecordModel.status == AssetStatus.FILE_UNSUITABLE,
                    ]
                    conditions.append(or_(*unsuitable_conds))
                
        elif filter_mode == "quality":
            quality_conds = [
                AssetRecordModel.extract_mean_grade.in_(self.settings.quality_poor_grades),
                AssetRecordModel.extract_mean_score < self.settings.quality_min_extract_mean_score,
                AssetRecordModel.chunk_plausibility_avg < self.settings.quality_min_chunk_plausibility_avg,
                AssetRecordModel.chunk_low_quality_ratio > self.settings.quality_max_chunk_low_quality_ratio,
            ]
            if quality_conds:
                conditions.append(
                    and_(
                        AssetRecordModel.status == AssetStatus.SYNCED,
                        or_(*quality_conds),
                    )
                )
            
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
        group_by: Sequence[GroupSpec] = DEFAULT_GROUP_BY,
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

        full_rows = [_asset_to_flat_row(asset) for asset in assets]
        grouped = group_count_rows(full_rows, group_by)
        summary = LedgerMonitoringSummary(
            total_assets=len(full_rows),
            grouped_counts=grouped,
        )

        excluded = set(self.settings.excluded_columns)

        ordered_cols: list[str] = [c for c in EXPLICIT_COLUMNS if c not in excluded]
        seen = set(ordered_cols)
        for r in full_rows:
            for key in r.keys():
                if key not in seen and key not in excluded:
                    seen.add(key)
                    ordered_cols.append(key)

        filtered_rows = [{col: r.get(col) for col in ordered_cols} for r in full_rows]

        return LedgerAnalysisResult(
            tenant_id=tenant_id,
            project_id=project_id,
            filter_mode=filter_mode,
            created_at=datetime.now(timezone.utc),
            rows=filtered_rows,
            columns=ordered_cols,
            summary=summary,
            target_collection=target_collection,
        )

    def export_csv(
        self,
        analysis_result: LedgerAnalysisResult,
        base_dir: str | Path | None = None,
        delimiter: str | None = None,
    ) -> Path:
        """Schreibt ein LedgerAnalysisResult als CSV-Datei und gibt den Zielpfad zurück."""
        base_path = Path(base_dir) if base_dir is not None else self.settings.export_base_dir
        sep = delimiter if delimiter is not None else self.settings.csv_delimiter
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

        with output_path.open("w", newline="", encoding=self.settings.csv_encoding) as f:
            writer = csv.DictWriter(
                f,
                fieldnames=analysis_result.columns,
                delimiter=sep,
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
