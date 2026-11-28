# /pipeline_executor/app/pipelines/ingestion_engine/db/models.py

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from sqlalchemy import (
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    String,
    Text,
)
from sqlalchemy import Enum as SQLEnum
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from pipelines.ingestion_engine.core.models import (
    AssetStatus,
    JobStatus,
    OperationType,
)

POSTGRES_NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

metadata = MetaData(naming_convention=POSTGRES_NAMING_CONVENTION)


class Base(DeclarativeBase):
    metadata = metadata


class AssetRecordModel(Base):
    __tablename__ = "asset_registry"

    # Composite Primary Key: strikte Scope-Trennung pro Tenant und Projekt
    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    project_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    asset_path: Mapped[str] = mapped_column(String(1024), primary_key=True)

    last_success_hash: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    last_success_mtime: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    status: Mapped[AssetStatus] = mapped_column(
        SQLEnum(AssetStatus, name="asset_status_enum"),
        default=AssetStatus.PENDING,
        nullable=False,
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=False,
    )

    __table_args__ = (
        Index("idx_asset_tenant_project_hash", "tenant_id", "project_id", "last_success_hash"),
    )

    def to_path(self) -> Path:
        return Path(self.asset_path)


class IngestionJobModel(Base):
    __tablename__ = "ingestion_jobs"

    job_id: Mapped[UUID] = mapped_column(primary_key=True)

    tenant_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    project_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    target_collection: Mapped[str] = mapped_column(String(255), nullable=False)

    asset_path: Mapped[str] = mapped_column(String(1024), nullable=False, index=True)
    original_path: Mapped[str] = mapped_column(String(1024), nullable=False)
    s3_path: Mapped[str | None] = mapped_column(String(1024), nullable=True)

    operation: Mapped[OperationType] = mapped_column(
        SQLEnum(OperationType, name="operation_type_enum"), nullable=False
    )
    status: Mapped[JobStatus] = mapped_column(
        SQLEnum(JobStatus, name="job_status_enum"),
        default=JobStatus.PENDING,
        index=True,
        nullable=False,
    )

    target_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    target_mtime: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=3, nullable=False)

    stacktrace: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        index=True,
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "project_id", "asset_path"],
            ["asset_registry.tenant_id", "asset_registry.project_id", "asset_registry.asset_path"],
            ondelete="CASCADE",
        ),
        Index("idx_jobs_status_created", "status", "created_at"),
        Index("idx_jobs_tenant_project_status", "tenant_id", "project_id", "status"),
    )
