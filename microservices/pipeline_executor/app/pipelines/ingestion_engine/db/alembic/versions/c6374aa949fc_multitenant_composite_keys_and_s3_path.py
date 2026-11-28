"""multitenant_composite_keys_and_s3_path

Revision ID: c6374aa949fc
Revises: f01d7550b983
Create Date: 2026-11-28 20:03:29.711000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'c6374aa949fc'
down_revision: Union[str, Sequence[str], None] = 'f01d7550b983'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    """Upgrade schema."""
    op.add_column('asset_registry', sa.Column('tenant_id', sa.String(length=128), nullable=False))
    op.add_column('asset_registry', sa.Column('project_id', sa.String(length=128), nullable=False))
    op.add_column('asset_registry', sa.Column('asset_path', sa.String(length=1024), nullable=False))
    op.drop_index(op.f('idx_asset_hash_lookup'), table_name='asset_registry')
    op.create_index('idx_asset_tenant_project_hash', 'asset_registry', ['tenant_id', 'project_id', 'last_success_hash'], unique=False)

    # 1. Alten FK lösen, bevor file_path fällt
    op.drop_constraint('fk_ingestion_jobs_asset_path_asset_registry', 'ingestion_jobs', type_='foreignkey')
    # 2. Exakten alten PK entfernen
    op.drop_constraint('asset_registry_pkey', 'asset_registry', type_='primary')
    op.drop_column('asset_registry', 'file_path')
    # 3. Neuen Composite PK setzen (nötig für den Composite FK)
    op.create_primary_key('pk_asset_registry', 'asset_registry', ['tenant_id', 'project_id', 'asset_path'])

    op.add_column('ingestion_jobs', sa.Column('tenant_id', sa.String(length=128), nullable=False))
    op.add_column('ingestion_jobs', sa.Column('project_id', sa.String(length=128), nullable=False))
    op.add_column('ingestion_jobs', sa.Column('target_collection', sa.String(length=255), nullable=False))
    op.add_column('ingestion_jobs', sa.Column('s3_path', sa.String(length=1024), nullable=True))
    op.add_column('ingestion_jobs', sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True))
    op.create_index('idx_jobs_tenant_project_status', 'ingestion_jobs', ['tenant_id', 'project_id', 'status'], unique=False)
    op.create_index(op.f('ix_ingestion_jobs_project_id'), 'ingestion_jobs', ['project_id'], unique=False)
    op.create_index(op.f('ix_ingestion_jobs_tenant_id'), 'ingestion_jobs', ['tenant_id'], unique=False)
    op.create_foreign_key(
        op.f('fk_ingestion_jobs_tenant_id_asset_registry'),
        'ingestion_jobs',
        'asset_registry',
        ['tenant_id', 'project_id', 'asset_path'],
        ['tenant_id', 'project_id', 'asset_path'],
        ondelete='CASCADE',
    )
    op.drop_column('ingestion_jobs', 'cloud_path')
    

def downgrade() -> None:
    """Downgrade schema."""
    # 1. Ingestion-Jobs auf den alten Stand zurückführen
    op.add_column('ingestion_jobs', sa.Column('cloud_path', sa.VARCHAR(length=1024), autoincrement=False, nullable=False))
    op.drop_constraint(op.f('fk_ingestion_jobs_tenant_id_asset_registry'), 'ingestion_jobs', type_='foreignkey')
    op.drop_index(op.f('ix_ingestion_jobs_tenant_id'), table_name='ingestion_jobs')
    op.drop_index(op.f('ix_ingestion_jobs_project_id'), table_name='ingestion_jobs')
    op.drop_index('idx_jobs_tenant_project_status', table_name='ingestion_jobs')
    op.drop_column('ingestion_jobs', 'finished_at')
    op.drop_column('ingestion_jobs', 's3_path')
    op.drop_column('ingestion_jobs', 'target_collection')
    op.drop_column('ingestion_jobs', 'project_id')
    op.drop_column('ingestion_jobs', 'tenant_id')

    # 2. Asset-Registry auf file_path und asset_registry_pkey zurücksetzen
    op.drop_constraint('pk_asset_registry', 'asset_registry', type_='primary')
    op.add_column('asset_registry', sa.Column('file_path', sa.VARCHAR(length=1024), autoincrement=False, nullable=False))
    op.drop_index('idx_asset_tenant_project_hash', table_name='asset_registry')
    op.create_index(op.f('idx_asset_hash_lookup'), 'asset_registry', ['last_success_hash'], unique=False)
    op.drop_column('asset_registry', 'asset_path')
    op.drop_column('asset_registry', 'project_id')
    op.drop_column('asset_registry', 'tenant_id')
    op.create_primary_key('asset_registry_pkey', 'asset_registry', ['file_path'])

    # 3. Alten Foreign Key wiederherstellen
    op.create_foreign_key(
        'fk_ingestion_jobs_asset_path_asset_registry',
        'ingestion_jobs',
        'asset_registry',
        ['asset_path'],
        ['file_path'],
        ondelete='CASCADE',
    )

