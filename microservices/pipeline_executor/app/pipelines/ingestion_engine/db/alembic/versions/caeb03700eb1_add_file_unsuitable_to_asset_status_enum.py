"""add file_unsuitable to asset_status_enum

Revision ID: caeb03700eb1
Revises: 7d36edb2c80e
Create Date: 2026-12-23 18:06:15.592949

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'caeb03700eb1'
down_revision: Union[str, Sequence[str], None] = '7d36edb2c80e'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute("COMMIT")
    # Ist aus Versehen zuerst gelaufen mit "file_unsuitable"
    # Jetzt liegen beide Schreibweisen im Postgres enum 
    op.execute("ALTER TYPE asset_status_enum ADD VALUE IF NOT EXISTS 'FILE_UNSUITABLE'")


def downgrade() -> None:
    """Downgrade schema."""
    # PostgreSQL unterstützt kein direktes Löschen einzelner Enum-Werte via ALTER TYPE.
    pass