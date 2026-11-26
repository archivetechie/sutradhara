"""add the commit's file count and read-back count to grpc_intake

Revision ID: d7e9f1a3b5c8
Revises: c6d8e0f2a4b7
Create Date: 2026-11-24
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d7e9f1a3b5c8"
down_revision: str | Sequence[str] | None = "c6d8e0f2a4b7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""

    with op.batch_alter_table("grpc_intake") as batch:
        batch.add_column(sa.Column("committed_file_count", sa.Integer(), nullable=True))
        batch.add_column(sa.Column("readback_file_count", sa.Integer(), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""

    with op.batch_alter_table("grpc_intake") as batch:
        batch.drop_column("readback_file_count")
        batch.drop_column("committed_file_count")
