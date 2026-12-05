"""Add the durable Receive queue, independent of delivery registration.

Revision ID: u2q_mvp_receive_queue
Revises: a2c4e6f8b0d1
"""

import sqlalchemy as sa
from alembic import op

revision = "u2q_mvp_receive_queue"
down_revision = "a2c4e6f8b0d1"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "receive_queue_item",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("folder_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("operator", sa.Text(), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("code", sa.String(64), nullable=False),
        sa.Column("line", sa.Text(), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("intake_id", sa.String(128), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("source_ref", sa.Text(), nullable=False),
        sa.Column("revision", sa.Text(), nullable=False),
        sa.Column("artifactclass", sa.Text(), nullable=False),
        sa.CheckConstraint("position > 0", name="ck_receive_queue_position"),
        sa.CheckConstraint(
            "state IN ('waiting','running','done','failed','removed')",
            name="ck_receive_queue_state",
        ),
    )
    op.create_index(
        "ix_receive_queue_state_position", "receive_queue_item", ["state", "position"]
    )
    op.create_index(
        "uq_receive_queue_active_folder",
        "receive_queue_item",
        ["folder_id"],
        unique=True,
        sqlite_where=sa.text("state IN ('waiting','running')"),
        postgresql_where=sa.text("state IN ('waiting','running')"),
    )


def downgrade() -> None:
    op.drop_table("receive_queue_item")
