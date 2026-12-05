"""Freeze Find restore requests and per-occurrence publication progress."""

import sqlalchemy as sa
from alembic import op

revision = "u2r157_mvp_restore"
down_revision = "u2q_mvp_receive_queue"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "share_restore_request",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.Integer(), sa.ForeignKey("job.id"), nullable=False, unique=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("selection_label", sa.Text(), nullable=False),
        sa.Column("selections", sa.JSON(), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("files_done", sa.Integer(), nullable=False),
        sa.Column("files_total", sa.Integer(), nullable=False),
        sa.Column("bytes_done", sa.BigInteger(), nullable=False),
        sa.Column("bytes_total", sa.BigInteger(), nullable=False),
        sa.Column("current_file", sa.Text()),
        sa.Column("output_folders", sa.JSON(), nullable=False),
        sa.Column("error", sa.Text()),
        sa.CheckConstraint("state IN ('queued','running','done','failed')", name="ck_share_restore_state"),
        sa.CheckConstraint("files_done >= 0 AND files_total >= 0 AND bytes_done >= 0 AND bytes_total >= 0", name="ck_share_restore_counts"),
    )
    op.create_table(
        "share_restore_item",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("request_id", sa.String(36), sa.ForeignKey("share_restore_request.id", ondelete="CASCADE"), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("occurrence_id", sa.Integer(), nullable=False),
        sa.Column("intake_id", sa.String(128), nullable=False),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        sa.Column("asset_hash", sa.LargeBinary(32), nullable=False),
        sa.Column("artifactclass", sa.String(128), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), nullable=False),
        sa.Column("published", sa.Boolean(), nullable=False),
        sa.UniqueConstraint("request_id", "ordinal", name="uq_share_restore_ordinal"),
        sa.CheckConstraint("ordinal >= 0 AND size_bytes >= 0", name="ck_share_restore_item_counts"),
    )


def downgrade() -> None:
    op.drop_table("share_restore_item")
    op.drop_table("share_restore_request")
