"""Keep the exact refusals recorded for return to a station after receive cleanup."""

import sqlalchemy as sa
from alembic import op

revision = "a47e91c6d203"
down_revision = "f9b1c3d5e7a0"
branch_labels = depends_on = None


def upgrade() -> None:
    op.create_table(
        "grpc_intake_refusal",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("intake_id", sa.String(128), nullable=False),
        sa.Column("refused_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("code", sa.String(64), nullable=False),
        sa.Column("detail", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(["intake_id"], ["grpc_intake.intake_id"], ondelete="RESTRICT"),
    )
    op.create_index("ix_grpc_intake_refusal_intake_id", "grpc_intake_refusal", ["intake_id"])


def downgrade() -> None:
    op.drop_table("grpc_intake_refusal")
