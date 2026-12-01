"""Record when a delivery's receive first started, and allow a hand-over relocation event.

SQLite only, as the revision below it. ``intake`` gains one nullable column by
``ADD COLUMN`` and is not rebuilt on the way up; ``retention_event`` is rebuilt
for its two CHECKs, and its once-index is recreated with the same predicate.
"""

import sqlalchemy as sa
from alembic import op

revision, down_revision, branch_labels, depends_on = "f9a1b3c5d7e0", "e8f0a2b4c6d9", None, None
ACTION_OLD = "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
ACTION_NEW = "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', 'handover_relocated')"
SUBJECT_OLD = "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')"
SUBJECT_NEW = "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', 'handover_relocated')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')"
# A relocation may be recorded more than once for one delivery: it is not in the once-index.
ONCE = "action IN ('release_attempted', 'cloud_blob_deleted', 'released', 'purge_attempted', 'staging_tombstoned', 'staging_deleted', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
INDEX = "uq_retention_event_action_operation_once"


def _refuse_used_data() -> None:
    """Refuse loss of new facts before restoring the old schema."""
    used = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT 1 FROM intake WHERE receive_started_at IS NOT NULL UNION ALL SELECT 1 FROM retention_event WHERE action = 'handover_relocated' LIMIT 1"
            )
        )
        .first()
    )
    if used is not None:
        raise RuntimeError("cannot downgrade dated hand-over folders: data uses the new contract")


def _rebuild_event_checks(forward: bool) -> None:
    with op.batch_alter_table("retention_event") as b:
        for name, sql in (
            ("ck_retention_event_action", ACTION_NEW if forward else ACTION_OLD),
            ("ck_retention_event_subject", SUBJECT_NEW if forward else SUBJECT_OLD),
        ):
            b.drop_constraint(name, type_="check")
            b.create_check_constraint(name, sql)
    predicate = sa.text(ONCE)
    op.drop_index(INDEX, table_name="retention_event")
    op.create_index(
        INDEX,
        "retention_event",
        ["action", "operation_id"],
        unique=True,
        sqlite_where=predicate,
        postgresql_where=predicate,
    )


def _change(forward: bool) -> None:
    bind = op.get_bind()
    if bind.dialect.name != "sqlite":
        raise RuntimeError("dated hand-over folders migration requires SQLite")
    with op.get_context().autocommit_block():
        was_on = bool(bind.exec_driver_sql("PRAGMA foreign_keys").scalar())
        try:
            bind.exec_driver_sql("PRAGMA foreign_keys=OFF")
            bind.exec_driver_sql("BEGIN IMMEDIATE")
            if forward:
                # ADD COLUMN: the intake table is not rebuilt.
                op.add_column(
                    "intake",
                    sa.Column("receive_started_at", sa.DateTime(timezone=True), nullable=True),
                )
            else:
                _refuse_used_data()
                with op.batch_alter_table("intake") as b:
                    b.drop_column("receive_started_at")
            _rebuild_event_checks(forward)
            if bind.exec_driver_sql("PRAGMA foreign_key_check").fetchall():
                raise RuntimeError("dated hand-over folders migration left foreign key violations")
            bind.exec_driver_sql("COMMIT")
        except BaseException:
            # An execution hook can raise after the driver already committed.
            # SQLAlchemy's logical autocommit scope is not the SQLite state.
            if bind.connection.driver_connection.in_transaction:
                bind.exec_driver_sql("ROLLBACK")
            raise
        finally:
            bind.exec_driver_sql("PRAGMA foreign_keys=ON" if was_on else "PRAGMA foreign_keys=OFF")


def upgrade() -> None:
    _change(True)


def downgrade() -> None:
    """Refuse loss of new facts before restoring the old schema."""
    _change(False)
