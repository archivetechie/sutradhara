"""Add pre-archive handover schema without rewriting historical evidence.

SQLite only: on another dialect the DDL would run under autocommit and the downgrade guard would not be serialised with it.
"""

import sqlalchemy as sa
from alembic import op

revision, down_revision, branch_labels, depends_on = "c6d8e0f2a4b7", "b5d7f9a1c3e6", None, None
STATE_OLD = "retention_state IN ('held', 'released', 'tombstoned', 'abandoned', 'purged')"
STATE_NEW = "retention_state IN ('held', 'released', 'tombstoned', 'abandoned', 'purged', 'handed_over', 'handover_unresolved')"
ACTION_OLD = "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed')"
ACTION_NEW = "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
SUBJECT_OLD = "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')"
SUBJECT_NEW = "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')"
ONCE_OLD = "action IN ('release_attempted', 'cloud_blob_deleted', 'released', 'purge_attempted', 'staging_tombstoned', 'staging_deleted')"
ONCE_NEW = "action IN ('release_attempted', 'cloud_blob_deleted', 'released', 'purge_attempted', 'staging_tombstoned', 'staging_deleted', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
PAIR = "(handover_team_root IS NULL AND handover_name_rule IS NULL) OR (handover_team_root IS NOT NULL AND handover_name_rule IS NOT NULL)"
NAME = "handover_name_rule IS NULL OR handover_name_rule = 'label-or-id'"


def _rebuild_tables(forward: bool) -> None:
    with op.batch_alter_table("intake") as b:
        b.drop_constraint("ck_intake_retention_state", type_="check")
        b.create_check_constraint("ck_intake_retention_state", STATE_NEW if forward else STATE_OLD)
        if forward:
            b.add_column(sa.Column("skipped_count", sa.Integer(), nullable=True))
            b.add_column(sa.Column("handover_team_root", sa.Text(), nullable=True))
            b.create_check_constraint("ck_intake_skipped_count", "skipped_count >= 0")
        else:
            b.drop_constraint("ck_intake_skipped_count", type_="check")
            b.drop_column("handover_team_root")
            b.drop_column("skipped_count")
    with op.batch_alter_table("artifactclass_policy") as b:
        if forward:
            b.add_column(sa.Column("handover_team_root", sa.String(2048), nullable=True))
            b.add_column(sa.Column("handover_name_rule", sa.String(32), nullable=True))
            b.create_check_constraint("ck_artifactclass_policy_handover_pair", PAIR)
            b.create_check_constraint("ck_artifactclass_policy_handover_name", NAME)
        else:
            b.drop_constraint("ck_artifactclass_policy_handover_pair", type_="check")
            b.drop_constraint("ck_artifactclass_policy_handover_name", type_="check")
            b.drop_column("handover_name_rule")
            b.drop_column("handover_team_root")
    with op.batch_alter_table("retention_event") as b:
        for name, sql in (
            ("ck_retention_event_action", ACTION_NEW if forward else ACTION_OLD),
            ("ck_retention_event_subject", SUBJECT_NEW if forward else SUBJECT_OLD),
        ):
            b.drop_constraint(name, type_="check")
            b.create_check_constraint(name, sql)


def _create_once_index(forward: bool) -> None:
    predicate = sa.text(ONCE_NEW if forward else ONCE_OLD)
    op.create_index(
        "uq_retention_event_action_operation_once",
        "retention_event",
        ["action", "operation_id"],
        unique=True,
        sqlite_where=predicate,
        postgresql_where=predicate,
    )


def _refuse_used_data() -> None:
    """Refuse loss of new facts before restoring the old schema."""
    used = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT 1 FROM intake WHERE retention_state IN ('handed_over', 'handover_unresolved') OR skipped_count <> 0 OR handover_team_root IS NOT NULL UNION ALL SELECT 1 FROM artifactclass_policy WHERE handover_team_root IS NOT NULL OR handover_name_rule IS NOT NULL UNION ALL SELECT 1 FROM retention_event WHERE action IN ('handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted') LIMIT 1"
            )
        )
        .first()
    )
    if used is not None:
        raise RuntimeError("cannot downgrade pre-archive handover: data uses the new contract")


def _change(forward: bool) -> None:
    bind = op.get_bind()
    context = op.get_context()
    with context.autocommit_block():
        if bind.dialect.name != "sqlite":
            # Preserve the original non-SQLite DDL order and execution path.
            op.drop_index("uq_retention_event_action_operation_once", table_name="retention_event")
            _rebuild_tables(forward)
            _create_once_index(forward)
            return

        was_on = bool(bind.exec_driver_sql("PRAGMA foreign_keys").scalar())
        try:
            bind.exec_driver_sql("PRAGMA foreign_keys=OFF")
            bind.exec_driver_sql("BEGIN IMMEDIATE")
            if not forward:
                _refuse_used_data()
            _rebuild_tables(forward)
            op.drop_index("uq_retention_event_action_operation_once", table_name="retention_event")
            _create_once_index(forward)
            if bind.exec_driver_sql("PRAGMA foreign_key_check").fetchall():
                raise RuntimeError("pre-archive handover migration left foreign key violations")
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
    if op.get_bind().dialect.name != "sqlite":
        _refuse_used_data()
    _change(False)
