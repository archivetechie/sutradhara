"""Admit receive read-back provenance and bind each commit to one server run.

The SQLite-only migration changes intake and grpc_intake together, retaining
all occurrence rows and restoring the connection's foreign-key setting. Exact
signatures support recovery after DDL commit but before the revision stamp.
"""

import re

import sqlalchemy as sa
from alembic import op

revision = "f9b1c3d5e7a0"
down_revision = "u2r157_mvp_restore"
branch_labels = depends_on = None

_SOURCE = "source_kind IN ('card', 'drive', 'upload', 'handoff', 'download', 'other', 'share')"
_ORIGIN_OLD = "fixity_origin IN ('landed_read', 'legacy_unknown')"
_ORIGIN_NEW = "fixity_origin IN ('landed_read', 'legacy_unknown', 'receive_readback')"


def _normalized(sql: str) -> tuple[str, ...]:
    """Normalize SQL whitespace and keyword case, preserving quoted values."""
    tokens = re.findall(r"'(?:''|[^'])*'|\w+|[^\w\s]", sql)
    return tuple(token if token.startswith("'") else token.lower() for token in tokens)


def _signature(bind: sa.Connection) -> str:
    """Use fresh reflection to accept only the two complete schema contracts."""
    inspector = sa.inspect(bind)
    columns = {column["name"]: column for column in inspector.get_columns("intake")}
    grpc_columns = {column["name"]: column for column in inspector.get_columns("grpc_intake")}
    checks = {
        check["name"]: check["sqltext"] for check in inspector.get_check_constraints("intake")
    }
    source = columns.get("source_kind")
    origin = columns.get("fixity_origin")
    commit = grpc_columns.get("commit_session")
    origin_default = _normalized(str(origin["default"])) if origin else ()
    while len(origin_default) > 2 and origin_default[0] == "(" and origin_default[-1] == ")":
        origin_default = origin_default[1:-1]
    common = (
        source is not None
        and str(source["type"]).upper() == "VARCHAR(32)"
        and source["nullable"] is False
        and source["default"] is None
        and _normalized(checks.get("ck_intake_source_kind", "")) == _normalized(_SOURCE)
        and origin is not None
        and str(origin["type"]).upper() == "VARCHAR(32)"
        and origin["nullable"] is False
        and origin_default == ("'legacy_unknown'",)
    )
    origin_check = _normalized(checks.get("ck_intake_fixity_origin", ""))
    if common and origin_check == _normalized(_ORIGIN_OLD) and commit is None:
        return "old"
    if (
        common
        and origin_check == _normalized(_ORIGIN_NEW)
        and commit is not None
        and str(commit["type"]).upper() == "VARCHAR(32)"
        and commit["nullable"] is True
        and commit["default"] is None
    ):
        return "new"
    raise RuntimeError("cannot migrate receive readback origin: mixed or unknown schema signature")


def _rebuild(forward: bool) -> None:
    with op.batch_alter_table("intake") as batch:
        batch.drop_constraint("ck_intake_fixity_origin", type_="check")
        batch.create_check_constraint(
            "ck_intake_fixity_origin", _ORIGIN_NEW if forward else _ORIGIN_OLD
        )
    with op.batch_alter_table("grpc_intake") as batch:
        if forward:
            batch.add_column(sa.Column("commit_session", sa.String(32), nullable=True))
        else:
            batch.drop_column("commit_session")


def _change(forward: bool) -> None:
    bind = op.get_bind()
    if bind.dialect.name != "sqlite":
        raise RuntimeError("receive readback origin migration requires SQLite")
    with op.get_context().autocommit_block():
        was_on = bool(bind.exec_driver_sql("PRAGMA foreign_keys").scalar())
        try:
            bind.exec_driver_sql("PRAGMA foreign_keys=OFF")
            bind.exec_driver_sql("BEGIN IMMEDIATE")
            signature = _signature(bind)
            if signature != ("new" if forward else "old"):
                if (
                    not forward
                    and bind.exec_driver_sql(
                        "SELECT 1 FROM intake WHERE fixity_origin='receive_readback' LIMIT 1"
                    ).first()
                    is not None
                ):
                    raise RuntimeError(
                        "cannot downgrade receive readback origin: fixity_origin=receive_readback is in use"
                    )
                _rebuild(forward)
            if bind.exec_driver_sql("PRAGMA foreign_key_check").fetchall():
                raise RuntimeError("receive readback origin migration left foreign key violations")
            bind.exec_driver_sql("COMMIT")
        except BaseException:
            if bind.connection.driver_connection.in_transaction:
                bind.exec_driver_sql("ROLLBACK")
            raise
        finally:
            bind.exec_driver_sql("PRAGMA foreign_keys=ON" if was_on else "PRAGMA foreign_keys=OFF")


def upgrade() -> None:
    _change(True)


def downgrade() -> None:
    _change(False)
