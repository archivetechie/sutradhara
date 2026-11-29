"""Record intake procedure provenance and allow adoption from a held share.

SQLite rebuilds preserve the complete occurrence graph with FK enforcement
suspended only inside the guarded transaction. Exact signatures allow recovery
when DDL committed but Alembic did not yet update its revision stamp.
"""

import re

import sqlalchemy as sa
from alembic import op

revision = "e8f0a2b4c6d9"
down_revision = "d7e9f1a3b5c8"
branch_labels = depends_on = None

_SOURCE_OLD = "source_kind IN ('card', 'drive', 'upload', 'handoff', 'download', 'other')"
_SOURCE_NEW = "source_kind IN ('card', 'drive', 'upload', 'handoff', 'download', 'other', 'share')"
_ORIGIN = "fixity_origin IN ('landed_read', 'legacy_unknown')"


def _normalized(sql: str) -> tuple[str, ...]:
    """Normalize SQL whitespace/case without changing the quoted value literals."""
    tokens = re.findall(r"'(?:''|[^'])*'|\w+|[^\w\s]", sql)
    return tuple(token if token.startswith("'") else token.lower() for token in tokens)


def _signature(bind: sa.Connection) -> str:
    """Recognize only the complete old or new contract, using fresh reflection."""
    inspector = sa.inspect(bind)
    columns = {column["name"]: column for column in inspector.get_columns("intake")}
    checks = {
        check["name"]: check["sqltext"] for check in inspector.get_check_constraints("intake")
    }
    source = columns.get("source_kind")
    origin = columns.get("fixity_origin")
    source_shape = (
        source is not None
        and str(source["type"]).upper() == "VARCHAR(32)"
        and source["nullable"] is False
        and source["default"] is None
    )
    source_check = _normalized(checks.get("ck_intake_source_kind", ""))
    if (
        source_shape
        and source_check == _normalized(_SOURCE_OLD)
        and origin is None
        and "ck_intake_fixity_origin" not in checks
    ):
        return "old"
    origin_default = _normalized(str(origin["default"])) if origin else ()
    # SQLite may retain parentheses around a constant default on reflection.
    while len(origin_default) > 2 and origin_default[0] == "(" and origin_default[-1] == ")":
        origin_default = origin_default[1:-1]
    if (
        source_shape
        and source_check == _normalized(_SOURCE_NEW)
        and origin is not None
        and str(origin["type"]).upper() == "VARCHAR(32)"
        and origin["nullable"] is False
        and origin_default == ("'legacy_unknown'",)
        and _normalized(checks.get("ck_intake_fixity_origin", "")) == _normalized(_ORIGIN)
    ):
        return "new"
    raise RuntimeError("cannot migrate intake share/fixity: mixed or unknown schema signature")


def _rebuild(forward: bool) -> None:
    with op.batch_alter_table("intake") as batch:
        batch.drop_constraint("ck_intake_source_kind", type_="check")
        batch.create_check_constraint(
            "ck_intake_source_kind", _SOURCE_NEW if forward else _SOURCE_OLD
        )
        if forward:
            batch.add_column(
                sa.Column(
                    "fixity_origin", sa.String(32), nullable=False, server_default="legacy_unknown"
                )
            )
            batch.create_check_constraint("ck_intake_fixity_origin", _ORIGIN)
        else:
            batch.drop_constraint("ck_intake_fixity_origin", type_="check")
            batch.drop_column("fixity_origin")


def _change(forward: bool) -> None:
    bind = op.get_bind()
    if bind.dialect.name != "sqlite":
        raise RuntimeError("intake share/fixity migration requires SQLite")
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
                        "SELECT 1 FROM intake WHERE source_kind='share' LIMIT 1"
                    ).first()
                    is not None
                ):
                    raise RuntimeError(
                        "cannot downgrade intake share/fixity: source_kind=share is in use"
                    )
                _rebuild(forward)
            if bind.exec_driver_sql("PRAGMA foreign_key_check").fetchall():
                raise RuntimeError("intake share/fixity migration left foreign key violations")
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
