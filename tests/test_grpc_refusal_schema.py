"""U4-S7 refusal ledger migration, referential integrity, and populated resets."""

import datetime as dt
import os
import subprocess
import sys

import pytest
from sqlalchemy import inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from sutradhara.catalog.session import create_all, make_engine, reset_all
from sutradhara.grpc import store

BASE = "f9b1c3d5e7a0"
TABLE = "grpc_intake_refusal"


def _migrate(path, command, revision):
    env = {**os.environ, "SUTRADHARA_DB_URL": f"sqlite:///{path}"}
    subprocess.run(
        [sys.executable, "-m", "alembic", command, revision],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )


def _parent(engine):
    with Session(engine) as session, session.begin():
        store.insert_intake(
            session,
            intake_id="receive",
            operator="operator",
            device_id="device",
            idempotency_key="key",
            source_plan_digest="a" * 64,
            artifactclass="original",
            source_kind="card",
            source_ref=None,
            label=None,
            landing_root="/test/landing",
        )


def _child(engine):
    with Session(engine) as session, session.begin():
        session.add(
            store.GrpcIntakeRefusal(
                intake_id="receive",
                refused_at=dt.datetime.now(dt.UTC),
                code="commit_refused",
                detail="exact station detail",
            )
        )


def test_upgrade_populated_parent_and_head_base_head(tmp_path):
    path = tmp_path / "migration.db"
    _migrate(path, "upgrade", BASE)
    engine = make_engine(f"sqlite:///{path}")
    _parent(engine)
    _migrate(path, "upgrade", "head")
    assert TABLE in inspect(engine).get_table_names()
    _child(engine)
    _migrate(path, "downgrade", BASE)
    assert TABLE not in inspect(engine).get_table_names()
    with Session(engine) as session:
        assert session.get(store.GrpcIntake, "receive").state == "streaming"
    _migrate(path, "upgrade", "head")
    _child(engine)
    engine.dispose()


def test_parent_deletion_is_restricted(tmp_path):
    engine = make_engine(f"sqlite:///{tmp_path / 'restrict.db'}")
    create_all(engine)
    _parent(engine)
    _child(engine)
    with engine.connect() as conn:
        assert conn.scalar(text("PRAGMA foreign_keys")) == 1
    with pytest.raises(IntegrityError), Session(engine) as session, session.begin():
        session.delete(session.get(store.GrpcIntake, "receive"))
    with Session(engine) as session:
        assert session.get(store.GrpcIntake, "receive") is not None
        assert session.scalar(select(store.GrpcIntakeRefusal.detail)) == "exact station detail"
    engine.dispose()


def test_populated_reset_drops_child_before_parent(tmp_path):
    engine = make_engine(f"sqlite:///{tmp_path / 'reset.db'}")
    create_all(engine)
    _parent(engine)
    _child(engine)
    reset_all(engine)
    with Session(engine) as session:
        assert session.get(store.GrpcIntake, "receive") is None
        assert list(session.scalars(select(store.GrpcIntakeRefusal))) == []
    engine.dispose()


def _shape(engine):
    inspector = inspect(engine)
    assert TABLE in inspector.get_table_names(), "refusal table missing"
    return {
        "columns": [
            (c["name"], str(c["type"]), c["nullable"]) for c in inspector.get_columns(TABLE)
        ],
        "pk": inspector.get_pk_constraint(TABLE)["constrained_columns"],
        "fk": [
            (f["constrained_columns"], f["referred_table"], f["referred_columns"], f["options"])
            for f in inspector.get_foreign_keys(TABLE)
        ],
        "indexes": [
            (i["name"], i["column_names"], bool(i["unique"])) for i in inspector.get_indexes(TABLE)
        ],
    }


def test_model_and_migration_refusal_schema_agree(tmp_path):
    path = tmp_path / "head.db"
    _migrate(path, "upgrade", "head")
    migrated = make_engine(f"sqlite:///{path}")
    modeled = make_engine(f"sqlite:///{tmp_path / 'model.db'}")
    create_all(modeled)
    expected = {
        "columns": [
            ("id", "INTEGER", False),
            ("intake_id", "VARCHAR(128)", False),
            ("refused_at", "DATETIME", False),
            ("code", "VARCHAR(64)", False),
            ("detail", "TEXT", False),
        ],
        "pk": ["id"],
        "fk": [(["intake_id"], "grpc_intake", ["intake_id"], {"ondelete": "RESTRICT"})],
        "indexes": [("ix_grpc_intake_refusal_intake_id", ["intake_id"], False)],
    }
    assert _shape(migrated) == expected, "migration refusal schema"
    assert _shape(modeled) == expected, "model refusal schema"
    assert store.GrpcIntakeRefusal.__table__.c.refused_at.type.timezone is True
    migrated.dispose()
    modeled.dispose()
