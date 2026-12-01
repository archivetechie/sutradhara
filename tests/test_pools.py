"""Tests for pool mutation invariants."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator

import pytest
from sqlalchemy import Engine, select

from sutradhara.catalog.copies import add_copy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetLocator,
    Backend,
    LogicalAsset,
    Pool,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier, CopySource
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.pools import (
    PoolRepresentationImmutable,
    PoolRetirementHasLiveLocators,
    PoolWriteFenceWouldBreakDurability,
    UnknownPool,
    set_pool_representation,
    set_pool_retired,
    set_pool_write_fence,
)
from sutradhara.sealing.port import Representation


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _digest(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def test_pool_representation_can_change_until_first_copy(engine: Engine) -> None:
    with session_scope(engine) as s:
        backend = Backend(
            name="rem",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        s.add(backend)
        s.flush()
        s.add(
            Pool(
                id="archive-pool",
                backend_id=backend.id,
                representation=Representation.RAW_BYTES.value,
            )
        )
        s.flush()

        pool = set_pool_representation(
            s,
            "archive-pool",
            Representation.REM_OBJECT_V1,
        )
        assert pool.representation == Representation.REM_OBJECT_V1.value


def test_pool_representation_is_immutable_after_first_copy(engine: Engine) -> None:
    asset_hash = _digest(b"asset")
    with session_scope(engine) as s:
        backend = Backend(
            name="rem",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        s.add(backend)
        s.flush()
        s.add(
            Pool(
                id="archive-pool",
                backend_id=backend.id,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=5))
        s.flush()
        add_copy(
            s,
            logical_asset_hash=asset_hash,
            backend_id=backend.id,
            pool_id="archive-pool",
            native_locator={"pool_id": "archive-pool", "object_id": "one"},
            integrity_hash=asset_hash,
            source=CopySource.INGEST,
            storage_metadata={"representation": Representation.REM_OBJECT_V1.value},
        )

        same = set_pool_representation(
            s,
            "archive-pool",
            Representation.REM_OBJECT_V1,
        )
        assert same.representation == Representation.REM_OBJECT_V1.value
        with pytest.raises(PoolRepresentationImmutable):
            set_pool_representation(s, "archive-pool", Representation.D2TAR_RAW)


def test_set_pool_representation_rejects_unknown_pool(engine: Engine) -> None:
    with session_scope(engine) as s, pytest.raises(UnknownPool):
        set_pool_representation(s, "missing", Representation.REM_OBJECT_V1)


def test_set_pool_write_fence_refuses_floor_critical_pool(engine: Engine) -> None:
    with session_scope(engine) as s:
        rem = Backend(name="rem", kind=BackendKind.REM_TAPE, tier=BackendTier.SELF_DESCRIBING)
        d2 = Backend(name="d2", kind=BackendKind.D2_TAPE, tier=BackendTier.SELF_DESCRIBING)
        s.add_all([rem, d2])
        s.flush()
        s.add_all(
            [
                Pool(
                    id="p-rem", backend_id=rem.id, representation=Representation.REM_OBJECT_V1.value
                ),
                Pool(id="p-d2", backend_id=d2.id, representation=Representation.D2TAR_RAW.value),
                ArtifactClassPool(artifactclass="masters", pool_id="p-rem", active=True),
                ArtifactClassPool(artifactclass="masters", pool_id="p-d2", active=True),
                ArtifactClassPolicyRecord(
                    artifactclass="masters",
                    ruleset="rules",
                    expect="messy",
                    target_bytes=1,
                    max_age_seconds=60,
                    restore_preference=["p-rem", "p-d2"],
                    min_copies=2,
                    min_impl_families=2,
                    staging_config={},
                    hdcache_config={},
                ),
            ]
        )
        s.flush()

        with pytest.raises(PoolWriteFenceWouldBreakDurability, match="masters"):
            set_pool_write_fence(s, "p-rem", accepts_writes=False)

        pool = set_pool_write_fence(s, "p-rem", accepts_writes=False, force=True)
        assert pool.accepts_writes is False
        alarm = s.scalars(
            select(ReconciliationCondition).where(
                ReconciliationCondition.domain == "pool_lifecycle",
                ReconciliationCondition.target_key == "pool:p-rem",
            )
        ).one()
        assert alarm.condition == "blocked"
        assert alarm.reason == "forced-write-fence-below-floor"


def test_set_pool_retired_refuses_live_locator(engine: Engine) -> None:
    asset_hash = _digest(b"asset")
    with session_scope(engine) as s:
        backend = Backend(
            name="rem",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        s.add(backend)
        s.flush()
        s.add(
            Pool(
                id="archive-pool",
                backend_id=backend.id,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=5))
        s.flush()
        s.add(
            AssetLocator(
                logical_asset_hash=asset_hash,
                pool_id="archive-pool",
                native_locator={"object": "one"},
                member_path="asset.bin",
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        s.flush()

        with pytest.raises(PoolRetirementHasLiveLocators):
            set_pool_retired(s, "archive-pool", retired=True)


def _c1_migrate_catalog(tmp_path, monkeypatch):
    """Use the deployed migration and CLI database configuration for C1 integration."""
    import os
    import subprocess
    from pathlib import Path

    db = tmp_path / "c1-migrated.db"
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{db}")
    root = Path(__file__).resolve().parents[1]
    migrated = subprocess.run(
        [
            "uv",
            "run",
            "--offline",
            "python",
            "-m",
            "alembic",
            "-c",
            str(root / "alembic.ini"),
            "upgrade",
            "head",
        ],
        cwd=root,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert migrated.returncode == 0, migrated.stdout + migrated.stderr
    return make_engine()


def _c1_policy_text(team_root="/srv/seg-team"):
    """The kit's single-pool hand-over policy, with the existing durability floor."""
    text = """ruleset = "seg-keep-all.rules"
expect = "messy"
[[placements]]
pool = "backup-tape"
role = "plain"
[bundling]
target_gb = 32
max_age = "48h"
[restore]
preference = ["backup-tape"]
[durability]
min_copies = 1
min_impl_families = 1
"""
    if team_root is not None:
        text += f'\n[handover]\nteam_root = "{team_root}"\nname = "label-or-id"\n'
    return text


@pytest.mark.parametrize(
    "case",
    [
        "defaults",
        "options",
        "duplicate-same",
        "duplicate-different",
        "unknown-backend",
        "invalid-representation",
        "negative-minimum",
    ],
)
def test_c1_pools_add_cli(tmp_path, monkeypatch, case):
    """The exact kit command persists defaults and rejects duplicate/invalid input."""
    from click.testing import CliRunner

    from sutradhara.cli.main import cli

    engine = _c1_migrate_catalog(tmp_path, monkeypatch)
    runner = CliRunner()
    try:
        added = runner.invoke(cli, ["backends", "add", "seg-rem", "--kind", "memory"])
        assert added.exit_code == 0, added.output
        with session_scope(engine) as session:
            backend_id = session.scalar(select(Backend.id).where(Backend.name == "seg-rem"))
            if case.startswith("duplicate-"):
                session.add(
                    Pool(id="backup-tape", backend_id=backend_id, representation="rem-object-v1")
                )
        command = [
            "pools",
            "add",
            "backup-tape",
            "--backend",
            "seg-rem",
            "--representation",
            "rem-object-v1",
        ]
        if case == "duplicate-different":
            command[-1] = "raw-bytes"
        elif case == "unknown-backend":
            command[4] = "nope"
        elif case == "invalid-representation":
            command[-1] = "bogus"
        elif case == "negative-minimum":
            command += ["--min-object-bytes", "-1"]
        elif case == "options":
            command[2] = "backup-tape-options"
            command += [
                "--location",
                "rack 2",
                "--offsite-gate",
                "--tier",
                "archive",
                "--media-generation",
                "LTO-9",
                "--min-object-bytes",
                "4096",
            ]
        result = runner.invoke(cli, command)
        if case.startswith("duplicate-"):
            assert result.exit_code == 1
            assert result.output == "Error: pool 'backup-tape' already exists\n"
        elif case == "unknown-backend":
            assert result.exit_code == 1
            assert result.output == "Error: no Backend named 'nope'\n"
        elif case in {"invalid-representation", "negative-minimum"}:
            assert result.exit_code == 2
            option = (
                "--representation" if case == "invalid-representation" else "--min-object-bytes"
            )
            assert f"Invalid value for '{option}'" in result.output
        else:
            assert result.exit_code == 0, result.output
            assert (
                result.output
                == f"Registered pool '{command[2]}' (backend=seg-rem, representation=rem-object-v1).\n"
            )
        with session_scope(engine) as session:
            rows = list(session.scalars(select(Pool)))
            if case in {"unknown-backend", "invalid-representation", "negative-minimum"}:
                assert rows == []
            else:
                assert len(rows) == 1
                row = rows[0]
                assert row.id == command[2]
                assert row.backend_id == backend_id
                assert row.representation == "rem-object-v1"
                assert row.location == ("rack 2" if case == "options" else "")
                assert row.offsite_gate is (case == "options")
                assert row.tier == ("archive" if case == "options" else "")
                assert row.media_generation == ("LTO-9" if case == "options" else None)
                assert row.min_object_bytes == (4096 if case == "options" else None)
                assert row.accepts_writes is True
                assert row.retired is False
        if case == "defaults":
            policy = tmp_path / "pre-archive-backup.toml"
            policy.write_text(_c1_policy_text())
            applied = runner.invoke(
                cli, ["archive", "artifactclass", "apply", "pre-archive-backup", str(policy)]
            )
            assert applied.exit_code == 0, applied.output
            with session_scope(engine) as session:
                assert (
                    session.get(ArtifactClassPolicyRecord, "pre-archive-backup").handover_team_root
                    == "/srv/seg-team"
                )
    finally:
        engine.dispose()
