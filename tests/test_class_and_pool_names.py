"""NAMES-2: the bag-info field ``Artifact-Class``, the class ``pre-archive-backup``
and the pool ``backup-tape`` beside a frozen ``seg-tape``, each on an operator's route."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import pytest
from click.testing import CliRunner
from sqlalchemy import select

from sutradhara.archive_bundle import enqueue_artifact
from sutradhara.archive_fanout import LocalArchiveBuilder, flush_bundle
from sutradhara.archive_restore import restore_asset
from sutradhara.artifactclass_policy import (
    apply_artifactclass_policy_file,
    get_artifactclass_policy,
)
from sutradhara.bundle_group import fingerprint_basis
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Backend,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier
from sutradhara.cli.main import cli
from sutradhara.jobs.reconcilers import bundle_copy
from sutradhara.jobs.reconcilers.conditions import OBSERVED_MISSING
from sutradhara.sealing.port import Representation
from sutradhara_receive import core
from tests.test_archive_fanout_restore import _ArchiveWriteBackend
from tests.test_intake_adopt import _cli_args, _watch
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

CLASS = "pre-archive-backup"
WRITER_FIXTURE = (
    Path(__file__).resolve().parents[1] / "packages/sutradhara-receive/fixtures/writer_outputs.json"
)

writer_arm = pytest.mark.parametrize("native", [False, True], ids=["python", "native"])


def _select_writer(monkeypatch: pytest.MonkeyPatch, native: bool) -> None:
    if native:
        assert core._native is not None
    else:
        monkeypatch.setattr(core, "_native", None)


@writer_arm
def test_both_writers_put_artifact_class_ninth(monkeypatch: pytest.MonkeyPatch, native: bool):
    """T2: either writer's bag-info text is the committed fixture, byte for byte."""

    _select_writer(monkeypatch, native)
    committed = json.loads(WRITER_FIXTURE.read_text(encoding="utf-8"))["bagit_writer"][
        "bag-info.txt"
    ]
    text = core.bag_info_text(
        core.bag_info_metadata(
            intake_id="bag-001",
            source_kind="card",
            operator="op",
            source_ref="A001",
            artifactclass="camera-original",
            label="shoot",
            started_at=dt.datetime(2026, 6, 18, 12, 34, 56, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=5,
            skipped_count=0,
            zone=dt.UTC,
        )
    )
    assert text == committed
    assert committed.splitlines()[8] == "Artifact-Class: camera-original"


@writer_arm
def test_adoption_writes_the_field_and_registration_reads_it(
    adopt_site, monkeypatch: pytest.MonkeyPatch, native: bool
):
    """T3: ``sutra intake adopt`` writes the class; the watcher registers it from the bag."""

    site = adopt_site
    _select_writer(monkeypatch, native)
    with session_scope(site.engine) as session:
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass=CLASS,
                ruleset="keep-all",
                expect="messy",
                target_bytes=1024,
                max_age_seconds=3600,
                restore_preference=[],
                handover_team_root=str(site.team),
                handover_name_rule="label-or-id",
            )
        )
    args = _cli_args(site)
    args[args.index("--artifactclass") + 1] = CLASS

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    (package,) = site.landing.iterdir()
    lines = (package / "bag-info.txt").read_text(encoding="utf-8").splitlines()
    assert lines[8] == f"Artifact-Class: {CLASS}"
    assert not [line for line in lines if line.startswith("Artifactclass")]

    _watch(site)

    with session_scope(site.engine) as session:
        intakes = session.scalars(select(Intake)).all()
        assert [row.intake_id for row in intakes] == [package.name]
        (intake,) = intakes
        assert intake.artifactclass == CLASS
        classes = session.scalars(
            select(IngestItem.artifactclass).where(IngestItem.intake_id == intake.intake_id)
        ).all()
        assert classes == [CLASS]


def _policy_document(path: Path, *, placement: str, preference: list[str]) -> Path:
    """One pool's placement; a single copy meets the floor, as on the site."""

    path.write_text(
        f"""ruleset = "keep-all.rules"
expect = "messy"
[[placements]]
pool = "{placement}"
role = "plain"
[bundling]
target_gb = 0.000001
max_age = "48h"
[restore]
preference = {json.dumps(preference)}
[durability]
min_copies = 1
min_impl_families = 1
""",
        encoding="utf-8",
    )
    return path


def test_backup_tape_takes_new_writes_and_seg_tape_stays_restorable(tmp_path: Path):
    """T5, route A: the new pool is the class's only placement; the old pool is
    frozen, still read by restore, and its bundle is due a copy to the new pool."""

    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    tape = _ArchiveWriteBackend("seg-rem")
    bodies = {"first.mov": b"written before the rename", "second.mov": b"written after it"}

    def flush_one(session, backend_id: int, name: str) -> str:
        source = tmp_path / name
        source.write_bytes(bodies[name])
        digest = hashlib.sha256(bodies[name]).digest()
        session.add(LogicalAsset(content_sha256=digest, size_bytes=len(bodies[name])))
        session.flush()
        bundle, _, _ = enqueue_artifact(
            session,
            artifactclass=CLASS,
            policy=get_artifactclass_policy(session, CLASS),
            logical_asset_hash=digest,
            source_path=source,
            member_path=name,
        )
        flush_bundle(
            session,
            bundle_id=bundle.id,
            backends={backend_id: tape},
            builder=LocalArchiveBuilder(),
        )
        return bundle.id

    try:
        with session_scope(engine) as session:
            row = Backend(
                name="seg-rem", kind=BackendKind.REM_TAPE, tier=BackendTier.SELF_DESCRIBING
            )
            session.add(row)
            session.flush()
            session.add_all(
                Pool(
                    id=pool_id,
                    backend_id=row.id,
                    representation=Representation.REM_OBJECT_V1.value,
                )
                for pool_id in ("seg-tape", "backup-tape")
            )
            session.flush()
            backend_id = row.id
            apply_artifactclass_policy_file(
                session,
                CLASS,
                _policy_document(
                    tmp_path / "before.toml", placement="seg-tape", preference=["seg-tape"]
                ),
            )
            first_bundle = flush_one(session, backend_id, "first.mov")
            assert tape.writes == ["seg-tape"]

        with session_scope(engine) as session:
            apply_artifactclass_policy_file(
                session,
                CLASS,
                _policy_document(
                    tmp_path / "after.toml",
                    placement="backup-tape",
                    preference=["backup-tape", "seg-tape"],
                ),
            )

        with session_scope(engine) as session:
            second_bundle = flush_one(session, backend_id, "second.mov")
            assert second_bundle != first_bundle
            assert tape.writes[1:] == ["backup-tape"]

            memberships = {
                membership.pool_id: membership.active
                for membership in session.scalars(
                    select(ArtifactClassPool).where(ArtifactClassPool.artifactclass == CLASS)
                )
            }
            assert memberships == {"seg-tape": False, "backup-tape": True}
            record = session.get(ArtifactClassPolicyRecord, CLASS)
            assert record.bundle_group == fingerprint_basis(
                [{"pool": "backup-tape", "representation": Representation.REM_OBJECT_V1.value}]
            )

            restored = restore_asset(
                session,
                asset_hash=hashlib.sha256(bodies["first.mov"]).digest(),
                artifactclass=CLASS,
                destination=tmp_path / "restored-first.mov",
                backends={backend_id: tape},
            )
            assert restored.pool_id == "seg-tape"
            assert restored.output_path.read_bytes() == bodies["first.mov"]

            repair = bundle_copy.observe(session, first_bundle)
            assert repair.desired is True
            assert repair.observed_state == OBSERVED_MISSING
    finally:
        engine.dispose()
