"""NAMES-2: the bag-info field ``Artifact-Class``, the class ``pre-archive-backup``
and the pool ``backup-tape`` beside a frozen ``seg-tape``, each on an operator's route."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest
from click.testing import CliRunner
from sqlalchemy import select

from sutradhara.catalog.models import ArtifactClassPolicyRecord, IngestItem, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.cli.main import cli
from sutradhara_receive import core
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
