"""Registration requires an applied policy before admitting or quarantining a bag."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine

from sutradhara.artifactclass_policy import ArtifactClassPolicyError
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import IntakeStatus
from sutradhara.cli.main import cli
from sutradhara.intake import register_intake
from sutradhara.intake_watch import TERMINAL_MARKERS, WatchEvent, process_landing_once
from sutradhara.verification_progress import read_verification_progress
from sutradhara_receive import ReceiveResult, receive_source
from tests.policy_helpers import seed_policy_rows

ARTIFACTCLASS = "policy-guard-test"
PAYLOAD = b"original video payload"


@pytest.fixture
def engine() -> Iterator[Engine]:
    """Use a separate catalog with no policy rows for each test."""
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    try:
        yield eng
    finally:
        eng.dispose()


@pytest.fixture
def bag(tmp_path: Path) -> ReceiveResult:
    """Receive a valid bag under a class that has no applied policy."""
    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(PAYLOAD)
    return receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="tester",
        artifactclass=ARTIFACTCLASS,
    )


def _watch(bag: ReceiveResult, engine: Engine, tmp_path: Path) -> list[WatchEvent]:
    """Process the received folder once without a settle delay or filesystem lock."""
    return process_landing_once(
        bag.intake_dir.parent,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )


def _delete_policy(engine: Engine) -> None:
    """Model a historical row whose policy is absent without changing production APIs."""
    with session_scope(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, ARTIFACTCLASS)
        assert policy is not None
        session.delete(policy)


def test_command_refuses_missing_policy_then_registers_after_apply(
    bag: ReceiveResult, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T1: the CLI refuses without rows or receipts and succeeds once policy exists."""
    db_url = f"sqlite:///{tmp_path / 'catalog.db'}"
    monkeypatch.setenv("SUTRADHARA_DB_URL", db_url)
    runner = CliRunner()
    initialized = runner.invoke(cli, ["db", "init"])
    assert initialized.exit_code == 0, initialized.output
    command = ["intake", "register", bag.intake_id, "--landing-root", str(bag.intake_dir.parent)]

    refused = runner.invoke(cli, command)
    assert refused.exit_code == 2, refused.output
    assert f"artifactclass '{ARTIFACTCLASS}' has no applied policy" in refused.output
    eng = make_engine(db_url)
    try:
        with session_scope(eng) as session:
            assert session.get(Intake, bag.intake_id) is None
        assert not (bag.intake_dir / "intake.verified.json").exists()
        assert not (bag.intake_dir / "intake.quarantined.json").exists()

        seed_policy_rows(eng, ARTIFACTCLASS)
        accepted = runner.invoke(cli, command)
        assert accepted.exit_code == 0, accepted.output
    finally:
        eng.dispose()


def test_watcher_retries_missing_policy_until_applied(
    bag: ReceiveResult, engine: Engine, tmp_path: Path
) -> None:
    """T2: each refused pass records failure without a terminal marker or intake row."""
    for _ in range(2):
        events = _watch(bag, engine, tmp_path)
        assert len(events) == 1
        event = events[0]
        assert event.event == "intake-error"
        assert event.reason == "ArtifactClassPolicyError"
        assert event.error == f"artifactclass '{ARTIFACTCLASS}' has no applied policy"
        with session_scope(engine) as session:
            assert session.get(Intake, bag.intake_id) is None
        assert all(not (bag.intake_dir / marker).exists() for marker in TERMINAL_MARKERS)
        progress = read_verification_progress(bag.intake_dir)
        assert progress is not None
        assert progress.state == "failed"

    seed_policy_rows(engine, ARTIFACTCLASS)
    events = _watch(bag, engine, tmp_path)
    assert len(events) == 1
    assert events[0].event == "intake-registered"


def test_registered_row_skips_policy_lookup(
    bag: ReceiveResult, engine: Engine, tmp_path: Path
) -> None:
    """T3: watcher re-registration keeps the registered shortcut without a policy row."""
    seed_policy_rows(engine, ARTIFACTCLASS)
    with session_scope(engine) as session:
        initial = register_intake(session, bag.intake_dir, cache_root=tmp_path / "cache")
        assert initial.status == "registered"
    _delete_policy(engine)

    # Direct registration leaves receipt publication to its caller, so the watcher
    # reaches register_intake again and exposes its returned status and reason.
    events = _watch(bag, engine, tmp_path)
    assert len(events) == 1
    assert events[0].status == "registered"
    assert events[0].reason == "already-registered"


def test_quarantined_row_cannot_promote_without_policy(
    bag: ReceiveResult, engine: Engine, tmp_path: Path
) -> None:
    """T4: repairing a quarantined bag cannot bypass the applied-policy requirement."""
    seed_policy_rows(engine, ARTIFACTCLASS)
    clip = bag.intake_dir / "data" / "clip.mov"
    clip.write_bytes(b"damaged")
    with session_scope(engine) as session:
        initial = register_intake(session, bag.intake_dir, cache_root=tmp_path / "cache")
        assert initial.status == "quarantined"
    _delete_policy(engine)
    clip.write_bytes(PAYLOAD)

    with (
        pytest.raises(ArtifactClassPolicyError, match=ARTIFACTCLASS),
        session_scope(engine) as session,
    ):
        register_intake(session, bag.intake_dir, cache_root=tmp_path / "cache")
    with session_scope(engine) as session:
        row = session.get(Intake, bag.intake_id)
        assert row is not None
        assert row.status == IntakeStatus.QUARANTINED


def test_invalid_bag_without_policy_is_refused_before_quarantine(
    bag: ReceiveResult, engine: Engine, tmp_path: Path
) -> None:
    """T5: even an invalid bag needs a policy before a quarantine row can be written."""
    (bag.intake_dir / "data" / "clip.mov").write_bytes(b"damaged")
    with (
        pytest.raises(ArtifactClassPolicyError, match=ARTIFACTCLASS),
        session_scope(engine) as session,
    ):
        register_intake(session, bag.intake_dir, cache_root=tmp_path / "cache")
    with session_scope(engine) as session:
        assert session.get(Intake, bag.intake_id) is None
