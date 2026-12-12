"""Obligated release, aggregate profile/skipped holds, and witness identity."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from sutradhara import retention
from sutradhara.backend.port import WitnessResult
from sutradhara.catalog.models import (
    Arrangement,
    ArtifactClassPolicyRecord,
    AssetDerivation,
    AssetLocator,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    VerifyReceipt,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine
from sutradhara.catalog.types import (
    ArrangementStatus,
    BackendKind,
    CopyHealth,
    CopySource,
    IngestDisposition,
    IntakeStatus,
    MediaKind,
    RetentionState,
)
from sutradhara.cli.main import cli
from sutradhara.jobs.models import Job, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers import profiles
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, FactSpec
from sutradhara.occurrence import obligated_member_name
from tests.bundle_group_helpers import bundle_kwargs
from tests.test_retention import _add_condition, _add_intake_with_item, _add_pool, _DeleteBackend

# Every seeded delivery's receive started here: 11:30 at the site's default zone and
# 06:00 in UTC, so its date folder is ``DAY`` in both.
START = dt.datetime(2026, 12, 1, 6, 0, tzinfo=dt.UTC)
DAY = "2026-Dec-01"


@pytest.fixture
def engine() -> Iterator[Engine]:
    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    yield engine
    engine.dispose()


def _seed(
    session: Session,
    tmp_path: Path,
    identifier: str = "delivery",
    *,
    obligated: bool = True,
    artifactclass: str = "original",
) -> tuple[Intake, IngestItem]:
    item = _add_intake_with_item(
        session, tmp_path, identifier, artifactclass=artifactclass, data=identifier.encode()
    )
    intake = session.get(Intake, identifier)
    assert intake is not None
    intake.handover_team_root = "/team" if obligated else None
    intake.skipped_count = 0
    intake.receive_started_at = START
    session.flush()
    return intake, item


def _cover(
    session: Session,
    item: IngestItem,
    pool: Any,
    *,
    suffix: str = "",
    name: str | None = None,
    at: dt.datetime | None = None,
) -> Copy:
    identifier = f"bundle-{item.id}-{suffix}"
    member_name = name or obligated_member_name(item.intake_id, item.as_received_path)
    session.add(Bundle(id=identifier, **bundle_kwargs(seed=identifier), status="sealed"))
    session.flush()
    session.add(
        BundleMember(
            bundle_id=identifier,
            logical_asset_hash=item.logical_asset_hash,
            artifactclass=item.artifactclass,
            member_path=member_name,
            size_bytes=item.size_bytes,
            file_sha256=item.logical_asset_hash,
        )
    )
    digest = hashlib.sha256(identifier.encode()).digest()
    locator = {"object": identifier}
    copy = Copy(
        bundle_id=identifier,
        pool_id=pool.id,
        backend_id=pool.backend_id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        integrity_hash=digest,
        last_measured_digest=digest,
        last_measured_at=at or dt.datetime.now(dt.UTC),
        health=CopyHealth.OK,
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    copy.native_locator = {"object": identifier, "copy_id": copy.id}
    session.add(
        AssetLocator(
            logical_asset_hash=item.logical_asset_hash,
            pool_id=pool.id,
            copy_id=copy.id,
            bundle_id=identifier,
            native_locator=locator,
            member_path=member_name,
            representation="raw-bytes",
        )
    )
    session.add(
        VerifyReceipt(
            copy_id=copy.id,
            backend_id=pool.backend_id,
            expected_digest=digest,
            measured_digest=digest,
            backend_ok=True,
            source="fanout",
            execution_id=identifier,
            producer_process="test",
            at=at or dt.datetime.now(dt.UTC),
        )
    )
    session.flush()
    return copy


def _witnesses(
    monkeypatch: pytest.MonkeyPatch, *, confirmed: bool = True, backend_id: int | None = None
) -> list[int]:
    calls: list[int] = []

    class Witness(_DeleteBackend):
        def witness_copy(self, locator: dict[str, Any], *, expected_hash: bytes) -> WitnessResult:
            calls.append(locator["copy_id"])
            return WitnessResult(confirmed)

    monkeypatch.setattr(
        retention.factory,
        "backend_declares_retention_witness",
        lambda row: backend_id is None or row.id == backend_id,
    )
    monkeypatch.setattr(retention.factory, "backend_from_row", lambda row: Witness())
    return calls


def _profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "gate-test"),
        (
            DerivationEntry("transcode", MediaKind.VIDEO, (FactSpec("preview-v1", "index"),), None),
            DerivationEntry("index", MediaKind.VIDEO, (FactSpec("index-v1", "index"),), None),
        ),
    )


def _profile_holds(session: Session, intake: Intake) -> list[str]:
    return [
        h for h in retention.retention_status(session, intake).holds if h.startswith("derivation:")
    ]


def test_obligated_profile_holds_with_clock(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _profile(monkeypatch)
    _witnesses(monkeypatch)
    t0 = dt.datetime(2026, 11, 20, tzinfo=dt.UTC)
    monkeypatch.setattr(retention, "_utcnow", lambda: t0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        intake.requested_profile = "gate-test"
        session.flush()
        assert _profile_holds(session, intake) == [
            "derivation:index:missing-condition:1",
            "derivation:transcode:missing-condition:1",
        ]
        _cover(session, item, pool, at=t0)
        for kind in ("index", "transcode"):
            _add_condition(session, make_target_key(item.id, kind), "open")
        assert _profile_holds(session, intake) == [
            "derivation:index:open:1",
            "derivation:transcode:open:1",
        ]
        conditions = list(session.scalars(select(ReconciliationCondition)))
        for condition in conditions:
            condition.condition = "blocked"
        session.flush()
        assert _profile_holds(session, intake) == ["derivation:index:blocked:1"]
        for condition in conditions:
            if condition.target_key.endswith(":transcode"):
                condition.condition = "open"
        session.flush()
        monkeypatch.setattr(retention, "_utcnow", lambda: t0 + dt.timedelta(hours=24))
        assert _profile_holds(session, intake) == ["derivation:index:blocked:1"], "after deadline"
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="original",
                ruleset="keep-all",
                expect="messy",
                target_bytes=1000,
                max_age_seconds=3600,
                restore_preference=[],
                min_copies=1,
                min_impl_families=1,
            )
        )
        item.disposition = IngestDisposition.KNOWN_DURABLE
        session.flush()
        assert _profile_holds(session, intake) == []
        twin, twin_item = _seed(session, tmp_path, "legacy", obligated=False)
        twin.requested_profile = "gate-test"
        session.flush()
        assert _profile_holds(session, twin) == [
            f"derivation:derivation:{twin_item.id}:transcode:missing-condition",
            f"derivation:derivation:{twin_item.id}:index:missing-condition",
        ]


def test_preview_running(engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _witnesses(monkeypatch)
    t0 = dt.datetime(2026, 11, 20, tzinfo=dt.UTC)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        _cover(session, item, pool, at=t0)
        job = Job(
            kind="transcode",
            status=JobStatus.RUNNING,
            recon_domain="derivation",
            recon_target_key=make_target_key(item.id, "transcode"),
        )
        session.add(job)
        session.flush()
        for hours in (1, 25):
            monkeypatch.setattr(
                retention, "_utcnow", lambda hours=hours: t0 + dt.timedelta(hours=hours)
            )
            assert "preview-running:1" in retention.retention_status(session, intake).holds
        job.status = JobStatus.PENDING
        session.flush()
        assert not any(
            h.startswith("preview-running:")
            for h in retention.retention_status(session, intake).holds
        ), "pending"


def test_obligated_release_cli(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sutradhara.cli.retention as retention_cli

    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        _intake, item = _seed(session, tmp_path)
        covering = _cover(session, item, pool)
        other = _cover(
            session, item, pool, suffix="other", name=obligated_member_name("another", "clip.mov")
        )
        legacy_pool = _add_pool(session, artifactclass="legacy", pool_id="legacy")
        _legacy, legacy_item = _seed(
            session, tmp_path, "legacy", obligated=False, artifactclass="legacy"
        )
        _cover(session, legacy_item, legacy_pool)
        covered_id, other_id, backend_id = covering.id, other.id, pool.backend_id
        session.commit()
    calls = _witnesses(monkeypatch, backend_id=backend_id)
    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    result = CliRunner().invoke(cli, ["retention", "run", "--json"])
    assert result.exit_code == 0, result.output
    assert calls == [covered_id]
    assert other_id not in calls
    with Session(engine) as session:
        assert session.get(Intake, "delivery").retention_state == RetentionState.RELEASED
        assert session.get(Intake, "legacy").retention_state == RetentionState.RELEASED
        row = session.get(Intake, "delivery")
        status = retention.retention_status(session, row)
        assert status.assets == ()
        assert not any(h.startswith("asset:") for h in status.holds)
        candidate = retention._batch_candidate(
            session, status, release_condition=retention._release_condition(session, status)
        )
        assert candidate.evidence == (f"pool:a:copy:{covered_id}",)
        assert candidate.release_condition == "verified:a"
        row.retention_state = RetentionState.HELD
        session.commit()
    _witnesses(monkeypatch, confirmed=False, backend_id=backend_id)
    with Session(engine) as session:
        status = retention.retention_status(session, "delivery")
        assert status.holds == ("rem-unconfirmed",)
        assert not retention.run_retention(session, "delivery", actor="test").released
        assert session.get(Intake, "delivery").retention_state == RetentionState.HELD


def test_hold_order(engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _profile(monkeypatch)
    with Session(engine) as session:
        intake, item = _seed(session, tmp_path)
        intake.skipped_count = None
        intake.status = IntakeStatus.QUARANTINED
        intake.requested_profile = "gate-test"
        session.add(
            Arrangement(
                id=99,
                intake_id=intake.intake_id,
                label="arr",
                artifactclass="original",
                status=ArrangementStatus.DRAFT,
            )
        )
        session.add(
            Job(
                kind="transcode",
                status=JobStatus.RUNNING,
                recon_domain="derivation",
                recon_target_key=make_target_key(item.id, "transcode"),
            )
        )
        session.flush()
        status = retention.retention_status(session, intake)
        assert status.holds == (
            "occurrence-not-on-tape:1",
            "policy-missing",
            "intake-status:quarantined",
            "skipped-unknown",
            "arrangement:99:draft",
            "preview-running:1",
        )
        assert status.assets == ()


def test_skipped_and_accept_cli(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sutradhara.cli.retention as retention_cli
    from sutradhara.catalog.models import RetentionEvent

    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    runner = CliRunner()
    args = ["retention", "handover", "accept-skipped", "delivery", "--reason", "r"]
    with Session(engine) as session:
        intake, _ = _seed(session, tmp_path)
        intake.skipped_count = None
        session.commit()
        assert "skipped-unknown" in retention.retention_status(session, intake).holds
    result = runner.invoke(cli, args)
    assert result.exit_code == 1, result.output
    with Session(engine) as session:
        intake = session.get(Intake, "delivery")
        assert intake.skipped_count is None
        intake.skipped_count = 3
        session.commit()
        assert "skipped-entries:3" in retention.retention_status(session, intake).holds
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert result.output.strip() == "delivery: accepted"
    with Session(engine) as session:
        events = list(
            session.scalars(
                select(RetentionEvent).where(RetentionEvent.action == "skipped_entries_accepted")
            )
        )
        assert len(events) == 1
        assert events[0].detail == {"skipped_count": 3, "reason": "r"}
        assert "skipped-entries:3" not in retention.retention_status(session, "delivery").holds, (
            "hold gone"
        )
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    with Session(engine) as session:
        events = list(
            session.scalars(
                select(RetentionEvent).where(RetentionEvent.action == "skipped_entries_accepted")
            )
        )
        assert len(events) == 1, "one acceptance event"
        assert events[0].operation_id == "accept-skipped:delivery"
        assert session.get(Intake, "delivery").skipped_count == 3
    assert result.output.strip() == "delivery: already-accepted"
    assert runner.invoke(cli, [*args[:-1], "   "]).exit_code == 1
    with Session(engine) as session:
        legacy, _ = _seed(session, tmp_path, "legacy", obligated=False)
        legacy.skipped_count = 3
        _seed(session, tmp_path, "zero")
        session.commit()
    for identifier in ("legacy", "zero"):
        assert (
            runner.invoke(
                cli, ["retention", "handover", "accept-skipped", identifier, "--reason", "r"]
            ).exit_code
            == 1
        )
    help_result = runner.invoke(cli, ["retention", "handover", "--help"])
    assert help_result.exit_code == 0
    commands = help_result.output.split("Commands:")[1]
    assert "accept-skipped" in commands
    assert "run" in commands
    assert "resolve" in commands
    with Session(engine) as session:
        for actor, reason in ((" ", "r"), ("ops", " ")):
            with pytest.raises(ValueError, match="non-blank"):
                retention.accept_skipped_entries(session, "delivery", actor=actor, reason=reason)
        row = session.get(Intake, "delivery")
        row.retention_state = RetentionState.HANDED_OVER
        session.flush()
        assert not retention.accept_skipped_entries(session, row, actor="ops", reason="r")
        zero = session.get(Intake, "zero")
        zero.skipped_count = 1
        zero.staging_tombstoned_at = dt.datetime.now(dt.UTC)
        zero.staging_tombstone_path = str(tmp_path / "tombstone")
        zero.staging_deleted_at = dt.datetime.now(dt.UTC)
        for state in (
            RetentionState.HANDED_OVER,
            RetentionState.HANDOVER_UNRESOLVED,
            RetentionState.ABANDONED,
            RetentionState.TOMBSTONED,
            RetentionState.PURGED,
        ):
            zero.retention_state = state
            with pytest.raises(retention.RetentionError, match="state"):
                retention.accept_skipped_entries(session, zero, actor="ops", reason="r")
        zero.retention_state = RetentionState.RELEASED
        assert retention.accept_skipped_entries(session, zero, actor="ops", reason="r")


@pytest.mark.parametrize("handover_only", [True, False])
def test_release_filter(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, handover_only: bool
) -> None:
    _witnesses(monkeypatch)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        for name, obligated in (("delivery", True), ("legacy", False)):
            _, item = _seed(session, tmp_path, name, obligated=obligated)
            _cover(session, item, pool)
        session.commit()
        if handover_only:
            result = retention.run_retention_batch(
                session, actor="ops", handover_only=True, intake_id="legacy"
            )
            assert result.candidate_count == 0
        result = retention.run_retention_batch(session, actor="ops", handover_only=handover_only)
        assert result.candidate_count == (1 if handover_only else 2)
        assert session.get(Intake, "delivery").retention_state == RetentionState.RELEASED
        assert session.get(Intake, "legacy").retention_state == (
            RetentionState.HELD if handover_only else RetentionState.RELEASED
        )


@pytest.mark.parametrize("count", [True, False, 0, -1, "3", None])
def test_acceptance_validator_rejects_invalid_counts(count: object) -> None:
    with pytest.raises(ValueError, match="positive integer"):
        retention._validate_event_detail(
            "skipped_entries_accepted", {"skipped_count": count, "reason": "r"}
        )


@pytest.mark.parametrize("reason", [None, 1, "", " \t"])
def test_acceptance_validator_rejects_invalid_reasons(reason: object) -> None:
    with pytest.raises(ValueError, match="non-blank string"):
        retention._validate_event_detail(
            "skipped_entries_accepted", {"skipped_count": 3, "reason": reason}
        )


def test_covering_pool_reasons_are_bare_and_ordered(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _witnesses(monkeypatch, confirmed=False)
    with Session(engine) as session:
        a = _add_pool(
            session,
            artifactclass="original",
            pool_id="a",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        b = _add_pool(
            session,
            artifactclass="original",
            pool_id="b",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        intake, item = _seed(session, tmp_path)
        _cover(session, item, a)
        copy_b = _cover(session, item, b, suffix="b")
        copy_b.native_locator = {**copy_b.native_locator, "tape_uuid": "tape-b"}
        session.flush()
        status = retention.retention_status(session, intake)
        assert status.holds == ("rem-unconfirmed", "missing-media-id", "offsite-unconfirmed")
        assert status.assets == ()
        _witnesses(monkeypatch)
        retention.confirm_offsite(session, media_id="tape:tape-b", confirmed_by="ops")
        status = retention.retention_status(session, intake)
        assert status.holds == ("missing-media-id",)


def test_in_lock_reload_sees_a_concurrent_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2-1: the gate inside the write lock re-reads the intake row.

    The CLI's own session keeps loaded rows across commits
    (``expire_on_commit=False``), so the reload after ``BEGIN IMMEDIATE`` has
    to ask the database. The catalogue is file-backed: a second session is
    then a second connection, which the in-memory fixture cannot give.
    """
    import sutradhara.cli.retention as retention_cli

    file_engine = make_engine(f"sqlite:///{tmp_path}/catalog.db")
    create_all(file_engine)
    try:
        with Session(file_engine) as session:
            pool = _add_pool(session, artifactclass="original", pool_id="a")
            _intake, item = _seed(session, tmp_path)
            _cover(session, item, pool)
            session.commit()
        _witnesses(monkeypatch)
        monkeypatch.setattr(retention_cli, "make_engine", lambda: file_engine)
        monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
        begin_immediate = retention._begin_immediate
        writes: list[int] = []

        def second_writer_then_lock(session: Session) -> None:
            if not writes:
                # After the pre-lock commit and before the lock is taken,
                # another writer records skipped entries on this intake.
                with Session(file_engine) as other:
                    row = other.get(Intake, "delivery")
                    assert row is not None
                    row.skipped_count = 7
                    other.commit()
                writes.append(7)
            begin_immediate(session)

        monkeypatch.setattr(retention, "_begin_immediate", second_writer_then_lock)
        result = CliRunner().invoke(cli, ["retention", "run", "--intake", "delivery", "--json"])
        assert writes == [7]
        assert result.exit_code == 2, result.output
        batch = json.loads(result.output)
        # The pre-pass ran before the second writer, so it still saw a candidate.
        assert batch["candidate_count"] == 1
        assert batch["holds"] == []
        assert batch["results"][0]["released"] is False
        assert batch["results"][0]["reason"] == "skipped-entries:7"
        with Session(file_engine) as session:
            row = session.get(Intake, "delivery")
            assert row is not None
            assert row.skipped_count == 7
            assert row.retention_state == RetentionState.HELD
            assert "skipped-entries:7" in retention.retention_status(session, row).holds
    finally:
        file_engine.dispose()


@pytest.mark.parametrize("entry", ["direct", "batch"])
def test_derived_only_obligated_intake_is_empty(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """FR2-2: coverage counts originals, so an intake of derived items is empty."""
    import sutradhara.cli.retention as retention_cli

    _witnesses(monkeypatch)
    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    with Session(engine) as session:
        _add_pool(session, artifactclass="original", pool_id="a")
        _source_intake, source = _seed(session, tmp_path, "source", obligated=False)
        _intake, derived = _seed(session, tmp_path)
        session.add(
            AssetDerivation(derived_item_id=derived.id, source_item_id=source.id, kind="preview")
        )
        session.commit()
    if entry == "direct":
        with Session(engine) as session:
            run = retention.run_retention(session, "delivery", actor="test")
            assert not run.released
            assert run.reason == "intake-empty"
    else:
        result = CliRunner().invoke(cli, ["retention", "run", "--intake", "delivery", "--json"])
        assert result.exit_code == 2, result.output
        batch = json.loads(result.output)
        assert batch["candidate_count"] == 0
        assert batch["holds"] == [{"intake_id": "delivery", "reasons": ["intake-empty"]}]
        assert batch["results"] == []
    with Session(engine) as session:
        status = retention.retention_status(session, "delivery")
        assert status.holds == ("intake-empty",)
        assert not status.releasable
        assert status.retention_state == RetentionState.HELD


def test_covering_copy_without_a_witness_answer_holds(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2-3: an absent answer for a witnessed covering copy is not consent."""
    _witnesses(monkeypatch)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        _cover(session, item, pool)
        session.commit()
        status = retention._local_gate_status(session, intake, {}, require_held=True)
        assert status.holds == ("rem-unconfirmed",)
        run = retention.run_retention(session, "delivery", actor="test", _witness_answers={})
        assert not run.released
        assert run.reason == "rem-unconfirmed"
        row = session.get(Intake, "delivery")
        assert row is not None
        assert row.retention_state == RetentionState.HELD


def test_skipped_acceptance_is_bound_to_its_own_intake(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2-3: accepting one delivery's skipped entries accepts no other's."""
    import sutradhara.cli.retention as retention_cli

    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    with Session(engine) as session:
        for identifier, skipped in (("first", 3), ("second", 5)):
            intake, _ = _seed(session, tmp_path, identifier)
            intake.skipped_count = skipped
        session.commit()
    result = CliRunner().invoke(
        cli, ["retention", "handover", "accept-skipped", "first", "--reason", "r"]
    )
    assert result.exit_code == 0, result.output
    assert result.output.strip() == "first: accepted"
    with Session(engine) as session:
        assert "skipped-entries:5" in retention.retention_status(session, "second").holds


_HANDOVER_PATHS = {"source_path": "/held/delivery/data", "destination_path": "/team/delivery"}


@pytest.mark.parametrize(
    ("action", "detail"),
    [
        ("handover_attempted", {**_HANDOVER_PATHS, "source_inode": 0, "source_created": None}),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "source_inode": 2**63, "source_created": 2**64 - 2},
        ),
        *[
            ("staging_handed_over", {**_HANDOVER_PATHS, "outcome": outcome})
            for outcome in ("moved", "recovered", "moved-by-team")
        ],
        ("handover_unresolved", dict(_HANDOVER_PATHS)),
        ("handover_resolved", {"resolution": "moved-by-team", "reason": "the team moved it"}),
    ],
)
def test_handover_event_details_are_accepted(action: str, detail: dict[str, object]) -> None:
    retention._validate_event_detail(action, detail)


@pytest.mark.parametrize(
    ("action", "detail", "message"),
    [
        ("handover_attempted", dict(_HANDOVER_PATHS), "missing=.*source_inode"),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "source_created": None, "source_inode": 1, "at": 1},
            "unknown=.*at",
        ),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "source_created": None, "source_inode": True},
            "source_inode",
        ),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "source_created": None, "source_inode": -1},
            "source_inode",
        ),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "source_created": None, "source_inode": "7"},
            "source_inode",
        ),
        (
            "handover_attempted",
            {
                **_HANDOVER_PATHS,
                "source_path": "held/data",
                "source_created": None,
                "source_inode": 1,
            },
            "source_path",
        ),
        (
            "handover_attempted",
            {**_HANDOVER_PATHS, "destination_path": "", "source_created": None, "source_inode": 1},
            "destination_path",
        ),
        (
            "staging_handed_over",
            {**_HANDOVER_PATHS, "source_path": None, "outcome": "moved"},
            "source_path",
        ),
        ("staging_handed_over", {**_HANDOVER_PATHS, "outcome": "copied"}, "outcome"),
        ("staging_handed_over", dict(_HANDOVER_PATHS), "missing=.*outcome"),
        (
            "handover_unresolved",
            {"source_path": "/held/data", "destination_path": "team/delivery"},
            "destination_path",
        ),
        ("handover_unresolved", {**_HANDOVER_PATHS, "outcome": "moved"}, "unknown=.*outcome"),
        ("handover_resolved", {"resolution": "moved", "reason": "r"}, "resolution"),
        ("handover_resolved", {"resolution": "moved-by-team", "reason": " \t"}, "non-blank"),
        ("handover_resolved", {"resolution": "moved-by-team", "reason": None}, "non-blank"),
        ("handover_resolved", {"resolution": "moved-by-team"}, "missing=.*reason"),
    ],
)
def test_handover_event_details_are_refused(
    action: str, detail: dict[str, object], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        retention._validate_event_detail(action, detail)


def test_hold_order_of_the_last_groups(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T11: arrangement, then preview-running, then the profile holds."""
    _profile(monkeypatch)
    with Session(engine) as session:
        _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        intake.requested_profile = "gate-test"
        session.add(
            Arrangement(
                id=99,
                intake_id=intake.intake_id,
                label="arr",
                artifactclass="original",
                status=ArrangementStatus.DRAFT,
            )
        )
        session.add(
            Job(
                kind="transcode",
                status=JobStatus.RUNNING,
                recon_domain="derivation",
                recon_target_key=make_target_key(item.id, "transcode"),
            )
        )
        session.flush()
        assert intake.status == IntakeStatus.REGISTERED
        status = retention.retention_status(session, intake)
        assert status.holds[-4:] == (
            "arrangement:99:draft",
            "preview-running:1",
            "derivation:index:missing-condition:1",
            "derivation:transcode:missing-condition:1",
        )
        assert status.holds == ("occurrence-not-on-tape:1", *status.holds[-4:])


def test_offsite_confirmation_is_the_release_condition(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G12: an obligated delivery releases on its covering copy's offsite confirmation."""
    _witnesses(monkeypatch)
    with Session(engine) as session:
        pool = _add_pool(
            session,
            artifactclass="original",
            pool_id="a",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        _intake, item = _seed(session, tmp_path)
        measured = dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
        copy = _cover(session, item, pool, at=measured)
        copy.native_locator = {**copy.native_locator, "tape_uuid": "tape-a"}
        session.commit()
        waiting = retention.run_retention_batch(session, actor="ops", handover_only=True)
        assert waiting.candidates == ()
        assert waiting.holds == (retention.BatchHold("delivery", ("offsite-unconfirmed",)),)
        retention.confirm_offsite(session, media_id="tape:tape-a", confirmed_by="ops")
        session.commit()
        result = retention.run_retention_batch(session, actor="ops", handover_only=True)
        assert [c.release_condition for c in result.candidates] == ["offsite-confirmed:tape:tape-a"]
        assert [r.released for r in result.results] == [True]
        assert session.get(Intake, "delivery").retention_state == RetentionState.RELEASED
