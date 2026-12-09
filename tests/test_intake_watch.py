"""`sutra intake watch` core tests."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine

from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import create_all, make_engine, make_session_factory, session_scope
from sutradhara.catalog.types import IntakeStatus
from sutradhara.intake import register_intake
from sutradhara.intake_watch import process_landing_once
from sutradhara.verification_progress import read_verification_progress
from sutradhara_receive import receive_source
from tests.policy_helpers import seed_policy_rows
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    seed_policy_rows(eng, "video-master", "pre-archive-backup", "plain")
    yield eng
    eng.dispose()


def test_watch_once_registers_completed_receive(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    result = _receive_fixture(tmp_path, landing, "source")

    events = process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )

    assert [event.event for event in events] == ["intake-registered"]
    assert (result.intake_dir / "intake.verified.json").is_file()
    progress = read_verification_progress(result.intake_dir)
    assert progress is not None
    assert progress.state == "completed"
    assert progress.bytes_verified == progress.bytes_total == 5
    with session_scope(engine) as session:
        intake = session.get(Intake, result.intake_id)
        assert intake is not None
        assert intake.status == IntakeStatus.REGISTERED


def test_watch_skips_active_receive_even_with_stale_sentinel(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    result = _receive_fixture(tmp_path, landing, "source")
    (result.intake_dir / ".receiving.json").write_text("{}", encoding="utf-8")

    events = process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )

    assert events[0].event == "intake-skipped"
    assert events[0].reason == "active-receive"
    assert not (result.intake_dir / "intake.verified.json").exists()
    with session_scope(engine) as session:
        assert session.get(Intake, result.intake_id) is None


def test_watch_commit_failure_leaves_no_terminal_marker(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    result = _receive_fixture(tmp_path, landing, "source")
    factory = make_session_factory(engine)

    def failing_factory() -> Any:
        return _CommitFailingSession(factory())

    events = process_landing_once(
        landing,
        session_factory=failing_factory,
        settle_seconds=0,
        stable_polls=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )

    assert events[0].event == "intake-error"
    assert events[0].reason == "RuntimeError"
    assert not (result.intake_dir / "intake.verified.json").exists()
    assert not (result.intake_dir / "intake.quarantined.json").exists()
    with session_scope(engine) as session:
        assert session.get(Intake, result.intake_id) is None


def test_watch_transient_extra_payload_file_keeps_candidate_unstable(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    result = _receive_fixture(tmp_path, landing, "source")
    extra = result.intake_dir / "data" / "extra.mov"
    extra.write_bytes(b"transient")

    def remove_extra(_seconds: float) -> None:
        extra.unlink()

    events = process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=2,
        validation_attempts=2,
        cache_root=tmp_path / "cache",
        sleep=remove_extra,
        use_lock=False,
    )

    assert events[0].event == "intake-skipped"
    assert events[0].reason == "not-stable"
    assert not (result.intake_dir / "intake.quarantined.json").exists()
    with session_scope(engine) as session:
        assert session.get(Intake, result.intake_id) is None


def test_watch_discrepancy_does_not_block_next_candidate(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    first = _receive_fixture(tmp_path, landing, "a-source", payload=b"first")
    second = _receive_fixture(tmp_path, landing, "b-source", payload=b"second")
    with session_scope(engine) as session:
        register_intake(session, first.intake_dir, cache_root=tmp_path / "cache")
    payload_path = first.intake_dir / "data" / "clip.mov"
    payload_path.write_bytes(b"tampered")
    digest = hashlib.sha256(b"first").hexdigest()
    assert digest in (first.intake_dir / "manifest-sha256.txt").read_text(encoding="utf-8")

    events = process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )

    assert {event.event for event in events} == {"intake-discrepancy", "intake-registered"}
    assert (first.intake_dir / "intake.discrepancy.json").is_file()
    assert (second.intake_dir / "intake.verified.json").is_file()


class _CommitFailingSession:
    def __init__(self, session: Any) -> None:
        self._session = session

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)

    def commit(self) -> None:
        raise RuntimeError("simulated commit failure")

    def rollback(self) -> None:
        self._session.rollback()

    def close(self) -> None:
        self._session.close()


def _receive_fixture(
    tmp_path: Path,
    landing: Path,
    source_name: str,
    *,
    payload: bytes = b"video",
) -> Any:
    source = tmp_path / source_name
    source.mkdir()
    (source / "clip.mov").write_bytes(payload)
    return receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    )


@pytest.fixture
def c1_committed_bag(tmp_path, monkeypatch):
    """A migrated catalog and an authorized, servicer-committed nested payload."""
    from types import SimpleNamespace

    from sutradhara._proto import intake_pb2
    from sutradhara.grpc import store
    from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
    from tests.test_grpc_servicer import _authorize_receive_intent, _c1_upload, _FakeContext
    from tests.test_pools import _c1_migrate_catalog

    engine = _c1_migrate_catalog(tmp_path, monkeypatch)
    seed_policy_rows(engine, "video-master", "pre-archive-backup", "plain")
    fingerprint = "AA" * 32
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session, device_id="mac-1", cert_fingerprint=fingerprint, operator="ada"
        )
    _authorize_receive_intent(engine, key="c1-watch", device_id="mac-1")
    landing = tmp_path / "landing"
    service = IntakeServicer(
        GrpcIntakeConfig(engine=engine, landing_root=landing, validate_artifactclass=False)
    )
    context = _FakeContext("mac-1", fingerprint)
    started = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="c1-watch",
            source_plan_digest="a" * 64,
            artifactclass="pre-archive-backup",
            source_kind="card",
        ),
        context,
    )
    request = intake_pb2.CommitIntakeRequest(
        intake_id=started.intake_id,
        receive_facts=intake_pb2.ReceiveFacts(canonicalization_version="receive-bagit-path-v2"),
    )
    _c1_upload(service, context, request, "nested/clip.mov")
    assert service.CommitIntake(request, context).status == "verifying"
    yield SimpleNamespace(
        engine=engine,
        landing=landing,
        intake_id=started.intake_id,
        root=landing / started.intake_id,
        cache=tmp_path / "cache",
    )
    engine.dispose()


def _c1_watch_command(bag, *, prepare=False):
    command = [
        "intake",
        "watch",
        "--once",
        "--landing-root",
        str(bag.landing),
        "--cache-root",
        str(bag.cache),
        "--settle-seconds",
        "0",
        "--stable-polls",
        "1",
        "--validation-attempts",
        "1",
        "--json-lines",
        "--cloud-backend",
        "none",
    ]
    if prepare:
        command += ["--prepare", "pab-c1-test"]
    return command


@pytest.mark.parametrize(
    "fault",
    [
        "inspect",
        "register",
        "probe",
        "enumeration-open",
        "enumeration-advance",
        "enumeration-entry-type",
    ],
)
def test_c1_watch_share_faults_leave_no_verdict(c1_committed_bag, monkeypatch, fault):
    """One-shot share faults leave no verdict, failed intent, or failed progress, then retry."""
    import errno
    import json

    from click.testing import CliRunner
    from sqlalchemy import select

    from sutradhara import intake_watch as watch
    from sutradhara.api import store as api_store
    from sutradhara.cli.main import cli
    from sutradhara.jobs.reconcilers import profiles
    from sutradhara_receive import core
    from tests.test_receive_front_door import _c1_scandir_fault

    bag = c1_committed_bag
    monkeypatch.setitem(profiles.PROFILES, ("pre-archive-backup", "pab-c1-test"), ())
    command = _c1_watch_command(bag, prepare=fault == "register")
    failures = []
    remember = watch._remember_error

    def remember_error(*args, **kwargs):
        failures.append(1)
        return remember(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(watch, "_remember_error", remember_error)
        if fault == "probe":
            patch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(bag.cache / "missing-sentinel")]))
        elif fault.startswith("enumeration-"):
            armed = [False]
            stable = watch._observe_stable

            def observe(*args, **kwargs):
                result = stable(*args, **kwargs)
                armed[0] = result
                return result

            patch.setattr(watch, "_observe_stable", observe)
            patch.setattr(core, "_native", None)
            _c1_scandir_fault(
                patch,
                bag.root / "data" / "nested",
                fault.removeprefix("enumeration-"),
                OSError(errno.EIO, "watch enumeration"),
                enabled=lambda: armed[0],
            )
        else:
            read = core._read_checksum_manifest
            validations = [0]

            def checksum(path, *args, **kwargs):
                if Path(path).name == core.TAGMANIFEST_NAME:
                    validations[0] += 1
                    if validations[0] == 1:
                        raise OSError(errno.EIO, "watch tagmanifest")
                return read(path, *args, **kwargs)

            patch.setattr(core, "_read_checksum_manifest", checksum)
        result = CliRunner().invoke(cli, command)
    assert result.exit_code == 0, result.output
    events = [json.loads(line) for line in result.output.splitlines()]
    assert len(events) == 1
    event = events[0]
    if fault == "probe":
        assert (event["event"], event["reason"]) == ("intake-skipped", "share-unavailable")
    else:
        assert event["reason"] == "share-transient"
        assert event["event"] == "intake-validation-retry"
        assert event["status"] == "retry"
    assert result.exit_code == 0, result.output
    assert failures == []
    with session_scope(bag.engine) as session:
        assert session.get(Intake, bag.intake_id) is None
        assert session.scalars(select(api_store.IdempotencyRecord.status)).one() == "started"
    for marker in ("intake.verified.json", "intake.quarantined.json", "intake.discrepancy.json"):
        assert not (bag.root / marker).exists()
    progress = read_verification_progress(bag.root)
    assert progress is None or progress.state != "failed"
    healthy = CliRunner().invoke(cli, command)
    assert healthy.exit_code == 0, healthy.output
    assert json.loads(healthy.output)["event"] == "intake-registered"


@pytest.mark.parametrize("use_lock", [True, False], ids=["locked", "lockless"])
def test_c1_probe_once_outside_stability_rescans(c1_committed_bag, tmp_path, monkeypatch, use_lock):
    """Both one-shot modes probe once even when stability causes a genuine second scan."""
    import json

    from sutradhara import intake_watch as watch
    from sutradhara.share_probe import probe_share

    bag = c1_committed_bag
    sentinel = tmp_path / "sentinel"
    sentinel.write_bytes(b"ok")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(sentinel)]))
    probes = []
    scans = []
    scan = watch._run_scan

    def probe(paths, timeout_s):
        probes.append((paths, timeout_s))
        return probe_share(paths, timeout_s=timeout_s)

    def scanned(*args, **kwargs):
        events = scan(*args, **kwargs)
        scans.append(events)
        return events

    monkeypatch.setattr(watch, "probe_share", probe, raising=False)
    monkeypatch.setattr(watch, "_run_scan", scanned)
    events = process_landing_once(
        bag.landing,
        engine=bag.engine,
        cache_root=bag.cache,
        settle_seconds=0,
        stable_polls=2,
        sleep=lambda seconds: None,
        use_lock=use_lock,
        cloud_backend_name="none",
    )
    assert len(probes) == 1
    assert probes[0][0] == (str(sentinel),)
    assert len(scans) == 2
    assert scans[0][0].reason == "not-stable"
    assert scans[1][0].event == "intake-registered"
    assert events[0].event == "intake-registered"


def test_c1_watch_loop_recovers_after_unavailable_pass(c1_committed_bag, monkeypatch):
    """A false probe consumes only its own iteration; the next healthy scan registers."""
    from sutradhara import intake_watch as watch

    bag = c1_committed_bag
    order = []
    answers = iter((False, True))
    scan = watch._run_scan

    def probe(*args, **kwargs):
        order.append("probe")
        return next(answers)

    def scanned(*args, **kwargs):
        order.append("scan")
        return scan(*args, **kwargs)

    monkeypatch.setattr(watch, "probe_share", probe, raising=False)
    monkeypatch.setattr(watch, "_run_scan", scanned)
    events = watch.watch_landing(
        bag.landing,
        engine=bag.engine,
        cache_root=bag.cache,
        settle_seconds=0,
        stable_polls=1,
        max_iterations=2,
        sleep=lambda seconds: None,
        cloud_backend_name="none",
    )
    assert (events[1].event, events[1].reason) == ("intake-skipped", "share-unavailable")
    assert order == ["probe", "probe", "scan"]
    assert [event.event for event in events] == [
        "watch-start",
        "intake-skipped",
        "intake-registered",
        "watch-stop",
    ]


@pytest.mark.parametrize("setting", ["malformed", "unset"])
def test_c1_watch_probe_configuration(c1_committed_bag, monkeypatch, setting):
    """Configuration errors escape, while an unset sentinel list preserves legacy scans."""
    bag = c1_committed_bag
    if setting == "malformed":
        monkeypatch.setenv("SUTRA_SHARE_SENTINELS", "[]")
        with pytest.raises(ValueError, match="SUTRA_SHARE_SENTINELS"):
            process_landing_once(
                bag.landing,
                engine=bag.engine,
                cache_root=bag.cache,
                settle_seconds=0,
                stable_polls=1,
                cloud_backend_name="none",
            )
    else:
        monkeypatch.delenv("SUTRA_SHARE_SENTINELS", raising=False)
        events = process_landing_once(
            bag.landing,
            engine=bag.engine,
            cache_root=bag.cache,
            settle_seconds=0,
            stable_polls=1,
            cloud_backend_name="none",
        )
        assert events[0].event == "intake-registered"


@pytest.mark.parametrize(
    "case",
    ["cli", "seeded-skip", "seeded-unknown", "seeded-plain", "replay-count", "replay-obligation"],
)
def test_c1_watch_registers_count_obligation_without_cloud(tmp_path, monkeypatch, case):
    """Migrated CLI registration stores original count/obligation once and suppresses cloud work."""
    import json
    from types import SimpleNamespace

    from click.testing import CliRunner
    from sqlalchemy import select

    from sutradhara.catalog.models import Backend, Pool
    from sutradhara.cli.main import cli
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.reconcilers import profiles
    from sutradhara_receive import read_bag_info, read_manifest_sha256, write_bagit_files
    from tests.test_pools import _c1_migrate_catalog, _c1_policy_text

    engine = _c1_migrate_catalog(tmp_path, monkeypatch)
    seed_policy_rows(engine, "video-master", "pre-archive-backup", "plain")
    runner = CliRunner()
    monkeypatch.setitem(profiles.PROFILES, ("pre-archive-backup", "pab-c1-test"), ())
    landing = tmp_path / "landing"
    cache = tmp_path / "cache"
    try:
        backend = runner.invoke(cli, ["backends", "add", "seg-rem", "--kind", "memory"])
        assert backend.exit_code == 0, backend.output
        if case == "cli":
            pool = runner.invoke(
                cli,
                [
                    "pools",
                    "add",
                    "backup-tape",
                    "--backend",
                    "seg-rem",
                    "--representation",
                    "rem-object-v1",
                ],
            )
            assert pool.exit_code == 0, pool.output
        else:
            with session_scope(engine) as session:
                backend_id = session.scalar(select(Backend.id).where(Backend.name == "seg-rem"))
                session.add(
                    Pool(id="backup-tape", backend_id=backend_id, representation="rem-object-v1")
                )
        policy = tmp_path / "pre-archive-backup.toml"
        policy.write_text(_c1_policy_text())
        applied = runner.invoke(
            cli, ["archive", "artifactclass", "apply", "pre-archive-backup", str(policy)]
        )
        assert applied.exit_code == 0, applied.output
        bags = []
        for kind in ("skip", "unknown", "plain"):
            source = tmp_path / kind
            source.mkdir()
            (source / "clip.mov").write_bytes(kind.encode())
            if kind == "skip":
                (source / "link.mov").symlink_to("clip.mov")
            bag = receive_source(
                source,
                landing=landing,
                source_kind="card",
                operator="ada",
                artifactclass="plain" if kind == "plain" else "pre-archive-backup",
            )
            if kind == "unknown":
                metadata = read_bag_info(bag.intake_dir / "bag-info.txt")
                metadata.pop("Skipped-Count")
                write_bagit_files(
                    bag.intake_dir,
                    entries=read_manifest_sha256(bag.intake_dir / "manifest-sha256.txt"),
                    metadata=metadata,
                )
            bags.append(bag)
        command = _c1_watch_command(SimpleNamespace(landing=landing, cache=cache), prepare=True)
        watched = runner.invoke(cli, command)
        assert watched.exit_code == 0, watched.output
        if case.startswith("replay-"):
            first = bags[0]
            policy.write_text(_c1_policy_text("/srv/changed-team"))
            changed = runner.invoke(
                cli, ["archive", "artifactclass", "apply", "pre-archive-backup", str(policy)]
            )
            assert changed.exit_code == 0, changed.output
            manifest_before = (first.intake_dir / "manifest-sha256.txt").read_bytes()
            metadata = read_bag_info(first.intake_dir / "bag-info.txt")
            metadata["Skipped-Count"] = "7"
            write_bagit_files(
                first.intake_dir,
                entries=read_manifest_sha256(first.intake_dir / "manifest-sha256.txt"),
                metadata=metadata,
            )
            assert (first.intake_dir / "manifest-sha256.txt").read_bytes() == manifest_before
            (first.intake_dir / "intake.verified.json").unlink()
            replay = runner.invoke(cli, command)
            with session_scope(engine) as session:
                row = session.get(Intake, first.intake_id)
                if case == "replay-count":
                    assert row.skipped_count == 1
                else:
                    assert row.handover_team_root == "/srv/seg-team"
            assert replay.exit_code == 0, replay.output
            events = [json.loads(line) for line in replay.output.splitlines()]
            event = next(event for event in events if event.get("intake_id") == first.intake_id)
            assert event["event"] == "intake-already-registered"
        with session_scope(engine) as session:
            rows = [session.get(Intake, bag.intake_id) for bag in bags]
            first_index = {"seeded-unknown": 1, "seeded-plain": 2}.get(case, 0)
            assert rows[first_index].skipped_count == [1, None, 0][first_index]
            assert (
                rows[first_index].handover_team_root
                == ["/srv/seg-team", "/srv/seg-team", None][first_index]
            )
            assert [row.skipped_count for row in rows] == [1, None, 0]
            assert [row.handover_team_root for row in rows] == [
                "/srv/seg-team",
                "/srv/seg-team",
                None,
            ]
            assert all(row.requested_profile == "pab-c1-test" for row in rows)
            assert list(session.scalars(select(Job).where(Job.kind == "cloud-blob"))) == []
    finally:
        engine.dispose()


def _one_read_bag(parent, *, files=3, packaged=False):
    source = parent / "source"
    members = source / "Project.fcpbundle" if packaged else source
    members.mkdir(parents=True)
    for index in range(files):
        (members / f"clip-{index:02}.mov").write_bytes(b"x" * (index + 1))
    return receive_source(
        source,
        landing=parent / "landing",
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    ).intake_dir


def _watch(landing, engine, **kwargs):
    return process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=landing.parent / "cache",
        cloud_backend_name="none",
        use_lock=False,
        **kwargs,
    )


def test_one_read_progress_one_pass_and_throttled(engine, tmp_path, monkeypatch):
    import time
    from itertools import count
    from types import SimpleNamespace

    from sutradhara import intake_watch as watch

    writes = []
    write = watch.write_verification_progress

    def record(path, **kwargs):
        writes.append((kwargs["state"], kwargs["bytes_verified"], kwargs["bytes_total"]))
        return write(path, **kwargs)

    monkeypatch.setattr(watch, "write_verification_progress", record)
    for name, clock in [("fixed", lambda: 0.0), ("advancing", count(0.0, 1.0).__next__)]:
        root = _one_read_bag(tmp_path / name, files=20)
        total = sum(path.stat().st_size for path in (root / "data").iterdir())
        monkeypatch.setattr(
            watch,
            "time",
            SimpleNamespace(
                monotonic=clock,
                time=time.time,
                sleep=time.sleep,
            ),
        )
        writes.clear()
        events = _watch(root.parent, engine)
        running = [entry for entry in writes if entry[0] == "running"]
        if name == "fixed":
            assert len(running) == 1
        else:
            assert len(running) > 1
        assert writes == [*running, ("completed", total, total)]
        assert [event.event for event in events] == ["intake-registered"]


def test_one_read_progress_errors_never_fail_the_watcher(engine, tmp_path, monkeypatch):
    import errno

    from sutradhara import intake_watch as watch

    root = _one_read_bag(tmp_path)

    def deny(*args, **kwargs):
        raise OSError(errno.EACCES, "progress write denied")

    monkeypatch.setattr(watch, "write_verification_progress", deny)
    events = _watch(root.parent, engine)
    assert [event.event for event in events] == ["intake-registered"]
    assert (root / "intake.verified.json").is_file()
    with session_scope(engine) as session:
        assert session.get(Intake, root.name).status == IntakeStatus.REGISTERED


@pytest.mark.parametrize("route", ["watcher", "cli"])
def test_one_read_inode_stored_signed(engine, tmp_path, monkeypatch, route):
    from dataclasses import replace

    from sqlalchemy import select

    from sutradhara import intake
    from sutradhara.catalog.models import IngestItem

    root = _one_read_bag(tmp_path)
    validate = intake.validate_bag

    def inject_inodes(*args, **kwargs):
        result = validate(*args, **kwargs)
        inodes = (2**63 - 1, 2**63, 2**64 - 1)
        records = tuple(
            replace(record, st_ino=ino)
            for record, ino in zip(result.actual_records, inodes, strict=True)
        )
        return replace(result, actual_records=records)

    monkeypatch.setattr(intake, "validate_bag", inject_inodes)
    if route == "watcher":
        events = _watch(root.parent, engine)
        assert [event.event for event in events] == ["intake-registered"]
    else:
        with session_scope(engine) as session:
            register_intake(session, root, cache_root=tmp_path / "cache", cloud_backend_name="none")
    with session_scope(engine) as session:
        assert session.execute(
            select(IngestItem.as_received_path, IngestItem.st_ino).order_by(
                IngestItem.as_received_path
            )
        ).all() == [
            ("clip-00.mov", 2**63 - 1),
            ("clip-01.mov", -(2**63)),
            ("clip-02.mov", -1),
        ]


def _payload_hash_counts(root, monkeypatch):
    """Count each payload hash at either its Python or its native entry point."""
    from sutradhara_receive import core

    counts = {path: 0 for path in (root / "data").rglob("*") if path.is_file()}
    identities = {(path.stat().st_dev, path.stat().st_ino): path for path in counts}

    def original_path(path):
        try:
            found = Path(path).stat()
        except OSError:
            return None
        return identities.get((found.st_dev, found.st_ino))

    python_hash = core.sha256_file
    native = core._native

    def count_python(path, *, progress=None):
        key = original_path(path)
        if key is not None and (native is None or progress is not None):
            counts[key] += 1
        return python_hash(path, progress=progress)

    class CountNative:
        def __getattr__(self, name):
            return getattr(native, name)

        def sha256_file(self, path):
            key = original_path(path)
            if key is not None:
                counts[key] += 1
            return native.sha256_file(path)

        def hash_payload_tree_json(self, directory, **kwargs):
            for path in counts:
                if path.is_relative_to(directory):
                    counts[path] += 1
            return native.hash_payload_tree_json(directory, **kwargs)

    monkeypatch.setattr(core, "sha256_file", count_python)
    if native is not None:
        monkeypatch.setattr(core, "_native", CountNative())
    return counts


def _flip_one_byte(root):
    path = root / "data" / "clip-00.mov"
    payload = path.read_bytes()
    path.write_bytes(bytes([payload[0] ^ 1]) + payload[1:])


@pytest.mark.parametrize("route", ["register", "accept", "already-registered", "invalid"])
def test_one_read_payload_opened_once(engine, tmp_path, monkeypatch, route):
    from sutradhara.jobs.reconcilers import profiles

    root = _one_read_bag(tmp_path)
    profile = None
    if route == "already-registered":
        with session_scope(engine) as session:
            register_intake(session, root, cloud_backend_name="none", cache_root=tmp_path / "cache")
    elif route == "accept":
        profile = "one-read"
        monkeypatch.setitem(profiles.PROFILES, ("video-master", profile), ())
    elif route == "invalid":
        _flip_one_byte(root)
    counts = _payload_hash_counts(root, monkeypatch)
    events = _watch(root.parent, engine, prepare_profile=profile)
    assert list(counts.values()) == [1, 1, 1]
    expected = {"invalid": "intake-quarantined", "already-registered": "intake-already-registered"}
    assert [event.event for event in events] == [expected.get(route, "intake-registered")]


@pytest.mark.parametrize("change", ["mtime", "late-file"])
def test_one_read_drift_discards_and_retries(engine, tmp_path, monkeypatch, change):
    import os

    from sutradhara import intake_watch as watch

    root = _one_read_bag(tmp_path)
    state = watch.WatchState()
    inspect = watch._inspect_with_retries

    def change_after_inspection(*args, **kwargs):
        inspected = inspect(*args, **kwargs)
        if change == "mtime":
            path = root / "data" / "clip-00.mov"
            before = path.stat()
            os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
        else:
            (root / "data" / "late.mov").write_bytes(b"late")
        return inspected

    with monkeypatch.context() as patch:
        patch.setattr(watch, "_inspect_with_retries", change_after_inspection)
        events = _watch(root.parent, engine, state=state)
    assert [(event.event, event.reason) for event in events] == [
        ("intake-validation-retry", "not-stable")
    ]
    with session_scope(engine) as session:
        assert session.get(Intake, root.name) is None
    assert not any((root / name).exists() for name in watch.TERMINAL_MARKERS)
    second = _watch(root.parent, engine, state=state)
    expected = (
        ("intake-registered", None)
        if change == "mtime"
        else ("intake-validation-retry", "bag-incomplete")
    )
    assert [(event.event, event.reason) for event in second] == [expected]


def test_payload_mtime_change_after_inspection_retries_not_stable(engine, tmp_path, monkeypatch):
    """The watcher retries a legacy payload changed between inspection and registration."""
    import json
    import os

    from sutradhara import intake_watch as watch

    landing = tmp_path / "landing"
    root = landing / "20261127-legacy-0001"
    payload = root / "payload" / "clip.mov"
    payload.parent.mkdir(parents=True)
    payload.write_bytes(b"legacy-bytes")
    (root / "intake.json").write_text(
        json.dumps(
            {
                "intake_id": root.name,
                "source_kind": "card",
                "operator": "op",
                "status": "complete",
            }
        )
    )
    state = watch.WatchState()
    inspect = watch._inspect_with_retries

    def drift(*args, **kwargs):
        inspected = inspect(*args, **kwargs)
        before = payload.stat()
        os.utime(payload, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
        return inspected

    with monkeypatch.context() as patch:
        patch.setattr(watch, "_inspect_with_retries", drift)
        first = _watch(landing, engine, state=state, artifactclass="video-master")
    assert [(event.event, event.reason) for event in first] == [
        ("intake-validation-retry", "not-stable")
    ]
    with session_scope(engine) as session:
        assert session.get(Intake, root.name) is None
    assert not any((root / name).exists() for name in watch.TERMINAL_MARKERS)
    second = _watch(landing, engine, state=state, artifactclass="video-master")
    assert [event.event for event in second] == ["intake-registered"]


def test_recheck_transient_share_error_retries_share_transient(engine, tmp_path, monkeypatch):
    """A transient share failure in the watcher's re-check leaves the delivery retryable."""
    import errno

    from sutradhara import intake_watch as watch

    root = _one_read_bag(tmp_path)
    snapshot = watch._stability_snapshot
    calls = 0

    def fail_recheck(candidate):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError(errno.EIO, "Input/output error")
        return snapshot(candidate)

    with monkeypatch.context() as patch:
        patch.setattr(watch, "_stability_snapshot", fail_recheck)
        events = _watch(root.parent, engine)
    assert [(event.event, event.reason) for event in events] == [
        ("intake-validation-retry", "share-transient")
    ]
    assert calls == 2
    with session_scope(engine) as session:
        assert session.get(Intake, root.name) is None
    assert not any((root / name).exists() for name in watch.TERMINAL_MARKERS)
    progress = read_verification_progress(root)
    assert progress is None or progress.state != "failed"


def _parity_snapshot(engine, root):
    import json

    from sqlalchemy import select

    from sutradhara.catalog.models import IngestItem, LogicalAsset
    from sutradhara.intake_watch import TERMINAL_MARKERS

    landing = root.parent
    with session_scope(engine) as session:
        intake = session.scalars(select(Intake)).one()
        intake_fields = (
            intake.intake_id,
            intake.status,
            intake.artifactclass,
            intake.source_kind,
            intake.operator,
            intake.label,
            intake.manifest_digest,
            intake.skipped_count,
            intake.requested_profile,
            intake.handover_team_root,
            Path(intake.manifest_path).relative_to(landing),
        )
        items = {}
        for item in session.scalars(select(IngestItem)):
            metadata = dict(item.item_metadata)
            # Stored paths can point at a package's tar instead of the logical member name.
            inode = Path(metadata["source_path"]).lstat().st_ino
            assert item.st_ino == (inode - 2**64 if inode >= 2**63 else inode)
            for name in ("source_path", "payload_root", "package_index_path"):
                if name in metadata:
                    metadata[name] = str(
                        Path("<landing>") / Path(metadata[name]).relative_to(landing)
                    )
            items[item.as_received_path] = (
                item.virtual_path,
                item.size_bytes,
                item.logical_asset_hash,
                item.disposition,
                item.prior_intake_id,
                item.disposition_evidence,
                metadata,
            )
        assets = {
            asset.content_sha256: (
                asset.size_bytes,
                asset.human_label,
                asset.media_kind,
                asset.media_info,
                asset.validity,
                asset.validity_note,
                asset.rejected_by,
                asset.rejection_reason,
            )
            for asset in session.scalars(select(LogicalAsset))
        }
    markers = {}
    for name in TERMINAL_MARKERS:
        path = root / name
        if path.exists():
            marker = json.loads(path.read_text())
            marker.pop("registered_at", None)
            marker.pop("quarantined_at", None)
            if marker.get("manifest_path"):
                marker["manifest_path"] = Path(marker["manifest_path"]).relative_to(landing)
            markers[name] = marker
    return intake_fields, items, assets, markers


@pytest.mark.parametrize("case", ["plain", "packaged", "invalid", "accept"])
def test_one_read_parity_with_two_pass_route(tmp_path, monkeypatch, case):
    import shutil

    from sutradhara.intake import accept_intake, inspect_intake, publish_intake_marker
    from sutradhara.jobs.reconcilers import profiles

    bag = _one_read_bag(tmp_path / "original", packaged=case == "packaged")
    if case == "packaged":
        assert [p.name for p in (bag / "data").iterdir()] == ["Project.fcpbundle.tar"]
        assert (bag / "package-index.json").is_file()
    if case == "invalid":
        _flip_one_byte(bag)
    profile = "one-read" if case == "accept" else None
    if profile:
        monkeypatch.setitem(profiles.PROFILES, ("video-master", profile), ())

    snapshots = []
    for route in ("standalone", "watcher"):
        root = tmp_path / route / "landing" / bag.name
        shutil.copytree(bag, root)
        engine = make_engine("sqlite:///:memory:")
        try:
            create_all(engine)
            seed_policy_rows(engine, "video-master", "pre-archive-backup", "plain")
            if route == "standalone":
                kwargs = dict(cloud_backend_name="none", cache_root=root.parent.parent / "cache")
                with session_scope(engine) as session:
                    inspect_intake(session, root)
                with session_scope(engine) as session:
                    if profile:
                        outcome = accept_intake(session, root, prepare_profile=profile, **kwargs)
                    else:
                        outcome = register_intake(session, root, **kwargs)
                publish_intake_marker(outcome.marker)
            else:
                events = _watch(root.parent, engine, prepare_profile=profile)
                assert [event.event for event in events] == [
                    "intake-quarantined" if case == "invalid" else "intake-registered"
                ]
            snapshots.append(_parity_snapshot(engine, root))
        finally:
            engine.dispose()
    assert snapshots[0] == snapshots[1]


def test_once_cli_exits_nonzero_and_prints_error_on_landing_root_refusal(
    c1_committed_bag, tmp_path
):
    """The one-shot text CLI exposes a wrong-root refusal without changing its intent."""
    import shutil

    from click.testing import CliRunner
    from sqlalchemy import select

    from sutradhara.api.store import IdempotencyRecord
    from sutradhara.cli.main import cli

    bag = c1_committed_bag
    root = tmp_path / "other-landing" / bag.root.name
    shutil.copytree(bag.root, root)
    result = CliRunner().invoke(
        cli,
        [
            "intake",
            "watch",
            "--landing-root",
            str(root.parent),
            "--once",
            "--settle-seconds",
            "0",
            "--stable-polls",
            "1",
        ],
    )
    prefix = (
        f"{root.name}: intake-identity-refused "
        "reason=landing-root error=identity: receive row landing root"
    )
    line_found = any(line.startswith(prefix) for line in result.output.splitlines())
    assert (result.exit_code, line_found) == (1, True), result.output
    with session_scope(bag.engine) as session:
        assert session.get(Intake, bag.intake_id) is None
        assert session.scalars(select(IdempotencyRecord.status)).one() == "started"


def test_is_bad_once_outcome_includes_identity_refused():
    """One-shot identity refusals fail while retries, skips, and registrations stay benign."""
    from sutradhara.intake_watch import WatchEvent

    assert WatchEvent(event="intake-identity-refused").is_bad_once_outcome
    for event in ("intake-validation-retry", "intake-skipped", "intake-registered"):
        assert not WatchEvent(event=event).is_bad_once_outcome


@pytest.fixture
def identity_bag(tmp_path, request):
    # c1_committed_bag starts the real servicer with tmp_path / "landing".
    if request.param == "spelling":
        target = tmp_path / "real-landing"
        target.mkdir()
        (tmp_path / "landing").symlink_to(target, target_is_directory=True)
    return request.param, request.getfixturevalue("c1_committed_bag")


@pytest.mark.parametrize(
    "identity_bag",
    ["renamed", "sentinel", "other-root", "other-root-registered", "spelling"],
    indirect=True,
)
def test_one_read_identity_binding(identity_bag, tmp_path, monkeypatch):
    import json
    import shutil

    from sqlalchemy import select

    from sutradhara.api.store import IdempotencyRecord
    from sutradhara.intake_watch import TERMINAL_MARKERS

    case, bag = identity_bag
    root = bag.root.resolve()
    if case == "renamed":
        root = root.rename(root.with_name("other-folder"))
    elif case == "sentinel":
        path = root / "intake.json"
        sentinel = json.loads(path.read_text())
        sentinel["intake_id"] = "another-id"
        path.write_text(json.dumps(sentinel))
    elif case.startswith("other-root"):
        copy = tmp_path / "other-landing" / root.name
        shutil.copytree(root, copy)
        if case == "other-root-registered":
            initial = _watch(root.parent, bag.engine)
            assert [event.event for event in initial] == ["intake-registered"]
        root = copy
    counts = _payload_hash_counts(root, monkeypatch)
    events = _watch(root.parent, bag.engine)
    if case.startswith("other-root"):
        assert [event.event for event in events] == ["intake-identity-refused"]
        assert events[0].error.startswith("identity: receive row landing root")
        assert (events[0].intake_id, events[0].status, events[0].reason) == (
            bag.intake_id,
            "refused",
            "landing-root",
        )
        assert all(count == 0 for count in counts.values())
        assert not any((root / name).exists() for name in TERMINAL_MARKERS)
        assert read_verification_progress(root) is None
    elif case == "spelling":
        assert [event.event for event in events] == ["intake-registered"]
    else:
        assert [event.event for event in events] == ["intake-quarantined"]
        marker = json.loads((root / "intake.quarantined.json").read_text())
        assert marker["intake_id"] == root.name
        assert any(
            error.startswith(f"identity: folder {root.name!r}")
            for error in marker["details"]["errors"]
        )
    with session_scope(bag.engine) as session:
        original = session.get(Intake, bag.intake_id)
        intent = session.scalars(select(IdempotencyRecord.status)).one()
        if case == "renamed":
            assert original is None
            assert session.get(Intake, root.name).status == IntakeStatus.QUARANTINED
            assert intent == "started"
        elif case == "sentinel":
            assert original.status == IntakeStatus.QUARANTINED
            assert intent == "quarantined"
        elif case == "other-root":
            assert original is None
            assert intent == "started"
        else:
            assert original.status == IntakeStatus.REGISTERED
            assert intent == "committed"


def test_adopt_cli_watcher_and_landing_sweep(adopt_site, monkeypatch):
    """T1: CLI exposure, sweep survival and real preview-enabled registration."""
    import datetime as dt
    import json
    import re

    from click.testing import CliRunner
    from sqlalchemy import select

    from sutradhara.catalog.models import IngestItem
    from sutradhara.cli.main import cli
    from sutradhara.grpc.server import sweep_landing_once
    from sutradhara.jobs.reconcilers import profiles
    from sutradhara.occurrence import obligated_member_name
    from sutradhara_receive import core
    from tests.test_intake_adopt import FILES, _catalog_rows, _cli_args

    site = adopt_site
    assert core._native is not None  # Real native adoption integration, no per-file claim.
    (site.source / "nested").mkdir()
    (site.source / "nested/notes.txt").write_bytes(b"notes")
    originals = {
        p.relative_to(site.source).as_posix(): (p.stat().st_ino, p.read_bytes())
        for p in site.source.rglob("*")
        if p.is_file()
    }
    monkeypatch.setitem(profiles.PROFILES, ("original", "adopt-preview"), ())
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 0, result.output
    identifier = re.search(r"exposed ([^:]+):", result.output).group(1)
    root = site.landing / identifier
    assert _catalog_rows(site)["intake"] == []
    assert _catalog_rows(site)["ingest_item"] == []
    assert _catalog_rows(site)["grpc_intake"] == []
    # A missing exposure is diagnosed at the registration assertion below.
    # When present, assert exact pre-watcher contents, killing marker insertion.
    if root.exists():
        assert {p.name for p in root.iterdir()} == {*FILES, "data"}
        exposure = dt.datetime.fromisoformat(
            json.loads((root / "intake.json").read_text())["created_at"]
        )
    else:
        exposure = dt.datetime.now(dt.UTC)
    stale = site.landing / "stale-control"
    stale.mkdir()
    (stale / ".receiving.json").write_text("{}")
    sweep_time = exposure + dt.timedelta(hours=25)
    sweep_landing_once(site.landing, now=sweep_time)
    assert not stale.exists(), "the stale sentinel-less control proves the sweep ran"
    survived_before = {name: (root / "data" / name).exists() for name in originals}
    events = process_landing_once(
        site.landing,
        engine=site.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        prepare_profile="adopt-preview",
        cache_root=site.previews,
        cloud_backend_name="none",
        use_lock=False,
    )
    assert [event.event for event in events] == ["intake-registered"]
    assert all(survived_before.values())
    sweep_landing_once(site.landing, now=sweep_time)
    for name, (inode, content) in originals.items():
        path = root / "data" / name
        assert path.stat().st_ino == inode
        assert path.read_bytes() == content
    assert (root / "data/empty").is_dir()
    with session_scope(site.engine) as session:
        intake = session.get(Intake, identifier)
        assert intake.source_kind == "share"
        assert intake.fixity_origin == "landed_read"
        assert intake.label == "Finished Folder"
        assert intake.operator == "Ada Human"
        assert intake.artifactclass == "original"
        assert intake.handover_team_root == str(site.team)
        assert intake.source_ref == str(site.source)
        assert intake.skipped_count == 0
        assert intake.requested_profile == "adopt-preview"
        items = list(session.scalars(select(IngestItem).where(IngestItem.intake_id == identifier)))
        assert {item.as_received_path for item in items} == set(originals)
        for item in items:
            stored = item.item_metadata.get("stored_member_path") or item.as_received_path
            assert stored == item.as_received_path
            assert (
                obligated_member_name(identifier, stored)
                == f"{identifier}/data/{item.as_received_path}"
            )
            assert item.item_metadata["source_path"] == str(root / "data" / stored)
    progress = read_verification_progress(root)
    assert progress.state == "completed"
    assert (
        progress.bytes_total
        == progress.bytes_verified
        == sum(len(v[1]) for v in originals.values())
    )


def test_adopt_one_hash_per_phase(adopt_site, monkeypatch):
    """T5 counts actual Python payload hashes, by inode across the source rename."""
    from sutradhara import intake_adopt as adopt
    from sutradhara_receive import core
    from tests.test_intake_adopt import _watch

    site = adopt_site
    destination = site.share / "data"
    site.source.rename(destination)
    site.source = destination
    (site.source / "second.bin").write_bytes(b"second")
    monkeypatch.setattr(core, "_native", None)
    counts = _payload_hash_counts(site.share, monkeypatch)
    result = adopt.adopt_intake(site.source, **site.kwargs())
    assert list(counts.values()) == [1, 1]
    for path in counts:
        counts[path] = 0
    assert [event.event for event in _watch(site)] == ["intake-registered"]
    assert list(counts.values()) == [1, 1], "watch validation plus registration must not rehash"
    with session_scope(site.engine) as session:
        assert session.get(Intake, result.intake_id).fixity_origin == "landed_read"


def test_adopt_inventory_drift_before_move(adopt_site, monkeypatch, caplog):
    """Pre-move drift removes only the owned wrapper and preserves the shared parent tree."""
    from sutradhara import intake_adopt as adopt
    from tests.test_intake_adopt import _catalog_rows, _tree

    site = adopt_site
    real = adopt._sync_directory
    changed = False
    snapshot = None

    def change(path):
        nonlocal changed, snapshot
        real(path)
        if path.name.startswith(".adopt-") and not changed:
            (site.source / "late-empty").mkdir()
            changed = True
            snapshot = (_tree(site.landing), _tree(site.source.parent))

    monkeypatch.setattr(adopt, "_sync_directory", change)
    with pytest.raises(adopt.AdoptionFailed, match="inventory changed") as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert changed
    assert site.source.is_dir()
    assert (site.source / "clip.mov").read_bytes() == b"original bytes"
    assert snapshot is not None
    (wrapper_name,) = {Path(name).parts[0] for name in snapshot[0] if name != "."}
    assert wrapper_name.startswith(".adopt-")
    wrapper = site.landing / wrapper_name
    removed = str(wrapper.relative_to(site.source.parent))
    expected_parent = {
        name: entry
        for name, entry in snapshot[1].items()
        if name != removed and not name.startswith(f"{removed}/")
    }
    assert list(site.landing.iterdir()) == []
    assert _tree(site.source.parent) == expected_parent
    assert not list(site.landing.glob(".adopt-*"))
    assert "left in place" not in str(caught.value)
    assert f"adoption wrapper cleanup: {str(wrapper)!r};" in caplog.text
    assert _catalog_rows(site)["intake"] == []


def test_adopt_bytes_changed_after_hash_quarantines(adopt_site, monkeypatch):
    import os

    from sutradhara import intake_adopt as adopt
    from tests.test_intake_adopt import _watch

    site = adopt_site
    real = adopt._sync_directory
    changed = False

    def change(path):
        nonlocal changed
        real(path)
        if not changed:
            clip = site.source / "clip.mov"
            old = clip.stat()
            content = clip.read_bytes()
            clip.write_bytes(bytes([content[0] ^ 1]) + content[1:])
            os.utime(clip, ns=(old.st_atime_ns, old.st_mtime_ns))
            changed = True

    monkeypatch.setattr(adopt, "_sync_directory", change)
    result = adopt.adopt_intake(site.source, **site.kwargs())
    assert changed
    assert [event.event for event in _watch(site)] == ["intake-quarantined"]
    with session_scope(site.engine) as session:
        row = session.get(Intake, result.intake_id)
        assert row.status == "quarantined"
        assert row.fixity_origin == "landed_read"


def test_adopt_missing_member_holds_without_row(adopt_site):
    from sutradhara import intake_adopt as adopt
    from tests.test_intake_adopt import _catalog_rows, _watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/clip.mov").unlink()
    events = _watch(site)
    assert [(event.event, event.reason) for event in events] == [
        ("intake-validation-retry", "bag-incomplete")
    ]
    assert _catalog_rows(site)["intake"] == []
    assert not (result.path / "intake.quarantined.json").exists()


@pytest.mark.parametrize("change", ["extra", "many-extra", "missing"])
def test_retry_a2_cli_names_held_files(adopt_site, change):
    """The watcher's text retry names the held payload members with a ten-name limit."""
    from click.testing import CliRunner

    from sutradhara import intake_adopt as adopt
    from sutradhara.cli.main import cli
    from tests.test_intake_adopt import _catalog_rows

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    if change == "missing":
        (result.path / "data/clip.mov").unlink()
        suffix = " missing=['clip.mov']"
    else:
        names = [".DS_Store"] if change == "extra" else [f"._x{i:02d}" for i in range(12)]
        for name in names:
            (result.path / "data" / name).write_bytes(b"extra")
        suffix = f" extra={names[:10]!r}"
        if len(names) > 10:
            suffix += " +2 more"
    output = CliRunner().invoke(
        cli,
        [
            "intake",
            "watch",
            "--once",
            "--landing-root",
            str(site.landing),
            "--cache-root",
            str(site.previews),
            "--settle-seconds",
            "0",
            "--stable-polls",
            "1",
            "--validation-attempts",
            "1",
            "--cloud-backend",
            "none",
        ],
    )
    assert output.exit_code == 0, output.output
    assert output.output.splitlines() == [
        f"{result.path.name}: validation-retry reason=bag-incomplete{suffix}"
    ]
    assert _catalog_rows(site)["intake"] == []


def test_retry_a2_printer_escapes_mismatched_names(capsys):
    """Retry details keep their prescribed order and escape embedded line breaks."""
    from sutradhara.cli.intake import _emit_watch_event
    from sutradhara.intake_watch import WatchEvent

    event = WatchEvent(
        event="intake-validation-retry",
        path=Path("held-delivery"),
        reason="bag-incomplete",
        details={
            "mismatched": [{"path": "a'b\nc", "expected": "x", "actual": "y"}],
            "extra": ["e"],
            "missing": [],
            "errors": ["z"],
        },
    )
    _emit_watch_event(event, json_lines=False)
    assert capsys.readouterr().out.splitlines() == [
        "held-delivery: validation-retry reason=bag-incomplete extra=['e'] mismatched=[\"a'b\\nc\"]"
    ]


@pytest.mark.parametrize("route", ["once", "loop", "descendant"])
def test_retry_a2_staging_refused_before_lock(adopt_site, route):
    """A staging root or its child is refused without creating the default cache."""
    from sutradhara import intake_watch as watch

    site = adopt_site
    root = site.landing / (".adopt-y" if route == "descendant" else ".adopt-x")
    if route == "descendant":
        root /= "data"
    root.mkdir(parents=True)
    expected = [
        watch.WatchEvent(
            event="intake-error",
            path=root.resolve(),
            status="error",
            reason="ValueError",
            error="adoption staging cannot be a watch root",
        )
    ]
    if route == "loop":
        seen = []
        events = watch.watch_landing(
            root,
            engine=site.engine,
            use_lock=True,
            cloud_backend_name="none",
            max_iterations=1,
            sleep=lambda _s: None,
            on_event=seen.append,
        )
        assert events == seen == expected
        assert not (root / ".sutradhara-cache").exists()
    else:
        events = watch.process_landing_once(
            root, engine=site.engine, use_lock=True, cloud_backend_name="none"
        )
        assert not (root / ".sutradhara-cache").exists()
        assert events == expected


def _retry_a2_watch_settings(site):
    """Use adoption's one-pass watch settings while allowing shared in-memory state."""
    return dict(
        engine=site.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        use_lock=False,
        cloud_backend_name="none",
        cache_root=site.previews,
    )


def test_retry_a2_held_delivery_inspected_once(adopt_site, monkeypatch):
    """A held verdict is reused until a payload mtime or membership changes."""
    import os

    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    extra = result.path / "data/.DS_Store"
    extra.write_bytes(b"extra")
    inspect = watch.inspect_intake_attempt
    calls = 0

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return inspect(*args, **kwargs)

    monkeypatch.setattr(watch, "inspect_intake_attempt", counted)
    state = watch.WatchState()
    first = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    second = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    for events in (first, second):
        assert [(event.event, event.reason) for event in events] == [
            ("intake-validation-retry", "bag-incomplete")
        ]
    assert first[0].details == second[0].details
    assert calls == 1
    before = extra.stat()
    os.utime(extra, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
    third = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [(event.event, event.reason) for event in third] == [
        ("intake-validation-retry", "bag-incomplete")
    ]
    assert calls == 2
    extra.unlink()
    registered = watch.process_landing_once(
        site.landing, state=state, **_retry_a2_watch_settings(site)
    )
    assert [event.event for event in registered] == ["intake-registered"]
    assert calls == 3
    assert state.held_verdicts == {}


def test_retry_a2_loop_reuses_held_verdict(adopt_site, monkeypatch):
    """The foreground loop emits each held retry while inspecting only once."""
    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    inspect = watch.inspect_intake_attempt
    calls = 0

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return inspect(*args, **kwargs)

    monkeypatch.setattr(watch, "inspect_intake_attempt", counted)
    seen = []
    events = watch.watch_landing(
        site.landing,
        max_iterations=3,
        sleep=lambda _s: None,
        on_event=seen.append,
        **_retry_a2_watch_settings(site),
    )
    assert events == seen
    retries = [event for event in seen if event.event == "intake-validation-retry"]
    assert len(retries) == 3
    assert all(event.reason == "bag-incomplete" for event in retries)
    assert all(event.details == retries[0].details for event in retries)
    assert calls == 1


def test_retry_a2_memo_survives_failed_listing_then_prunes(adopt_site):
    """Only a successful listing can evict held folders that have left the root."""
    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    state = watch.WatchState()
    watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert result.path in state.held_verdicts
    remembered = state.held_verdicts[result.path]
    aside = site.landing.with_name("landing-aside")
    site.landing.rename(aside)
    failed = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [event.event for event in failed] == ["intake-error"]
    aside.rename(site.landing)
    assert state.held_verdicts[result.path] == remembered
    result.path.rename(site.base / result.path.name)
    assert (
        watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
        == []
    )
    assert state.held_verdicts == {}


@pytest.fixture
def retry_r8a_inspections(monkeypatch):
    """Count the watcher's ordinary inspection calls without changing validation."""
    from sutradhara import intake_watch as watch

    calls = []
    inspect = watch.inspect_intake_attempt

    def counted(*args, **kwargs):
        calls.append(args)
        return inspect(*args, **kwargs)

    monkeypatch.setattr(watch, "inspect_intake_attempt", counted)
    return calls


@pytest.mark.parametrize("damage", ["omitted-member", "checksum-syntax"])
def test_retry_r8a_manifest_repair_preserving_metadata(adopt_site, retry_r8a_inspections, damage):
    """Same-size, same-mtime manifest repairs must reach ordinary inspection."""
    import os

    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    if damage == "omitted-member":
        (site.source / "late.mov").write_bytes(b"second original")
    result = adopt.adopt_intake(site.source, **site.kwargs())
    manifest = result.path / "manifest-sha256.txt"
    original = manifest.read_bytes()
    damaged = (
        b"".join(
            b"\n" * len(line) if line.endswith(b"late.mov\n") else line
            for line in original.splitlines(keepends=True)
        )
        if damage == "omitted-member"
        else b"g" + original[1:]
    )
    assert damaged != original
    assert len(damaged) == len(original)
    manifest.write_bytes(damaged)
    if damage == "omitted-member":
        assert set(watch.read_manifest_sha256(manifest)) == {"clip.mov"}
    state = watch.WatchState()
    first = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [(event.event, event.reason) for event in first] == [
        ("intake-validation-retry", "bag-incomplete")
    ]
    assert len(retry_r8a_inspections) == 1
    before = manifest.stat()
    manifest.write_bytes(original)
    os.utime(manifest, ns=(before.st_atime_ns, before.st_mtime_ns))
    after = manifest.stat()
    assert (after.st_size, after.st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    repaired = watch.process_landing_once(
        site.landing, state=state, **_retry_a2_watch_settings(site)
    )
    assert len(retry_r8a_inspections) == 2
    assert [event.event for event in repaired] == ["intake-registered"]
    assert state.held_verdicts == {}


@pytest.mark.parametrize("root_kind", ["absent", "file"])
def test_retry_r8a_empty_data_root_repair(adopt_site, retry_r8a_inspections, root_kind):
    """An empty data directory's presence and kind participate in the memo key."""
    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch
    from sutradhara_receive import read_bag_info, validate_bag, write_bagit_files

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/clip.mov").unlink()
    (result.path / "data/empty").rmdir()
    metadata = read_bag_info(result.path / "bag-info.txt")
    write_bagit_files(result.path, entries={}, metadata={**metadata, "Payload-Oxum": "0.0"})
    assert (result.path / "manifest-sha256.txt").read_bytes() == b""
    assert validate_bag(result.path).valid
    data = result.path / "data"
    data.rmdir()
    if root_kind == "file":
        data.write_bytes(b"not a directory")
    state = watch.WatchState()
    first = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [(event.event, event.reason) for event in first] == [
        ("intake-validation-retry", "bag-incomplete")
    ]
    assert result.path in state.held_verdicts
    if root_kind == "file":
        data.unlink()
    data.mkdir()
    repaired = watch.process_landing_once(
        site.landing, state=state, **_retry_a2_watch_settings(site)
    )
    assert len(retry_r8a_inspections) == 2
    assert [event.event for event in repaired] == ["intake-registered"]
    assert state.held_verdicts == {}


def test_retry_r8a_terminal_catalog_row_bypasses_memo(adopt_site, retry_r8a_inspections):
    """A committed quarantine without its marker must get ordinary reconciliation."""
    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    state = watch.WatchState()
    first = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [event.event for event in first] == ["intake-validation-retry"]
    assert result.path in state.held_verdicts
    with session_scope(site.engine) as session:
        outcome = register_intake(
            session, result.path, cache_root=site.previews, cloud_backend_name="none"
        )
        assert outcome.status == "quarantined"
    marker = result.path / "intake.quarantined.json"
    assert not marker.exists()
    with session_scope(site.engine) as session:
        assert session.get(Intake, result.intake_id).status == IntakeStatus.QUARANTINED
    reconciled = watch.process_landing_once(
        site.landing, state=state, **_retry_a2_watch_settings(site)
    )
    assert len(retry_r8a_inspections) == 2
    assert [event.event for event in reconciled] == ["intake-quarantined"]
    assert marker.exists()
    assert state.held_verdicts == {}


@pytest.mark.parametrize("fail_observation", [False, True])
def test_retry_r8a_failed_manifest_recheck_does_not_store(
    adopt_site, monkeypatch, fail_observation
):
    """A failed final manifest read cannot seed a held verdict, even after two failures."""
    import errno

    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    read_manifest = watch.read_manifest_sha256
    reads = 0

    def fail_manifest(path):
        nonlocal reads
        reads += 1
        if fail_observation or reads == 2:
            raise OSError(errno.EIO, "Input/output error during manifest recheck")
        return read_manifest(path)

    monkeypatch.setattr(watch, "read_manifest_sha256", fail_manifest)
    state = watch.WatchState()
    events = watch.process_landing_once(site.landing, state=state, **_retry_a2_watch_settings(site))
    assert [(event.event, event.reason) for event in events] == [
        ("intake-validation-retry", "bag-incomplete")
    ]
    assert reads == 2
    assert state.held_verdicts == {}


def test_retry_r8a_held_verdict_expires_after_600_seconds(
    adopt_site, monkeypatch, retry_r8a_inspections
):
    """Hits do not renew the bound; a full inspection creates a fresh timed verdict."""
    import time
    from types import SimpleNamespace

    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    now = [100.0]
    monkeypatch.setattr(
        watch,
        "time",
        SimpleNamespace(monotonic=lambda: now[0], time=time.time, sleep=time.sleep),
    )
    state = watch.WatchState()
    for seconds, expected_calls in [(100.0, 1), (699.9, 1), (700.0, 2), (1299.9, 2), (1300.1, 3)]:
        now[0] = seconds
        events = watch.process_landing_once(
            site.landing, state=state, **_retry_a2_watch_settings(site)
        )
        assert [(event.event, event.reason) for event in events] == [
            ("intake-validation-retry", "bag-incomplete")
        ]
        assert len(retry_r8a_inspections) == expected_calls
        assert result.path in state.held_verdicts


def test_retry_y_alias_terminal_catalog_row_bypasses_memo(adopt_site, retry_r8a_inspections):
    """A differently named child symlink must recover the target's committed quarantine."""
    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    landing = site.base / "alias-landing"
    landing.mkdir()
    alias = landing / "delivery-alias"
    alias.symlink_to(result.path, target_is_directory=True)
    assert alias.name != result.path.name
    state = watch.WatchState()
    first = watch.process_landing_once(landing, state=state, **_retry_a2_watch_settings(site))
    assert [(event.event, event.intake_id, event.reason) for event in first] == [
        ("intake-validation-retry", result.intake_id, "bag-incomplete")
    ]
    assert alias in state.held_verdicts
    assert len(retry_r8a_inspections) == 1
    with session_scope(site.engine) as session:
        outcome = register_intake(
            session, result.path, cache_root=site.previews, cloud_backend_name="none"
        )
        assert outcome.status == "quarantined"
    marker = result.path / "intake.quarantined.json"
    assert not marker.exists()
    reconciled = watch.process_landing_once(landing, state=state, **_retry_a2_watch_settings(site))
    assert len(retry_r8a_inspections) == 2
    assert [(event.event, event.intake_id) for event in reconciled] == [
        ("intake-quarantined", result.intake_id)
    ]
    assert marker.exists()
    assert state.held_verdicts == {}


def test_retry_y_terminal_status_does_not_load_items(adopt_site):
    """The identity-check session needs terminal status without ORM relationship loads."""
    from sqlalchemy import event

    from sutradhara import intake_adopt as adopt
    from sutradhara import intake_watch as watch

    site = adopt_site
    result = adopt.adopt_intake(site.source, **site.kwargs())
    (result.path / "data/.DS_Store").write_bytes(b"extra")
    with session_scope(site.engine) as session:
        outcome = register_intake(
            session, result.path, cache_root=site.previews, cloud_backend_name="none"
        )
        assert outcome.status == "quarantined"
    factory = make_session_factory(site.engine)
    relationship_loads = []

    def observed_factory():
        session = factory()

        def observe(statement):
            if statement.is_relationship_load:
                relationship_loads.append(statement.statement)

        event.listen(session, "do_orm_execute", observe)
        return session

    refusal, terminal = watch._check_landing_root(result.path, observed_factory)
    assert refusal is None
    assert terminal
    assert relationship_loads == []
