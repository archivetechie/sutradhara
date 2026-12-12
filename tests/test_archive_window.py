"""The night window (order C3b): ``sutra archive window`` and its runner.

Every test runs the real job engine and worker: the window's injected ``sleep``
drains a ``JobWorker`` and advances the injected clock, so one process carries
a job from ``submit`` through the sweep or repair handler, the fan-out and the
backend seam to the observation the window reads. Only the backend is a double.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

import sutradhara.cli.archive as archive_cli
from sutradhara import archive_window
from sutradhara.archive_bundle import enqueue_artifact
from sutradhara.archive_enqueue import ArchiveEnqueueError
from sutradhara.archive_fanout import LocalArchiveBuilder
from sutradhara.archive_window import WindowConfig, WindowResult, next_deadline, run_window
from sutradhara.artifactclass_policy import (
    ArtifactClassPolicy,
    BundlingPolicy,
    DurabilityPolicy,
    PlacementPolicy,
    apply_artifactclass_policy,
    get_artifactclass_policy,
)
from sutradhara.backend.port import (
    BackendLocator,
    BackendUnavailableError,
    ByteRange,
    CopyRecord,
    VerifyObserver,
    VerifyResult,
)
from sutradhara.catalog.models import Backend, Bundle, LogicalAsset, Pool
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier, content_hash
from sutradhara.cli.main import cli
from sutradhara.durability import bundle_replication_status
from sutradhara.jobs.config import WorkerConfig
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import Job, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers import bundle_copy, spine
from sutradhara.jobs.worker import JobWorker
from sutradhara.sealing.port import Representation
from tests.bundle_group_helpers import bundle_kwargs

SITE = ZoneInfo("Asia/Kolkata")
LINE_KEYS = {
    "date",
    "started_at",
    "ended_at",
    "until",
    "stop_reason",
    "stop_detail",
    "selected",
    "flushed",
    "repaired",
    "rolled",
    "blocked_repairs",
    "failed",
    "enqueue_errors",
    "last_tape",
}


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    eng = make_engine(f"sqlite:///{tmp_path / 'window.db'}")
    create_all(eng)
    yield eng
    eng.dispose()


class _TapeBackend:
    """In-memory writable backend with a bay, scripted refusals and tape identity.

    ``refuse[pool]`` is a list of texts: each write to that pool raises the next
    one until the list is empty, as a daemon refusal reaches the fan-out.
    ``lookup_pool_object`` answers ``None`` and ``reissue_after_absent`` is true,
    which is the real backend's answer for an object that never landed.
    """

    reissue_after_absent = True
    holds_names = False

    def __init__(self) -> None:
        self.name = "rem"
        self.bay: list[str] | str = "idle"
        self.bay_calls: list[tuple[str, int]] = []
        self.refuse: dict[str, list[str]] = {}
        self.unmeasured_pools: set[str] = set()
        self.tape_uuid: str | None = None
        self.objects: dict[str, bytes] = {}
        self.writes: list[str] = []

    def bay_state(self, library_serial: str, bay: int) -> str:
        self.bay_calls.append((library_serial, bay))
        if isinstance(self.bay, str):
            return self.bay
        return self.bay.pop(0) if len(self.bay) > 1 else self.bay[0]

    def lookup_pool_object(self, pool, object_name, *, candidate_digests):
        return None

    def write_object_to_pool(
        self,
        source: Path | str,
        pool: str,
        *,
        caller_object_id: str | None = None,
        content_sha256: bytes | None = None,
    ) -> CopyRecord:
        self.writes.append(pool)
        if self.refuse.get(pool):
            raise BackendUnavailableError(self.refuse[pool].pop(0))
        data = Path(source).read_bytes()
        digest = content_hash(hashlib.sha256(data).digest())
        object_id = f"object-{len(self.objects) + 1}"
        self.objects[object_id] = data
        locator = {"pool_id": pool, "object_id": object_id, "content_sha256": digest.hex()}
        if self.tape_uuid is not None:
            locator["tape_uuid"] = self.tape_uuid
        return CopyRecord(
            logical_id=digest, native_locator=locator, integrity_hash=digest, size_bytes=len(data)
        )

    def enumerate(self) -> Iterator[CopyRecord]:
        return iter(())

    def read_range(self, locator: BackendLocator, byte_range: ByteRange) -> bytes:
        data = self.objects[str(locator["object_id"])]
        return data if byte_range.is_whole_object else data[byte_range.start : byte_range.end]

    @contextmanager
    def open_range_chunks(
        self, locator: BackendLocator, byte_range: ByteRange, *, chunk_bytes: int
    ) -> Iterator[Iterator[bytes]]:
        data = self.read_range(locator, byte_range)
        yield (data[cursor : cursor + chunk_bytes] for cursor in range(0, len(data), chunk_bytes))

    def verify(
        self, locator: BackendLocator, *, observe: VerifyObserver | None = None
    ) -> VerifyResult:
        if str(locator["pool_id"]) in self.unmeasured_pools:
            return VerifyResult(ok=True, measured=False, detail="read-back not measured")
        data = self.read_range(locator, ByteRange(0, 0))
        if observe is not None:
            observe(0, data)
        actual = content_hash(hashlib.sha256(data).digest())
        expected = content_hash(bytes.fromhex(str(locator["content_sha256"])))
        return VerifyResult(ok=actual == expected, measured=True, actual_hash=actual)


def _install_class(session: Session, artifactclass: str, *, pools: tuple[str, ...]) -> None:
    for pool_id in pools:
        if session.get(Pool, pool_id) is not None:
            continue
        backend = Backend(
            name=pool_id, kind=BackendKind.MEMORY, tier=BackendTier.CATALOG_AUTHORITATIVE
        )
        session.add(backend)
        session.flush()
        session.add(
            Pool(id=pool_id, backend_id=backend.id, representation=Representation.RAW_BYTES.value)
        )
    session.flush()
    apply_artifactclass_policy(
        session,
        artifactclass,
        ArtifactClassPolicy(
            ruleset=f"{artifactclass}.rules",
            placements=tuple(PlacementPolicy(pool_id) for pool_id in pools),
            bundling=BundlingPolicy(target_gb=100 / 1_000_000_000, max_age_seconds=3600),
            restore_preference=pools,
            expect="messy",
            durability=DurabilityPolicy(min_copies=1, min_impl_families=1),
        ),
    )


def _enqueue(session: Session, *, artifactclass: str, source: Path, member_path: str) -> Bundle:
    data = source.read_bytes()
    asset_hash = hashlib.sha256(data).digest()
    if session.get(LogicalAsset, asset_hash) is None:
        session.add(LogicalAsset(content_sha256=asset_hash, size_bytes=len(data)))
        session.flush()
    bundle, _, _ = enqueue_artifact(
        session,
        artifactclass=artifactclass,
        policy=get_artifactclass_policy(session, artifactclass),
        logical_asset_hash=asset_hash,
        source_path=source,
        member_path=member_path,
    )
    return bundle


def _source(tmp_path: Path, name: str, size: int = 60) -> Path:
    path = tmp_path / "sources" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(name.encode().ljust(size, b"."))
    return path


def _due_bundles(engine: Engine, tmp_path: Path, count: int, *, prefix: str = "w") -> list[str]:
    """Due bundles (120 bytes each) of separate classes and pools, oldest first."""
    now = dt.datetime.now(dt.UTC)
    identifiers = []
    with session_scope(engine) as session:
        for index in range(count):
            name = f"{prefix}{index}"
            _install_class(session, name, pools=(f"pool-{name}",))
            for suffix in ("a", "b"):
                bundle = _enqueue(
                    session,
                    artifactclass=name,
                    source=_source(tmp_path, f"{name}-{suffix}"),
                    member_path=f"{name}-{suffix}",
                )
            bundle.opened_at = now - dt.timedelta(seconds=1000 - index)
            identifiers.append(bundle.id)
    return identifiers


class _Night:
    """Drives one window: an injected clock, a draining sleep and the CLI's seams."""

    def __init__(
        self, engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: Any = None
    ) -> None:
        self.engine = engine
        self.monkeypatch = monkeypatch
        self.backend = backend or _TapeBackend()
        self.lock_path = tmp_path / "run" / "enqueue-held.lock"
        self.log_path = tmp_path / "state" / "window.jsonl"
        self.slept = 0.0
        self.sleeps: list[float] = []
        self.drain: Callable[[], bool] = lambda: True
        self.before_sleep: list[Callable[[], None]] = []
        self.enqueue_calls = 0
        self.rate = 1_000_000.0
        monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: self.backend)
        for handler in ("bundle_sweep", "bundle_repair"):
            monkeypatch.setattr(
                f"sutradhara.jobs.handlers.{handler}.make_archive_builder",
                lambda **kw: self.builder(),
            )
        self.builder: Callable[[], Any] = LocalArchiveBuilder
        monkeypatch.setattr(archive_window, "enqueue_held_deliveries", self._enqueue_pass)
        self.on_enqueue: Callable[[], None] = lambda: None

    def _enqueue_pass(self, session: Session) -> list[str]:
        self.enqueue_calls += 1
        self.on_enqueue()
        return []

    def now(self) -> dt.datetime:
        # Never a time frozen at the test's start: conditions and jobs are
        # stamped with the real clock, and a simulated wait must carry a
        # condition past its backoff as a real one would.
        return dt.datetime.now(dt.UTC) + dt.timedelta(seconds=self.slept)

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        for hook in list(self.before_sleep):
            hook()
        if self.drain():
            JobWorker(self.engine, config=WorkerConfig(executor_workers=1)).drain()
        self.slept += seconds

    def run(self, seconds: float = 3600) -> WindowResult:
        """Run the runner function itself for ``seconds`` of simulated time."""
        config = WindowConfig(
            library_serial="LL01-SERIAL",
            bay=0,
            rate_bytes_per_s=self.rate,
            probe_paths=(),
            probe_timeout_s=20.0,
            timezone=SITE,
        )
        return run_window(
            self.engine,
            until=self.now() + dt.timedelta(seconds=seconds),
            config=config,
            log_path=self.log_path,
            now=self.now,
            sleep=self.sleep,
        )

    def cli_environment(self) -> None:
        self.monkeypatch.setenv("SUTRA_WINDOW_LIBRARY_SERIAL", "LL01-SERIAL")
        self.monkeypatch.setenv("SUTRA_WINDOW_BAY", "0")
        self.monkeypatch.setenv("SUTRA_WINDOW_RATE_BYTES_PER_S", str(self.rate))
        self.monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", str(self.lock_path))
        self.monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(self.log_path))
        self.monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE", raising=False)
        self.monkeypatch.delenv("SUTRA_SHARE_SENTINELS", raising=False)
        self.monkeypatch.setattr(archive_cli, "make_engine", lambda: self.engine)
        self.monkeypatch.setattr(archive_cli, "_window_now", self.now)
        self.monkeypatch.setattr(archive_cli, "_window_sleep", self.sleep)

    def cli(self, minutes: int = 12):
        """Run ``sutra archive window --until`` a wall time ``minutes`` ahead (to the minute)."""
        self.cli_environment()
        until = (self.now() + dt.timedelta(minutes=minutes)).astimezone(SITE).strftime("%H:%M")
        return CliRunner().invoke(cli, ["archive", "window", "--until", until])

    def lines(self) -> list[dict[str, Any]]:
        if not self.log_path.exists():
            return []
        return [json.loads(line) for line in self.log_path.read_text().splitlines()]

    def jobs(self) -> list[Job]:
        with Session(self.engine) as session:
            return list(session.scalars(select(Job).order_by(Job.id)))

    def status(self, bundle_id: str) -> str:
        with Session(self.engine) as session:
            bundle = session.get(Bundle, bundle_id)
            assert bundle is not None
            return bundle.status

    def verified(self, bundle_id: str) -> bool:
        with Session(self.engine) as session:
            status = bundle_replication_status(session, bundle_id)
            return bool(status["want"]) and bool(status["complete"])


def _lock_is_held(path: Path) -> bool:
    with path.open("a+") as probe:
        try:
            fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(probe.fileno(), fcntl.LOCK_UN)
        return False


# --- W5: a good night ---------------------------------------------------------


def test_w5_good_night_flushes_due_batches_one_job_at_a_time(engine, tmp_path, monkeypatch):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.tape_uuid = "0f" * 16
    held_under_lock: list[bool] = []
    night.on_enqueue = lambda: held_under_lock.append(_lock_is_held(night.lock_path))

    before = night.now()
    result = night.cli()
    after = night.now()

    assert result.exit_code == 0, (result.output, result.exception)
    assert result.output.splitlines() == ["deadline"]
    (line,) = night.lines()
    assert set(line) == LINE_KEYS
    assert line["stop_reason"] == "deadline"
    assert line["stop_detail"] is None
    assert line["selected"] == [first, second]
    assert line["flushed"] == [first, second]
    assert (line["repaired"], line["rolled"], line["blocked_repairs"]) == ([], [], [])
    assert (line["failed"], line["enqueue_errors"]) == ([], [])
    assert line["last_tape"] == "0f" * 16
    started_at = dt.datetime.fromisoformat(line["started_at"])
    assert before <= started_at <= after
    assert line["date"] == started_at.astimezone(SITE).strftime("%Y-%m-%d")
    for key in ("started_at", "ended_at", "until"):
        assert dt.datetime.fromisoformat(line[key]).utcoffset() == dt.timedelta(0)
    assert line["ended_at"] >= line["until"] > line["started_at"]
    jobs = night.jobs()
    assert [(job.kind, job.priority, job.required_resources) for job in jobs] == [
        ("bundle-sweep", -10, []),
        ("bundle-sweep", -10, []),
    ]
    assert [job.params for job in jobs] == [{"max_flushes": 1, "exclude": []}] * 2
    assert all(job.status == JobStatus.SUCCEEDED for job in jobs)
    assert jobs[0].finished_at <= jobs[1].created_at  # one write attempt at a time
    assert night.verified(first)
    assert night.verified(second)
    # The enqueue pass ran each cycle, under the lock the window holds.
    assert night.enqueue_calls >= 3
    assert held_under_lock == [True] * night.enqueue_calls
    assert not _lock_is_held(night.lock_path)


def test_w5_a_flushed_batch_without_a_read_back_is_recorded_as_failed(
    engine, tmp_path, monkeypatch
):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.unmeasured_pools = {"pool-w0"}

    result = night.run(seconds=600)

    # Recorded as failed: a succeeded job and a sealed bundle prove nothing alone.
    assert result.line["failed"] == [
        {
            "id": first,
            "lane": "flush",
            "kind": "unverified-copy",
            "text": "sealed; the copy is not verified by read-back",
        }
    ]
    assert result.line["flushed"] == []
    assert night.status(first) == "sealed"
    assert not night.verified(first)
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    # Excluded from both lanes: one sweep, and no repair started for it in this
    # window (the fan-out's own pending `verify` job is not a write attempt).
    kinds = [job.kind for job in night.jobs()]
    assert kinds.count("bundle-sweep") == 1
    assert "bundle-repair" not in kinds


# --- W10: share and claim -----------------------------------------------------


def test_w10_share_faults_and_lost_claims_are_not_failures(engine, tmp_path, monkeypatch):
    from sutradhara import archive_sweeper
    from sutradhara.archive_bundle import BundleClaimLost

    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)

    window_probe = [False]  # the window's own first probe fails: a share fault
    monkeypatch.setattr(
        archive_window, "probe_share", lambda paths, timeout_s: (window_probe or [True]).pop(0)
    )
    flush_probe = [False, False]  # two flushes find the share faulty themselves
    monkeypatch.setattr(
        "sutradhara.archive_fanout.probe_share",
        lambda paths, timeout_s: (flush_probe or [True]).pop(0),
    )
    real_flush = archive_sweeper.flush_bundle
    lost = [True]

    def flush(session, **kwargs):
        if not flush_probe and lost:
            lost.pop()
            raise BundleClaimLost(f"bundle {kwargs['bundle_id']!r} lost its claim")
        return real_flush(session, **kwargs)

    monkeypatch.setattr(archive_sweeper, "flush_bundle", flush)
    real_selection = archive_sweeper.due_selection
    empty = [True]

    def selection(session, max_flushes, **kwargs):
        if not lost and empty:
            empty.pop()
            return []
        return real_selection(session, max_flushes, **kwargs)

    monkeypatch.setattr(archive_sweeper, "due_selection", selection)

    result = night.run(seconds=3600)

    # The window goes on: neither share fault was counted or excluded a bundle.
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert result.line["flushed"] == [first, second]
    assert result.line["failed"] == []
    assert (window_probe, flush_probe, lost, empty) == ([], [], [], [])
    # A false probe waits 300 s and writes nothing; each share failure and the
    # empty selection wait 300 s too; the lost claim selects again at once.
    assert night.sleeps[0] == 300
    assert night.backend.writes == ["pool-w0", "pool-w1"]
    jobs = night.jobs()
    assert [job.kind for job in jobs] == ["bundle-sweep"] * 6
    assert all(job.params["exclude"] == [] for job in jobs)
    waits = [index for index, seconds in enumerate(night.sleeps) if seconds == 300]
    assert len(waits) >= 4


def test_flush_named_t4_four_preclaim_failures_then_success(engine, tmp_path, monkeypatch):
    """Four failed pre-claim probes must not set aside the batch."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    monkeypatch.setattr(archive_window, "probe_share", lambda paths, timeout_s: True)
    answers = [False] * 4
    monkeypatch.setattr(
        "sutradhara.archive_fanout.probe_share",
        lambda paths, timeout_s: (answers or [True]).pop(0),
    )
    result = night.run(seconds=1500)

    assert result.line["failed"] == []
    assert result.line["flushed"] == [first]
    assert night.verified(first)
    assert answers == []
    assert len(night.jobs()) == 5


# --- W11: bay and time ----------------------------------------------------------


def test_w11_unknown_bay_ends_before_any_submit(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.bay = "unknown"
    result = night.run()
    assert (result.stop_reason, result.exit_code) == ("bay-unknown", 2)
    assert night.jobs() == []
    assert night.backend.bay_calls[0] == ("LL01-SERIAL", 0)
    assert night.sleeps == []


def test_w11_busy_bay_is_asked_every_minute_for_half_an_hour(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.bay = "busy"
    result = night.run(seconds=7200)
    assert (result.stop_reason, result.exit_code) == ("bay-busy", 2)
    assert night.sleeps == [60] * 30
    assert 1800 <= night.slept < 1860
    assert night.jobs() == []
    assert night.lines()[0]["stop_detail"] is None


def test_w11_busy_then_idle_goes_on(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.bay = ["busy", "busy", "idle"]
    result = night.run(seconds=900)
    assert night.sleeps[:2] == [60, 60]
    assert result.line["flushed"] == [first]
    assert result.stop_reason == "deadline"


def test_w11_a_batch_too_large_for_the_time_left_is_not_started(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.rate = 0.1  # 120 bytes need 1,200 s; the window has 600
    result = night.run(seconds=600)
    # Submits nothing: the rate check comes before the job.
    assert night.jobs() == []
    assert (result.stop_reason, result.exit_code) == ("insufficient-time", 0)
    assert result.line["stop_detail"] is None
    assert result.line["selected"] == []
    assert night.status(first) == "open"
    night.rate = 0.25  # 480 s: it fits
    assert night.run(seconds=600).line["flushed"] == [first]


def test_w11_a_job_unfinished_at_the_deadline_is_left_to_the_worker(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False
    result = night.run(seconds=600)  # less than the 900 s an unclaimed job is given
    (job,) = night.jobs()
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert result.stop_detail == f"job {job.id} (bundle-sweep) was still pending at the deadline"
    assert job.status == JobStatus.PENDING
    assert result.line["selected"] == [first]
    assert result.line["flushed"] == []
    assert night.status(first) == "open"


# --- W12: the lock --------------------------------------------------------------


def test_w12_waits_for_the_lock_and_then_runs(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.lock_path.parent.mkdir(parents=True)
    with night.lock_path.open("a+") as holder:
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        def release() -> None:
            if night.slept >= 5:  # this sleep carries the clock to 10 s
                fcntl.flock(holder.fileno(), fcntl.LOCK_UN)

        night.before_sleep.append(release)
        result = night.cli()
    lines = result.output.splitlines()
    # Waits and then runs.
    assert lines == [
        "waiting for the enqueue lock (an enqueue-held pass or another window holds it), "
        "up to 1800 s",
        "enqueue lock taken after 10 s",
        "deadline",
    ]
    assert result.exit_code == 0
    assert night.sleeps[:2] == [5, 5]
    assert night.lines()[0]["flushed"] == [first]


def test_w12_gives_up_after_1800_seconds_and_writes_no_line(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False
    night.lock_path.parent.mkdir(parents=True)
    with night.lock_path.open("a+") as holder:
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = night.cli(minutes=120)
    assert result.exit_code == 1
    assert result.output.splitlines() == [
        "waiting for the enqueue lock (an enqueue-held pass or another window holds it), "
        "up to 1800 s",
        "Error: another window or enqueue-held pass holds the lock",
    ]
    assert night.sleeps == [5] * 360
    assert night.lines() == []
    assert not night.log_path.exists()
    assert night.jobs() == []
    assert night.enqueue_calls == 0


def test_w12_enqueue_held_and_a_second_window_stand_aside(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    helper_calls: list[bool] = []
    monkeypatch.setattr(
        archive_cli, "enqueue_held_deliveries", lambda session: helper_calls.append(True) or []
    )
    inner: dict[str, Any] = {}

    def during_the_window() -> None:
        if inner:
            return
        inner["enqueue"] = CliRunner().invoke(cli, ["archive", "enqueue-held"])
        night.drain = lambda: False
        inner["window"] = CliRunner().invoke(cli, ["archive", "window", "--until", "07:30"])
        night.drain = lambda: True

    night.on_enqueue = during_the_window
    result = night.cli(minutes=45)

    assert inner["enqueue"].exit_code == 0
    assert inner["enqueue"].output.splitlines() == [
        "skipped: a window or another enqueue-held pass holds the lock"
    ]
    assert helper_calls == []
    # Two windows never run together: the second waited its 1,800 s and left.
    assert inner["window"].exit_code == 1
    assert "another window or enqueue-held pass holds the lock" in inner["window"].output
    assert result.exit_code == 0
    assert result.output.splitlines() == ["deadline"]  # free at the first try: no lock line
    (line,) = night.lines()
    assert line["flushed"] == [first]
    # With the lock free again, enqueue-held runs its pass.
    after = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    assert after.exit_code == 0
    assert helper_calls == [True]


# --- W13: configuration and verbs -----------------------------------------------


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SUTRA_WINDOW_LIBRARY_SERIAL", None),
        ("SUTRA_WINDOW_LIBRARY_SERIAL", ""),
        ("SUTRA_WINDOW_BAY", None),
        ("SUTRA_WINDOW_BAY", "bay-1"),
        ("SUTRA_WINDOW_BAY", "-1"),
        ("SUTRA_WINDOW_RATE_BYTES_PER_S", None),
        ("SUTRA_WINDOW_RATE_BYTES_PER_S", "0"),
        ("SUTRA_WINDOW_RATE_BYTES_PER_S", "nan"),
        ("SUTRA_WINDOW_RATE_BYTES_PER_S", "fast"),
        ("SUTRA_SHARE_SENTINELS", ""),
        ("SUTRA_ENQUEUE_LOCK_PATH", "run/enqueue-held.lock"),
        ("SUTRA_WINDOW_LOG_PATH", "window.jsonl"),
        ("SUTRA_WINDOW_TIMEZONE", "Mars/Olympus_Mons"),
        ("SUTRA_WINDOW_TIMEZONE", ""),
        ("SUTRA_WINDOW_TIMEZONE", "../etc"),
    ],
)
def test_w13_a_bad_setting_exits_1_naming_it_before_the_lock(
    engine, tmp_path, monkeypatch, variable, value
):
    night = _Night(engine, tmp_path, monkeypatch)
    night.cli_environment()
    if value is None:
        monkeypatch.delenv(variable)
    else:
        monkeypatch.setenv(variable, value)
    result = CliRunner().invoke(cli, ["archive", "window", "--until", "07:30"])
    assert result.exit_code == 1, result.output
    assert variable in result.output
    assert not night.lock_path.exists()  # before the lock
    assert night.lines() == []
    assert night.sleeps == []


def test_w13_a_bad_site_setting_stops_enqueue_held_too(engine, tmp_path, monkeypatch):
    night = _Night(engine, tmp_path, monkeypatch)
    night.cli_environment()
    monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", "relative.lock")
    result = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    assert result.exit_code == 1
    assert "SUTRA_ENQUEUE_LOCK_PATH" in result.output


def test_w13_until_is_the_next_occurrence_in_the_site_zone(engine, tmp_path, monkeypatch):
    night = _Night(engine, tmp_path, monkeypatch)
    night.cli_environment()
    start = dt.datetime(2026, 11, 27, 14, 0, tzinfo=dt.UTC)  # 19:30 in Asia/Kolkata
    monkeypatch.setattr(archive_cli, "_window_now", lambda: start)
    seen: list[tuple[dt.datetime, WindowConfig, Path]] = []

    def capture(engine, *, until, config, log_path, now, sleep, notice=None):
        seen.append((until, config, log_path))
        return WindowResult("deadline", None, {})

    monkeypatch.setattr(archive_cli, "run_window", capture)
    assert CliRunner().invoke(cli, ["archive", "window", "--until", "07:30"]).exit_code == 0
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    assert CliRunner().invoke(cli, ["archive", "window", "--until", "07:30"]).exit_code == 0
    # The next morning in the site's zone, and another instant in another zone.
    assert seen[0][0] == dt.datetime(2026, 11, 28, 2, 0, tzinfo=dt.UTC)
    assert seen[1][0] == dt.datetime(2026, 11, 28, 7, 30, tzinfo=dt.UTC)
    assert (seen[0][1].timezone, seen[1][1].timezone) == (SITE, ZoneInfo("UTC"))
    assert seen[0][1] == WindowConfig("LL01-SERIAL", 0, night.rate, (), 20.0, SITE)
    assert seen[0][2] == night.log_path
    # A wall time later the same day is today's; one already passed is tomorrow's.
    assert next_deadline(start, dt.time(19, 31), SITE) == start + dt.timedelta(minutes=1)
    assert next_deadline(start, dt.time(19, 30), SITE) == start + dt.timedelta(days=1)


def test_w13_site_settings_move_the_lock_and_the_log(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.lock_path = tmp_path / "elsewhere" / "the.lock"
    night.log_path = tmp_path / "elsewhere" / "log" / "nights.jsonl"
    result = night.cli()
    assert result.exit_code == 0, result.output
    assert night.lock_path.exists()
    assert night.lines()[0]["flushed"] == [first]
    moved = tmp_path / "third" / "enqueue.lock"
    monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", str(moved))
    monkeypatch.setattr(archive_cli, "enqueue_held_deliveries", lambda session: [])
    assert CliRunner().invoke(cli, ["archive", "enqueue-held"]).exit_code == 0
    assert moved.exists()


def test_w13_verbs_and_usage_errors():
    runner = CliRunner()
    assert runner.invoke(cli, ["archive", "window", "--help"]).exit_code == 0
    assert runner.invoke(cli, ["archive", "window", "report", "--help"]).exit_code == 0
    assert runner.invoke(cli, ["archive", "window"]).exit_code == 2
    assert runner.invoke(cli, ["archive", "window", "--until", "7:30"]).exit_code == 2
    assert runner.invoke(cli, ["archive", "window", "--until", "24:00"]).exit_code == 2
    assert runner.invoke(cli, ["archive", "window", "--until", "07:30", "report"]).exit_code == 2


def test_w13_an_enqueue_refusal_is_listed_and_the_due_batch_still_written(
    engine, tmp_path, monkeypatch
):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    refusal = "held enqueue refused: a-held: member name collides; z-held: transform renames"

    def refuse() -> None:
        raise ArchiveEnqueueError(refusal)

    night.on_enqueue = refuse
    result = night.cli()
    # Still written: a delivery that cannot be enqueued does not stop a due batch.
    assert night.status(first) == "sealed"
    assert result.exit_code == 0, (result.output, result.exception)
    (line,) = night.lines()
    assert line["flushed"] == [first]
    assert line["enqueue_errors"] == [refusal]  # once, however many cycles saw it
    assert night.enqueue_calls >= 3
    assert line["stop_reason"] == "deadline"


# --- W14: a job no worker claims ------------------------------------------------


def test_w14_nothing_running_ends_with_worker_not_claiming(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False
    result = night.cli(minutes=120)
    (job,) = night.jobs()
    (line,) = night.lines()
    # Ends with `worker not claiming`, 900 s after the submit.
    assert line["stop_reason"] == "worker not claiming"
    assert result.exit_code == 2
    assert line["stop_detail"] == f"job {job.id} (bundle-sweep) was still pending after 900 s"
    assert night.sleeps == [5] * 180
    assert job.status == JobStatus.PENDING
    assert result.output.splitlines() == [
        "worker not claiming",
        "The window's job was not claimed by a worker within 15 minutes, so nothing was "
        "written after that. Check that the Sutradhara worker is running.",
    ]
    assert line["selected"] == [first]


def test_w14_a_worker_that_claims_within_900_seconds_is_followed(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: night.slept >= 890
    result = night.run(seconds=7200)
    assert result.line["flushed"] == [first]
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)


def test_w14_an_unclaimed_repair_job_ends_the_window_too(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False
    with session_scope(engine) as session:
        job_id = submit(session, "bundle-repair", {"bundle_id": "bundle-by-hand"}).id
    result = night.run(seconds=7200)
    assert (result.stop_reason, result.exit_code) == ("worker not claiming", 2)
    assert result.stop_detail == f"job {job_id} (bundle-repair) was still pending after 900 s"
    assert [job.id for job in night.jobs()] == [job_id]  # nothing new beside a live repair


def _stand_in(engine: Engine) -> int:
    """A job of another kind that is `running` and that nothing submits or runs."""
    with session_scope(engine) as session:
        job = submit(session, "verify")
        job.status = JobStatus.RUNNING
        job.started_at = dt.datetime.now(dt.UTC)
        return job.id


def test_w14_a_busy_worker_is_not_a_dead_one(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False  # a drain would reset the stand-in to pending
    busy = _stand_in(engine)
    result = night.run(seconds=3600)
    # Does not end at 900 s: while any job runs the window keeps following.
    assert result.stop_reason == "deadline"
    assert night.slept >= 3590
    sweep = night.jobs()[-1]
    assert result.exit_code == 0
    assert result.stop_detail == (
        f"job {sweep.id} (bundle-sweep) was still pending at the deadline; "
        f"job {busy} (verify) was running"
    )
    assert sweep.status == JobStatus.PENDING
    assert night.status(first) == "open"


def test_w14_the_count_starts_again_after_the_last_running_job(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.drain = lambda: False
    busy = _stand_in(engine)

    def finish() -> None:
        if night.slept >= 1200:
            with session_scope(engine) as session:
                job = session.get(Job, busy)
                job.status = JobStatus.SUCCEEDED
                job.finished_at = dt.datetime.now(dt.UTC)
            night.before_sleep.remove(finish)

    night.before_sleep.append(finish)
    result = night.run(seconds=7200)
    # Not at the first poll after 1,200 s: 900 s after the last poll that found it running.
    assert 2095 <= night.slept <= 2110
    assert (result.stop_reason, result.exit_code) == ("worker not claiming", 2)
    sweep = night.jobs()[-1]
    assert result.stop_detail == f"job {sweep.id} (bundle-sweep) was still pending after 900 s"


# --- W6: repair first -----------------------------------------------------------

REFUSAL = "Remanence write session at 'unix:///run/rem.sock' failed: UNAVAILABLE: c3b refusal"


def _seal_without_copy(night: _Night, pool: str, text: str = REFUSAL) -> None:
    """Flush the oldest due bundle against a refusing pool: sealed, no copy, in backoff."""
    night.backend.refuse[pool] = [text]
    with session_scope(night.engine) as session:
        submit(session, "bundle-sweep", {"max_flushes": 1})
    JobWorker(night.engine, config=WorkerConfig(executor_workers=1)).drain()


def _condition(engine: Engine, bundle_id: str) -> ReconciliationCondition:
    with Session(engine) as session:
        return session.scalars(
            select(ReconciliationCondition).where(
                ReconciliationCondition.domain == "bundle_copy",
                ReconciliationCondition.target_key == bundle_id,
            )
        ).one()


def _set_condition(engine: Engine, bundle_id: str, *, blocked: bool = False) -> None:
    """Make a bundle's repair due now, or park it as blocked."""
    with session_scope(engine) as session:
        row = session.scalars(
            select(ReconciliationCondition).where(ReconciliationCondition.target_key == bundle_id)
        ).one()
        if blocked:
            row.condition, row.reason, row.attempt_count = "blocked", "give-up", 3
            row.next_eligible_at = None
        else:
            row.next_eligible_at = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1)


def test_w6_a_due_repair_is_followed_before_any_sweep_is_submitted(engine, tmp_path, monkeypatch):
    first, second, third = _due_bundles(engine, tmp_path, 3)
    night = _Night(engine, tmp_path, monkeypatch)
    _seal_without_copy(night, "pool-w0")
    _seal_without_copy(night, "pool-w1")
    assert (night.status(first), night.status(second)) == ("sealed", "sealed")
    _set_condition(engine, first)
    _set_condition(engine, second, blocked=True)
    live_at_each_sleep: list[list[str]] = []

    def live() -> None:
        live_at_each_sleep.append(
            [job.kind for job in night.jobs() if job.status == JobStatus.PENDING]
        )

    night.before_sleep.append(live)
    result = night.run(seconds=900)

    kinds = [job.kind for job in night.jobs()]
    # The repair job is followed before any sweep is submitted.
    assert kinds == ["bundle-sweep", "bundle-sweep", "bundle-repair", "bundle-sweep"]
    assert live_at_each_sleep[:2] == [["bundle-repair"], ["bundle-sweep"]]
    repair, sweep = night.jobs()[2:]
    assert (repair.priority, repair.required_resources) == (0, [])
    assert repair.params == {"bundle_id": first}
    assert repair.finished_at <= sweep.created_at
    assert result.line["repaired"] == [first]
    assert result.line["flushed"] == [third]
    assert result.line["selected"] == [third]
    assert night.verified(first)
    # A blocked repair is listed and never reopened by the window.
    assert result.line["blocked_repairs"] == [second]
    blocked = _condition(engine, second)
    assert (blocked.condition, blocked.attempt_count) == ("blocked", 3)
    assert not night.verified(second)
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)


def test_w6_discovery_pages_by_raw_sealed_rows(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    _seal_without_copy(night, "pool-w0")
    with session_scope(engine) as session:
        # A row's condition is only created by discovery: remove it, and put
        # 1,000 sealed rows that yield no observation on the page before it.
        session.delete(
            session.scalars(
                select(ReconciliationCondition).where(ReconciliationCondition.target_key == first)
            ).one()
        )
        for index in range(1000):
            name = f"a-bare-{index:04d}"
            session.add(Bundle(id=name, **bundle_kwargs(seed=name), status="sealed"))
    pages: list[tuple[int | None, int]] = []
    real_discover = spine.discover

    def discover(session, domain, *, batch=1000, cursor=None):
        count = real_discover(session, domain, batch=batch, cursor=cursor)
        pages.append((cursor, count))
        return count

    monkeypatch.setattr(spine, "discover", discover)
    result = night.run(seconds=600)
    # Offset 1000 is asked although the first page yielded no observation.
    assert pages[:2] == [(0, 0), (1000, 1)]
    assert result.line["repaired"] == [first]
    assert night.verified(first)


@pytest.mark.parametrize("left", ["repair", "sweep"])
def test_w6_a_live_write_job_is_followed_and_nothing_new_is_submitted(
    engine, tmp_path, monkeypatch, left
):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    if left == "repair":
        _seal_without_copy(night, "pool-w0")
        with session_scope(engine) as session:
            left_id = bundle_copy.reconcile_target(session, first).id
    else:
        with session_scope(engine) as session:
            left_id = submit(
                session,
                "bundle-sweep",
                {"max_flushes": 1, "exclude": []},
                priority=-10,
                dedupe_key="archive-window:bundle-sweep",
            ).id
    before = len(night.jobs())
    seen: list[list[int]] = []
    night.before_sleep.append(
        lambda: seen.append([job.id for job in night.jobs() if job.status == JobStatus.PENDING])
    )
    result = night.run(seconds=900)
    # Followed, with nothing new submitted beside it.
    assert seen[0] == [left_id]
    assert len(night.jobs()) == before + 1  # only the flush of the other batch, afterwards
    if left == "repair":
        assert result.line["repaired"] == [first]
    assert result.line["flushed"] == ([second] if left == "repair" else [first, second])
    assert result.line["failed"] == []


# --- W7: what a failed write means ----------------------------------------------

OPEN = "Remanence OpenWriteSession at 'unix:///run/rem.sock' failed: "
SESSION = "Remanence write session at 'unix:///run/rem.sock' failed: "
NO_WRITABLE = (
    OPEN + "FAILED_PRECONDITION: pool pool-w0 has no writable tapes (1 rejection(s)): "
    "tape VOL001L9: "
)
MAINTENANCE = "is sealed, seal-due or finalizing; maintenance must complete before Object admission"
ROLL = SESSION + (
    "FAILED_PRECONDITION: terminal finalization is decided, "
    "reopen against the pool to roll placement"
)
TORN = OPEN + "UNAVAILABLE: append suffix at LBA 4096 could not be proven empty"
_INVALIDATED = (
    "tape identity invalidated: proved generation 0, current generation {}; "
    "re-establish media proof before writing"
)
# A torn end refused without the mark, in the daemon's two wordings. The suffix
# READ with no bytes moved, with part of a block moved and with no answer; then a
# named tail's READ with part of a block moved, with no answer and with no bytes moved.
UNMARKED_TORN = [
    OPEN + "UNAVAILABLE: append suffix at LBA 6: drive rejected the command: "
    "SCSI check condition (bytes_transferred=0): "
    "sense=[f0, 00, 03, 00, 04, 00, 00, 18, 00, 00, 00, 00, 11, 00, 00, 00, "
    "00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00, 00]",
    OPEN + "UNAVAILABLE: append suffix at LBA 21782: drive rejected the command: "
    "SCSI check condition (bytes_transferred=91484): "
    "sense=[f0, 00, 03, 00, 02, 9a, a4, 18, 00, 00, 00, 00, 11, 00, 00, 00, "
    "00, 00, 00, 00, 00, 00, 50, 84, 00, 00, 00, 00, 00, 00, 00, 00]",
    OPEN + "UNAVAILABLE: append suffix at LBA 21782: transport error (completion unknown): "
    "SG_IO transport error: status=0x00 host_status=0x0003 driver_status=0x0000 info=0x00000000",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: phase=probe; "
    "kind=io; step_target_lba=21782; opcode=0x08; sense=03/11/00; sense_timing=current; "
    "host_status=unavailable; host_bytes_transferred=91484; bytes_transferred=91484; "
    "proof_elapsed_ms=371404 (probe start to returned error)",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(3) + "; admission evidence: phase=probe; "
    "kind=io; step_target_lba=34850; opcode=0x08; sense=unavailable; sense_timing=unavailable; "
    "host_status=0x0003; host_bytes_transferred=unavailable; bytes_transferred=unavailable; "
    "proof_elapsed_ms=912192 (probe start to returned error)",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: phase=probe; "
    "kind=io; step_target_lba=6; opcode=0x08; sense=03/11/00; sense_timing=current; "
    "host_status=unavailable; host_bytes_transferred=0; bytes_transferred=0; "
    "proof_elapsed_ms=12 (probe start to returned error)",
]
# Refusals that only look like it. The words alone; the probe's LOCATE; the probe's
# READ answered with a unit attention; a READ of the restoration step; no step
# returned an error; the client's own time limit.
NOT_TORN = [
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1),
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: phase=probe; "
    "kind=io; step_target_lba=21781; opcode=0x92; sense=03/11/00; sense_timing=current; "
    "host_status=unavailable; host_bytes_transferred=0; bytes_transferred=0; "
    "proof_elapsed_ms=5 (probe start to returned error)",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: phase=probe; "
    "kind=io; step_target_lba=21782; opcode=0x08; sense=06/29/00; sense_timing=current; "
    "host_status=unavailable; host_bytes_transferred=0; bytes_transferred=0; "
    "proof_elapsed_ms=5 (probe start to returned error)",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: phase=restoration; "
    "kind=io; step_target_lba=21782; opcode=0x08; sense=03/11/00; sense_timing=current; "
    "host_status=unavailable; host_bytes_transferred=0; bytes_transferred=0; "
    "restoration_elapsed_ms=5 (restoration start to returned error)",
    OPEN + "UNAVAILABLE: " + _INVALIDATED.format(1) + "; admission evidence: "
    "no probe or restoration error was returned",
    OPEN + "DEADLINE_EXCEEDED: Deadline Exceeded",
]

ENDING = [
    (NO_WRITABLE + 'tape is not ready for writing: state="sealed"', "load a blank tape"),
    (OPEN + "NOT_FOUND: pool pool-w0 has no eligible tapes", "load a blank tape"),
    (
        SESSION + "RESOURCE_EXHAUSTED: selected tape has insufficient capacity: "
        "object_size=240, raw_capacity=100, used=90",
        "load a blank tape",
    ),
    (NO_WRITABLE + MAINTENANCE, "tape needs its closing step"),
    (
        SESSION + "OUT_OF_RANGE: object too large for an empty tape: object_size=240",
        "file too large for one tape",
    ),
    (
        SESSION + "FAILED_PRECONDITION: pool pool-w0 rejected the Object on a fresh tape; "
        "no Object was written",
        "file too large for one tape",
    ),
    (f"{TORN} {archive_window.TORN_TAIL_MARK}", "tape end unreadable"),
]


@pytest.mark.parametrize(("text", "stop_reason"), ENDING)
def test_w7_a_media_refusal_ends_the_window_at_once(
    engine, tmp_path, monkeypatch, text, stop_reason
):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [text]
    result = night.run()
    assert (result.stop_reason, result.exit_code) == (stop_reason, 2)
    assert result.stop_detail == (
        f"sealed with no copy: transient-backend-failure: pool pool-w0: "
        f"transient-backend-failure: {text}"
    )
    assert night.backend.writes == ["pool-w0"]  # no second write attempt
    assert [job.kind for job in night.jobs()] == ["bundle-sweep"]
    assert result.line["selected"] == [first]
    assert (result.line["flushed"], result.line["failed"]) == ([], [])
    assert night.status(second) == "open"
    assert stop_reason in archive_window.OPERATOR_SENTENCES


@pytest.mark.parametrize(
    "detail", ["active tape-I/O fence", 'tape is not ready for writing: state="degraded"']
)
def test_w7_no_writable_tapes_with_another_fault_is_not_a_blank_tape(
    engine, tmp_path, monkeypatch, detail
):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [NO_WRITABLE + detail]
    result = night.run(seconds=600)
    # `other`: recorded and skipped; the substring alone is not a missing blank.
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert [(entry["id"], entry["lane"], entry["kind"]) for entry in result.line["failed"]] == [
        (first, "flush", "sealed-without-copy")
    ]
    assert result.line["failed"][0]["text"].endswith(NO_WRITABLE + detail)
    assert result.line["flushed"] == [second]


def test_w7_a_full_tape_is_a_roll_and_the_repair_lane_writes_the_batch(
    engine, tmp_path, monkeypatch
):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [ROLL]
    result = night.run(seconds=900)
    assert result.line["rolled"] == [first]
    # Once the condition's backoff has passed on the window's clock, it is repaired.
    assert result.line["repaired"] == [first]
    assert (result.line["failed"], result.line["flushed"]) == ([], [])
    assert [job.kind for job in night.jobs()] == ["bundle-sweep", "bundle-repair"]
    assert night.verified(first)
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)


def test_w7_the_class_table_in_order():
    probes: list[bool] = []

    def classify(kind: str, text: str, *, share_ok: bool = True) -> str:
        def probe() -> bool:
            probes.append(share_ok)
            return share_ok

        return archive_window.classify_failure(kind, text, probe=probe)

    marked = f"{TORN} {archive_window.TORN_TAIL_MARK}"
    assert classify("BundleClaimLost", marked) == "claim-lost"
    assert classify("ShareTransientError", marked) == "share"
    assert classify("sealed-without-copy", f"{marked}; {ROLL}") == "torn-end"
    # A torn end refused without the mark is known by the daemon's own words: in
    # both lanes, after the kind and before the roll.
    for index, text in enumerate(UNMARKED_TORN):
        behind = f"sealed with no copy: x: pool p: x: {text}"
        assert classify("sealed-without-copy", behind) == "torn-end", index
        assert classify("transient-backend-failure", f"{text}; {ROLL}") == "torn-end", index
        assert classify("BundleClaimLost", text) == "claim-lost", index
        assert classify("ShareTransientError", text) == "share", index
    # A refusal that only looks like it stays unrecognised.
    for index, text in enumerate(NOT_TORN):
        assert classify("sealed-without-copy", text) == "other", index
    # The mark alone, on a text that holds none of the daemon's torn-end words.
    mark_alone = f"{NOT_TORN[0]} {archive_window.TORN_TAIL_MARK}"
    assert classify("sealed-without-copy", mark_alone) == "torn-end"
    assert classify("sealed-without-copy", f"{mark_alone}; {ROLL}") == "torn-end"
    assert classify("sealed-without-copy", f"{ROLL}; {ENDING[4][0]}") == "rolled"
    assert classify("sealed-without-copy", f"{ENDING[4][0]}; {ENDING[2][0]}") == "too-large"
    # Insufficient capacity and "no eligible tapes" are a blank tape whatever else is said.
    assert classify("x", ENDING[2][0] + "; active tape-I/O fence") == "blank"
    assert classify("x", ENDING[1][0]) == "blank"
    assert classify("x", NO_WRITABLE + "no room") == "blank"
    assert classify("x", NO_WRITABLE + MAINTENANCE) == "closing"
    for fragment in (
        "ContradictedTapeAdmission",
        "tape is missing write geometry",
        "does not match pool configured block size",
        "parity tape already has committed contents",
        "active tape-I/O fence",
        "tape is not ready for writing: state=Degraded",
    ):
        assert classify("x", f"{NO_WRITABLE}{fragment}") == "other"
        assert classify("x", f"{NO_WRITABLE}{MAINTENANCE}; {fragment}") == "other"
    assert probes == []  # the daemon's own words never need the probe
    # A failure nothing explains is the share's when its text says so or the probe fails.
    assert classify("RuntimeError", "read member: Input/output error (os error 5)") == "share"
    assert probes == []
    assert classify("RuntimeError", "builder refused", share_ok=False) == "share"
    assert classify("RuntimeError", "builder refused") == "other"
    assert probes == [False, True]  # run once each time, and only then
    assert classify("sealed-without-copy", "copy failed (os error 5)", share_ok=False) == "other"
    assert classify("x", "Remanence write failed (os error 5)", share_ok=False) == "other"
    assert classify("failed", "") == "other"
    assert probes == [False, True, True]


# --- W8: the torn end -----------------------------------------------------------


def _next_batch_of(engine: Engine, tmp_path: Path, artifactclass: str, tag: str) -> str:
    """Another due bundle of a class whose earlier bundle is sealed: the same pool."""
    with session_scope(engine) as session:
        for suffix in ("a", "b"):
            bundle = _enqueue(
                session,
                artifactclass=artifactclass,
                source=_source(tmp_path, f"{artifactclass}-{tag}-{suffix}"),
                member_path=f"{artifactclass}-{tag}-{suffix}",
            )
        return bundle.id


@pytest.mark.parametrize(
    "text",
    [f"{TORN} {archive_window.TORN_TAIL_MARK}", *UNMARKED_TORN, NOT_TORN[0]],
    ids=[
        "marked",
        "suffix-zero",
        "suffix-part",
        "suffix-timeout",
        "named-part",
        "named-timeout",
        "named-zero",
        "words-alone",
    ],
)
def test_w8_a_refused_open_with_the_mark_ends_the_window(engine, tmp_path, monkeypatch, text):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    for tape in ("aa" * 16, "bb" * 16):  # two batches already on two tapes of the pool
        night.backend.tape_uuid = tape
        assert len(night.run(seconds=60).line["flushed"]) == 1
        cut = _next_batch_of(engine, tmp_path, "w0", tape[:2])
    night.backend.refuse["pool-w0"] = [text]
    writes = len(night.backend.writes)
    result = night.run(seconds=600)
    if text != NOT_TORN[0]:
        assert (result.stop_reason, result.exit_code) == ("tape end unreadable", 2)
        assert len(night.backend.writes) == writes + 1  # one attempt
        assert result.line["failed"] == []
        # Whole, as the line carries it: a long text is cut at 500 characters.
        detail = (
            f"sealed with no copy: transient-backend-failure: pool pool-w0: "
            f"transient-backend-failure: {text}"
        )
        assert result.stop_detail == detail[:500]
    else:
        # The refusal's opening words alone, with neither the mark nor the daemon's
        # evidence of a failed READ, are an unrecognised failure.
        assert (result.stop_reason, result.exit_code) == ("deadline", 0)
        assert [(entry["id"], entry["kind"]) for entry in result.line["failed"]] == [
            (cut, "sealed-without-copy")
        ]
    # The tape last written, from the catalogue's newest copy in that pool.
    assert result.line["last_tape"] == "bb" * 16
    assert result.line["selected"] == [cut]


# --- W9: one bad bundle does not end the night ----------------------------------


class _RefusingBuilder(LocalArchiveBuilder):
    """Fail the build of chosen bundles with an error nothing recognises."""

    def __init__(self, bad: set[str]) -> None:
        self.bad = bad

    def build(self, *, bundle, **kwargs):
        if bundle.id in self.bad:
            raise RuntimeError("builder refused this bundle")
        return super().build(bundle=bundle, **kwargs)


def test_w9a_a_bundle_that_fails_before_sealing_is_skipped(engine, tmp_path, monkeypatch):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    night.builder = lambda: _RefusingBuilder({first})
    result = night.run(seconds=120)
    # The next is flushed: the first is excluded for the rest of this window.
    assert result.line["flushed"] == [second]
    assert result.line["failed"] == [
        {
            "id": first,
            "lane": "flush",
            "kind": "RuntimeError",
            "text": "builder refused this bundle",
        }
    ]
    assert night.status(first) == "open"
    assert [job.params["exclude"] for job in night.jobs()] == [[], [first]]
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)


def test_w9b_a_bundle_sealed_without_a_copy_is_left_to_the_next_window(
    engine, tmp_path, monkeypatch
):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [REFUSAL]
    result = night.run(seconds=900)
    # The repair lane does not take it, though its condition came due meanwhile.
    assert [job.kind for job in night.jobs()] == ["bundle-sweep"]
    condition = _condition(engine, first)
    assert condition.condition == "backoff"
    assert condition.next_eligible_at.replace(tzinfo=dt.UTC) < night.now()
    assert night.sleeps.count(300) >= 2
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert [(entry["id"], entry["kind"]) for entry in result.line["failed"]] == [
        (first, "sealed-without-copy")
    ]
    assert len(result.line["failed"][0]["text"]) <= 500
    # The next window tries it again.
    again = night.run(seconds=600)
    assert again.line["repaired"] == [first]


@pytest.mark.parametrize("lane", ["flush", "repair"])
def test_w9c_two_unrecognised_failures_in_a_row_end_the_window(engine, tmp_path, monkeypatch, lane):
    first, second, third = _due_bundles(engine, tmp_path, 3)
    night = _Night(engine, tmp_path, monkeypatch)
    if lane == "repair":
        for bundle_id, pool in ((first, "pool-w0"), (second, "pool-w1")):
            _seal_without_copy(night, pool)
            _set_condition(engine, bundle_id)
    night.backend.refuse = {"pool-w0": [REFUSAL], "pool-w1": [REFUSAL + " again"]}
    result = night.run(seconds=900)
    assert (result.stop_reason, result.exit_code) == (f"{lane} failed", 2)
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [
        (first, lane),
        (second, lane),
    ]
    assert result.stop_detail.endswith(REFUSAL + " again")
    assert night.status(third) == "open"  # nothing more was built
    assert (result.line["flushed"], result.line["repaired"]) == ([], [])


def test_w9d_a_success_between_two_failures_resets_the_count(engine, tmp_path, monkeypatch):
    first, second, third = _due_bundles(engine, tmp_path, 3)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse = {"pool-w0": [REFUSAL], "pool-w2": [REFUSAL]}
    result = night.run(seconds=900)
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert result.line["flushed"] == [second]
    assert [entry["id"] for entry in result.line["failed"]] == [first, third]
    assert "bundle-repair" not in [job.kind for job in night.jobs()]


# --- fix round FR1: X1, X2, X4, X5 -----------------------------------------------


class _FixNight(_Night):
    """A night that hears the window's notices and can keep the real enqueue pass."""

    def __init__(self, engine, tmp_path, monkeypatch, *, real_enqueue: bool = False) -> None:
        real = archive_window.enqueue_held_deliveries
        super().__init__(engine, tmp_path, monkeypatch)
        self.notices: list[str] = []
        if real_enqueue:
            monkeypatch.setattr(archive_window, "enqueue_held_deliveries", real)

    def run(self, seconds: float = 3600) -> WindowResult:
        config = WindowConfig("LL01-SERIAL", 0, self.rate, (), 20.0, SITE)
        return run_window(
            self.engine,
            until=self.now() + dt.timedelta(seconds=seconds),
            config=config,
            log_path=self.log_path,
            now=self.now,
            sleep=self.sleep,
            notice=self.notices.append,
        )

    def cli_until(self, seconds: float) -> Any:
        """Run the command with its deadline ``seconds`` after its start."""
        self.cli_environment()
        now = self.now()
        self.slept += (60 - now.second - now.microsecond / 1_000_000 - seconds) % 60
        until = (self.now() + dt.timedelta(seconds=seconds + 1)).astimezone(SITE)
        return CliRunner().invoke(cli, ["archive", "window", "--until", until.strftime("%H:%M")])


def test_x1_a_job_that_ends_as_the_deadline_passes_is_still_judged(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _FixNight(engine, tmp_path, monkeypatch)
    result = night.run(seconds=4.5)  # the first poll's sleep drains the worker and passes it
    # Is in `flushed`: the ended job is judged before the deadline is tested.
    assert result.line["flushed"] == [first]
    assert (result.stop_reason, result.exit_code, result.stop_detail) == ("deadline", 0, None)
    assert len(night.sleeps) == 1
    assert night.sleeps[0] < 5
    assert result.line["ended_at"] >= result.line["until"]


def test_x1_a_stop_judged_at_the_deadline_is_still_heard_of(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _FixNight(engine, tmp_path, monkeypatch)
    text = f"{TORN} {archive_window.TORN_TAIL_MARK}"
    night.backend.refuse["pool-w0"] = [text]
    result = night.cli_until(4.5)
    (line,) = night.lines()
    assert line["stop_reason"] == "tape end unreadable"
    assert result.exit_code == 2
    assert line["stop_detail"].endswith(text)
    assert result.output.splitlines() == [
        "tape end unreadable",
        archive_window.OPERATOR_SENTENCES["tape end unreadable"],
    ]
    assert len(night.sleeps) == 1
    assert line["ended_at"] >= line["until"]


def _broken_backend(engine: Engine, monkeypatch: pytest.MonkeyPatch, night: _Night) -> str:
    """Add a row whose backend cannot be built; return the notice it must cause."""
    from sutradhara.backend.factory import BackendNotConfigured

    with session_scope(engine) as session:
        row = Backend(
            name="broken", kind=BackendKind.REM_TAPE, tier=BackendTier.SELF_DESCRIBING, config={}
        )
        session.add(row)
        session.flush()
        row_id = row.id

    def build(row: Backend) -> Any:
        if row.name == "broken":
            raise BackendNotConfigured("backend 'broken' has no daemon_endpoint\nsecond line")
        return night.backend

    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", build)
    return (
        f"backend {row_id} (rem_tape) could not be built: backend 'broken' has no daemon_endpoint"
    )


def test_x2_an_unbuildable_backend_row_gives_no_answer_and_is_named_once(
    engine, tmp_path, monkeypatch
):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _FixNight(engine, tmp_path, monkeypatch)
    notice = _broken_backend(engine, monkeypatch, night)
    try:
        ran: Any = night.run(seconds=600)
    except Exception as exc:
        ran = exc
    # The window runs: the row gives no answer; it does not end the night.
    assert isinstance(ran, WindowResult), repr(ran)
    assert ran.line["flushed"] == [first, second]
    assert (ran.stop_reason, ran.exit_code) == ("deadline", 0)
    assert len(night.backend.bay_calls) >= 3  # the bay was asked in more than one cycle
    assert night.notices == [notice]  # and the row was named exactly once
    assert set(ran.line) == LINE_KEYS  # no key is added to the line


def test_x2_the_command_prints_the_notice_once(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _FixNight(engine, tmp_path, monkeypatch)
    notice = _broken_backend(engine, monkeypatch, night)
    result = night.cli()
    assert result.output.splitlines() == [notice, "deadline"]
    assert result.exit_code == 0
    assert night.lines()[0]["flushed"] == [first]


def test_x2_an_unbuildable_row_alone_leaves_the_bay_unknown(engine, tmp_path, monkeypatch):
    night = _FixNight(engine, tmp_path, monkeypatch)
    notice = _broken_backend(engine, monkeypatch, night)
    result = night.cli()
    assert result.output.splitlines() == [
        notice,
        "bay-unknown",
        archive_window.OPERATOR_SENTENCES["bay-unknown"],
    ]
    assert result.exit_code == 2
    assert night.lines()[0]["stop_reason"] == "bay-unknown"
    assert night.backend.bay_calls == []


def test_x2_a_notice_without_a_text_names_the_error_class(engine, tmp_path, monkeypatch):
    night = _FixNight(engine, tmp_path, monkeypatch)
    with session_scope(engine) as session:
        session.add(Backend(name="odd", kind=BackendKind.MEMORY, tier=BackendTier.SELF_DESCRIBING))

    def build(row: Backend) -> Any:
        raise KeyError

    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", build)
    assert night.run(seconds=60).stop_reason == "bay-unknown"
    assert night.notices == ["backend 1 (memory) could not be built: KeyError"]


def test_x4_a_live_write_job_is_followed_before_the_bay_is_asked(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _FixNight(engine, tmp_path, monkeypatch)
    night.drain = lambda: False  # a drain would reset the running row to pending
    night.backend.bay = "busy"  # the drive is in use: by our own job
    with session_scope(engine) as session:
        job = submit(session, "bundle-repair", {"bundle_id": "bundle-in-flight"})
        job.status = JobStatus.RUNNING
        job.started_at = dt.datetime.now(dt.UTC)
        job_id = job.id
    result = night.run(seconds=3600)
    # Does not end `bay-busy` at 1,800 s: the job is ours and is followed to the deadline.
    assert result.stop_reason == "deadline"
    assert (result.exit_code, result.stop_detail) == (0, None)
    assert night.backend.bay_calls == []  # the bay was not asked once
    assert night.slept >= 3590
    assert set(night.sleeps[:-1]) == {5}
    assert [(row.id, row.status) for row in night.jobs()] == [(job_id, JobStatus.RUNNING)]
    assert night.status(first) == "open"


def test_x5_the_real_enqueue_pass_runs_inside_the_window(engine, tmp_path, monkeypatch):
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _FixNight(engine, tmp_path, monkeypatch, real_enqueue=True)
    passes: list[list[str]] = []
    real = archive_window.enqueue_held_deliveries

    def counted(session: Session) -> list[str]:
        visited = real(session)
        passes.append(visited)
        return visited

    monkeypatch.setattr(archive_window, "enqueue_held_deliveries", counted)
    result = night.run(seconds=600)
    # No delivery is held: the production pass returns without work, each cycle.
    assert result.line["enqueue_errors"] == []
    assert result.line["flushed"] == [first]
    assert len(passes) >= 3
    assert all(visited == [] for visited in passes)
    assert night.enqueue_calls == 0  # the stub never ran


# --- fix round FR2: Y1 to Y5, the deadline before any new work -------------------


class _SlowBay(_TapeBackend):
    """A bay whose answer takes time: ``before_answer`` runs inside each question."""

    def __init__(self) -> None:
        super().__init__()
        self.before_answer: Callable[[], None] = lambda: None

    def bay_state(self, library_serial: str, bay: int) -> str:
        self.before_answer()
        return super().bay_state(library_serial, bay)


def _clock_moves_on(night: _Night, seconds: float = 200) -> Callable[[], None]:
    """A hook that moves the night's clock on, as slow work would."""

    def move() -> None:
        night.slept += seconds

    return move


def _a_due_repair(engine: Engine, tmp_path: Path, night: _Night) -> str:
    """One batch sealed without a copy and its repair due now; one ended sweep is left."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    _seal_without_copy(night, "pool-w0")
    _set_condition(engine, first)
    return first


def _kinds(night: _Night) -> list[str]:
    return [job.kind for job in night.jobs()]


def test_y1_a_bay_idle_only_at_the_deadline_starts_no_repair(engine, tmp_path, monkeypatch):
    night = _Night(engine, tmp_path, monkeypatch)
    _a_due_repair(engine, tmp_path, night)
    night.backend.bay = ["busy", "busy", "idle"]
    result = night.run(seconds=120)
    # No `bundle-repair` job is submitted: only the sweep that sealed the batch.
    assert _kinds(night) == ["bundle-sweep"]
    assert (result.stop_reason, result.exit_code, result.stop_detail) == ("deadline", 0, None)
    assert result.line["stop_detail"] is None
    # Asked at the start and a minute on, and not once more at the deadline.
    assert len(night.backend.bay_calls) == 2


def test_y2_an_unknown_bay_at_the_deadline_is_the_deadline(engine, tmp_path, monkeypatch):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.bay = ["busy", "busy", "unknown"]
    result = night.run(seconds=120)
    # Ends `deadline`, not `bay-unknown`: the night ran out and nobody need act.
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert night.jobs() == []
    assert len(night.backend.bay_calls) == 2


def test_y3_an_answer_that_outlasts_the_deadline_starts_no_repair(engine, tmp_path, monkeypatch):
    bay = _SlowBay()
    night = _Night(engine, tmp_path, monkeypatch, backend=bay)
    _a_due_repair(engine, tmp_path, night)
    bay.before_answer = _clock_moves_on(night)  # then it answers `idle`
    result = night.run(seconds=120)
    # No `bundle-repair` job is submitted on an answer that came after the deadline.
    assert _kinds(night) == ["bundle-sweep"]
    assert (result.stop_reason, result.exit_code, result.stop_detail) == ("deadline", 0, None)
    assert result.line["stop_detail"] is None
    assert len(bay.bay_calls) == 1


def test_y4_a_deadline_passed_in_the_repair_step_is_not_insufficient_time(
    engine, tmp_path, monkeypatch
):
    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    _seal_without_copy(night, "pool-w0")
    _set_condition(engine, first, blocked=True)
    real_discover = spine.discover

    def discover(session, domain, *, batch=1000, cursor=None):
        count = real_discover(session, domain, batch=batch, cursor=cursor)
        _clock_moves_on(night)()  # the catalogue work outlasts the deadline
        return count

    monkeypatch.setattr(spine, "discover", discover)
    result = night.run(seconds=120)
    # Ends `deadline`, not `insufficient-time`: the flush step is not reached.
    assert (result.stop_reason, result.exit_code, result.stop_detail) == ("deadline", 0, None)
    assert result.line["stop_detail"] is None
    assert _kinds(night) == ["bundle-sweep"]
    assert night.status(second) == "open"
    assert result.line["selected"] == []


def test_y5_a_deadline_passed_before_the_bay_is_asked_leaves_it_unasked(
    engine, tmp_path, monkeypatch
):
    _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.bay = "unknown"
    night.on_enqueue = _clock_moves_on(night)
    result = night.run(seconds=120)
    # Ends `deadline`, not `bay-unknown`: the deadline is tested before the question.
    assert (result.stop_reason, result.exit_code) == ("deadline", 0)
    assert night.backend.bay_calls == []
    assert night.jobs() == []


# --- FLUSH-NAMED-W: bounded batch failures and the tool's own words -----------


def _named_record(stderr: str) -> str:
    """The archive CLI's formatter record, including Python string escapes."""
    return f"rem archive build failed (exit 1): command='rem archive build' stdout='' stderr={stderr!r}"


def _named_builder(night: _Night, bundle_id: str, text: str) -> list[str]:
    """Fail one batch through the real fan-out and retain calls across factories."""
    calls: list[str] = []

    class Builder(LocalArchiveBuilder):
        def build(self, *, bundle, **kwargs):
            calls.append(bundle.id)
            if bundle.id == bundle_id:
                raise RuntimeError(text)
            return super().build(bundle=bundle, **kwargs)

    night.builder = Builder
    return calls


def _named_healthy_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the cycle and the fan-out's independent probes healthy."""
    monkeypatch.setattr(archive_window, "probe_share", lambda paths, timeout_s: True)
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda paths, timeout_s: True)


def test_flush_named_t1_incident_sets_aside_the_batch_and_flushes_the_rest(
    engine, tmp_path, monkeypatch
):
    """An input's persistent EAGAIN cannot monopolise the whole night."""
    first, second, third = _due_bundles(engine, tmp_path, 3)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    said = "error: open input /x/f180.bin: Resource temporarily unavailable (os error 11)"
    text = _named_record(said)
    calls = _named_builder(night, first, text)

    result = night.run(seconds=1200)

    assert result.line["flushed"] == [second, third], "B flushed, then C"
    assert night.verified(second)
    assert night.verified(third)
    assert calls.count(first) == 3
    assert result.stop_reason == "deadline"
    assert result.line["failed"] == [
        {
            "id": first,
            "lane": "flush",
            "kind": "ShareTransientError",
            "text": text,
            "tries": 3,
            "said": said,
        }
    ]
    assert result.line["share_waits"] == {"flush": 2}


def test_flush_named_t2_key_preflight_is_bounded_per_batch(engine, tmp_path, monkeypatch):
    """A preflight EIO never reaches the fan-out's post-failure probe."""
    from sutradhara import archive_fanout
    from sutradhara.archive_fanout import SealKeyUnavailable

    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    real_preflight = archive_fanout.preflight_seal_keys
    calls: list[str] = []

    def preflight(targets, builder):
        for _, target in targets:
            if target.pool_id == "pool-w0":
                calls.append(target.pool_id)
                raise SealKeyUnavailable("key-epoch-unusable", "preflight failed (os error 5)")
        return real_preflight(targets, builder)

    monkeypatch.setattr(archive_fanout, "preflight_seal_keys", preflight)
    result = night.run(seconds=1200)

    assert result.line["flushed"] == [second], "B flushed"
    assert night.verified(second)
    (failure,) = result.line["failed"]
    assert (failure["id"], failure["tries"]) == (first, 3)
    assert failure["kind"] == "SealKeyUnavailable"
    assert "said" not in failure
    assert calls == ["pool-w0"] * 3


def test_flush_named_t3_post_failure_outage_never_strikes(engine, tmp_path, monkeypatch):
    """The fan-out's failed post-probe protects a batch through a long outage."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    monkeypatch.setattr(archive_window, "probe_share", lambda paths, timeout_s: True)
    probes: list[bool] = []

    def probe(paths, timeout_s):
        answer = len(probes) % 2 == 0
        probes.append(answer)
        return answer

    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", probe)
    calls = _named_builder(night, first, "input unavailable (os error 11)")
    result = night.run(seconds=1250)

    assert result.line["failed"] == []
    assert len(calls) == 5
    assert probes == [True, False] * 5
    assert night.status(first) == "open"
    assert all(job.params["exclude"] == [] for job in night.jobs())
    assert result.line["share_waits"] == {"flush": 5}


def test_flush_named_t5_short_window_reports_the_remaining_strikes(engine, tmp_path, monkeypatch):
    """Deadline expiry records pending tries without excluding the batch."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    said = "input temporarily unavailable (os error 11)"
    text = "wrapper context " + "x" * 500 + " " + _named_record(said)
    calls = _named_builder(night, first, text)
    result = night.run(seconds=450)

    assert result.line["failed"] == [
        {
            "id": first,
            "lane": "flush",
            "kind": "ShareTransientError",
            "text": text[:500],
            "said": said,
            "tries": 2,
            "pending": True,
        }
    ]
    assert calls == [first, first]
    assert result.stop_reason == "deadline"
    assert result.line["share_waits"] == {"flush": 2}
    assert all(job.params["exclude"] == [] for job in night.jobs())
    assert night.status(first) == "open"


def test_flush_named_t6w_real_builder_records_operator_words_at_once(engine, tmp_path, monkeypatch):
    """Real CLI diagnostics reach both the failed entries and the stop detail."""
    import subprocess

    from sutradhara.archive_fanout import RemArchiveBuilder

    first, second = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    rem = tmp_path / "rem"
    rem.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    rem.chmod(0o755)
    said = "error: open input /x/m1.bin: Permission denied (os error 13)"
    calls: list[list[str]] = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=said)

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", run)
    night.builder = lambda: RemArchiveBuilder(rem_bin=rem)
    result = night.run(seconds=900)

    assert [entry.get("said") for entry in result.line["failed"]] == [said, said]
    assert [entry["id"] for entry in result.line["failed"]] == [first, second]
    assert all("tries" not in entry for entry in result.line["failed"])
    assert len(calls) == 2
    assert [job.kind for job in night.jobs()] == ["bundle-sweep"] * 2
    assert result.stop_reason == "flush failed"
    assert result.stop_detail == said
    assert "share_waits" not in result.line


def test_flush_named_t10a_waits_name_cycle_and_enqueue_causes(engine, tmp_path, monkeypatch):
    """Probe and enqueue waits are counted independently in one window."""
    night = _Night(engine, tmp_path, monkeypatch)
    answers = [False]
    monkeypatch.setattr(
        archive_window, "probe_share", lambda paths, timeout_s: (answers or [True]).pop(0)
    )
    remaining = [True, True]

    def enqueue():
        if remaining:
            remaining.pop()
            raise RuntimeError("share unavailable (os error 11)")

    night.on_enqueue = enqueue
    result = night.run(seconds=1000)
    assert result.line["share_waits"] == {"probe": 1, "enqueue": 2}
    assert remaining == []
    assert result.line["failed"] == []


def test_flush_named_t10b_repair_share_wait_is_counted_without_a_strike(
    engine, tmp_path, monkeypatch
):
    """The repair lane keeps its scheduling and retry rules after a share fault."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    _seal_without_copy(night, "pool-w0")
    _set_condition(engine, first)
    night.backend.refuse["pool-w0"] = ["input unavailable (os error 11)"]
    result = night.run(seconds=900)

    assert result.line["share_waits"] == {"repair": 1}
    assert result.line["failed"] == []
    assert result.line["repaired"] == [first]
    assert night.verified(first)


def test_flush_named_t11_verified_repair_drops_a_flush_strike(engine, tmp_path, monkeypatch):
    """A roll followed by verified repair clears the earlier flush strike."""
    (first,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    remaining = [True]

    class Builder(LocalArchiveBuilder):
        def build(self, **kwargs):
            if remaining:
                remaining.pop()
                raise RuntimeError("input unavailable (os error 11)")
            return super().build(**kwargs)

    night.builder = Builder
    night.backend.refuse["pool-w0"] = [ROLL]
    result = night.run(seconds=1200)

    assert result.line["rolled"] == [first]
    assert result.line["repaired"] == [first]
    assert result.line["flushed"] == []
    assert night.verified(first)
    assert [job.kind for job in night.jobs()] == ["bundle-sweep", "bundle-sweep", "bundle-repair"]
    assert result.line["failed"] == []


# --- MEDIA-SETTLE r5: wait for the readiness operation before rebuilding ------


class _SettlingBackend(_TapeBackend):
    """Scripted read-only readiness answers, with hooks before each answer."""

    def __init__(self):
        super().__init__()
        self.answers: list[tuple[str, Callable[[], None] | None]] = []
        self.watch_calls: list[tuple[str, str]] = []
        self.timeouts: list[float] = []
        self.events: list[tuple[str, Any]] = []

    def media_readiness_outcome(self, operation_id: str, *, timeout_s: float) -> str:
        answer, hook = self.answers.pop(0) if self.answers else ("not-found", None)
        self.watch_calls.append((operation_id, answer))
        self.timeouts.append(timeout_s)
        self.events.append(("watch", operation_id))
        if hook is not None:
            hook()
        return answer


def _settling_night(engine, tmp_path, monkeypatch):
    """Use W7's real worker fixture and observe each repair before following it."""
    backend = _SettlingBackend()
    night = _Night(engine, tmp_path, monkeypatch, backend=backend)
    real_follow = archive_window._Window._follow_and_judge
    real_run = archive_window._Window.run
    night.returned_nights = []

    def follow(window, job_id, lane, *, expected):
        if lane == "repair":
            backend.events.append(("repair", job_id))
        return real_follow(window, job_id, lane, expected=expected)

    def run(window):
        stop = real_run(window)
        night.returned_nights.append(window.night)
        return stop

    monkeypatch.setattr(archive_window._Window, "_follow_and_judge", follow)
    monkeypatch.setattr(archive_window._Window, "run", run)
    return night


def _settle_repairs(night):
    return [job for job in night.jobs() if job.kind == "bundle-repair"]


def _settle_pending(night, bundle_id):
    """Inspect the committed refusal before the fake watch releases it."""
    condition = _condition(night.engine, bundle_id)
    assert (condition.condition, condition.reason, condition.attempt_count) == (
        "backoff",
        "media-settling",
        0,
    )


def _settle_once_failing_builder(night: _Night, bundle_id: str, text: str) -> list[str]:
    """Retain one share failure across the worker's builder factories."""
    calls: list[str] = []
    remaining = [True]

    class Builder(LocalArchiveBuilder):
        def build(self, *, bundle, **kwargs):
            calls.append(bundle.id)
            if bundle.id == bundle_id and remaining:
                remaining.pop()
                raise RuntimeError(text)
            return super().build(bundle=bundle, **kwargs)

    night.builder = Builder
    return calls


def test_u11_b_t5_share_strike_survives_settling_until_verified_repair(
    engine, tmp_path, monkeypatch
):
    """A share strike survives the readiness watch and clears after repair."""
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    _named_healthy_probes(monkeypatch)
    said = "input temporarily unavailable (os error 11)"
    text = "wrapper context " + "x" * 500 + " " + _named_record(said)
    calls = _settle_once_failing_builder(night, batch, text)
    real_window = archive_window._Window
    live_nights = []

    def capture_window(*args, **kwargs):
        window = real_window(*args, **kwargs)
        live_nights.append(window.night)
        return window

    monkeypatch.setattr(archive_window, "_Window", capture_window)

    def pending():
        assert night.returned_nights == []
        (live,) = live_nights
        strike = live.strikes[batch]
        assert (strike.tries, strike.text, strike.said) == (1, text, said)
        # The first build failed before a write; the second reached the daemon
        # and consumed the settling refusal before this watch started.
        assert calls == [batch, batch]
        assert _kinds(night) == ["bundle-sweep", "bundle-sweep"]
        assert night.backend.writes == ["pool-w0"]
        assert night.backend.refuse["pool-w0"] == []
        _settle_pending(night, batch)

    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]
    night.backend.answers = [("ready", pending)]
    result = night.run(seconds=1200)

    assert result.line["share_waits"] == {"flush": 1}
    assert night.backend.watch_calls == [(OPERATION, "ready")]
    assert len(_settle_repairs(night)) == 1
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert night.returned_nights[-1].strikes == {}
    assert night.returned_nights[-1].settling == {}
    assert night.verified(batch)
    assert calls == [batch, batch, batch]


def test_media_settle_t4_ready_rebuilds_once(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]
    night.backend.answers = [("ready", lambda: _settle_pending(night, batch))]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "ready")]
    assert len(_settle_repairs(night)) == 1
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert batch not in night.returned_nights[-1].excluded
    assert night.returned_nights[-1].settling == {}
    assert night.verified(batch)


def test_media_settle_t5_two_nonanswers_then_one_repair(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "not-found")] * 2
    (repair,) = _settle_repairs(night)
    assert night.backend.events == [("watch", OPERATION)] * 2 + [("repair", repair.id)]
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert night.verified(batch)


def test_media_settle_t6_new_operation_then_ready(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import ACTIVE_REFUSAL, OPERATION, RAW_REFUSAL, SECOND_OPERATION

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL, ACTIVE_REFUSAL]

    def pending():
        _settle_pending(night, batch)

    night.backend.answers = [("not-found", pending), ("not-found", pending), ("ready", pending)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [
        (OPERATION, "not-found"),
        (OPERATION, "not-found"),
        (SECOND_OPERATION, "ready"),
    ]
    assert len(_settle_repairs(night)) == 2
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert night.verified(batch)


def test_media_settle_t7_same_released_id_waits_to_bound(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import ACTIVE_REFUSAL, OPERATION, RAW_REFUSAL, SECOND_OPERATION

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [
        RAW_REFUSAL,
        ACTIVE_REFUSAL.replace(SECOND_OPERATION, OPERATION),
    ]
    first_times = []
    failure_times = []
    real_other = archive_window._Window._other

    def other(window, bundle_id, *args, **kwargs):
        if bundle_id == batch:
            failure_times.append(window.now())
        return real_other(window, bundle_id, *args, **kwargs)

    monkeypatch.setattr(archive_window._Window, "_other", other)
    night.backend.answers = [("not-found", lambda: first_times.append(night.now()))]
    result = night.run(seconds=6000)
    assert len(_settle_repairs(night)) == 1
    assert len(night.backend.watch_calls) > 2
    assert all(call == (OPERATION, "not-found") for call in night.backend.watch_calls)
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "repair")]
    assert batch in night.returned_nights[-1].excluded
    assert night.returned_nights[-1].settling == {}
    # The final watch has less than one poll left; its sleep reaches the bound.
    assert 0 < night.backend.timeouts[-1] <= 60
    assert len(failure_times) == 1
    # The fixture includes real time around simulated sleeps. One second is
    # below the >=60 s wait separating the first refusal from the repair lane.
    expected_failure = first_times[0] + dt.timedelta(seconds=5400)
    assert abs((failure_times[0] - expected_failure).total_seconds()) < 1
    assert night.now() >= first_times[0] + dt.timedelta(seconds=5400)
    assert result.stop_reason == "deadline"


def test_media_settle_t8_failed_watch_sets_aside(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]
    night.backend.answers = [("failed", None)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "failed")]
    assert _settle_repairs(night) == []
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "flush")]
    assert batch in night.returned_nights[-1].excluded


@pytest.mark.parametrize("prior_failure", [False, True], ids=["A-then-C", "B-A-C"])
def test_media_settle_t9_preserves_failure_streak(engine, tmp_path, monkeypatch, prior_failure):
    from tests.test_media_settle import RAW_REFUSAL

    batches = _due_bundles(engine, tmp_path, 3 if prior_failure else 2)
    a, c = batches[-2:]
    a_pool = "pool-w1" if prior_failure else "pool-w0"
    c_pool = "pool-w2" if prior_failure else "pool-w1"
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse[a_pool] = [RAW_REFUSAL]
    night.backend.refuse[c_pool] = [REFUSAL]
    if prior_failure:
        night.backend.refuse["pool-w0"] = [REFUSAL]

    def hold_a():
        with session_scope(engine) as session:
            row = session.scalars(
                select(ReconciliationCondition).where(ReconciliationCondition.target_key == a)
            ).one()
            row.next_eligible_at = night.now() + dt.timedelta(days=1)

    night.backend.answers = [("ready", hold_a)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls
    assert [entry["id"] for entry in result.line["failed"]] == (
        [batches[0], c] if prior_failure else [c]
    )
    assert result.stop_reason == ("flush failed" if prior_failure else "deadline")
    assert _settle_repairs(night) == []
    assert a not in night.returned_nights[-1].excluded


def test_media_settle_t10_mixed_pools_never_watch(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import RAW_REFUSAL

    # Both placements are installed before enqueue, so both refusals participate.
    with session_scope(engine) as session:
        _install_class(session, "mixed", pools=("pool-m1", "pool-m2"))
        for suffix in ("a", "b"):
            bundle = _enqueue(
                session, artifactclass="mixed", source=_source(tmp_path, suffix), member_path=suffix
            )
        batch = bundle.id
    night = _settling_night(engine, tmp_path, monkeypatch)

    def arm():
        night.backend.refuse = {"pool-m1": [RAW_REFUSAL], "pool-m2": [REFUSAL]}

    arm()
    result = night.run(seconds=900)
    assert night.backend.watch_calls == []
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "flush")]
    assert _settle_repairs(night) == []
    assert _condition(engine, batch).reason == "transient-backend-failure"
    _set_condition(engine, batch)
    arm()
    result = night.run(seconds=900)
    assert night.backend.watch_calls == []
    assert len(_settle_repairs(night)) == 1
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "repair")]
    assert _condition(engine, batch).reason == "transient-backend-failure"


def test_media_settle_t11_late_failed_answer_keeps_pending(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]

    def past_deadline():
        night.slept += 1000

    night.backend.answers = [("failed", past_deadline)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "failed")]
    assert result.stop_reason == "deadline"
    assert _settle_repairs(night) == []
    assert result.line["failed"] == []
    assert batch not in night.returned_nights[-1].excluded
    assert night.status(batch) == "sealed"
    assert not night.verified(batch)
    _settle_pending(night, batch)


@pytest.mark.parametrize("reconciler", [False, True], ids=["manual", "reconciler"])
def test_media_settle_t12_stale_row_is_not_the_followed_jobs_refusal(
    engine, tmp_path, monkeypatch, reconciler
):
    from sutradhara.jobs.models import JobAttempt
    from tests.test_media_settle import RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    _seal_without_copy(night, "pool-w0")
    with session_scope(engine) as session:
        earlier = session.scalars(select(JobAttempt).order_by(JobAttempt.id)).first()
        assert earlier is not None
        earlier_id = earlier.id
        row = session.scalars(
            select(ReconciliationCondition).where(ReconciliationCondition.target_key == batch)
        ).one()
        row.condition, row.reason, row.message = "backoff", "media-settling", RAW_REFUSAL
        row.last_attempt_id = earlier_id
        row.next_eligible_at = night.now() + dt.timedelta(days=1)
        job = submit(
            session,
            "bundle-repair",
            {"bundle_id": batch},
            recon_domain="bundle_copy" if reconciler else None,
            recon_target_key=batch if reconciler else None,
        )
        followed_id = job.id
    night.backend.refuse["pool-w0"] = [REFUSAL]
    real_sleep = night.sleep
    installed = []

    def sleep(seconds):
        real_sleep(seconds)
        if not reconciler or installed:
            return
        with session_scope(engine) as session:
            job = session.get(Job, followed_id)
            if job.status != JobStatus.FAILED.value:
                return
            row = session.scalars(
                select(ReconciliationCondition).where(ReconciliationCondition.target_key == batch)
            ).one()
            row.condition, row.reason, row.message = "backoff", "media-settling", RAW_REFUSAL
            row.last_attempt_id = earlier_id
            row.next_eligible_at = night.now() + dt.timedelta(days=1)
            installed.append(True)

    night.sleep = sleep
    result = night.run(seconds=900)
    assert night.backend.watch_calls == []
    assert len(_settle_repairs(night)) == 1
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "repair")]
    assert REFUSAL in result.line["failed"][0]["text"]
    if reconciler:
        assert installed == [True]


def test_media_settle_one_budget_and_failed_wins_across_backends(engine, tmp_path, monkeypatch):
    """A slow first reporter consumes the second reporter's available time."""
    from tests.test_media_settle import OPERATION, RAW_REFUSAL

    first, second = _due_bundles(engine, tmp_path, 2)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]

    def consume_time():
        night.slept += 10

    night.backend.answers = [("ready", consume_time), ("failed", None)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "ready"), (OPERATION, "failed")]
    assert 0 < night.backend.timeouts[1] < night.backend.timeouts[0] - 9
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(first, "flush")]
    assert result.line["flushed"] == [second]
    assert _settle_repairs(night) == []


def test_media_settle_no_id_takes_bound_exit_on_waking(engine, tmp_path, monkeypatch):
    """A clipped no-id sleep counts the expired bound before ordinary selection."""
    from tests.test_media_settle import RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    monkeypatch.setattr(archive_window, "SETTLE_LIMIT_SECONDS", 30)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL.replace("operation=", "operation_missing=")]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == []
    assert _settle_repairs(night) == []
    assert [(entry["id"], entry["lane"]) for entry in result.line["failed"]] == [(batch, "flush")]
    assert batch in night.returned_nights[-1].excluded
    assert 30 in night.sleeps or any(29 < seconds < 30 for seconds in night.sleeps)


def test_media_settle_ready_still_releases_an_already_released_id(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import ACTIVE_REFUSAL, OPERATION, RAW_REFUSAL, SECOND_OPERATION

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [
        RAW_REFUSAL,
        ACTIVE_REFUSAL.replace(SECOND_OPERATION, OPERATION),
    ]
    night.backend.answers = [("not-found", None)] * 4 + [("ready", None)]
    result = night.run(seconds=900)
    assert night.backend.watch_calls == [(OPERATION, "not-found")] * 4 + [(OPERATION, "ready")]
    assert len(_settle_repairs(night)) == 2
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert night.returned_nights[-1].released == {OPERATION}
    assert night.verified(batch)


def test_media_settle_ended_flush_after_deadline_never_watches(engine, tmp_path, monkeypatch):
    from tests.test_media_settle import RAW_REFUSAL

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _settling_night(engine, tmp_path, monkeypatch)
    night.backend.refuse["pool-w0"] = [RAW_REFUSAL]
    result = night.run(seconds=1)
    assert result.stop_reason == "deadline"
    assert night.backend.watch_calls == []
    assert _settle_repairs(night) == []
    assert result.line["failed"] == []
    assert batch not in night.returned_nights[-1].excluded
    assert night.status(batch) == "sealed"
    _settle_pending(night, batch)


# --- U5-25: held deliveries and tape rollover ----------------------------------


def _window_report(night: _Night, log_path: Path | None = None) -> str:
    from sutradhara.archive_report import render_report

    with Session(night.engine) as session:
        return render_report(session, log_path or night.log_path, zone=SITE, now=night.now())


@pytest.fixture
def held_night(tmp_path, monkeypatch):
    from tests.test_archive_enqueue import _c2_cli_catalog

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10_000)
    try:
        yield _FixNight(engine, tmp_path, monkeypatch, real_enqueue=True)
    finally:
        engine.dispose()


@pytest.mark.parametrize("damage", ["missing", "folder", "parent"])
def test_u525_t1_refuse_one_member_and_retry(held_night, tmp_path, monkeypatch, damage):
    from unittest.mock import Mock

    from sutradhara import archive_enqueue
    from sutradhara.catalog.models import BundleMember, Intake
    from tests.test_archive_enqueue import _c2_register_bag, _c2_tag_names

    night = held_night
    first = tmp_path / "a-first"
    later = tmp_path / "b-later"
    payload = b"original"
    _c2_register_bag(night.engine, first, {"a.bin": b"sibling", "z/file.bin": payload})
    _c2_register_bag(night.engine, later, {"one.bin": b"x" * 6000, "two.bin": b"y" * 6000})
    source = first / "data/z/file.bin"
    source.unlink()
    if damage == "folder":
        source.mkdir()
    elif damage == "parent":
        source.parent.rmdir()
        source.parent.write_bytes(b"obstruction")

    scan = archive_enqueue.run_rem_archive_scan
    stage = Mock(wraps=archive_enqueue.stage_and_enqueue_artifact)
    enqueue = Mock(wraps=archive_window.enqueue_held_deliveries)
    monkeypatch.setattr(archive_enqueue, "stage_and_enqueue_artifact", stage)
    monkeypatch.setattr(archive_window, "enqueue_held_deliveries", enqueue)
    result = night.run(seconds=600)

    with Session(night.engine) as session:
        members = dict(
            session.execute(select(BundleMember.member_path, BundleMember.bundle_id)).all()
        )
        assert "b-later/data/one.bin" in members
        batch = members["b-later/data/one.bin"]
        assert members["b-later/data/two.bin"] == batch
        assert not any(name.startswith("a-first/") for name in members)
        assert session.get(Intake, first.name).retention_state == "held"
    assert result.line["flushed"] == [batch]
    assert night.verified(batch)
    assert enqueue.call_count > 1
    assert [call["inputs"] for call in scan.calls] == [[later / "data"]]
    assert {call.kwargs["member_path"] for call in stage.call_args_list} == {
        "b-later/data/one.bin",
        "b-later/data/two.bin",
    }
    (line,) = night.lines()
    assert line["enqueue_refused"] == [first.name]
    reason = (
        f"In delivery 'a-first', {str(source)!r} is not a file."
        if damage == "folder"
        else f"Delivery 'a-first' is missing the file {str(source)!r}."
    )
    assert line["enqueue_errors"] == [f"refused held deliveries:\n'a-first': {reason}"]
    windows, advice = _window_report(night).split("3. Batches")[0].split("2. What to do")
    assert "    1 delivery was refused during batching." in windows.splitlines()
    assert "The last window refused 1 delivery during batching. See section 1." in advice
    assert "nothing:" not in advice
    assert first.name not in windows + advice

    if damage == "folder":
        source.rmdir()
    elif damage == "parent":
        source.parent.unlink()
        source.parent.mkdir()
    source.write_bytes(payload)
    with Session(night.engine) as session:
        assert archive_enqueue.enqueue_held_deliveries(session) == [first.name]
    with Session(night.engine) as session:
        restored = set(session.scalars(select(BundleMember.member_path))) - set(members)
        assert restored == {"a-first/data/a.bin", "a-first/data/z/file.bin"} | _c2_tag_names(
            first.name
        )
    night.run(seconds=60)
    assert "enqueue_refused" not in night.lines()[-1]
    assert "nothing: the last window ended on deadline" in _window_report(night)


def test_u525_fr1_refused_filename_does_not_delay_due_batch(held_night, tmp_path, monkeypatch):
    from tests.test_archive_enqueue import _c2_register_bag

    night = held_night
    _named_healthy_probes(monkeypatch)
    (batch,) = _due_bundles(night.engine, tmp_path, 1)
    bag = tmp_path / "held"
    member = "gone/log (os error 5).txt"
    _c2_register_bag(night.engine, bag, {member: b"log", "sibling": b"kept"})
    source = bag / "data" / member
    source.unlink()
    source.parent.rmdir()

    # Cross the deadline on the first sleep. Only this cycle can submit a write.
    night.before_sleep.append(_clock_moves_on(night, 601))
    night.run(seconds=600)
    (line,) = night.lines()
    assert line["enqueue_refused"] == [bag.name]
    assert "share_waits" not in line
    assert line["enqueue_errors"] == [
        f"refused held deliveries:\n'held': Delivery 'held' is missing the file {str(source)!r}."
    ]
    assert line["selected"] == line["flushed"] == [batch]
    assert night.verified(batch)
    report = _window_report(night)
    assert "1 delivery was refused during batching." in report
    assert "share fault" not in report


def test_u525_fr1_source_eio_still_waits(held_night, tmp_path, monkeypatch):
    import errno

    from tests.test_archive_enqueue import _c2_register_bag

    night = held_night
    _named_healthy_probes(monkeypatch)
    (batch,) = _due_bundles(night.engine, tmp_path, 1)
    bag = tmp_path / "held"
    _c2_register_bag(night.engine, bag, {"file.bin": b"data"})
    source = bag / "data/file.bin"
    real_stat = Path.stat

    def stat(path, **kwargs):
        if path == source:
            raise OSError(errno.EIO, "input/output error", str(path))
        return real_stat(path, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)
    night.before_sleep.append(_clock_moves_on(night, 601))
    night.run(seconds=600)
    (line,) = night.lines()
    assert night.sleeps == [300]
    assert line["share_waits"] == {"enqueue": 1}
    assert "enqueue_refused" not in line
    assert line["enqueue_errors"] == line["selected"] == []
    assert night.status(batch) == "open"
    assert "waited to retry after a share fault 1 time (enqueue 1)" in _window_report(night)


def _one_shot_source_error(root, monkeypatch, failure):
    from sutradhara import archive_enqueue
    from sutradhara.catalog.models import BundleMember
    from tests.test_archive_enqueue import _c2_cli_catalog, _c2_register_bag

    root.mkdir()
    engine = _c2_cli_catalog(root, monkeypatch)
    try:
        for name in ("first", "next"):
            _c2_register_bag(engine, root / name, {"file.bin": name.encode()})
        actual = Path.resolve
        visits = []

        def resolve(path, *, strict=False):
            if path.name == "file.bin" and strict:
                visits.append(path)
                if len(visits) == 1:
                    raise failure
            return actual(path, strict=strict)

        monkeypatch.setattr(Path, "resolve", resolve)
        with Session(engine) as session, pytest.raises(OSError, match="one-shot") as caught:
            archive_enqueue.enqueue_held_deliveries(session)
        assert caught.value is failure
        assert visits == [root / "first/data/file.bin"]
        assert archive_enqueue.run_rem_archive_scan.calls == []
        with Session(engine) as session:
            assert session.scalar(select(BundleMember)) is None
    finally:
        engine.dispose()


def test_u525_t2_refusal_ids_and_fatal_errors(held_night, tmp_path, monkeypatch):
    import errno
    from unittest.mock import Mock

    from sutradhara.archive_enqueue import enqueue_held_deliveries
    from tests.test_archive_enqueue import _c2_register_bag

    night = held_night
    refused = ("a-missing", "b-missing")
    for name in (*reversed(refused), "c-healthy"):
        root = tmp_path / name
        _c2_register_bag(night.engine, root, {"file.bin": name.encode()})
        if name in refused:
            (root / "data").rename(root / "away")
    with Session(night.engine) as session, pytest.raises(ArchiveEnqueueError) as caught:
        enqueue_held_deliveries(session)
    expected = "refused held deliveries:\n" + "\n".join(
        f"{name!r}: intake {name!r} scan root is missing: {tmp_path / name / 'data'}"
        for name in refused
    )
    assert str(caught.value) == expected
    assert getattr(caught.value, "refused_ids", ()) == refused
    assert caught.value.args == (expected,)

    enqueue = Mock(wraps=enqueue_held_deliveries)
    monkeypatch.setattr(archive_window, "enqueue_held_deliveries", enqueue)
    night.run(seconds=600)
    assert enqueue.call_count > 1
    (line,) = night.lines()
    assert line["enqueue_refused"] == list(refused)
    assert line["enqueue_errors"] == [expected]
    windows, advice = _window_report(night).split("3. Batches")[0].split("2. What to do")
    count = "    2 deliveries were refused during batching."
    action = "The last window refused 2 deliveries during batching. See section 1."
    assert windows.splitlines().count(count) == 1
    assert advice.strip() == action
    assert all(name not in windows + advice for name in refused)

    # Compare the same advice with and without the optional field, including
    # a legacy failure count with no batch details.
    copy = tmp_path / "variants.jsonl"

    def sections(record):
        copy.write_text(json.dumps(record) + "\n")
        return _window_report(night, copy).split("3. Batches")[0].split("2. What to do")

    old = dict(line)
    del old["enqueue_refused"]
    old_windows, old_advice = sections(old)
    assert old_advice.strip() == "nothing: the last window ended on deadline"
    assert old_windows == windows.replace(count + "\n", "")
    for value in (None, "bad", [], [False, {}, 7]):
        assert sections(dict(old, enqueue_refused=value)) == [old_windows, old_advice]
    for changes, text in (
        (
            {"failed": [{"id": "batch", "lane": "repair"}]},
            "failed attempts on these batches: batch",
        ),
        ({"failed": {"legacy": True}}, "no batch details were recorded"),
        (
            {"stop_reason": "repair failed", "stop_detail": "detail"},
            "the last window stopped: repair failed",
        ),
    ):
        before, guidance = sections(dict(old, **changes))
        assert text in guidance
        after, combined = sections(
            dict(old, **changes, enqueue_refused=[*refused, None, refused[0], {}])
        )
        assert after.replace(count + "\n", "") == before
        assert combined.strip() == guidance.strip() + "\n  " + action

    for code in (errno.EACCES, errno.EIO, errno.ESTALE):
        with monkeypatch.context() as patch:
            _one_shot_source_error(tmp_path / str(code), patch, OSError(code, "one-shot"))


_CAPACITY_ROLL = SESSION + (
    "RESOURCE_EXHAUSTED: whole-Object terminal-capacity rollover was reached before Object tape motion; "
    "terminal finalization is decided, reopen against the pool to roll placement: capacity"
)
_OUTAGE = OPEN + "UNAVAILABLE: backend unavailable"


def _capture_nights(monkeypatch):
    real_window = archive_window._Window
    live = []

    def capture(*args, **kwargs):
        window = real_window(*args, **kwargs)
        live.append(window.night)
        return window

    monkeypatch.setattr(archive_window, "_Window", capture)
    return live


def test_u525_t3_roll_after_two_outages(engine, tmp_path, monkeypatch):
    from sutradhara.catalog.models import Copy

    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    live = _capture_nights(monkeypatch)
    night.backend.refuse["pool-w0"] = [_OUTAGE, _OUTAGE, _CAPACITY_ROLL]
    night.backend.tape_uuid = "01" * 16
    for attempt in (1, 2):
        night.run(seconds=3600)
        row = _condition(engine, batch)
        assert (row.condition, row.attempt_count) == ("backoff", attempt)
        assert row.reason == "transient-backend-failure"

    snapshots = []

    def change_tape():
        if len(night.backend.writes) == 3 and not snapshots:
            snapshots.append(_condition(engine, batch))
            night.backend.tape_uuid = "02" * 16

    night.on_enqueue = change_tape
    result = night.run(seconds=3600)
    assert night.verified(batch)
    (after_roll,) = snapshots
    assert (after_roll.condition, after_roll.attempt_count, after_roll.reason) == (
        "backoff",
        2,
        "tape-rollover",
    )
    assert after_roll.next_eligible_at is not None
    assert after_roll.last_attempt_id is not None
    assert night.backend.writes == ["pool-w0"] * 4
    assert _kinds(night) == ["bundle-sweep"] + ["bundle-repair"] * 3
    assert result.line["rolled"] == result.line["repaired"] == [batch]
    assert result.line["failed"] == result.line["blocked_repairs"] == []
    assert live[-1].rollovers == {}
    assert result.line["last_tape"] == "02" * 16
    with Session(engine) as session:
        assert session.scalars(select(Copy.native_locator)).one()["tape_uuid"] == "02" * 16
    row = _condition(engine, batch)
    assert (row.condition, row.attempt_count) == ("satisfied", 0)


def test_u525_t4_roll_limit_per_batch_and_window(engine, tmp_path, monkeypatch):
    (batch,) = _due_bundles(engine, tmp_path, 1)
    night = _Night(engine, tmp_path, monkeypatch)
    live = _capture_nights(monkeypatch)
    night.backend.refuse["pool-w0"] = [_CAPACITY_ROLL] * 100
    for number in (1, 2):
        result = night.run(seconds=3600)
        line = night.lines()[-1]
        assert [entry["id"] for entry in line["failed"]] == [batch]
        assert line["rolled"] == [batch]
        assert line["blocked_repairs"] == line["repaired"] == []
        failure = line["failed"][0]
        assert (failure["lane"], failure["tries"], failure["kind"]) == (
            "repair",
            3,
            "tape-rollover",
        )
        assert _CAPACITY_ROLL in failure["text"]
        assert (result.stop_reason, result.exit_code) == ("deadline", 0)
        assert night.backend.writes == ["pool-w0"] * (3 * number)
        assert len(night.jobs()) == 3 * number
        assert live[-1].excluded == {batch}
        assert live[-1].rollovers == {}
        assert night.status(batch) == "sealed"
        assert not night.verified(batch)
        row = _condition(engine, batch)
        assert (row.condition, row.attempt_count, row.reason) == ("backoff", 0, "tape-rollover")
        report = _window_report(night)
        assert report.count(f"batch {batch[:12]} (repair): set aside after 3 tries") == number
        assert f"the last window recorded failed attempts on these batches: {batch[:12]}" in report
        assert "Their recorded reasons are in section 1." in report
        assert f"{batch[:12]}: backoff, attempts 0" in report

    pair = make_engine(f"sqlite:///{tmp_path / 'pair.db'}")
    create_all(pair)
    try:
        batches = _due_bundles(pair, tmp_path, 2, prefix="pair")
        night = _Night(pair, tmp_path / "pair", monkeypatch)
        pools = ("pool-pair0", "pool-pair1")
        night.backend.refuse = {pool: [_CAPACITY_ROLL] * 100 for pool in pools}
        result = night.run(seconds=3600)
        assert (result.stop_reason, result.exit_code) == ("repair failed", 2)
        assert sorted(night.backend.writes) == sorted(pools * 3)
        assert sorted(result.line["rolled"]) == sorted(batches)
        assert result.line["blocked_repairs"] == []
        assert sorted((e["id"], e["lane"], e["tries"]) for e in result.line["failed"]) == [
            (batch_id, "repair", 3) for batch_id in sorted(batches)
        ]
        assert live[-1].excluded == set(batches)
        assert live[-1].rollovers == {}
        report = _window_report(night)
        assert "the last window stopped: repair failed" in report
        assert archive_window.OPERATOR_SENTENCES["repair failed"] in report
        for batch_id in batches:
            assert _condition(pair, batch_id).attempt_count == 0
            assert f"batch {batch_id[:12]} (repair): set aside after 3 tries" in report
            assert f"{batch_id[:12]}: backoff, attempts 0" in report
    finally:
        pair.dispose()


def test_u525_t5_mixed_backoff_precedence(engine, tmp_path, monkeypatch):
    from sutradhara import archive_fanout

    pools = ("pool-m1", "pool-m2")
    with session_scope(engine) as session:
        _install_class(session, "mixed", pools=pools)
        for suffix in ("a", "b"):
            bundle = _enqueue(
                session, artifactclass="mixed", source=_source(tmp_path, suffix), member_path=suffix
            )
        batch = bundle.id
    night = _Night(engine, tmp_path, monkeypatch)
    project = archive_fanout._project_copy_problems
    projections = []

    def capture(session, bundle_id):
        result = project(session, bundle_id)
        projections.append(result)
        return result

    monkeypatch.setattr(archive_fanout, "_project_copy_problems", capture)
    # End each window on the worker drain, before another job can hide the row.
    night.before_sleep.append(_clock_moves_on(night, 3601))
    night.backend.refuse = {pools[0]: [_CAPACITY_ROLL] * 2, pools[1]: [_OUTAGE, _CAPACITY_ROLL]}
    night.run(seconds=3600)
    assert night.backend.writes == list(pools)
    assert _kinds(night) == ["bundle-sweep"]
    (first,) = projections
    projection, failed_pools = first
    assert failed_pools == pools
    assert projection.reason == "transient-backend-failure"
    assert projection.message.index(_CAPACITY_ROLL) < projection.message.index(_OUTAGE)
    row = _condition(engine, batch)
    assert (row.condition, row.reason, row.attempt_count) == (
        "backoff",
        "transient-backend-failure",
        1,
    )
    assert row.message == projection.message

    night.run(seconds=3600)
    assert sorted(night.backend.writes[2:]) == list(pools)
    assert _kinds(night) == ["bundle-sweep", "bundle-repair"]
    row = _condition(engine, batch)
    assert row.attempt_count == 1
    assert (row.condition, row.reason) == ("backoff", "tape-rollover")
    assert row.message.count(_CAPACITY_ROLL) == 2


def test_u525_t6_false_rolls_and_parked_batch(engine, tmp_path, monkeypatch):
    from sutradhara.jobs.reconcilers.conditions import record_condition

    path = (
        OPEN
        + "INVALID_ARGUMENT: invalid path /tmp/"
        + ROLL.removeprefix(SESSION + "FAILED_PRECONDITION: ")
        + "/file"
    )
    later = _OUTAGE + "; " + _CAPACITY_ROLL

    def classify(text):
        return archive_window.classify_failure("sealed-without-copy", text, probe=lambda: True)

    assert classify(path) == "other"
    assert classify(later) == "other"
    assert classify(ROLL + "s") == "other"
    assert classify(ROLL + ":detail") == "other"
    assert classify(ROLL.replace("FAILED_PRECONDITION", "failed_precondition")) == "other"
    assert classify(_CAPACITY_ROLL.removeprefix(SESSION)) == "other"
    assert classify("sealed with no copy: pool p: " + _CAPACITY_ROLL) == "rolled"
    assert classify(_CAPACITY_ROLL.removesuffix(": capacity")) == "rolled"

    batches = _due_bundles(engine, tmp_path, 2)
    night = _Night(engine, tmp_path, monkeypatch)
    night.backend.refuse = {"pool-w0": [path], "pool-w1": [later]}
    result = night.run(seconds=3600)
    assert result.line["rolled"] == []
    assert [entry["id"] for entry in result.line["failed"]] == batches
    for batch in batches:
        row = _condition(engine, batch)
        assert (row.condition, row.reason, row.attempt_count) == (
            "backoff",
            "transient-backend-failure",
            1,
        )

    with session_scope(engine) as session:
        row = session.scalars(
            select(ReconciliationCondition).where(ReconciliationCondition.target_key == batches[0])
        ).one()
        row.attempt_count = 2
        row.condition, row.reason, row.message = "blocked", "old-reason", "parked"
        row.next_eligible_at = None
    with session_scope(engine) as session:
        record_condition(
            session,
            domain="bundle_copy",
            target_key=batches[0],
            condition="backoff",
            reason="tape-rollover",
            message=_CAPACITY_ROLL,
        )
    row = _condition(engine, batches[0])
    assert (row.attempt_count, row.condition, row.reason, row.message) == (
        2,
        "blocked",
        "old-reason",
        "parked",
    )
    assert row.next_eligible_at is None
