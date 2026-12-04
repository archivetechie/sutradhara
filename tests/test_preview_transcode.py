"""Order N1: the transcode handler's preview mode and the uncounted share fault."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import itertools
import json
import os
import shutil
import sqlite3
import struct
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from sutradhara import resource_control, retention, share_probe
from sutradhara.catalog.facts import preview_fact, record_index
from sutradhara.catalog.models import (
    AssetDerivation,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import RetentionState
from sutradhara.cli.main import cli
from sutradhara.jobs.config import WorkerConfig, override_derivation_cache_root
from sutradhara.jobs.handlers import transcode
from sutradhara.jobs.models import Job, JobAttempt, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers import derivation
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    CONDITION_OPEN,
    CONDITION_SATISFIED,
    DEFAULT_BACKOFF_GIVE_UP_ATTEMPTS,
    OBSERVED_MISSING,
    REASON_SHARE_TRANSIENT,
    record_condition,
    record_observation,
)
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.jobs.reconcilers.spine import reconcile
from sutradhara.jobs.registry import JobContext
from sutradhara.jobs.worker import JobWorker, WorkerJobOutcome
from tests.test_handover_gate import _cover, _witnesses
from tests.test_preview_selection import _add_intake, _add_item, _handover_attempted, _set_state
from tests.test_retention import _add_pool


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _attempt(session: Session, number: int) -> JobAttempt:
    now = dt.datetime.now(dt.UTC)
    attempt = JobAttempt(
        job_kind="transcode",
        attempt_number=number,
        outcome=JobStatus.FAILED,
        started_at=now,
        finished_at=now,
    )
    session.add(attempt)
    session.flush()
    return attempt


def _aware(value: dt.datetime | None) -> dt.datetime:
    assert value is not None
    return value if value.tzinfo is not None else value.replace(tzinfo=dt.UTC)


# --- T17 ----------------------------------------------------------------------------------


def test_t17_share_transient_is_linked_and_not_counted(engine: Engine) -> None:
    assert REASON_SHARE_TRANSIENT == "share-transient"
    with Session(engine) as session:
        number = 0

        def backoff(
            row: ReconciliationCondition, reason: str, **kwargs: object
        ) -> tuple[ReconciliationCondition, JobAttempt]:
            nonlocal number
            number += 1
            attempt = _attempt(session, number)
            returned = record_condition(
                session,
                domain=row.domain,
                target_key=row.target_key,
                condition=CONDITION_BACKOFF,
                reason=reason,
                message=f"{reason} {number}",
                attempt=attempt,
                **kwargs,  # type: ignore[arg-type]
            )
            assert returned is row
            return row, attempt

        preview = record_observation(
            session,
            domain="derivation",
            target_key="derivation:1:transcode",
            desired=True,
            observed_state=OBSERVED_MISSING,
        )
        backoff(preview, "unclassified")
        assert preview.attempt_count == 1

        # More share faults than the give-up count, with auto_block both ways.
        for auto_block in (True, False):
            for _ in range(DEFAULT_BACKOFF_GIVE_UP_ATTEMPTS + 1):
                preview.next_eligible_at = None
                started = dt.datetime.now(dt.UTC)
                _, attempt = backoff(preview, REASON_SHARE_TRANSIENT, auto_block=auto_block)
                assert preview.attempt_count == 1, "a share fault is not counted"
                assert preview.condition == CONDITION_BACKOFF
                assert preview.reason == "share-transient"
                assert preview.message == f"share-transient {number}"
                assert preview.last_attempt_id == attempt.id
                assert preview.last_attempt_at == attempt.finished_at
                due = _aware(preview.next_eligible_at)
                # The first backoff step, 60 s with 20% jitter either way.
                assert dt.timedelta(seconds=47) < due - started < dt.timedelta(seconds=74)
        given = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
        backoff(preview, REASON_SHARE_TRANSIENT, next_eligible_at=given)
        assert _aware(preview.next_eligible_at) == given
        backoff(preview, REASON_SHARE_TRANSIENT, blocked_tool=("ffmpeg", "6.1.1"))
        assert (preview.blocked_tool_name, preview.blocked_tool_version) == ("ffmpeg", "6.1.1")
        backoff(preview, REASON_SHARE_TRANSIENT)
        assert (preview.blocked_tool_name, preview.blocked_tool_version) == (None, None)
        assert preview.attempt_count == 1

        # Every other reason counts as before, `superseded` included.
        backoff(preview, "superseded", auto_block=False)
        assert preview.attempt_count == 2
        assert preview.condition == CONDITION_BACKOFF

        # Another domain: three counted backoffs block, share faults between them change nothing.
        copy = record_observation(
            session,
            domain="bundle_copy",
            target_key="bundle:b1:pool:tape",
            desired=True,
            observed_state=OBSERVED_MISSING,
        )
        backoff(copy, "tape-busy")
        backoff(copy, REASON_SHARE_TRANSIENT)
        assert (copy.attempt_count, copy.condition) == (1, CONDITION_BACKOFF)
        backoff(copy, "tape-busy")
        backoff(copy, REASON_SHARE_TRANSIENT)
        assert (copy.attempt_count, copy.condition) == (2, CONDITION_BACKOFF)
        backoff(copy, "tape-busy")
        assert (copy.attempt_count, copy.condition) == (3, CONDITION_BLOCKED)
        assert copy.reason == "tape-busy"
        assert copy.next_eligible_at is None

        # A share fault on a row that is already blocked links the attempt and nothing else.
        record_condition(
            session,
            domain=copy.domain,
            target_key=copy.target_key,
            condition=CONDITION_BLOCKED,
            reason="stderr-pattern:capability",
            message="parked",
            blocked_tool=("ffmpeg", "6.1.1"),
        )
        parked = (
            copy.condition,
            copy.reason,
            copy.message,
            copy.attempt_count,
            copy.next_eligible_at,
            copy.blocked_tool_name,
            copy.blocked_tool_version,
        )
        for auto_block in (False, True):
            _, attempt = backoff(copy, REASON_SHARE_TRANSIENT, auto_block=auto_block)
            assert copy.condition == CONDITION_BLOCKED, "a share fault does not reopen a parked row"
            assert (
                copy.condition,
                copy.reason,
                copy.message,
                copy.attempt_count,
                copy.next_eligible_at,
                copy.blocked_tool_name,
                copy.blocked_tool_version,
            ) == parked
            assert copy.last_attempt_id == attempt.id


# --- fixtures of the handler tests (T12 to T16) -------------------------------------------------

needs_tools = pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="the real proxy tests need ffmpeg and ffprobe on PATH",
)
DAMAGE_STDERR = "clip.mov: Invalid data found when processing input\n"


@pytest.fixture(autouse=True)
def _degraded_resource_control(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Children run under nice and ionice here, not in a systemd scope of the test host."""
    monkeypatch.setenv("SUTRADHARA_RESOURCE_CONTROL", "off")
    monkeypatch.delenv("SUTRADHARA_RESOURCE_CONTROL_REQUIRE", raising=False)
    monkeypatch.delenv("SUTRADHARA_LOW_ROLE_CPUS", raising=False)
    monkeypatch.delenv("SUTRADHARA_FAKE_TRANSCODE", raising=False)
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS", raising=False)
    resource_control.clear_capability_cache()
    yield
    resource_control.clear_capability_cache()


@dataclass
class _Delivery:
    engine: Engine
    db: Path
    cache: Path
    items: dict[str, int]
    sources: dict[str, Path]

    def final(self, name: str) -> Path:
        return self.cache / "delivery" / f"{name}.preview.mp4"

    def partial(self, name: str) -> Path:
        return self.cache / "delivery" / f"{name}.preview.mp4.partial"

    def files(self) -> list[Path]:
        return sorted(path for path in self.cache.rglob("*") if path.is_file())

    def reconcile(self) -> None:
        with override_derivation_cache_root(self.cache), session_scope(self.engine) as session:
            reconcile(session, "derivation")

    def drain(self) -> list[WorkerJobOutcome]:
        config = WorkerConfig(
            capacities={"cpu": 16, "io": 2, "tape_drive": 0, "gpu": 0}, executor_workers=2
        )
        return JobWorker(self.engine, config=config).drain()

    def attempt(self) -> list[WorkerJobOutcome]:
        """Make every backoff due, submit what is wanted, and run it."""
        with session_scope(self.engine) as session:
            for row in session.scalars(select(ReconciliationCondition)):
                if row.next_eligible_at is not None:
                    row.next_eligible_at = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1)
        self.reconcile()
        return self.drain()

    def condition(self, name: str) -> ReconciliationCondition:
        with Session(self.engine) as session:
            return session.scalars(
                select(ReconciliationCondition).where(
                    ReconciliationCondition.target_key
                    == make_target_key(self.items[name], "transcode")
                )
            ).one()

    def fact(self, name: str) -> dict[str, object] | None:
        with Session(self.engine) as session:
            item = session.get(IngestItem, self.items[name])
            assert item is not None
            return preview_fact(item)

    def attempts(self) -> list[JobAttempt]:
        with Session(self.engine) as session:
            return list(session.scalars(select(JobAttempt).order_by(JobAttempt.id)))

    def snapshot(self) -> tuple[Any, ...]:
        """Row counts the preview must not change, and every asset's validity."""
        with Session(self.engine) as session:
            counts = tuple(
                session.scalar(select(func.count()).select_from(model))
                for model in (IngestItem, AssetDerivation, Copy, LogicalAsset)
            )
            validity = sorted(
                (asset.content_sha256, asset.validity, asset.validity_note)
                for asset in session.scalars(select(LogicalAsset))
            )
            return counts, validity


def _deliver(
    tmp_path: Path, files: dict[str, Path | bytes], *, size: int | None = None
) -> _Delivery:
    """One held, obligated seg-preview delivery whose originals are covered and verified now."""
    db = tmp_path / "n1.db"
    engine = make_engine(f"sqlite:///{db}")
    create_all(engine)
    held = tmp_path / "held" / "delivery"
    items: dict[str, int] = {}
    sources: dict[str, Path] = {}
    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        intake = _add_intake(session, "delivery")
        for name, content in files.items():
            if isinstance(content, bytes):
                source = held / name
                source.parent.mkdir(parents=True, exist_ok=True)
                source.write_bytes(content)
            else:
                source = content
            item = _add_item(
                session,
                intake,
                name,
                size if size is not None else source.stat().st_size,
                metadata={"source_path": str(source)},
            )
            _cover(session, item, pool, at=dt.datetime.now(dt.UTC))
            items[name], sources[name] = item.id, source
    return _Delivery(engine, db, tmp_path / "previews", items, sources)


def _past_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    later = dt.datetime.now(dt.UTC) + dt.timedelta(hours=25)
    monkeypatch.setattr(derivation, "_utcnow", lambda: later)


class _Tools:
    """Records each child the handler starts, then runs it or a stand-in for it."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, stand_in: Any = None) -> None:
        self.calls: list[tuple[list[str], dict[str, Any]]] = []
        self._real = transcode.run_managed
        self._stand_in = stand_in
        monkeypatch.setattr(transcode, "run_managed", self)

    def __call__(self, cmd: Any, **kwargs: Any) -> subprocess.CompletedProcess[Any]:
        argv = [str(part) for part in cmd]
        self.calls.append((argv, dict(kwargs)))
        if self._stand_in is not None:
            return self._stand_in(argv)  # type: ignore[no-any-return]
        return self._real(cmd, **kwargs)

    def of(self, tool: str) -> list[tuple[list[str], dict[str, Any]]]:
        return [call for call in self.calls if Path(call[0][0]).name == tool]


def _probe_spy(monkeypatch: pytest.MonkeyPatch, answer: bool = True) -> list[Any]:
    calls: list[Any] = []

    def probe(*args: Any) -> bool:
        calls.append(args)
        return answer

    monkeypatch.setattr(transcode, "probe_share", probe)
    return calls


def _lavfi(out: Path, *args: str) -> Path:
    subprocess.run(
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", *args, str(out)], check=True
    )
    return out


def _streams(path: Path) -> list[dict[str, Any]]:
    out = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,codec_name,channels,pix_fmt,height,sample_rate,field_order",
            "-of",
            "json",
            str(path),
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return list(json.loads(out)["streams"])


def _atoms(path: Path) -> list[str]:
    order = []
    with path.open("rb") as handle:
        while len(header := handle.read(8)) == 8:
            size, kind = struct.unpack(">I4s", header)
            if size == 1:
                size = struct.unpack(">Q", handle.read(8))[0]
                handle.seek(size - 16, 1)
            else:
                handle.seek(size - 8, 1)
            order.append(kind.decode())
    return order


def _keyframes(path: Path) -> list[float]:
    out = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-skip_frame",
            "nokey",
            "-show_entries",
            "frame=pts_time",
            "-of",
            "csv=p=0",
            str(path),
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [float(line.strip(",")) for line in out.split() if line.strip(",")]


# --- T12 ----------------------------------------------------------------------------------


@needs_tools
def test_t12_the_proxy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lavfi = tmp_path / "lavfi"
    lavfi.mkdir()
    tone = ("-f", "lavfi", "-i", "sine=frequency=440:duration=3")
    sources: dict[str, Path | bytes] = {
        # (a) 3840x2160, 10-bit 4:2:2, two one-channel tracks, in MXF.
        "day1/A.mxf": _lavfi(
            lavfi / "A.mxf",
            *("-f", "lavfi", "-i", "testsrc2=size=3840x2160:rate=25:duration=3"),
            *tone,
            *("-f", "lavfi", "-i", "sine=frequency=880:duration=3"),
            *("-map", "0:v", "-map", "1:a", "-map", "2:a", "-c:v", "libx264"),
            *("-preset", "ultrafast", "-pix_fmt", "yuv422p10le"),
            *("-c:a", "pcm_s24le", "-ar", "48000"),
        ),
        # (b) and (c) interlaced, with one two-channel track.
        "B.mov": _lavfi(
            lavfi / "B.mov",
            *("-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=25:duration=3"),
            *tone,
            *("-map", "0:v", "-map", "1:a", "-vf", "interlace", "-flags", "+ildct+ilme"),
            *("-c:v", "libx264", "-preset", "ultrafast", "-x264opts", "tff=1"),
            *("-c:a", "pcm_s16le", "-ac", "2"),
        ),
        # (d) no audio.
        "C.mp4": _lavfi(
            lavfi / "C.mp4",
            *("-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=30:duration=3"),
            *("-c:v", "libx264", "-preset", "ultrafast", "-b:v", "8M", "-minrate", "8M"),
        ),
    }
    for name, source in sources.items():
        assert isinstance(source, Path)
        assert source.stat().st_size >= 1_000_000, name
    assert [s["codec_type"] for s in _streams(lavfi / "A.mxf")][:3] == ["video", "audio", "audio"]
    assert _streams(lavfi / "B.mov")[0]["field_order"] in {"tt", "bb", "tb", "bt"}

    delivery = _deliver(tmp_path, sources)
    tools = _Tools(monkeypatch)
    probes = _probe_spy(monkeypatch)
    before = delivery.snapshot()
    delivery.reconcile()
    outcomes = delivery.drain()
    assert [outcome.result.ok for outcome in outcomes] == [True, True, True], outcomes
    assert probes == [], "the share is not probed on a successful run"
    assert delivery.snapshot() == before

    by_source = {call[0][call[0].index("-i") + 1]: call for call in tools.of("ffmpeg")}
    assert len(by_source) == 3
    for name, source in sources.items():
        final, argv = delivery.final(name), by_source[str(source)][0]
        kwargs = by_source[str(source)][1]
        # The file is at the final name, alone, and the fact describes it.
        assert final.is_file(), name
        assert not delivery.partial(name).exists(), name
        fact = delivery.fact(name)
        assert fact == {
            "path": f"delivery/{name}.preview.mp4",
            "sha256": hashlib.sha256(final.read_bytes()).hexdigest(),
            "size": final.stat().st_size,
        }, name
        condition = delivery.condition(name)
        assert condition.last_attempt_id is not None
        # (e) eight threads before the input and before the output, the low role, four hours.
        assert argv.count("-threads") == 2, argv
        assert argv[argv.index("-threads") + 1] == "8"
        assert argv.index("-threads") < argv.index("-i")
        assert argv[-5:] == ["-threads", "8", "-f", "mp4", str(delivery.partial(name))], argv
        assert kwargs["role"] == "low"
        assert kwargs["timeout"] == 14400
        streams = _streams(final)
        video = [s for s in streams if s["codec_type"] == "video"]
        assert [(s["codec_name"], s["pix_fmt"]) for s in video] == [("h264", "yuv420p")], name
        assert _atoms(final).index("moov") < _atoms(final).index("mdat"), name
        keyframes = _keyframes(final)
        assert keyframes[0] == 0.0
        assert all(b - a <= 2.1 for a, b in itertools.pairwise(keyframes)), keyframes
        assert 3.0 - keyframes[-1] <= 2.1, keyframes
    assert all(Path(call[0][0]).name in {"ffprobe", "ffmpeg"} for call in tools.calls)
    assert all(call[1]["role"] == "low" for call in tools.calls)
    assert {call[1]["timeout"] for call in tools.of("ffprobe")} == {120}

    def audio(name: str) -> list[tuple[Any, ...]]:
        return [
            (s["codec_name"], s["channels"], s["sample_rate"])
            for s in _streams(delivery.final(name))
            if s["codec_type"] == "audio"
        ]

    def video(name: str) -> dict[str, Any]:
        return next(s for s in _streams(delivery.final(name)) if s["codec_type"] == "video")

    # (a) two mono tracks merged to one stereo track, 2160 lines scaled to 1080.
    a_argv = by_source[str(sources["day1/A.mxf"])][0]
    assert "[0:a:0][0:a:1]amerge=inputs=2[a]" in a_argv
    assert video("day1/A.mxf")["height"] == 1080
    assert audio("day1/A.mxf") == [("aac", 2, "48000")]
    assert "bwdif=mode=send_frame," not in " ".join(a_argv)
    assert {s["codec_type"] for s in _streams(delivery.final("day1/A.mxf"))} <= {
        "video",
        "audio",
        "data",
    }
    # (b) the interlaced source is deinterlaced; (c) its one stereo track is taken as it is.
    b_argv = by_source[str(sources["B.mov"])][0]
    assert b_argv[b_argv.index("-vf") + 1] == "bwdif=mode=send_frame,scale=-2:'min(1080,ih)'"
    assert video("B.mov")["field_order"] == "progressive"
    assert b_argv[b_argv.index("-map") : b_argv.index("-vf")] == ["-map", "0:v:0", "-map", "0:a:0"]
    assert "-filter_complex" not in b_argv
    assert audio("B.mov") == [("aac", 2, "48000")]
    # (d) no audio in, none out; 720 lines are not scaled up.
    c_argv = by_source[str(sources["C.mp4"])][0]
    assert c_argv[c_argv.index("-map") : c_argv.index("-vf")] == ["-map", "0:v:0", "-an"]
    assert "-c:a" not in c_argv
    assert audio("C.mp4") == []
    assert video("C.mp4")["height"] == 720


# --- T13 ----------------------------------------------------------------------------------


@needs_tools
def test_t13_a_file_that_does_not_decode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    garbage = (b"DECODE garbage not a video " * 50_000)[:1_200_000]
    delivery = _deliver(tmp_path, {"clip.mov": garbage})
    tools = _Tools(monkeypatch)
    before = delivery.snapshot()
    delivery.reconcile()
    delivery.drain()

    assert delivery.snapshot() == before, "no validity verdict on the original, no new row"
    condition = delivery.condition("clip.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BLOCKED, "stderr-pattern:damage")
    assert tools.of("ffmpeg") == [], "ffprobe refuses the file and ffmpeg never runs"
    (attempt,) = delivery.attempts()
    observed = [o for o in attempt.detail["observations"] if "stderr_excerpt" in o]
    assert len(observed) == 1
    assert observed[0]["origin"] == "ffprobe-stderr"
    assert "Invalid data found" in observed[0]["stderr_excerpt"]
    assert observed[0]["exit_status"] == 1
    assert delivery.fact("clip.mov") is None
    assert delivery.files() == []


@needs_tools
def test_t13b_no_video_stream(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    audio_only = _lavfi(
        tmp_path / "audio.mov",
        *("-f", "lavfi", "-i", "sine=frequency=440:duration=3", "-c:a", "pcm_s16le"),
    )
    assert [s["codec_type"] for s in _streams(audio_only)] == ["audio"]
    delivery = _deliver(tmp_path, {"voice.mov": audio_only}, size=1_200_000)
    tools = _Tools(monkeypatch)
    _witnesses(monkeypatch)
    before = delivery.snapshot()
    delivery.reconcile()

    def derivation_holds() -> list[str]:
        with Session(delivery.engine) as session:
            holds = retention.retention_status(session, "delivery").holds
            return [hold for hold in holds if hold.startswith("derivation:")]

    assert derivation_holds() == ["derivation:transcode:open:1"]
    outcomes = delivery.drain()

    assert tools.of("ffmpeg") == [], "ffmpeg is never started on a file with no video"
    assert len(tools.of("ffprobe")) == 1
    condition = delivery.condition("voice.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BLOCKED, "no-video-stream")
    assert condition.blocked_tool_name is None
    assert len(delivery.attempts()) == 1
    assert [outcome.result.step_state["transcode"]["kind"] for outcome in outcomes] == [
        "no_video_stream"
    ]
    assert delivery.snapshot() == before
    assert delivery.fact("voice.mov") is None
    assert delivery.files() == []
    assert derivation_holds() == [], "a blocked preview holds nothing"
    # It is not retried: nothing is due and nothing is submitted.
    assert delivery.attempt() == []


# --- T14 ----------------------------------------------------------------------------------


def _video_then_damage(argv: list[str]) -> subprocess.CompletedProcess[str]:
    """ffprobe lists one video stream; ffmpeg exits 1 with a damage pattern."""
    if Path(argv[0]).name == "ffprobe":
        listing = {"streams": [{"codec_type": "video", "field_order": "progressive"}]}
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(listing), stderr="")
    return subprocess.CompletedProcess(argv, 1, stdout="", stderr=DAMAGE_STDERR)


@needs_tools
def test_t14a_share_fault_is_a_backoff_that_is_not_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transcode, "current_tool_version", lambda tool: "test")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    tools = _Tools(monkeypatch, _video_then_damage)
    probes = _probe_spy(monkeypatch, answer=False)
    before = delivery.snapshot()
    delivery.reconcile()
    assert delivery.condition("clip.mov").attempt_count == 0

    for number in range(1, 6):
        outcomes = delivery.attempt()
        condition = delivery.condition("clip.mov")
        assert condition.reason == REASON_SHARE_TRANSIENT, number
        assert condition.condition == CONDITION_BACKOFF, number
        assert condition.attempt_count == 0, f"share fault {number} was counted"
        assert condition.next_eligible_at is not None
        attempts = delivery.attempts()
        assert len(attempts) == number
        assert condition.last_attempt_id == attempts[-1].id
        assert attempts[-1].outcome == JobStatus.FAILED
        assert len(probes) == number, "one probe for each failed attempt"
        assert [outcome.result.ok for outcome in outcomes] == [False]
        assert DAMAGE_STDERR in [
            o.get("stderr_excerpt") for o in attempts[-1].detail["observations"]
        ]
        assert not any("matched_pattern" in o for o in attempts[-1].detail["observations"])
    assert delivery.files() == []
    assert len(tools.of("ffmpeg")) == 5

    # The share is back, and so are the real tools: the source's bytes are no video, so
    # ffprobe refuses the file and the preview blocks, as T13's does.
    monkeypatch.setattr(transcode, "probe_share", lambda *args: True)
    monkeypatch.setattr(transcode, "run_managed", tools._real)
    real_tools = _Tools(monkeypatch)
    delivery.attempt()
    condition = delivery.condition("clip.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BLOCKED, "stderr-pattern:damage")
    observed = delivery.attempts()[-1].detail["observations"]
    assert [o["origin"] for o in observed if "origin" in o] == ["ffprobe-stderr"]
    assert len(real_tools.of("ffprobe")) == 1
    assert real_tools.of("ffmpeg") == []
    assert delivery.snapshot() == before
    assert delivery.fact("clip.mov") is None


def test_t14b_transient_error_needs_no_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    probes = _probe_spy(monkeypatch)
    source = delivery.sources["clip.mov"]
    real_open = Path.open

    def failing_open(path: Path, *args: Any, **kwargs: Any) -> Any:
        if path == source:
            raise OSError(errno.EIO, "Input/output error", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    delivery.reconcile()
    delivery.drain()
    condition = delivery.condition("clip.mov")
    assert condition.reason == REASON_SHARE_TRANSIENT
    assert (condition.condition, condition.attempt_count) == (CONDITION_BACKOFF, 0)
    assert probes == [], "the error itself says the share failed"
    assert delivery.files() == []
    assert delivery.fact("clip.mov") is None

    # (c) the share answers again: the preview is made and the probe is still never asked.
    monkeypatch.setattr(Path, "open", real_open)
    delivery.attempt()
    assert delivery.fact("clip.mov") is not None
    assert probes == []


def test_t14_other_failures_are_counted_and_block_at_the_third(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    probes = _probe_spy(monkeypatch)
    delivery.sources["clip.mov"].unlink()
    delivery.reconcile()
    for number in range(1, DEFAULT_BACKOFF_GIVE_UP_ATTEMPTS + 1):
        outcomes = delivery.attempt()
        assert len(probes) == number
        state = outcomes[0].result.step_state["transcode"]
        assert (state["kind"], state["reason"]) == ("no_proxy", "preview-io-error")
        assert "check the source" in state["detail"]
        assert str(delivery.sources["clip.mov"]) in state["detail"]
        assert delivery.condition("clip.mov").attempt_count == number
    assert delivery.condition("clip.mov").condition == CONDITION_BLOCKED


# --- T15 ----------------------------------------------------------------------------------


@pytest.mark.parametrize("closed_by", ["deadline", "handed_over", "handover_attempted"])
def test_t15_nothing_starts_once_the_window_has_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, closed_by: str
) -> None:
    """(a), (b), (c): a job queued in an open window is superseded before any work."""
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    tools = _Tools(monkeypatch)
    delivery.reconcile()
    with Session(delivery.engine) as session:
        assert session.scalars(select(Job.status)).all() == [JobStatus.PENDING]
    if closed_by == "deadline":
        _past_deadline(monkeypatch)
    else:
        with session_scope(delivery.engine) as session:
            intake = session.get(Intake, "delivery")
            assert intake is not None
            if closed_by == "handed_over":
                _set_state(session, intake, RetentionState.HANDED_OVER)
            else:
                _set_state(session, intake, RetentionState.RELEASED)
                _handover_attempted(session, intake)
    outcomes = delivery.drain()

    assert tools.calls == [], "no child started"
    assert delivery.files() == [], "no file created below the preview folder"
    assert not delivery.cache.exists()
    assert [(o.result.ok, o.result.superseded) for o in outcomes] == [(False, True)]
    assert outcomes[0].result.detail == "superseded: preview no longer wanted"
    condition = delivery.condition("clip.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BACKOFF, "superseded")
    due = condition.next_eligible_at
    assert due is not None
    assert due.replace(tzinfo=dt.UTC) > dt.datetime.now(dt.UTC)
    assert delivery.fact("clip.mov") is None
    # Once the backoff is due, the reconciler sees the target is no longer wanted.
    assert delivery.attempt() == []
    assert delivery.condition("clip.mov").condition == CONDITION_SATISFIED
    assert len(delivery.attempts()) == 1


def _during_the_fake(monkeypatch: pytest.MonkeyPatch, act: Any) -> list[int]:
    """Run `act` while the fake preview is being written, outside the attempt's transaction."""
    real, ran = transcode._fake_preview, []

    def fake(source: Path, partial: Path) -> Any:
        act()
        ran.append(1)
        return real(source, partial)

    monkeypatch.setattr(transcode, "_fake_preview", fake)
    return ran


def test_t15d_state_changed_while_it_runs_records_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)

    def hand_over() -> None:
        with sqlite3.connect(delivery.db, timeout=5) as other:
            other.execute("UPDATE intake SET retention_state = 'handed_over'")

    ran = _during_the_fake(monkeypatch, hand_over)
    delivery.reconcile()
    outcomes = delivery.drain()
    assert delivery.fact("clip.mov") is None, "nothing is recorded for a delivery that has left"
    assert ran == [1]
    assert [(o.result.ok, o.result.superseded) for o in outcomes] == [(False, True)]
    assert delivery.files() == [delivery.final("clip.mov")], "the finished file stays"
    assert delivery.condition("clip.mov").reason == "superseded"


def test_t15e_deadline_passing_while_it_runs_still_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    with session_scope(delivery.engine) as session:
        intake = session.get(Intake, "delivery")
        assert intake is not None
        _set_state(session, intake, RetentionState.RELEASED)
    ran = _during_the_fake(monkeypatch, lambda: _past_deadline(monkeypatch))
    delivery.reconcile()
    outcomes = delivery.drain()
    assert ran == [1]
    assert [o.result.detail for o in outcomes] == ["preview recorded"]
    final = delivery.final("clip.mov")
    assert delivery.fact("clip.mov") == {
        "path": "delivery/clip.mov.preview.mp4",
        "sha256": hashlib.sha256(final.read_bytes()).hexdigest(),
        "size": final.stat().st_size,
    }
    state = outcomes[0].result.step_state["transcode"]
    assert state == {"kind": "ok", "mode": "preview", "threads": 8, "preview_path": str(final)}
    assert {
        "preview_sha256": hashlib.sha256(final.read_bytes()).hexdigest(),
        "preview_size": final.stat().st_size,
    } in delivery.attempts()[-1].detail["observations"]
    assert delivery.files() == [final]


def test_t15_source_path_is_compared_as_it_is_stored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stored path that pathlib would rewrite (a doubled slash) still gets its fact."""
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    stored = str(delivery.sources["clip.mov"]).replace("/held/", "/held//./")
    assert str(Path(stored)) != stored
    with session_scope(delivery.engine) as session:
        item = session.get(IngestItem, delivery.items["clip.mov"])
        assert item is not None
        item.item_metadata = {**item.item_metadata, "source_path": stored}
    delivery.reconcile()
    outcomes = delivery.drain()
    assert delivery.fact("clip.mov") is not None, "the finished preview is recorded"
    assert [o.result.detail for o in outcomes] == ["preview recorded"]
    assert delivery.condition("clip.mov").attempt_count == 0


def test_t15f_fact_already_present(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    tools = _Tools(monkeypatch)
    delivery.reconcile()
    fact = {"path": "delivery/clip.mov.preview.mp4", "sha256": "ab" * 32, "size": 5}
    with session_scope(delivery.engine) as session:
        item = session.get(IngestItem, delivery.items["clip.mov"])
        assert item is not None
        record_index(
            session, item=item, index_kind="preview-v1", metadata_key="preview_v1", value=fact
        )
    outcomes = delivery.drain()
    assert [(o.result.ok, o.result.detail) for o in outcomes] == [
        (True, "preview already recorded")
    ]
    assert tools.calls == []
    assert delivery.files() == []
    assert delivery.fact("clip.mov") == fact
    assert delivery.condition("clip.mov").condition == CONDITION_OPEN
    delivery.attempt()
    assert delivery.condition("clip.mov").condition == CONDITION_SATISFIED


def test_t15_modes_and_names_are_checked_before_any_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": b"x" * 2048}, size=1_200_000)
    delivery.reconcile()
    with Session(delivery.engine) as session:
        job = session.scalars(select(Job)).one()
        # T31. A JSON boolean cannot identify an item in either mode.
        original_params = job.params
        for mode_params in ({"mode": "preview"}, {"output_class": "proxy"}):
            job.params = {"ingest_item_id": True, "cache_root": str(delivery.cache), **mode_params}
            with pytest.raises(ValueError, match=r"params\.ingest_item_id"):
                transcode.handle_transcode(JobContext(session=session, job=job))
            assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
            assert delivery.files() == []
        job.params = original_params
        item = session.get(IngestItem, delivery.items["clip.mov"])
        assert item is not None
        # T27 (order N1-FR1): a `mode` key that holds no mode is refused, never read as absent.
        submitted = dict(job.params)
        job.params = {**submitted, "mode": None, "output_class": "proxy"}
        with pytest.raises(ValueError, match="mode"):
            transcode.handle_transcode(JobContext(session=session, job=job))
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
        assert delivery.files() == []
        job.params = submitted
        job.params = {**job.params, "mode": "poster"}
        with pytest.raises(ValueError, match="mode"):
            transcode.handle_transcode(JobContext(session=session, job=job))
        job.params = {**job.params, "mode": "preview", "timeout_seconds": 0}
        with pytest.raises(ValueError, match="timeout_seconds"):
            transcode.handle_transcode(JobContext(session=session, job=job))
        job.params = {**job.params, "timeout_seconds": 14400}
        item.as_received_path = "../outside.mov"
        with pytest.raises(ValueError, match="not below"):
            transcode.handle_transcode(JobContext(session=session, job=job))
        session.rollback()
    assert delivery.files() == []


# --- order N1-FR1 ---------------------------------------------------------------------------
# T21: files on the preview share (H1).

ORIGINAL = b"x" * 2048


def _fake_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str = "clip.mov"
) -> _Delivery:
    """One eligible video of an open window, made under the fake."""
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    return _deliver(tmp_path, {name: ORIGINAL}, size=1_200_000)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _tree(root: Path) -> list[tuple[str, int, int, int, int, bytes]]:
    """Every name below a directory with its inode, kind, link count, change time and bytes."""
    seen = []
    for path in sorted(root.rglob("*")):
        info = path.lstat()
        content = path.read_bytes() if path.is_file() and not path.is_symlink() else b""
        seen.append(
            (
                str(path.relative_to(root)),
                info.st_ino,
                info.st_mode,
                info.st_nlink,
                info.st_mtime_ns,
                content,
            )
        )
    return seen


def _io_refusal(outcomes: list[WorkerJobOutcome]) -> str:
    """The detail of the one outcome, which must be a `preview-io-error`."""
    assert [(o.result.ok, o.result.superseded) for o in outcomes] == [(False, False)], outcomes
    state = outcomes[0].result.step_state["transcode"]
    assert (state["kind"], state["reason"]) == ("no_proxy", "preview-io-error"), state
    return str(state["detail"])


def _counted_once(delivery: _Delivery, name: str) -> None:
    condition = delivery.condition(name)
    assert (condition.condition, condition.reason, condition.attempt_count) == (
        CONDITION_BACKOFF,
        "unclassified",
        1,
    )


def test_t21a_a_link_at_the_partial_name_is_removed_and_never_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    original = delivery.sources["clip.mov"]
    partial, final = delivery.partial("clip.mov"), delivery.final("clip.mov")
    partial.parent.mkdir(parents=True)
    partial.symlink_to(original)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert original.read_bytes() == ORIGINAL, "the held original was written through the link"
    assert final.is_file()
    assert not final.is_symlink()
    assert final.stat().st_nlink == 1
    assert not os.path.lexists(partial)
    assert [o.result.detail for o in outcomes] == ["preview recorded"]
    assert delivery.fact("clip.mov") == {
        "path": "delivery/clip.mov.preview.mp4",
        "sha256": _sha256(final),
        "size": final.stat().st_size,
    }


def _linked_folder_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, linked: str
) -> None:
    """The level `linked` below the cache root is a link to a directory holding the partial's name."""
    delivery = _fake_delivery(tmp_path, monkeypatch, name)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / delivery.partial(name).name).write_bytes(b"another party's file")
    (elsewhere / "kept").mkdir()
    link = delivery.cache / linked
    link.parent.mkdir(parents=True)
    link.symlink_to(elsewhere, target_is_directory=True)
    before = _tree(elsewhere)
    assert len(before) == 2
    probes = _probe_spy(monkeypatch)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert _tree(elsewhere) == before, "the link's target was created in, changed or emptied"
    detail = _io_refusal(outcomes)
    assert str(link) in detail, detail
    assert str(elsewhere) not in detail
    assert link.is_symlink(), "the link itself is left as it was found"
    assert delivery.fact(name) is None
    assert delivery.files() == []
    assert len(probes) == 1, "a refusal takes the share test like any other failure"
    _counted_once(delivery, name)


def test_t21b_a_linked_delivery_folder_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _linked_folder_is_refused(tmp_path, monkeypatch, "clip.mov", "delivery")


def test_t21c_a_linked_folder_at_a_deeper_level_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _linked_folder_is_refused(tmp_path, monkeypatch, "sub/clip.mov", "delivery/sub")


def test_t21d_a_final_name_that_is_the_original_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    original, final = delivery.sources["clip.mov"], delivery.final("clip.mov")
    final.parent.mkdir(parents=True)
    os.link(original, final)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert delivery.fact("clip.mov") is None, "a preview was recorded over the original's own name"
    detail = _io_refusal(outcomes)
    assert str(final) in detail, detail
    assert original.read_bytes() == ORIGINAL
    assert original.stat().st_nlink == 2
    assert os.path.samefile(original, final), "the original keeps both its names"
    assert not os.path.lexists(delivery.partial("clip.mov")), "the partial this attempt made"
    _counted_once(delivery, "clip.mov")


def test_t21e_a_partial_with_a_second_name_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    partial, final = delivery.partial("clip.mov"), delivery.final("clip.mov")
    second = tmp_path / "second-name"
    real = transcode._fake_preview

    def fake(source: Path, written: Path) -> Any:
        marked = real(source, written)
        os.link(written, second)
        return marked

    monkeypatch.setattr(transcode, "_fake_preview", fake)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert delivery.fact("clip.mov") is None, "a file with two names was recorded"
    assert not os.path.lexists(final), "a file with two names was renamed"
    detail = _io_refusal(outcomes)
    assert str(partial) in detail, detail
    assert not os.path.lexists(partial), "the partial name this attempt created is removed"
    assert second.stat().st_nlink == 1, "the other name is not this attempt's to remove"
    _counted_once(delivery, "clip.mov")


@needs_tools
def test_t21f_real_ffmpeg_never_writes_through_a_link_at_the_partial_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _lavfi(
        tmp_path / "real.mov",
        *("-f", "lavfi", "-i", "testsrc2=size=320x240:rate=25:duration=3"),
        *("-c:v", "libx264", "-preset", "ultrafast"),
    )
    digest = _sha256(source)
    delivery = _deliver(tmp_path, {"clip.mov": source}, size=1_200_000)
    partial, final = delivery.partial("clip.mov"), delivery.final("clip.mov")
    partial.parent.mkdir(parents=True)
    partial.symlink_to(source)
    tools = _Tools(monkeypatch)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert _sha256(source) == digest, "ffmpeg wrote over its own input through the link"
    assert len(tools.of("ffmpeg")) == 1
    assert final.is_file()
    assert not final.is_symlink()
    assert final.stat().st_nlink == 1
    assert not os.path.lexists(partial)
    assert [o.result.detail for o in outcomes] == ["preview recorded"]
    assert delivery.fact("clip.mov") == {
        "path": "delivery/clip.mov.preview.mp4",
        "sha256": _sha256(final),
        "size": final.stat().st_size,
    }
    assert [s["codec_type"] for s in _streams(final)] == ["video"]


@needs_tools
def test_t21g_ffmpeg_exit_0_with_nothing_written_is_the_tools_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transcode, "current_tool_version", lambda tool: "test")
    delivery = _deliver(tmp_path, {"clip.mov": ORIGINAL}, size=1_200_000)

    def writes_nothing(argv: list[str]) -> subprocess.CompletedProcess[str]:
        if Path(argv[0]).name == "ffprobe":
            listing = {"streams": [{"codec_type": "video", "field_order": "progressive"}]}
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(listing), stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    tools = _Tools(monkeypatch, writes_nothing)
    _probe_spy(monkeypatch)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert delivery.fact("clip.mov") is None, "an empty file was recorded as a preview"
    assert delivery.files() == [], "neither a final file nor a partial is left"
    assert not os.path.lexists(delivery.partial("clip.mov"))
    assert len(tools.of("ffmpeg")) == 1
    state = outcomes[0].result.step_state["transcode"]
    assert (state["kind"], state["reason"]) == ("no_proxy", "ffmpeg-operational-failure"), state
    assert state["exit_status"] == 0
    _counted_once(delivery, "clip.mov")


# T22: only the reconciler's job for that very item (H2a).

REFUSED_DETAIL = (
    "preview-not-reconciler-job: a preview is made only by the job that "
    "sutra reconcile derivation submits for the item"
)
REFUSED_STATE = {"transcode": {"kind": "refused", "reason": "preview-not-reconciler-job"}}


def _refused(outcomes: list[WorkerJobOutcome]) -> None:
    assert [(o.result.ok, o.result.superseded) for o in outcomes] == [(False, False)], outcomes
    assert outcomes[0].result.detail == REFUSED_DETAIL
    assert outcomes[0].result.step_state == REFUSED_STATE
    assert outcomes[0].result.condition is None


def test_t22a_a_preview_job_submitted_by_hand_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{delivery.db}")
    tools = _Tools(monkeypatch)
    submitted = CliRunner().invoke(
        cli,
        [
            *("jobs", "submit", "transcode"),
            *("--param", f"ingest_item_id={delivery.items['clip.mov']}"),
            *("--param", "mode=preview"),
            *("--param", f"cache_root={delivery.cache}"),
        ],
    )
    assert submitted.exit_code == 0, submitted.output
    outcomes = delivery.drain()

    assert delivery.files() == [], "a preview job submitted by hand made a file"
    assert not delivery.cache.exists()
    assert tools.calls == [], "no child started"
    assert delivery.fact("clip.mov") is None
    _refused(outcomes)
    with Session(delivery.engine) as session:
        job = session.scalars(select(Job)).one()
        assert (job.recon_domain, job.recon_target_key) == (None, None)
        assert job.status == JobStatus.FAILED
        assert job.last_error is not None
        assert job.last_error.startswith("preview-not-reconciler-job")
        assert job.step_state == REFUSED_STATE
        assert session.scalars(select(ReconciliationCondition)).all() == []
    assert len(delivery.attempts()) == 1


def test_t22b_a_reconciler_job_whose_parameters_name_another_item_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"a.mov": ORIGINAL, "c.mov": ORIGINAL}, size=1_200_000)
    # Both targets are observed; one job is submitted, for a.mov.
    with override_derivation_cache_root(delivery.cache), session_scope(delivery.engine) as session:
        reconcile(session, "derivation", limit=1)
    with session_scope(delivery.engine) as session:
        job = session.scalars(select(Job)).one()
        assert job.recon_target_key == make_target_key(delivery.items["a.mov"], "transcode")
        assert job.params["ingest_item_id"] == delivery.items["a.mov"]
        job.params = {**job.params, "ingest_item_id": delivery.items["c.mov"]}

    def row(name: str) -> tuple[Any, ...]:
        condition = delivery.condition(name)
        return (
            condition.condition,
            condition.reason,
            condition.attempt_count,
            condition.last_attempt_id,
            condition.next_eligible_at,
        )

    untouched = row("c.mov")
    assert untouched[:3] == (CONDITION_OPEN, None, 0)
    outcomes = delivery.drain()

    assert delivery.fact("c.mov") is None, "the job for a.mov recorded c.mov's preview"
    assert delivery.files() == []
    assert delivery.fact("a.mov") is None
    _refused(outcomes)
    # The engine files the failed job against the job's own target, as it files any failed job.
    assert row("a.mov")[:3] == (CONDITION_BACKOFF, "unclassified", 1)
    assert row("c.mov") == untouched
    assert len(delivery.attempts()) == 1


# T26: `sutra jobs run` starts no preview (H3).


def test_t26_sutra_jobs_run_starts_no_preview(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{delivery.db}")
    tools = _Tools(monkeypatch)
    delivery.reconcile()
    with Session(delivery.engine) as session:
        job_id = session.scalars(select(Job.id)).one()
    ran = CliRunner().invoke(cli, ["jobs", "run", "--id", str(job_id)])

    assert delivery.files() == [], "the preview was made inside the command's transaction"
    assert not delivery.cache.exists()
    assert tools.calls == [], "no child started"
    assert ran.exit_code == 0, ran.output
    assert (
        "superseded: a preview is made only under the worker (sutra worker); nothing was started"
        in ran.output
    )
    assert delivery.fact("clip.mov") is None
    condition = delivery.condition("clip.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BACKOFF, "superseded")
    with Session(delivery.engine) as session:
        assert session.scalars(select(Job.status)).all() == [JobStatus.FAILED]

    # The backoff made due: the reconciler submits the target again and the worker makes it.
    outcomes = delivery.attempt()
    assert [o.result.detail for o in outcomes] == ["preview recorded"]
    assert delivery.fact("clip.mov") is not None
    assert delivery.files() == [delivery.final("clip.mov")]


# T25: a tool prints the system's I/O text (H6).

VIDEO_LISTING = json.dumps({"streams": [{"codec_type": "video", "field_order": "progressive"}]})


def _stand_in_delivery(
    folder: Path, monkeypatch: pytest.MonkeyPatch, stand_in: Any, *, probe: bool = True
) -> tuple[_Delivery, _Tools, list[Any]]:
    """One eligible video in a catalogue of its own, with a stand-in for both tools."""
    folder.mkdir()
    delivery = _deliver(folder, {"clip.mov": ORIGINAL}, size=1_200_000)
    tools = _Tools(monkeypatch, stand_in)
    probes = _probe_spy(monkeypatch, answer=probe)
    delivery.reconcile()
    return delivery, tools, probes


def _exits_with(failing: str, stderr: str) -> Any:
    """`failing` exits 1 with this stderr; ffprobe otherwise lists one video stream."""

    def stand_in(argv: list[str]) -> subprocess.CompletedProcess[str]:
        if Path(argv[0]).name == failing:
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr=stderr)
        return subprocess.CompletedProcess(argv, 0, stdout=VIDEO_LISTING, stderr="")

    return stand_in


def _row(delivery: _Delivery) -> tuple[str, str | None, int]:
    condition = delivery.condition("clip.mov")
    return condition.condition, condition.reason, condition.attempt_count


@needs_tools
def test_t25_a_tool_that_prints_the_systems_io_text_met_a_share_fault(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transcode, "current_tool_version", lambda tool: "test")
    eio = os.strerror(errno.EIO)
    for failing in ("ffprobe", "ffmpeg"):
        stderr = f"clip.mov: {eio}\n{DAMAGE_STDERR}"
        delivery, tools, probes = _stand_in_delivery(
            tmp_path / failing, monkeypatch, _exits_with(failing, stderr)
        )
        source = delivery.sources["clip.mov"]
        for number in range(1, 4):
            outcomes = delivery.attempt()
            assert delivery.condition("clip.mov").reason == REASON_SHARE_TRANSIENT, (
                f"{failing}'s I/O error was taken for a damaged file"
            )
            assert _row(delivery) == (CONDITION_BACKOFF, REASON_SHARE_TRANSIENT, 0), number
            assert [o.result.detail for o in outcomes] == [
                f"share fault while making the preview of {source}: {failing} printed '{eio}'"
            ]
            observed = delivery.attempts()[-1].detail["observations"]
            assert {"tool_version": "test", "exit_status": 1, "stderr_excerpt": stderr} in observed
            assert not any("matched_pattern" in o for o in observed)
        assert probes == [], "the probe is not asked"
        assert len(delivery.attempts()) == 3
        assert len(tools.of(failing)) == 3
        assert delivery.files() == []
        assert delivery.fact("clip.mov") is None

    # Each errno of the one transient set, its text alone.
    for number in sorted(share_probe.TRANSIENT_SHARE_ERRNOS):
        text = os.strerror(number)
        delivery, _tools, probes = _stand_in_delivery(
            tmp_path / f"errno-{number}", monkeypatch, _exits_with("ffprobe", f"clip.mov: {text}\n")
        )
        outcomes = delivery.drain()
        assert _row(delivery) == (CONDITION_BACKOFF, REASON_SHARE_TRANSIENT, 0), (number, text)
        assert outcomes[0].result.detail.endswith(f": ffprobe printed '{text}'"), number
        assert probes == []

    # Control: another errno's text decides nothing, and the damage pattern blocks as before.
    enoent = f"clip.mov: {os.strerror(errno.ENOENT)}\n{DAMAGE_STDERR}"
    delivery, _tools, probes = _stand_in_delivery(
        tmp_path / "enoent", monkeypatch, _exits_with("ffprobe", enoent)
    )
    delivery.drain()
    assert _row(delivery) == (CONDITION_BLOCKED, "stderr-pattern:damage", 0)
    assert len(probes) == 1

    # The two other share faults name the file and what said so.
    delivery, _tools, probes = _stand_in_delivery(
        tmp_path / "probe", monkeypatch, _exits_with("ffprobe", DAMAGE_STDERR), probe=False
    )
    outcomes = delivery.drain()
    source = delivery.sources["clip.mov"]
    assert [o.result.detail for o in outcomes] == [
        f"share fault while making the preview of {source}: the share probe failed"
    ]
    assert len(probes) == 1

    def raises(argv: list[str]) -> subprocess.CompletedProcess[str]:
        raise OSError(errno.EIO, eio, "ffprobe")

    delivery, _tools, probes = _stand_in_delivery(tmp_path / "raised", monkeypatch, raises)
    outcomes = delivery.drain()
    source = delivery.sources["clip.mov"]
    assert [o.result.detail for o in outcomes] == [
        f"share fault while making the preview of {source}: [Errno 5] {eio}: 'ffprobe'"
    ]
    assert probes == []
    assert _row(delivery) == (CONDITION_BACKOFF, REASON_SHARE_TRANSIENT, 0)


# T28: ffprobe's output is read strictly (H7).


@needs_tools
def test_t28_ffprobe_output_that_is_no_stream_listing_is_an_operational_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transcode, "current_tool_version", lambda tool: "test")

    def outcome(label: str, streams: Any) -> tuple[tuple[str, str | None, int], str]:
        def stand_in(argv: list[str]) -> subprocess.CompletedProcess[str]:
            listing = json.dumps({"streams": streams})
            return subprocess.CompletedProcess(argv, 0, stdout=listing, stderr="")

        delivery, tools, _probes = _stand_in_delivery(tmp_path / label, monkeypatch, stand_in)
        outcomes = delivery.drain()
        assert tools.of("ffmpeg") == [], label
        assert len(tools.of("ffprobe")) == 1, label
        state = outcomes[0].result.step_state["transcode"]
        return _row(delivery), str(state.get("reason", state["kind"]))

    counted = ((CONDITION_BACKOFF, "unclassified", 1), "ffprobe-operational-failure")
    assert outcome("a-mapping", {}) == counted, "`streams` that is no list was read as no video"
    assert outcome("a-string", "") == counted
    # Controls: these are today's answers.
    assert outcome("a-number-in-the-list", [1]) == counted
    assert outcome("a-mapping-without-the-key", [{}]) == counted
    assert outcome("an-empty-list", []) == (
        (CONDITION_BLOCKED, "no-video-stream", 0),
        "no_video_stream",
    )


def _below_root_refusal(delivery: _Delivery, outcomes: list[WorkerJobOutcome]) -> None:
    source = delivery.sources["clip.mov"]
    assert f"check the source: {source}: the source is below the preview root" in _io_refusal(
        outcomes
    )
    assert delivery.fact("clip.mov") is None
    _counted_once(delivery, "clip.mov")


def test_t30a_source_stored_at_partial_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    partial = tmp_path / "previews" / "delivery" / "clip.mov.preview.mp4.partial"
    partial.parent.mkdir(parents=True)
    partial.write_bytes(ORIGINAL)
    delivery = _deliver(tmp_path, {"clip.mov": partial}, size=1_200_000)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert partial.is_file() and partial.read_bytes() == ORIGINAL  # noqa: PT018
    _below_root_refusal(delivery, outcomes)


def test_t30b_held_link_to_partial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    held, partial = delivery.sources["clip.mov"], delivery.partial("clip.mov")
    partial.parent.mkdir(parents=True)
    held.rename(partial)
    held.symlink_to(partial)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert partial.is_file() and partial.read_bytes() == ORIGINAL  # noqa: PT018
    assert held.is_symlink()
    assert held.resolve(strict=True) == partial
    _below_root_refusal(delivery, outcomes)


def test_t30c_preview_root_over_received_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(
        tmp_path,
        {
            "clip.mov": b"x" * 1_200_000,
            "clip.mov.preview.mp4": b"received final",
            "clip.mov.preview.mp4.partial": b"received partial",
        },
    )
    delivery.cache = delivery.sources["clip.mov"].parent.parent
    final, partial = delivery.final("clip.mov"), delivery.partial("clip.mov")
    delivery.reconcile()
    outcomes = delivery.drain()

    assert (  # noqa: PT018
        final.is_file()
        and final.read_bytes() == b"received final"
        and partial.is_file()
        and partial.read_bytes() == b"received partial"
    )
    _below_root_refusal(delivery, outcomes)


def test_t30d_hard_link_to_source_at_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    source, partial = delivery.sources["clip.mov"], delivery.partial("clip.mov")
    partial.parent.mkdir(parents=True)
    partial.hardlink_to(source)
    delivery.reconcile()
    outcomes = delivery.drain()

    assert delivery.fact("clip.mov") is None
    assert f"create the partial: {partial}: the partial name is the source file" in _io_refusal(
        outcomes
    )
    assert source.read_bytes() == ORIGINAL
    assert source.samefile(partial)
    assert source.stat().st_nlink == 2
    _counted_once(delivery, "clip.mov")


def test_t32_source_check_preserves_errno(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    source = delivery.sources["clip.mov"]
    probes = _probe_spy(monkeypatch)
    real_is_file, real_stat = Path.is_file, os.stat

    def is_file(path: Path) -> bool:
        return False if path == source else real_is_file(path)

    def stat_source(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        if path == source:
            raise OSError(errno.EIO, os.strerror(errno.EIO), str(source))
        return real_stat(path, *args, **kwargs)

    delivery.reconcile()
    with monkeypatch.context() as patch:
        patch.setattr(Path, "is_file", is_file)
        patch.setattr(os, "stat", stat_source)
        outcomes = delivery.drain()
    assert _row(delivery) == (CONDITION_BACKOFF, REASON_SHARE_TRANSIENT, 0)
    assert probes == []
    assert str(source) in outcomes[0].result.detail

    for case in ("missing", "directory"):
        folder = tmp_path / case
        folder.mkdir()
        control = _fake_delivery(folder, monkeypatch)
        control_source = control.sources["clip.mov"]
        control_source.unlink()
        if case == "directory":
            control_source.mkdir()
        control.reconcile()
        detail = _io_refusal(control.drain())
        assert f"check the source: {control_source}: not an existing regular file" in detail
        _counted_once(control, "clip.mov")


def test_t34_relative_source_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    delivery = _deliver(tmp_path, {"clip.mov": Path("-report")}, size=1_200_000)
    delivery.reconcile()
    delivery.drain()

    assert _row(delivery) == (CONDITION_BACKOFF, "handler-exception", 1)
    with Session(delivery.engine) as session:
        error = session.scalars(select(Job.last_error)).one()
        assert error is not None
        assert "not absolute" in error
    assert list(delivery.cache.rglob("*")) == []


@needs_tools
def test_t33_tool_echoes_transient_text_in_source_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = os.strerror(errno.ETIMEDOUT)
    name = text + ".mov"
    garbage = (b"DECODE garbage not a video " * 50_000)[:1_200_000]
    delivery = _deliver(tmp_path, {name: garbage})
    tools = _Tools(monkeypatch)
    delivery.reconcile()
    delivery.drain()

    condition = delivery.condition(name)
    assert (condition.condition, condition.reason) == (CONDITION_BLOCKED, "stderr-pattern:damage")
    assert len(tools.of("ffprobe")) == 1
    assert tools.of("ffmpeg") == []
    (attempt,) = delivery.attempts()
    (stderr,) = [
        o["stderr_excerpt"] for o in attempt.detail["observations"] if "stderr_excerpt" in o
    ]
    assert str(delivery.sources[name]) in stderr

    folder = tmp_path / "control"
    folder.mkdir()
    control = _deliver(folder, {name: garbage})
    _Tools(monkeypatch, _exits_with("ffprobe", f"{control.sources[name]}: {text}\n"))
    probes = _probe_spy(monkeypatch)
    control.reconcile()
    control.drain()
    condition = control.condition(name)
    assert (condition.condition, condition.reason, condition.attempt_count) == (
        CONDITION_BACKOFF,
        REASON_SHARE_TRANSIENT,
        0,
    )
    assert probes == []


@pytest.mark.parametrize("option", ["--id", "--limit"], ids=["id", "limit"])
def test_t35_jobs_run_refuses_before_version_and_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, option: str
) -> None:
    delivery = _fake_delivery(tmp_path, monkeypatch)
    delivery.reconcile()
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{delivery.db}")
    monkeypatch.delenv("SUTRADHARA_FAKE_TRANSCODE")
    tools = _Tools(monkeypatch)
    versions: list[str] = []
    roots: list[Any] = []
    resolve = transcode._job_cache_root

    def version(tool: str) -> str:
        versions.append(tool)
        return "test"

    def root(params: Any) -> Path:
        roots.append(params)
        return resolve(params)

    monkeypatch.setattr(transcode, "current_tool_version", version)
    monkeypatch.setattr(transcode, "_job_cache_root", root)
    with Session(delivery.engine) as session:
        job_id = session.scalars(select(Job.id)).one()
    ran = CliRunner().invoke(cli, ["jobs", "run", option, str(job_id) if option == "--id" else "0"])

    assert (versions, roots) == ([], [])
    assert tools.calls == []
    assert ran.exit_code == 0, ran.output
    assert "a preview is made only under the worker" in ran.output
    assert delivery.fact("clip.mov") is None
    condition = delivery.condition("clip.mov")
    assert (condition.condition, condition.reason) == (CONDITION_BACKOFF, "superseded")


# --- CAM-PROXY-1 T8: a queued camera proxy is superseded at the start check ------------


def test_cam_t8_queued_proxy_is_superseded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    monkeypatch.setenv("SUTRADHARA_CAMERA_PROXY_RULES", "[]")
    proxy = "card/M4ROOT/SUB/C0001S03.MP4"
    original = "card/M4ROOT/CLIP/C0001.MP4"
    delivery = _deliver(tmp_path, {proxy: b"p" * 2_000_000, original: b"o" * 20_000_000})
    try:
        delivery.reconcile()
        with Session(delivery.engine) as session:
            job = session.scalars(
                select(Job).where(
                    Job.recon_target_key == make_target_key(delivery.items[proxy], "transcode")
                )
            ).one()
            assert job.status == JobStatus.PENDING
            assert job.params["ingest_item_id"] == delivery.items[proxy]
            item = session.get(IngestItem, job.params["ingest_item_id"])
            assert item is not None
            assert item.as_received_path == proxy
            job_id = job.id
        monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES")
        outcomes = {outcome.job_id: outcome.result for outcome in delivery.drain()}
        assert outcomes[job_id].superseded is True
        assert outcomes[job_id].ok is False
        assert not delivery.final(proxy).exists()
        assert not delivery.partial(proxy).exists()
        assert delivery.fact(proxy) is None
        assert delivery.condition(proxy).reason == "superseded"
    finally:
        delivery.engine.dispose()
