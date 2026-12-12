"""The morning report (order C3b): ``sutra archive window report``.

The tests write catalogue rows and a window log directly, render the report on
a read-only engine and read its text. The only double is the backend that
answers for a tape's barcode and written extent.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import grpc
import pytest
from click.testing import CliRunner
from sqlalchemy.orm import Session

from sutradhara import retention
from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.archive_report import _Report, latest_window_line, render_report
from sutradhara.backend.remanence import TapeReadFactsError
from sutradhara.catalog.models import (
    ArtifactClassPool,
    AssetLocator,
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
    VerifyReceipt,
)
from sutradhara.catalog.session import (
    create_all,
    locator_key,
    make_engine,
    make_read_only_engine,
    session_scope,
)
from sutradhara.catalog.types import (
    AssetValidity,
    BackendKind,
    BackendTier,
    CopyHealth,
    CopySource,
    IntakeSourceKind,
    IntakeStatus,
    MediaKind,
    RetentionState,
)
from sutradhara.cli.main import cli
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers import profiles
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, FactSpec
from sutradhara.occurrence import obligated_member_name
from sutradhara.sealing.port import Representation
from tests.bundle_group_helpers import bundle_kwargs

SITE = ZoneInfo("Asia/Kolkata")
TAPE_ONE = "1a" * 16
TAPE_TWO = "2b" * 16
SECTIONS = [
    "1. Period and windows",
    "2. What to do",
    "3. Batches",
    "4. Hand-over",
    "5. Deliveries held",
    "6. Previews",
    "7. Integrity",
    "8. Untaped and the rate",
    "9. Tape room",
    "10. Receives that ended without registering",
]
# The site kit's pack filter drops a line holding one of these (design, G9).
KIT_DROPS = re.compile(
    r"key|token|secret|password|passwd|credential|authorization|bearer|basic\s"
    r"|enroll_ca_pem|\$2[aby]\$|-----(BEGIN|END)\b|[A-Za-z0-9+/]{40,}",
    re.IGNORECASE,
)
SENTENCES = {
    "bay-unknown": (
        "The drive's state could not be read from Remanence (service down, no live Remanence "
        "backend, or the configured library serial and bay did not report exactly one idle or "
        "active drive). Nothing was written after that."
    ),
    "bay-busy": (
        "The drive stayed in use by another session for 30 minutes (a restore or a field test). "
        "Nothing was written after that."
    ),
    "load a blank tape": (
        "No tape of the pool in the library can take the next batch. Put a new cartridge in the "
        "library partition and initialise it for the pool; unless the batch is listed as blocked "
        "below, the next window writes the waiting batch first."
    ),
    "tape needs its closing step": (
        "No tape of the pool in the library can take a new batch: each is full, closed or being "
        "closed (sealed, seal-due or finalizing), and a closed tape takes no more. Put a new "
        "cartridge in the library partition and initialise it for the pool. Closing a full tape "
        "is Remanence's own work and it retries it when the drive is free; if a tape stays "
        "unfinished, tell the maintainers."
    ),
    "file too large for one tape": (
        "A batch is larger than a fresh or empty tape of the pool can accept. It cannot be "
        "written as built; tell the maintainers."
    ),
    "tape end unreadable": (
        "A tape's end could not be read: a write to it was probably cut (power loss). Leave that "
        "cartridge as it is: do not erase, initialise or repair it. Everything confirmed on it "
        "before the cut is safe. This build keeps choosing that tape and refusing, so nothing "
        "more is written until the cartridge is taken out of the library partition; tell the "
        "maintainers which tape and when."
    ),
    "flush failed": (
        "Two writes in a row failed. Section 1 of the morning report gives the recorded reasons."
    ),
    "repair failed": (
        "Two writes in a row failed. Section 1 of the morning report gives the recorded reasons."
    ),
    "worker not claiming": (
        "The window's job was not claimed by a worker within 15 minutes, so nothing was written "
        "after that. Check that the Sutradhara worker is running."
    ),
}


class _Facts:
    def __init__(self, voltag: str, block: int = 262144, extent: int | None = 1000) -> None:
        self.voltag = voltag
        self.block_size_bytes = block
        self.written_extent_lba = extent


class _RpcDown(grpc.RpcError):  # type: ignore[misc]
    def code(self) -> grpc.StatusCode:
        return grpc.StatusCode.UNAVAILABLE

    def details(self) -> str:
        return "daemon is not running"


class _Daemon:
    """Answers ``get_tape_facts`` from a table; a missing tape is a failed call."""

    name = "rem"

    def __init__(self) -> None:
        self.tapes: dict[str, _Facts] = {
            TAPE_ONE: _Facts("VOL001L9"),
            TAPE_TWO: _Facts("VOL002L9", extent=None),
        }
        self.down = False
        self.asked: list[str] = []

    def get_tape_facts(self, tape_uuid: bytes) -> _Facts:
        self.asked.append(tape_uuid.hex())
        if self.down or tape_uuid.hex() not in self.tapes:
            raise TapeReadFactsError(tape_uuid, _RpcDown())
        return self.tapes[tape_uuid.hex()]


class _World:
    """A catalogue and a window log with something for every section to say."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.db_path = tmp_path / "report.db"
        self.url = f"sqlite:///{self.db_path}"
        self.log_path = tmp_path / "state" / "window.jsonl"
        self.log_path.parent.mkdir()
        self.now = dt.datetime.now(dt.UTC)
        self.daemon = _Daemon()
        self.ids: dict[str, Any] = {}
        monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: self.daemon)
        monkeypatch.setenv("SUTRADHARA_DB_URL", self.url)
        monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(self.log_path))
        monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE", raising=False)
        engine = make_engine(self.url)
        create_all(engine)
        with session_scope(engine) as session:
            self._catalogue(session)
        engine.dispose()
        self.write_log()

    # --- the window log ----------------------------------------------------

    def date(self, back: int) -> str:
        return (self.now.astimezone(SITE).date() - dt.timedelta(days=back)).isoformat()

    def line(self, back: int, stop_reason: str = "deadline", **fields: Any) -> dict[str, Any]:
        ended = self.now - dt.timedelta(days=back - 1, hours=2)
        line = {
            "date": self.date(back),
            "started_at": (ended - dt.timedelta(hours=12)).isoformat(),
            "ended_at": ended.isoformat(),
            "until": ended.isoformat(),
            "stop_reason": stop_reason,
            "stop_detail": None,
            "selected": [],
            "flushed": [],
            "repaired": [],
            "rolled": [],
            "blocked_repairs": [],
            "failed": [],
            "enqueue_errors": [],
            "last_tape": None,
        }
        line.update(fields)
        return line

    def write_log(self, newest: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        ids = self.ids
        unclaimed = "job 7 (bundle-sweep) was still pending at the deadline"
        self.lines = [
            self.line(7, flushed=[ids["batch_a"]]),
            self.line(6, "insufficient-time"),
            self.line(6, stop_detail=unclaimed),
            self.line(3, flushed=[ids["batch_b"]], rolled=["r1"], failed=[{"id": "x"}]),
            self.line(2),
            newest
            or self.line(
                1,
                "load a blank tape",
                stop_detail="sealed with no copy: pool tape-pool has no writable tapes (1)",
                repaired=[ids["batch_c"]],
                last_tape=TAPE_ONE,
            ),
        ]
        texts = [json.dumps(line) for line in self.lines]
        texts.insert(3, '{"date": "' + self.date(4) + '", "started_at": ')  # a cut line
        self.log_path.write_text("\n".join(texts) + "\n")
        return self.lines

    # --- the catalogue -----------------------------------------------------

    def _delivery(
        self,
        session: Session,
        intake_id: str,
        state: RetentionState,
        *,
        label: str | None = None,
        skipped: int | None = 0,
        files: dict[str, int] | None = None,
    ) -> list[IngestItem]:
        manifest = self.tmp_path / f"{intake_id}.manifest"
        manifest.write_bytes(b"manifest\n")
        session.add(
            Intake(
                intake_id=intake_id,
                operator="tester",
                source_kind=IntakeSourceKind.CARD,
                source_ref="card",
                artifactclass="original",
                manifest_path=str(manifest),
                manifest_digest=hashlib.sha256(b"manifest\n").hexdigest(),
                status=IntakeStatus.REGISTERED,
                registered_at=self.now - dt.timedelta(days=3),
                retention_state=state,
                handover_team_root="/team",
                skipped_count=skipped,
                label=label,
                requested_profile="report-test",
            )
        )
        items = []
        for name, size in (files or {"clip.mov": 100}).items():
            data = f"{intake_id}/{name}".encode().ljust(size, b".")
            digest = hashlib.sha256(data).digest()
            session.add(LogicalAsset(content_sha256=digest, size_bytes=size))
            session.flush()
            item = IngestItem(
                intake_id=intake_id,
                logical_asset_hash=digest,
                as_received_path=name,
                virtual_path=name,
                size_bytes=size,
                artifactclass="original",
                item_metadata={},
            )
            session.add(item)
            items.append(item)
        session.flush()
        return items

    def _batch(
        self,
        session: Session,
        name: str,
        *,
        item: IngestItem | None = None,
        total_bytes: int = 0,
        tape: str | None = TAPE_ONE,
        copy: bool = True,
        health: CopyHealth = CopyHealth.OK,
        changed: dt.datetime | None = None,
    ) -> str:
        """A sealed batch, with a verified copy on ``tape`` unless ``copy`` is false."""
        sealed = self.now - dt.timedelta(hours=3)
        session.add(
            Bundle(
                id=name,
                **bundle_kwargs(seed=name),
                status="sealed",
                total_bytes=total_bytes,
                sealed_at=sealed,
            )
        )
        session.flush()
        digest = hashlib.sha256(name.encode()).digest()
        member_hash = item.logical_asset_hash if item is not None else digest
        if item is None:
            session.add(LogicalAsset(content_sha256=digest, size_bytes=10))
            session.flush()
        member_name = (
            obligated_member_name(item.intake_id, item.as_received_path)
            if item is not None
            else name
        )
        session.add(
            BundleMember(
                bundle_id=name,
                logical_asset_hash=member_hash,
                artifactclass="original",
                member_path=member_name,
                size_bytes=10 if item is None else item.size_bytes,
                file_sha256=member_hash,
            )
        )
        if not copy:
            session.flush()
            return name
        pool = session.get(Pool, "tape-pool")
        assert pool is not None
        locator: dict[str, Any] = {"object": name}
        if tape is not None:
            locator["tape_uuid"] = tape
        row = Copy(
            bundle_id=name,
            pool_id=pool.id,
            backend_id=pool.backend_id,
            native_locator=locator,
            native_locator_key=locator_key(locator),
            integrity_hash=digest,
            last_measured_digest=digest,
            last_measured_at=sealed,
            health=health,
            health_changed_at=changed or sealed,
            source=CopySource.INGEST,
        )
        session.add(row)
        session.flush()
        session.add(
            AssetLocator(
                logical_asset_hash=member_hash,
                pool_id=pool.id,
                copy_id=row.id,
                bundle_id=name,
                native_locator=locator,
                member_path=member_name,
                representation="raw-bytes",
            )
        )
        session.add(
            VerifyReceipt(
                copy_id=row.id,
                backend_id=pool.backend_id,
                expected_digest=digest,
                measured_digest=digest,
                backend_ok=True,
                source="fanout",
                execution_id=name,
                producer_process="test",
                at=sealed,
            )
        )
        session.flush()
        return name

    def _event(
        self,
        session: Session,
        action: str,
        intake_id: str | None,
        detail: dict[str, Any],
        *,
        hours_ago: float = 2,
    ) -> None:
        operation = f"{action}:{intake_id or 'batch'}:{hours_ago}"
        session.add(
            RetentionEvent(
                intake_id=intake_id,
                subject_type="intake" if intake_id else "batch",
                subject_id=intake_id or operation,
                action=action,
                operation_id=operation,
                actor="test",
                at=self.now - dt.timedelta(hours=hours_ago),
                detail=detail,
            )
        )

    def _condition(self, session: Session, domain: str, key: str, condition: str, **fields: Any):
        session.add(
            ReconciliationCondition(
                domain=domain,
                target_key=key,
                observed_state="present" if condition == "satisfied" else "missing",
                condition=condition,
                updated_at=self.now - dt.timedelta(hours=5),
                **fields,
            )
        )

    def _catalogue(self, session: Session) -> None:
        ids = self.ids
        backend = Backend(
            name="tape-backend", kind=BackendKind.MEMORY, tier=BackendTier.SELF_DESCRIBING
        )
        session.add(backend)
        session.flush()
        session.add(
            Pool(id="tape-pool", backend_id=backend.id, representation=Representation.RAW_BYTES)
        )
        session.add(ArtifactClassPool(artifactclass="original", pool_id="tape-pool"))
        session.flush()
        held = self._delivery(
            session,
            "d-held",
            RetentionState.HELD,
            label="Monday shoot",
            skipped=2,
            files={"clip.mov": 100, "b.mov": 1400},
        )
        unknown = self._delivery(session, "d-unknown-skip", RetentionState.HELD, skipped=None)
        accepted = self._delivery(
            session, "d-accepted", RetentionState.HELD, label="Tuesday", skipped=1
        )
        self._delivery(session, "d-released", RetentionState.RELEASED, label="Wednesday")
        done = self._delivery(session, "d-done", RetentionState.HANDED_OVER, label="Thursday")
        self._delivery(session, "d-done-two", RetentionState.HANDED_OVER, label="Friday")
        self._delivery(session, "d-unresolved", RetentionState.HANDOVER_UNRESOLVED, label="Lost")
        ids["held_items"] = [item.id for item in held]
        ids["batch_a"] = self._batch(session, "batch-a-0001", item=held[0], total_bytes=1000)
        ids["batch_b"] = self._batch(
            session, "batch-b-0002", item=unknown[0], total_bytes=2000, tape=TAPE_TWO
        )
        ids["batch_c"] = self._batch(session, "batch-c-0003", item=accepted[0], total_bytes=500)
        ids["no_copy"] = self._batch(session, "batch-nocopy-0004", copy=False)
        ids["blocked"] = self._batch(session, "batch-blocked-0005", copy=False)
        ids["suspect"] = self._batch(
            session,
            "batch-suspect-0006",
            tape=TAPE_TWO,
            health=CopyHealth.SUSPECT,
            changed=self.now - dt.timedelta(hours=1),
        )
        ids["old_suspect"] = self._batch(
            session,
            "batch-oldsuspect-0007",
            health=CopyHealth.SUSPECT,
            changed=self.now - dt.timedelta(days=5),
        )
        self._condition(
            session,
            "bundle_copy",
            ids["no_copy"],
            "backoff",
            reason="transient-backend-failure",
            message="pool tape-pool: transient-backend-failure: daemon refused the write",
            attempt_count=2,
            next_eligible_at=self.now,
        )
        self._condition(
            session,
            "bundle_copy",
            ids["blocked"],
            "blocked",
            reason="give-up",
            message="pool tape-pool: third refusal",
            attempt_count=3,
        )
        self._condition(
            session, "derivation", make_target_key(held[0].id, "transcode"), "satisfied"
        )
        self._condition(
            session,
            "derivation",
            make_target_key(held[1].id, "transcode"),
            "blocked",
            message="ffmpeg: moov atom not found",
        )
        self._condition(session, "derivation", make_target_key(done[0].id, "transcode"), "backoff")
        self._event(session, "skipped_entries_accepted", "d-accepted", {"skipped_count": 1})
        self._event(
            session, "staging_purge_held", "d-released", {"reasons": ["handover-destination:taken"]}
        )
        self._event(session, "staging_handed_over", "d-done", {"outcome": "moved"})
        self._event(session, "staging_handed_over", "d-done-two", {})
        self._event(session, "staging_handed_over", "d-done", {"outcome": "old"}, hours_ago=96)
        refused = {"limit": 50, "candidate_count": 73, "dry_run": False, "refused": True}
        self._event(session, "batch_refused", None, {**refused, "action": "handover"})
        self._event(session, "batch_refused", None, {**refused, "action": "release"}, hours_ago=2.5)
        asset = session.get(LogicalAsset, held[1].logical_asset_hash)
        assert asset is not None
        asset.validity = AssetValidity.SUSPECT
        ids["live_repair"] = submit(session, "bundle-repair", {"bundle_id": ids["no_copy"]}).id
        for status, hours in (
            (JobStatus.FAILED, 1),
            (JobStatus.SUCCEEDED, 2),
            (JobStatus.FAILED, 99),
        ):
            job = submit(session, "bundle-repair", {"bundle_id": "batch-earlier"})
            job.status = status
            job.finished_at = self.now - dt.timedelta(hours=hours)
        receives = [
            ("aborted", "rx-aborted-0000001", 2),
            ("quarantined", "rx-quarantined-0002", 3),
            ("failed", "rx-failed-old-00003", 200),
            ("failed", "rx-failed-undated-4", None),
            ("committed", "rx-committed-000005", 1),
        ]
        for index, (status, intake_id, hours) in enumerate(receives):
            session.add(
                IdempotencyRecord(
                    operator_username="ada",
                    endpoint=DEVICE_RECEIVE_ENDPOINT,
                    idempotency_key=f"k{index}",
                    request_hash="abc",
                    status=status,
                    intake_id=intake_id,
                    created_at=self.now,
                    updated_at=self.now,
                    last_heartbeat=self.now,
                    terminal_at=None if hours is None else self.now - dt.timedelta(hours=hours),
                )
            )

    # --- rendering -----------------------------------------------------------

    def render(self) -> str:
        engine = make_read_only_engine(self.url)
        try:
            with Session(engine) as session:
                return render_report(session, self.log_path, zone=SITE, now=self.now)
        finally:
            engine.dispose()

    def section(self, title: str, text: str | None = None) -> list[str]:
        lines = (text if text is not None else self.render()).splitlines()
        start = lines.index(title) + 1
        end = next(i for i in range(start, len(lines) + 1) if i == len(lines) or not lines[i])
        return [line.strip() for line in lines[start:end]]

    def local(self, value: dt.datetime) -> str:
        return value.astimezone(SITE).strftime("%Y-%m-%d %H:%M IST")


@pytest.fixture
def preview_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "report-test"),
        (DerivationEntry("transcode", MediaKind.VIDEO, (FactSpec("preview-v1", "index"),), None),),
    )


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(tmp_path, monkeypatch)


# --- M1: the report writes nothing ------------------------------------------------


def test_m1_the_report_writes_nothing(world: _World, preview_profile: None) -> None:
    catalogue = world.db_path.read_bytes()
    log = world.log_path.read_bytes()
    result = CliRunner().invoke(cli, ["archive", "window", "report"])
    assert result.exit_code == 0, (result.output, result.exception)
    # The comparison: the catalogue file's bytes and the log's are unchanged.
    assert world.db_path.read_bytes() == catalogue
    assert world.log_path.read_bytes() == log
    lines = result.output.splitlines()
    assert [line for line in lines if line and not line.startswith(" ")] == [
        "Sutradhara morning report",
        *SECTIONS,
    ]
    assert "unavailable:" not in result.output  # every section had its source
    assert "previews: not in this build" not in result.output
    assert sorted(path.name for path in world.log_path.parent.iterdir()) == ["window.jsonl"]


def test_m1_a_failed_section_does_not_stop_the_report(world: _World, monkeypatch) -> None:
    def broken(session: Session, intake: Intake) -> Any:
        raise RuntimeError("coverage source failed")

    monkeypatch.setattr("sutradhara.archive_report.occurrence_coverage", broken)
    text = world.render()
    assert world.section("8. Untaped and the rate", text) == ["unavailable: RuntimeError"]
    assert world.section("9. Tape room", text)[-1].startswith("room left: unknown")
    assert world.section("10. Receives that ended without registering", text)


def test_m1_bad_site_settings_exit_1_naming_the_variable(world: _World, monkeypatch) -> None:
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Mars/Olympus_Mons")
    result = CliRunner().invoke(cli, ["archive", "window", "report"])
    assert result.exit_code == 1
    assert "SUTRA_WINDOW_TIMEZONE" in result.output
    monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE")
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", "window.jsonl")
    result = CliRunner().invoke(cli, ["archive", "window", "report"])
    assert result.exit_code == 1
    assert "SUTRA_WINDOW_LOG_PATH" in result.output


# --- M2: windows and missed nights -------------------------------------------------


def test_m2_windows_missed_nights_and_the_period(world: _World) -> None:
    section = world.section("1. Period and windows")
    last_but_one = dt.datetime.fromisoformat(world.lines[-2]["ended_at"])
    # The period's bounds: from the last-but-one line's end to now.
    assert section[0] == f"period: {world.local(last_but_one)} to {world.local(world.now)}"
    by_date = {
        back: [line for line in section if line.startswith(world.date(back))]
        for back in range(1, 8)
    }
    assert [len(by_date[back]) for back in (7, 6, 3, 2, 1)] == [1, 2, 1, 1, 1]
    for back in (5, 4):  # none started, and one whose only line was cut
        assert (
            f"no window finished on {world.date(back)} (none started, or one was interrupted)"
            in section
        )
    assert "unreadable line count in the window log: 1 (skipped)" in section
    first = world.lines[0]
    assert by_date[7] == [
        f"{world.date(7)}: {world.local(dt.datetime.fromisoformat(first['started_at']))} to "
        f"{world.local(dt.datetime.fromisoformat(first['ended_at']))}, deadline; "
        "flushed 1, repaired 0, failed 0, rolled 0"
    ]
    assert by_date[6][0].endswith("insufficient-time; flushed 0, repaired 0, failed 0, rolled 0")
    assert by_date[3][0].endswith("deadline; flushed 1, repaired 0, failed 1, rolled 1")
    assert by_date[1][0].endswith("load a blank tape; flushed 0, repaired 1, failed 0, rolled 0")
    # A deadline line with a stop_detail prints it beneath; one without prints none.
    unclaimed = "job 7 (bundle-sweep) was still pending at the deadline"
    assert section[section.index(by_date[6][1]) + 1] == unclaimed
    assert section.count(unclaimed) == 1
    assert section[section.index(by_date[2][0]) + 1] == by_date[1][0]
    assert not any(line.startswith(world.date(0)) for line in section)


def test_m2_today_is_listed_when_a_line_carries_it_and_a_short_log_starts_at_the_beginning(
    world: _World,
) -> None:
    today = world.line(0, "bay-busy")
    world.log_path.write_text(json.dumps(today) + "\n")
    section = world.section("1. Period and windows")
    assert section[0] == f"period: the beginning to {world.local(world.now)}"
    assert section[-1].startswith(f"{world.date(0)}: ")
    assert section[-1].endswith("bay-busy; flushed 0, repaired 0, failed 0, rolled 0")
    world.log_path.unlink()
    assert world.section("2. What to do") == ["no window has finished yet"]


# --- FLUSH-NAMED-R: recorded failures in the morning report -------------------------


@pytest.fixture
def failed_window(world: _World) -> dict[str, Any]:
    """The order's mixed new/old entries, including unnamed and malformed attempts."""
    return world.line(
        1,
        stop_detail="job 9 (bundle-sweep) was still pending at the deadline",
        failed=[
            {
                "id": "bundle-a1b2c3d4e5f6",
                "lane": "flush",
                "kind": "ShareTransientError",
                "text": "rem archive build failed",
                "said": "error: open input /share/f180.bin: Resource temporarily unavailable (os error 11)",
                "tries": 3,
            },
            {
                "id": "bundle-0f9e8d7c6b5a",
                "lane": "flush",
                "kind": "SealKeyUnavailable",
                "text": "epoch 4 -----BEGIN X-----\n  unusable (os error 5)",
                "tries": 2,
                "pending": True,
            },
            {
                "id": "",
                "lane": "flush",
                "kind": "failed",
                "text": "RuntimeError: boom\n\nTraceback (most recent call last): x",
            },
            {
                "id": "bundle-a1b2c3d4e5f6",
                "lane": "flush",
                "kind": "RuntimeError",
                "text": "a later failure",
            },
            {"id": "bundle-c0ffee000000"},
            7,
        ],
        share_waits={"flush": 2, "probe": 1, "bogus": 4, "repair": True},
    )


def test_r_t1_section_one_names_failed_batches(
    world: _World, failed_window: dict[str, Any]
) -> None:
    """Keep the count, first-seen groups, reasons, pending state and report indentation."""
    world.write_log(failed_window)
    text = world.render()
    section = world.section("1. Period and windows", text)
    start = next(i for i, line in enumerate(section) if line.startswith(world.date(1)))
    assert section[start].endswith("failed 6, rolled 0")
    assert section[start + 1 : -1] == [
        "job 9 (bundle-sweep) was still pending at the deadline",
        "batch bundle-a1b2c (flush): set aside after 3 tries",
        "ShareTransientError: error: open input /share/f180.bin: Resource temporarily unavailable (os error 11)",
        "RuntimeError: a later failure",
        "batch bundle-0f9e8 (flush): failed 2 times; the window ended before it was set aside",
        "SealKeyUnavailable: epoch 4 ---BEGIN X--- unusable (os error 5)",
        "a write job failed without naming its batch",
        "failed: RuntimeError: boom Traceback (most recent call last): x",
        "unknown: unknown",
        "batch bundle-c0ffe (unknown): set aside",
        "unknown: unknown",
        "waited to retry after a share fault 3 times (probe 1, flush 2)",
    ]
    assert "    batch bundle-a1b2c (flush): set aside after 3 tries" in text.splitlines()
    assert (
        "      ShareTransientError: error: open input /share/f180.bin: "
        "Resource temporarily unavailable (os error 11)"
    ) in text.splitlines()


def test_r_t2_quiet_stop_points_to_failed_batches(
    world: _World, failed_window: dict[str, Any]
) -> None:
    """Quiet stops direct the reader to recorded attempts and incomplete copies."""
    world.write_log(failed_window)
    instruction = (
        "Their recorded reasons are in section 1. A sealed batch that does not yet have all its "
        "copies is listed in section 3. If the same batch is listed again tomorrow, send this "
        "report to the maintainers."
    )
    assert world.section("2. What to do") == [
        "the last window recorded failed attempts on these batches: bundle-a1b2c, "
        "bundle-0f9e8, a job that named no batch, bundle-c0ffe",
        instruction,
    ]
    world.write_log(world.line(1, failed=[{"id": ""}]))
    assert world.section("2. What to do") == [
        "the last window recorded failed attempts on these batches: a job that named no batch",
        instruction,
    ]


def test_r_t3_nonquiet_stop_displays_detail(world: _World) -> None:
    """A stop retains its sentence and tape while its detail stays on one safe line."""
    world.write_log(
        world.line(
            1, "flush failed", stop_detail="x -----BEGIN K-----\nline two", last_tape=TAPE_ONE
        )
    )
    text = world.render()
    assert world.section("2. What to do", text) == [
        "the last window stopped: flush failed",
        "Two writes in a row failed. Section 1 of the morning report gives the recorded reasons.",
        "x ---BEGIN K--- line two",
        f"tape last written: VOL001L9 ({TAPE_ONE})",
    ]
    assert re.search(r"-{5,}", text) is None


def test_r_t4_fixed_failure_lines_survive_kit_filter(
    world: _World, failed_window: dict[str, Any]
) -> None:
    """Check presence before kit safety; verbatim failure reasons are deliberately exempt."""
    world.write_log(failed_window)
    text = world.render()
    lines = [
        "job 9 (bundle-sweep) was still pending at the deadline",
        "batch bundle-a1b2c (flush): set aside after 3 tries",
        "batch bundle-0f9e8 (flush): failed 2 times; the window ended before it was set aside",
        "a write job failed without naming its batch",
        "batch bundle-c0ffe (unknown): set aside",
        "waited to retry after a share fault 3 times (probe 1, flush 2)",
        "the last window recorded failed attempts on these batches: bundle-a1b2c, "
        "bundle-0f9e8, a job that named no batch, bundle-c0ffe",
        "Their recorded reasons are in section 1. A sealed batch that does not yet have all its "
        "copies is listed in section 3. If the same batch is listed again tomorrow, send this "
        "report to the maintainers.",
    ]
    for line in lines:
        assert line in [rendered.strip() for rendered in text.splitlines()]
        assert KIT_DROPS.search(line) is None
    world.write_log(world.line(1, "flush failed", stop_detail="x -----BEGIN K-----\nline two"))
    text = world.render()
    for line in (
        "the last window stopped: flush failed",
        "Two writes in a row failed. Section 1 of the morning report gives the recorded reasons.",
    ):
        assert line in [rendered.strip() for rendered in text.splitlines()]
        assert KIT_DROPS.search(line) is None


def test_r_fields_are_tolerant_and_reasons_are_distinct(world: _World) -> None:
    """Bad fields do not hide a line; only positive integers and literal True count."""
    world.write_log(
        world.line(
            1,
            stop_detail="  job\t9\n------BEGIN X------  ",
            failed=[
                {
                    "id": "same-prefix-a",
                    "lane": "repair",
                    "kind": " Error\tname ",
                    "said": " \n ",
                    "text": "one\nreason",
                    "tries": True,
                    "pending": 1,
                },
                {
                    "id": "same-prefix-a",
                    "lane": "flush",
                    "kind": "Error name",
                    "said": "one reason",
                    "tries": 1,
                },
                {
                    "id": "same-prefix-a",
                    "kind": "Error name",
                    "said": 9,
                    "text": "different",
                    "tries": 0,
                },
                {"id": "same-prefix-b", "lane": [], "kind": "\t", "text": {}, "tries": 1},
                {"id": "pending-one", "pending": True, "tries": 1, "said": "kept", "text": "lost"},
                {"id": "pending-old", "pending": True, "tries": 1.5},
                {"id": 9, "lane": "\n", "kind": False, "said": [], "text": "\t", "tries": -1},
                None,
            ],
            share_waits={"repair": 3, "flush": 1, "enqueue": 2, "probe": 1, "bogus": 99},
        )
    )
    section = world.section("1. Period and windows")
    start = next(i for i, line in enumerate(section) if line.startswith(world.date(1)))
    assert section[start].endswith("failed 8, rolled 0")
    assert section[start + 1 : -1] == [
        "job 9 ---BEGIN X---",
        "batch same-prefix- (repair): set aside after 1 try",
        "Error name: one reason",
        "Error name: different",
        "batch same-prefix- (unknown): set aside after 1 try",
        "unknown: unknown",
        "batch pending-one (unknown): failed 1 time; the window ended before it was set aside",
        "unknown: kept",
        "batch pending-old (unknown): failed; the window ended before it was set aside",
        "unknown: unknown",
        "a write job failed without naming its batch",
        "unknown: unknown",
        "waited to retry after a share fault 7 times (probe 1, enqueue 2, flush 1, repair 3)",
    ]
    assert world.section("2. What to do")[0] == (
        "the last window recorded failed attempts on these batches: same-prefix-, same-prefix-, "
        "pending-one, pending-old, a job that named no batch"
    )


@pytest.mark.parametrize(
    "waits", [None, [], "invalid", {"probe": True, "enqueue": 0, "flush": -1, "repair": 1.5}]
)
def test_r_invalid_waits_are_ignored(world: _World, waits: Any) -> None:
    """An invalid waits field neither hides the window nor adds a retry line."""
    world.write_log(world.line(1, share_waits=waits))
    section = world.section("1. Period and windows")
    start = next(i for i, line in enumerate(section) if line.startswith(world.date(1)))
    assert section[start + 1 :] == ["unreadable line count in the window log: 1 (skipped)"]


@pytest.mark.parametrize("failed", ["old", {"id": "old"}])
def test_r_nonlist_failures_keep_the_old_count(world: _World, failed: Any) -> None:
    """Legacy non-list values still contribute len(), with no parsed batch entries."""
    world.write_log(world.line(1, failed=failed))
    section = world.section("1. Period and windows")
    start = next(i for i, line in enumerate(section) if line.startswith(world.date(1)))
    assert section[start].endswith(f"failed {len(failed)}, rolled 0")
    assert section[start + 1 :] == ["unreadable line count in the window log: 1 (skipped)"]


# --- M3: what to do ----------------------------------------------------------------


@pytest.mark.parametrize("stop_reason", sorted(SENTENCES))
def test_m3_each_stop_reason_prints_its_sentence_detail_and_tape(
    world: _World, stop_reason: str
) -> None:
    detail = f"the text that was classified for {stop_reason}"
    world.write_log(world.line(1, stop_reason, stop_detail=detail, last_tape=TAPE_ONE))
    assert world.section("2. What to do") == [
        f"the last window stopped: {stop_reason}",
        SENTENCES[stop_reason],
        detail,
        f"tape last written: VOL001L9 ({TAPE_ONE})",
    ]
    assert world.daemon.asked.count(TAPE_ONE) == 1  # asked once, with the 16 bytes


@pytest.mark.parametrize("stop_reason", ["deadline", "insufficient-time"])
def test_m3_a_quiet_stop_asks_nothing_of_anyone(world: _World, stop_reason: str) -> None:
    world.write_log(world.line(1, stop_reason, last_tape=TAPE_ONE))
    assert world.section("2. What to do") == [f"nothing: the last window ended on {stop_reason}"]


@pytest.mark.parametrize("case", ["daemon-down", "empty-voltag", "hyphenated", "not-a-uuid"])
def test_m3_a_barcode_that_cannot_be_read_never_fails_the_report(world: _World, case: str) -> None:
    tape = TAPE_ONE
    if case == "daemon-down":
        world.daemon.down = True
    elif case == "empty-voltag":
        world.daemon.tapes[TAPE_ONE] = _Facts("")
    elif case == "hyphenated":
        tape = (
            f"{TAPE_ONE[:8]}-{TAPE_ONE[8:12]}-{TAPE_ONE[12:16]}-{TAPE_ONE[16:20]}-{TAPE_ONE[20:]}"
        )
    else:
        tape = "not-hexadecimal"
    world.write_log(world.line(1, "tape end unreadable", stop_detail="refused", last_tape=tape))
    result = CliRunner().invoke(cli, ["archive", "window", "report"])
    section = world.section("2. What to do", result.output)
    expected = "VOL001L9" if case == "hyphenated" else "barcode unavailable"
    # `barcode unavailable`, never a failed section.
    assert section[-1] == f"tape last written: {expected} ({tape})"
    assert section[1] == SENTENCES["tape end unreadable"]
    assert result.exit_code == 0


def test_m3_no_fixed_word_is_one_the_kit_filter_drops(world: _World, preview_profile: None) -> None:
    world.daemon.tapes.clear()  # every barcode unavailable: the widest set of fixed words
    text = world.render()
    dropped = [line for line in text.splitlines() if KIT_DROPS.search(line)]
    assert dropped == []
    for stop_reason, sentence in SENTENCES.items():
        assert KIT_DROPS.search(sentence) is None, stop_reason
    assert str(world.tmp_path) not in text  # the report prints no file-system path


# --- M4: batches, hand-over and held deliveries -------------------------------------


def test_m4_batches(world: _World) -> None:
    section = world.section("3. Batches")
    ids = world.ids
    assert section[0] == "sealed in the period: 7 batch(es), 3,500 bytes (0.00 GB)"
    # A sealed bundle without a copy, with its condition; the message on its own line.
    start = section.index("sealed without a verified copy now: 4")
    assert section[start + 1 : start + 8] == [
        "batch-blocke: blocked, attempts 3",
        "give-up: pool tape-pool: third refusal",
        "after the cause is fixed: sutra reconcile bundle_copy --reopen-blocked",
        "batch-nocopy: backoff, attempts 2",
        "transient-backend-failure: pool tape-pool: transient-backend-failure: "
        "daemon refused the write",
        # A batch whose only copy is suspect has no verified copy either.
        "batch-oldsus: no repair condition recorded",
        "batch-suspec: no repair condition recorded",
    ]
    live = section.index("write jobs live now: 1")
    assert section[live + 1].startswith(
        f"bundle-repair job {ids['live_repair']}: pending, created "
    )
    assert section[-1] == "repair jobs finished in the period: failed 1, succeeded 1"


def test_m4_hand_over(world: _World, preview_profile: None) -> None:
    assert world.section("4. Hand-over") == [
        "handed over in the period: handed_over 1, moved 1",
        "Thursday (d-done): moved; handed over without every preview",
        "Friday (d-done-two): handed_over; handed over without every preview",
        "hand-over unresolved: 1",
        "Lost (d-unresolved)",
        "hand-over batches refused in the period: 1",
        f"{world.local(world.now - dt.timedelta(hours=2))}: to proceed run: "
        "sutra retention handover run --limit 73",
    ]


def test_m4_hand_over_without_a_preview_profile_marks_nothing(world: _World) -> None:
    section = world.section("4. Hand-over")
    assert section[1:3] == ["Thursday (d-done): moved", "Friday (d-done-two): handed_over"]


def test_m4_hand_over_marks_only_a_wanted_preview_left_unmade(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A closed condition does not prove a wanted preview was made; its fact does."""
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "report-test"),
        (
            DerivationEntry(
                "transcode",
                MediaKind.VIDEO,
                (FactSpec("preview-v1", "index"),),
                None,
                params={"mode": "preview"},
            ),
        ),
    )
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            (big,) = world._delivery(
                session,
                "d-big-done",
                RetentionState.HANDED_OVER,
                label="Saturday",
                files={"big.mov": 1_000_000},
            )
            world._condition(session, "derivation", make_target_key(big.id, "transcode"), "backoff")
            world._event(session, "staging_handed_over", "d-big-done", {"outcome": "moved"})
            world._delivery(
                session,
                "d-small-done",
                RetentionState.HANDED_OVER,
                label="Sunday",
                files={"small.mov": 999_999},
            )
            world._event(session, "staging_handed_over", "d-small-done", {"outcome": "moved"})
            for intake_id, label, observed_state, made in (
                ("d-closed-done", "Monday", "missing", False),
                ("d-made-done", "Tuesday", "present", True),
                ("d-late-done", "Wednesday", "missing", True),
            ):
                (item,) = world._delivery(
                    session,
                    intake_id,
                    RetentionState.HANDED_OVER,
                    label=label,
                    files={"big.mov": 1_000_000},
                )
                if made:
                    item.item_metadata = {
                        "preview_v1": {
                            "path": "x/big.mov.preview.mp4",
                            "sha256": "a" * 64,
                            "size": 10,
                        }
                    }
                session.add(
                    ReconciliationCondition(
                        domain="derivation",
                        target_key=make_target_key(item.id, "transcode"),
                        condition="satisfied",
                        observed_state=observed_state,
                        updated_at=world.now,
                    )
                )
                world._event(session, "staging_handed_over", intake_id, {"outcome": "moved"})
    finally:
        engine.dispose()
    assert world.section("4. Hand-over")[1:8] == [
        "Thursday (d-done): moved",
        "Friday (d-done-two): handed_over",
        "Saturday (d-big-done): moved; handed over without every preview",
        "Sunday (d-small-done): moved",
        "Monday (d-closed-done): moved; handed over without every preview",
        "Tuesday (d-made-done): moved",
        "Wednesday (d-late-done): moved",
    ]


def test_m4_deliveries_held_with_every_hold(world: _World) -> None:
    engine = make_read_only_engine(world.url)
    with Session(engine) as session:
        holds = {
            name: retention.retention_status(session, name).holds
            for name in ("d-held", "d-unknown-skip", "d-accepted")
        }
    engine.dispose()
    assert len(holds["d-held"]) >= 2
    assert "occurrence-not-on-tape:1" in holds["d-held"]
    assert "skipped-entries:2" in holds["d-held"]
    section = world.section("5. Deliveries held")
    start = section.index("Monday shoot (d-held)")
    count = len(holds["d-held"])
    # Every hold of retention_status, in its order.
    assert section[start + 1 : start + 1 + count] == [f"hold: {hold}" for hold in holds["d-held"]]
    assert section[start + 1 + count] == "2 skipped entries, not accepted"
    assert section[0] == "held: 3"
    unknown = section.index("d-unknown-sk (d-unknown-skip)")
    assert "hold: skipped-unknown" in section[unknown:]
    assert "an unknown number of skipped entries, not accepted" in section
    assert "1 skipped entries, accepted" in section
    released = section.index("released, waiting for hand-over: 1")
    assert section[released + 1 : released + 3] == [
        "Wednesday (d-released): released, waiting for hand-over",
        "reason: handover-destination:taken",
    ]
    note = "skipped entries are symbolic links and special files; the receive app skips no regular file"
    assert section.count(note) == 1
    assert section[-1] == note


@pytest.mark.parametrize(
    ("reason", "expected_line"),
    [
        (
            "handover-rename:EBUSY",
            "reason: handover-rename:EBUSY: Folder in use on the share; will retry.",
        ),
        (
            "handover-rename:EACCES",
            "reason: handover-rename:EACCES: The file server refused the move: usually a file or window open inside the folder, otherwise a rights problem; will retry.",
        ),
    ],
)
def test_m4_handover_wait_reason(world: _World, reason: str, expected_line: str) -> None:
    """The newest released-delivery hold names the rename wait and keeps its code."""
    engine = make_engine(world.url)
    try:
        with Session(engine) as session, session.begin():
            world._event(
                session, "staging_purge_held", "d-released", {"reasons": [reason]}, hours_ago=1
            )
    finally:
        engine.dispose()
    section = world.section("5. Deliveries held")
    released = section.index("released, waiting for hand-over: 1")
    assert section[released + 1 : released + 3] == [
        "Wednesday (d-released): released, waiting for hand-over",
        expected_line,
    ]


# --- M5: previews -------------------------------------------------------------------


def test_m5_previews_waiting_are_the_ones_the_rule_wants(
    world: _World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Only an eligible original inside the live preview window is waiting."""
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "report-test"),
        (
            DerivationEntry(
                "transcode",
                MediaKind.VIDEO,
                (FactSpec("preview-v1", "index"),),
                None,
                params={"mode": "preview"},
            ),
        ),
    )
    monkeypatch.setenv("SUTRADHARA_CACHE_ROOT", str(tmp_path))
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            world._delivery(
                session,
                "d-floor",
                RetentionState.HELD,
                files={"big.mov": 1_000_000, "small.mov": 999_999, "._huge.mov": 2_000_000},
            )
            world._delivery(
                session,
                "d-late",
                RetentionState.HANDOVER_UNRESOLVED,
                files={"late.mov": 1_000_000},
            )
    finally:
        engine.dispose()
    section = world.section("6. Previews")
    assert section[:2] == [
        "previews waiting, by state:",
        "missing-condition: 1 file(s), 1,000,000 bytes (0.00 GB)",
    ]
    assert len(section) == 3


def test_m5_previews(world: _World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # A build none of whose profiles produces the preview fact says so. The
    # registry may hold such an entry, so this look is given one without any.
    with monkeypatch.context() as without_previews:
        without_previews.setattr(
            profiles,
            "PROFILES",
            {
                key: entries
                for key, entries in profiles.PROFILES.items()
                if not any(
                    fact.kind == "preview-v1" for entry in entries for fact in entry.produces
                )
            },
        )
        assert world.section("6. Previews") == ["previews: not in this build"]
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "report-test"),
        (DerivationEntry("transcode", MediaKind.VIDEO, (FactSpec("preview-v1", "index"),), None),),
    )
    store = tmp_path / "previews"
    store.mkdir()
    monkeypatch.setenv("SUTRADHARA_CACHE_ROOT", str(store))
    section = world.section("6. Previews")
    assert section[:6] == [
        "previews waiting, by state:",
        "blocked: 1 file(s), 1,400 bytes (0.00 GB), oldest change "
        f"{world.local(world.now - dt.timedelta(hours=5))}",
        "missing-condition: 4 file(s), 400 bytes (0.00 GB)",
        "satisfied: 1 file(s), 100 bytes (0.00 GB)",
        f"blocked: item {world.ids['held_items'][1]} of Monday shoot (d-held)",
        "ffmpeg: moov atom not found",
    ]
    assert re.fullmatch(r"free space of the preview store: [\d,]+ bytes \([\d,.]+ GB\)", section[6])
    assert len(section) == 7
    # A delivery handed over in the period with an unsatisfied preview condition.
    assert "Thursday (d-done): moved; handed over without every preview" in world.section(
        "4. Hand-over"
    )
    monkeypatch.setenv("SUTRADHARA_CACHE_ROOT", str(tmp_path / "no-such-store"))
    assert world.section("6. Previews")[-1] == "free space of the preview store: unknown"


# --- M6: integrity, untaped, rate, tape room, receives --------------------------------


def test_m6_untaped_and_the_rate(world: _World) -> None:
    from sutradhara.occurrence import occurrence_coverage

    engine = make_read_only_engine(world.url)
    with Session(engine) as session:
        gaps = [
            (
                coverage.total.files - coverage.verified.files,
                coverage.total.bytes - coverage.verified.bytes,
            )
            for coverage in (
                occurrence_coverage(session, session.get(Intake, name))
                for name in ("d-held", "d-unknown-skip", "d-accepted")
            )
        ]
    engine.dispose()
    assert (sum(files for files, _ in gaps), sum(size for _, size in gaps)) == (1, 1400)
    section = world.section("8. Untaped and the rate")
    # Nights to clear: 3,500 bytes over the five dates that have a line, not over seven.
    assert section[2] == "nights to clear: 2"
    assert section[:2] == [
        "not yet on tape: 1 file(s), 1,400 bytes (0.00 GB)",
        "the week's rate: 700 bytes (0.00 GB) a night over 5 night(s)",
    ]
    world.log_path.write_text(json.dumps(world.line(1)) + "\n")  # a night that wrote nothing
    assert world.section("8. Untaped and the rate") == [
        "not yet on tape: 1 file(s), 1,400 bytes (0.00 GB)",
        "nights to clear: unknown (nothing was written in the last seven nights)",
    ]


def test_m6_integrity_tape_room_and_receives(world: _World) -> None:
    text = world.render()
    # One copy made suspect in the period; the one made suspect before it is not listed.
    assert world.section("7. Integrity", text) == [
        "copies made suspect in the period: 1",
        f"batch batch-suspec, pool tape-pool, tape VOL002L9 ({TAPE_TWO}), since "
        f"{world.local(world.now - dt.timedelta(hours=1))}",
        "files marked suspect: 1 (the catalogue records no time for this)",
    ]
    room = "room left: unknown (this Remanence build reports no capacity or remaining room)"
    assert world.section("9. Tape room", text) == [
        "tapes holding these deliveries' batches: 2",
        f"VOL001L9 ({TAPE_ONE}): written 262,144,000 bytes (0.26 GB)",
        f"VOL002L9 ({TAPE_TWO}): written unavailable",  # its written extent is not known
        room,
    ]
    assert world.section("10. Receives that ended without registering", text) == [
        "aborted: 1",
        "rx-aborted-0 (rx-aborted-0000001)",
        "failed: 0",  # one ended before the period, one at an unrecorded time
        "quarantined: 1",
        "rx-quarantin (rx-quarantined-0002)",
        "ended at an unrecorded time: 1",
    ]
    world.daemon.down = True
    assert world.section("9. Tape room") == [
        "tapes holding these deliveries' batches: 2",
        f"barcode unavailable ({TAPE_ONE}): written unavailable",
        f"barcode unavailable ({TAPE_TWO}): written unavailable",
        room,
    ]


# --- fix round FR1: X3 ---------------------------------------------------------------


def test_x3_an_unbuildable_backend_row_never_costs_the_report_a_section(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sutradhara.backend.factory import BackendNotConfigured

    engine = make_engine(world.url)
    with session_scope(engine) as session:
        session.add(
            Backend(
                name="broken",
                kind=BackendKind.REM_TAPE,
                tier=BackendTier.SELF_DESCRIBING,
                config={},
            )
        )
    engine.dispose()

    def build(row: Backend) -> Any:
        if row.name == "broken":
            raise BackendNotConfigured("backend 'broken' has no daemon_endpoint")
        return world.daemon

    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", build)
    text = world.render()
    # Section 2 prints its sentence, the detail and the tape's barcode.
    assert world.section("2. What to do", text) == [
        "the last window stopped: load a blank tape",
        SENTENCES["load a blank tape"],
        "sealed with no copy: pool tape-pool has no writable tapes (1)",
        f"tape last written: VOL001L9 ({TAPE_ONE})",
    ]
    assert f"tape VOL002L9 ({TAPE_TWO})" in world.section("7. Integrity", text)[1]
    assert world.section("9. Tape room", text)[1:3] == [
        f"VOL001L9 ({TAPE_ONE}): written 262,144,000 bytes (0.26 GB)",
        f"VOL002L9 ({TAPE_TWO}): written unavailable",
    ]
    assert "unavailable: " not in text.replace("written unavailable", "")


def test_x3_a_lookup_that_raises_anything_is_only_a_missing_barcode(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def raising(tape_uuid: bytes) -> Any:
        raise RuntimeError("the adapter broke")

    monkeypatch.setattr(world.daemon, "get_tape_facts", raising)
    text = world.render()
    assert world.section("2. What to do", text) == [
        "the last window stopped: load a blank tape",
        SENTENCES["load a blank tape"],
        "sealed with no copy: pool tape-pool has no writable tapes (1)",
        f"tape last written: barcode unavailable ({TAPE_ONE})",
    ]
    assert f"tape barcode unavailable ({TAPE_TWO})" in world.section("7. Integrity", text)[1]
    assert world.section("9. Tape room", text)[1:3] == [
        f"barcode unavailable ({TAPE_ONE}): written unavailable",
        f"barcode unavailable ({TAPE_TWO}): written unavailable",
    ]


# --- FLUSH-NAMED fix round 1 -------------------------------------------------


def test_fix1_report_escapes_controls_in_legacy_text_fallback(world: _World) -> None:
    """Empty said falls back to text, with controls escaped in reasons and details."""
    world.write_log(
        world.line(
            1,
            stop_detail="detail \u202e\x07",
            failed=[
                {"id": "batch-control", "kind": "Error\x07", "said": "", "text": "open \x1b[31m"}
            ],
        )
    )
    text = world.render()
    section = world.section("1. Period and windows", text)
    assert r"Error\x07: open \x1b[31m" in section
    assert r"detail \u202e\x07" in section
    for control in ("\x1b", "\u202e", "\x07"):
        assert control not in text
    world.write_log(world.line(1, "flush failed", stop_detail="stop \x1b[31m"))
    assert r"stop \x1b[31m" in world.section("2. What to do")


def test_u11_b_t4_report_escapes_condition_and_delivery_text(
    world: _World, preview_profile: None
) -> None:
    """Stored daemon text, delivery labels and purge holds stay printable."""
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            batch = world._batch(session, "batch-escape-0008", copy=False)
            world._condition(
                session,
                "bundle_copy",
                batch,
                "backoff",
                reason="daemon\x1b[31m",
                message="refused\u202e\x07",
                attempt_count=2,
            )
            (preview,) = world._delivery(
                session, "d-escape-preview", RetentionState.HELD, label="Control preview"
            )
            preview_id = preview.id
            world._condition(
                session,
                "derivation",
                make_target_key(preview_id, "transcode"),
                "blocked",
                message="preview\x07 refused",
            )
            world._delivery(
                session, "d-escape-released", RetentionState.RELEASED, label="Released\x07 label"
            )
            world._event(
                session,
                "staging_purge_held",
                "d-escape-released",
                {"reasons": ["destination\x1b[31m"]},
            )
    finally:
        engine.dispose()

    text = world.render()
    for control in ("\x1b", "\u202e", "\x07"):
        assert control not in text
    batches = world.section("3. Batches", text)
    start = batches.index("batch-escape: backoff, attempts 2")
    assert batches[start + 1] == r"daemon\x1b[31m: refused\u202e\x07"
    previews = world.section("6. Previews", text)
    start = previews.index(f"blocked: item {preview_id} of Control preview (d-escape-preview)")
    assert previews[start + 1] == r"preview\x07 refused"
    held = world.section("5. Deliveries held", text)
    start = held.index(r"Released\x07 label (d-escape-released): released, waiting for hand-over")
    assert held[start + 1] == r"reason: destination\x1b[31m"


def test_fix1_newest_window_outside_the_week_is_shown(world: _World) -> None:
    """Section 2's named failure always has its window and reason in section 1."""
    line = world.line(
        9, failed=[{"id": "bundle-oldest-123", "kind": "Error", "text": "old reason"}]
    )
    world.log_path.write_text(json.dumps(line) + "\n")
    text = world.render()
    windows = world.section("1. Period and windows", text)
    assert any(value.startswith(world.date(9) + ":") for value in windows)
    assert "batch bundle-oldes (unknown): set aside" in windows
    assert "Error: old reason" in windows
    assert world.section("2. What to do", text)[0] == (
        "the last window recorded failed attempts on these batches: bundle-oldes"
    )


def test_fix1_legacy_failure_mapping_says_no_details(world: _World) -> None:
    """A positive legacy count cannot print an empty list or a reasons cross-reference."""
    world.write_log(world.line(1, failed={"old-a": "reason a", "old-b": "reason b"}))
    assert world.section("2. What to do") == [
        "the last window recorded 2 failed attempts; no batch details were recorded",
        "A sealed batch that does not yet have all its copies is listed in section 3. "
        "If the same batch is listed again tomorrow, send this report to the maintainers.",
    ]


def test_fix1_report_uses_one_log_snapshot(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A window appended during rendering cannot change another section's snapshot."""
    first = world.line(1, failed=[{"id": "batch-first", "text": "first reason"}])
    later = world.line(1, failed=[{"id": "batch-later", "text": "later reason"}])
    world.log_path.write_text(json.dumps(first) + "\n")
    read_text = Path.read_text
    reads: list[Path] = []

    def read(path, *args, **kwargs):
        result = read_text(path, *args, **kwargs)
        if path == world.log_path:
            reads.append(path)
            world.log_path.write_text(json.dumps(later) + "\n")
        return result

    monkeypatch.setattr(Path, "read_text", read)
    text = world.render()
    assert reads == [world.log_path]
    assert "unknown: first reason" in world.section("1. Period and windows", text)
    assert world.section("2. What to do", text)[0].endswith("batch-first")
    assert "batch-later" not in text


def test_fix1_report_shares_a_failed_log_read(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read failure is also one snapshot, with the same unavailable sections."""
    read_text = Path.read_text
    reads: list[Path] = []

    def read(path, *args, **kwargs):
        if path == world.log_path:
            reads.append(path)
            raise OSError("log unavailable")
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read)
    text = world.render()
    assert reads == [world.log_path]
    for section in ("1. Period and windows", "2. What to do", "8. Untaped and the rate"):
        assert world.section(section, text) == ["unavailable: OSError"]
    assert "sealed in the period:" in text


# --- CAM-PROXY-1 T10: section 6 counts skips under the current rules --------------------


def test_cam_t10_camera_proxy_count(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.test_preview_selection import _add_intake, _camera_pair

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            intake = _add_intake(session, "camera")
            _camera_pair(session, intake)
    finally:
        engine.dispose()
    lines = world.render().splitlines()
    start = lines.index("6. Previews")
    end = lines.index("7. Integrity")
    section = lines[start:end]
    free = next(
        i for i, line in enumerate(section) if line.startswith("  free space of the preview store:")
    )
    # render() prefixes every body line with two section spaces. The rule
    # line must retain its own two spaces in addition to that framing.
    assert section[free - 2 : free] == [
        "  camera proxies given no preview, by the current rules:",
        "    sony-sub: 1 file(s)",
    ]
    monkeypatch.setenv("SUTRADHARA_CAMERA_PROXY_RULES", "[]")
    assert "camera proxies given no preview" not in world.render()


# --- D-CAM-PROXY-1-1 F4e: section 6 sorts by rule name, not configuration order ---------


def test_cam_f4e_camera_proxy_rules_in_name_order(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.test_preview_selection import _add_intake, _add_item

    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES",
        json.dumps(
            [
                {
                    "name": name,
                    "proxy_folder": folder,
                    "proxy_name": "{stem}S##",
                    "original_folder": "CLIP",
                    "original_name": "{stem}",
                }
                for name, folder in (("zeta", "SUB"), ("alpha", "ALT"), ("cam-----end", "PRX"))
            ]
        ),
    )
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            intake = _add_intake(session, "two-rules-camera")
            for folder, stem in (("SUB", "A"), ("ALT", "B"), ("PRX", "C")):
                _add_item(session, intake, f"{folder}/{stem}S03.MP4", 2_000_000)
                _add_item(session, intake, f"CLIP/{stem}.MP4", 20_000_000)
    finally:
        engine.dispose()
    lines = world.render().splitlines()
    start = lines.index("6. Previews")
    end = lines.index("7. Integrity")
    section = lines[start:end]
    free = next(
        i for i, line in enumerate(section) if line.startswith("  free space of the preview store:")
    )
    # A valid rule name with a run of five hyphens is shortened, so the kit's pack keeps the line.
    shown = section[free - 4 : free]
    assert shown == [
        "  camera proxies given no preview, by the current rules:",
        "    alpha: 1 file(s)",
        "    cam---end: 1 file(s)",
        "    zeta: 1 file(s)",
    ]
    assert [line for line in shown if KIT_DROPS.search(line)] == []


def test_latest_window_line_absent_empty_or_unreadable(tmp_path: Path) -> None:
    path = tmp_path / "window.jsonl"
    assert latest_window_line(path) is None
    assert latest_window_line(tmp_path) is None
    for text in ("", " \n\n", '{}\n{"date":'):
        path.write_text(text)
        assert latest_window_line(path) is None


def test_latest_window_line_skips_bad_tail_and_accepts_old_lines(tmp_path: Path) -> None:
    path = tmp_path / "window.jsonl"
    old = {
        "date": "2026-12-11",
        "started_at": "2026-12-11T00:00:00Z",
        "ended_at": "2026-12-11T03:00:00Z",
        "stop_reason": "deadline",
    }
    path.write_text(json.dumps(old))
    line = latest_window_line(path)
    assert line is not None
    assert line.until is None
    new = {
        **old,
        "stop_reason": "load a blank tape",
        "until": "2026-12-11T07:30:00+05:30",
        "stop_detail": "long" * 20000,
    }
    path.write_text(
        json.dumps(old) + "\n" + json.dumps(new) + '\n\n{"date":"invalid"}\n' + "x" * 70000
    )
    line = latest_window_line(path)
    assert line is not None
    assert line.stop_reason == "load a blank tape"
    assert line.stop_detail == new["stop_detail"]
    assert line.until == dt.datetime(2026, 12, 11, 2, tzinfo=dt.UTC)


def test_utc_overflow_fails_report_snapshot_but_tail_keeps_previous_window(tmp_path: Path) -> None:
    path = tmp_path / "window.jsonl"
    previous = {
        "date": "2026-12-11",
        "started_at": "2026-12-11T00:00:00Z",
        "ended_at": "2026-12-11T03:00:00Z",
        "stop_reason": "deadline",
    }
    last = {**previous, "started_at": "0001-01-01T00:00:00+01:00", "stop_reason": "failed"}
    path.write_text(json.dumps(previous) + "\n" + json.dumps(last) + "\n")

    line = latest_window_line(path)
    assert line is not None
    assert line.stop_reason == previous["stop_reason"]

    with Session() as session:
        report = _Report(session, path, SITE, dt.datetime.now(dt.UTC))
        path.write_text("")  # The snapshot must retain the original failure.
        with pytest.raises(OverflowError):
            report._log_snapshot()
