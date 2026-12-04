"""Order N1: the preview fact, its profile entry and the one selection rule."""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
import os
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, event, func, select
from sqlalchemy.orm import Session

from sutradhara import retention
from sutradhara.catalog import facts
from sutradhara.catalog.facts import PREVIEW_INDEX_KIND, preview_fact, record_index
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetDerivation,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import (
    IngestDisposition,
    IntakeSourceKind,
    IntakeStatus,
    MediaKind,
    RetentionState,
)
from sutradhara.cli import reconcile as reconcile_cli
from sutradhara.cli.main import cli
from sutradhara.intake import prepare_intake
from sutradhara.jobs.config import WorkerConfig, override_derivation_cache_root
from sutradhara.jobs.models import Job, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers import derivation, profiles
from sutradhara.jobs.reconcilers.conditions import OBSERVED_MISSING, OBSERVED_PRESENT
from sutradhara.jobs.reconcilers.derivation import (
    derivation_entries_for_intake,
    derivation_entries_for_item,
    intake_window_memo,
    make_target_key,
)
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, FactSpec, validate_profiles
from sutradhara.jobs.reconcilers.spine import discover
from sutradhara.jobs.worker import JobWorker
from sutradhara.receive_novelty import work_suppression_safe
from tests.test_handover_gate import _cover, _witnesses
from tests.test_retention import _add_condition, _add_pool

SEG_KEY = ("pre-archive-backup", "seg-preview")
DIGEST = "ab" * 32


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _add_intake(
    session: Session,
    intake_id: str,
    *,
    artifactclass: str = "pre-archive-backup",
    profile: str | None = "seg-preview",
    obligated: bool = True,
    state: RetentionState = RetentionState.HELD,
    status: IntakeStatus = IntakeStatus.REGISTERED,
) -> Intake:
    now = dt.datetime.now(dt.UTC)
    intake = Intake(
        intake_id=intake_id,
        operator="tester",
        source_kind=IntakeSourceKind.CARD,
        artifactclass=artifactclass,
        requested_profile=profile,
        status=status,
        registered_at=now,
        retention_state=state,
        handover_team_root="/team" if obligated else None,
        skipped_count=0,
    )
    if state == RetentionState.TOMBSTONED:
        intake.staging_tombstoned_at = now
        intake.staging_tombstone_path = "/tombstone"
    if state == RetentionState.PURGED:
        intake.staging_deleted_at = now
    session.add(intake)
    session.flush()
    return intake


def _add_item(
    session: Session,
    intake: Intake,
    relpath: str,
    size: int,
    *,
    content: bytes | None = None,
    disposition: IngestDisposition = IngestDisposition.NEW,
    metadata: dict[str, Any] | None = None,
) -> IngestItem:
    """One occurrence; `size` is the catalogue size, which is all the rule reads."""
    digest = hashlib.sha256(content or f"{intake.intake_id}/{relpath}".encode()).digest()
    if session.get(LogicalAsset, digest) is None:
        session.add(LogicalAsset(content_sha256=digest, size_bytes=size))
        session.flush()
    item = IngestItem(
        intake_id=intake.intake_id,
        logical_asset_hash=digest,
        as_received_path=relpath,
        virtual_path=relpath,
        size_bytes=size,
        artifactclass=intake.artifactclass,
        disposition=disposition,
        item_metadata=dict(metadata or {}),
    )
    session.add(item)
    session.flush()
    return item


def _row_counts(session: Session) -> tuple[int, ...]:
    return tuple(
        session.scalar(select(func.count()).select_from(model)) or 0
        for model in (IngestItem, AssetDerivation, Copy, LogicalAsset)
    )


def _camera_pair(session: Session, intake: Intake) -> tuple[IngestItem, IngestItem]:
    """CAM-PROXY-1's received pair, with unequal catalogue sizes."""
    return (
        _add_item(session, intake, "card/M4ROOT/SUB/C0001S03.MP4", 2_000_000),
        _add_item(session, intake, "card/M4ROOT/CLIP/C0001.MP4", 20_000_000),
    )


# --- T1 -----------------------------------------------------------------------------------


def test_t1_profile_entry() -> None:
    assert profiles.PROFILES[SEG_KEY] == (
        DerivationEntry(
            job_kind="transcode",
            input_media_kind=MediaKind.VIDEO,
            produces=(FactSpec(kind="preview-v1", fact_type="index"),),
            output_class=None,
            params={"mode": "preview", "timeout_seconds": 14400, "resource_role": "low"},
            resources=({"pool": "cpu", "count": 8},),
            priority=10,
        ),
    )
    validate_profiles()
    assert dataclasses.fields(DerivationEntry)[-1].name == "priority"
    assert DerivationEntry("transcode", None, (FactSpec("x", "index"),), None).priority == 0
    assert "seg-preview" in profiles.known_profile_names()
    for key in (("s-masters", "hd-review"), ("s-masters", "proxy-review")):
        for entry in profiles.PROFILES[key]:
            assert entry.priority == 0
            assert "mode" not in entry.params
    preview_mode = [
        (key, entry)
        for key, entries in profiles.PROFILES.items()
        for entry in entries
        if entry.params.get("mode") == "preview"
    ]
    assert [key for key, _ in preview_mode] == [SEG_KEY]


# --- T2 -----------------------------------------------------------------------------------

_GOOD: dict[str, object] = {
    "path": "delivery/sub/clip.mov.preview.mp4",
    "sha256": DIGEST,
    "size": 7,
}


def _refused_values() -> list[tuple[str, Any]]:
    """Each value the validator refuses; the extra key comes first (mutation M2)."""
    return [
        ("extra key", {**_GOOD, "codec": "h264"}),
        ("missing key", {"path": _GOOD["path"], "sha256": DIGEST}),
        ("not a mapping", ["path", "sha256", "size"]),
        ("path not a string", {**_GOOD, "path": 7}),
        ("empty path", {**_GOOD, "path": ""}),
        ("absolute path", {**_GOOD, "path": "/delivery/clip.preview.mp4"}),
        ("empty component", {**_GOOD, "path": "delivery//clip.preview.mp4"}),
        ("trailing slash", {**_GOOD, "path": "delivery/clip.preview.mp4/"}),
        ("dot component", {**_GOOD, "path": "delivery/./clip.preview.mp4"}),
        ("dot-dot component", {**_GOOD, "path": "delivery/../clip.preview.mp4"}),
        ("NUL in path", {**_GOOD, "path": "delivery/cl\0ip.preview.mp4"}),
        ("upper-case digest", {**_GOOD, "sha256": DIGEST.upper()}),
        ("short digest", {**_GOOD, "sha256": DIGEST[:-1]}),
        ("digest with a newline", {**_GOOD, "sha256": DIGEST[:-1] + "\n"}),
        ("digest not hexadecimal", {**_GOOD, "sha256": "g" * 64}),
        ("digest not a string", {**_GOOD, "sha256": bytes.fromhex(DIGEST)}),
        ("size a bool", {**_GOOD, "size": True}),
        ("size negative", {**_GOOD, "size": -1}),
        ("size a float", {**_GOOD, "size": 7.0}),
        ("size a string", {**_GOOD, "size": "7"}),
    ]


def test_t2_preview_fact(engine: Engine) -> None:
    with Session(engine) as session:
        intake = _add_intake(session, "delivery")
        item = _add_item(session, intake, "sub/clip.mov", 2_000_000, metadata={"source_path": "/s"})
        other = _add_item(session, intake, "other.mov", 2_000_000, metadata={"kept": 1})
        counts = _row_counts(session)

        assert PREVIEW_INDEX_KIND == "preview-v1"
        assert {"PREVIEW_INDEX_KIND", "preview_fact", "record_index"} <= set(facts.__all__)
        assert preview_fact(item) is None

        value = dict(_GOOD)
        record_index(
            session, item=item, index_kind="preview-v1", metadata_key="preview_v1", value=value
        )
        assert item.item_metadata == {"source_path": "/s", "preview_v1": _GOOD}
        assert set(item.item_metadata["preview_v1"]) == {"path", "sha256", "size"}
        assert item.item_metadata["preview_v1"] is not value, "a new dict is stored"
        assert preview_fact(item) == _GOOD
        assert other.item_metadata == {"kept": 1}
        assert _row_counts(session) == counts
        session.flush()
        session.expire_all()
        assert preview_fact(session.get(IngestItem, item.id)) == _GOOD  # type: ignore[arg-type]
        stored_type = session.scalar(
            select(func.json_type(IngestItem.item_metadata, "$.preview_v1")).where(
                IngestItem.id == item.id
            )
        )
        assert stored_type == "object"

        # Every refusal raises ValueError and stores nothing.
        before = dict(other.item_metadata)
        for label, bad in _refused_values():
            with pytest.raises(ValueError, match="index_kind"):
                record_index(
                    session,
                    item=other,
                    index_kind="preview-v1",
                    metadata_key="preview_v1",
                    value=bad,
                )
            assert other.item_metadata == before, label
        refusals: list[tuple[str, dict[str, Any]]] = [
            ("a value with another kind", {"index_kind": "pfr-index-v1", "value": _GOOD}),
            (
                "a value with another key",
                {"index_kind": "preview-v1", "metadata_key": "pfr_sidecar_path", "value": _GOOD},
            ),
            ("a value with the default key", {"index_kind": "preview-v1", "value": _GOOD}),
            (
                "a value with a sidecar path",
                {
                    "index_kind": "preview-v1",
                    "metadata_key": "preview_v1",
                    "value": _GOOD,
                    "sidecar_path": Path("/cache/x.json"),
                },
            ),
            (
                "the preview kind with no value",
                {"index_kind": "preview-v1", "metadata_key": "preview_v1"},
            ),
            (
                "the preview kind with a sidecar path and no value",
                {
                    "index_kind": "preview-v1",
                    "metadata_key": "preview_v1",
                    "sidecar_path": Path("/cache/x.json"),
                },
            ),
            ("neither a value nor a sidecar path", {"index_kind": "pfr-index-v1"}),
            ("an empty kind", {"index_kind": "", "sidecar_path": Path("/cache/x.json")}),
        ]
        for label, kwargs in refusals:
            with pytest.raises(ValueError, match="index_kind"):
                record_index(session, item=other, **kwargs)
            assert other.item_metadata == before, label
        assert "None" not in [str(v) for v in other.item_metadata.values()]

        # preview_fact reads only a valid mapping.
        stored: list[tuple[str, Any]] = [
            ("a string", "delivery/clip.preview.mp4"),
            ("a list", ["path", "sha256", "size"]),
            ("a missing key", {"path": "a/b", "sha256": DIGEST}),
            ("an extra key", {**_GOOD, "codec": "h264"}),
            ("an upper-case digest", {**_GOOD, "sha256": DIGEST.upper()}),
            ("an empty object", {}),
        ]
        for label, raw in stored:
            other.item_metadata = {**before, "preview_v1": raw}
            assert preview_fact(other) is None, label
        other.item_metadata = before
        assert preview_fact(other) is None, "absent"

        # The PFR call keeps its string under its key, positional defaults unchanged.
        record_index(
            session,
            item=other,
            index_kind="pfr-index-v1",
            sidecar_path=Path("/cache/intakes/x/pfr/1.pfr.json"),
        )
        assert other.item_metadata == {
            **before,
            "pfr_sidecar_path": "/cache/intakes/x/pfr/1.pfr.json",
        }
        assert preview_fact(item) == _GOOD
        assert _row_counts(session) == counts


# --- fixtures of the rule (T3 to T9) ----------------------------------------------------------

T0 = dt.datetime(2026, 11, 20, 12, tzinfo=dt.UTC)
DEADLINE = T0 + dt.timedelta(hours=24)
SECOND = dt.timedelta(seconds=1)
T3_ITEMS: tuple[tuple[str, int, bool], ...] = (
    ("a.mov", 1_000_000, True),
    ("b.mov", 999_999, False),
    ("._a.mov", 2_000_000, False),
    ("sub/._b.mov", 2_000_000, False),
    ("notes.txt", 2_000_000, False),
    ("C.MXF", 5_000_000, True),
)
CLOSED_STATES = (
    RetentionState.HANDED_OVER,
    RetentionState.HANDOVER_UNRESOLVED,
    RetentionState.PURGED,
    RetentionState.TOMBSTONED,
    RetentionState.ABANDONED,
)
MIXED_KEY = ("pre-archive-backup", "n1-mixed")
MIXED_PREVIEW = DerivationEntry(
    "transcode",
    MediaKind.VIDEO,
    (FactSpec("preview-v1", "index"),),
    None,
    params={"mode": "preview"},
)
MIXED_PLAIN = DerivationEntry("index", MediaKind.VIDEO, (FactSpec("mezz", "derivation"),), None)


def _clock(monkeypatch: pytest.MonkeyPatch, moment: dt.datetime) -> None:
    monkeypatch.setattr(derivation, "_utcnow", lambda: moment)


def _set_state(session: Session, intake: Intake, state: RetentionState) -> None:
    now = dt.datetime.now(dt.UTC)
    if state == RetentionState.TOMBSTONED:
        intake.staging_tombstoned_at = now
        intake.staging_tombstone_path = "/tombstone"
    if state == RetentionState.PURGED:
        intake.staging_deleted_at = now
    intake.retention_state = state
    session.flush()


def _handover_attempted(session: Session, intake: Intake) -> None:
    session.add(
        RetentionEvent(
            intake_id=intake.intake_id,
            subject_type="intake",
            subject_id=intake.intake_id,
            action="handover_attempted",
            operation_id=f"handover-{intake.intake_id}",
            actor="test",
        )
    )
    session.flush()


def _policy(session: Session, artifactclass: str = "pre-archive-backup") -> None:
    session.add(
        ArtifactClassPolicyRecord(
            artifactclass=artifactclass,
            ruleset="keep-all",
            expect="messy",
            target_bytes=1000,
            max_age_seconds=3600,
            restore_preference=[],
            min_copies=1,
            min_impl_families=1,
        )
    )
    session.flush()


def _t3_delivery(
    session: Session,
    pool: Pool | None,
    intake_id: str = "delivery",
    *,
    profile: str = "seg-preview",
    obligated: bool = True,
) -> tuple[Intake, dict[str, IngestItem]]:
    """T3's six items; with a pool every original gets a sealed covering copy verified at T0."""
    intake = _add_intake(session, intake_id, profile=profile, obligated=obligated)
    items = {name: _add_item(session, intake, name, size) for name, size, _kept in T3_ITEMS}
    if pool is not None:
        for item in items.values():
            _cover(session, item, pool, at=T0)
    return intake, items


def _wrong(
    session: Session, items: dict[str, IngestItem], *, open_window: bool = True
) -> list[str]:
    """Names whose per-item answer differs from T3's table (nothing kept in a closed window)."""
    wrong = []
    for name, size, kept in T3_ITEMS:
        entries = derivation_entries_for_item(session, items[name])
        expected = profiles.PROFILES[SEG_KEY] if kept and open_window else ()
        if entries != expected:
            wrong.append(f"{name} ({size} bytes): {entries!r}")
    return wrong


def _originals(session: Session, intake: Intake) -> list[IngestItem]:
    derived = select(AssetDerivation.derived_item_id)
    return list(
        session.scalars(
            select(IngestItem)
            .where(IngestItem.intake_id == intake.intake_id, IngestItem.id.not_in(derived))
            .order_by(IngestItem.id)
        )
    )


def _per_item_pairs(session: Session, intake: Intake) -> list[tuple[int, DerivationEntry]]:
    return [
        (item.id, entry)
        for item in _originals(session, intake)
        for entry in derivation_entries_for_item(session, item)
    ]


class _Statements:
    """Statements issued on an engine while the block is open."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.seen: list[str] = []

    def _before(self, _conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        self.seen.append(statement)

    def __enter__(self) -> _Statements:
        event.listen(self.engine, "before_cursor_execute", self._before)
        return self

    def __exit__(self, *_exc: object) -> None:
        event.remove(self.engine, "before_cursor_execute", self._before)

    @property
    def clock_reads(self) -> int:
        return sum("verify_receipt" in statement for statement in self.seen)


def _is_preview_mode(entry: DerivationEntry) -> bool:
    return entry.params.get("mode") == "preview"


# --- T3 -----------------------------------------------------------------------------------


def test_t3_the_rule_by_table(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        intake = _add_intake(session, "delivery", profile=None)
        assert prepare_intake(session, "delivery", profile="seg-preview").profile == "seg-preview"
        items = {name: _add_item(session, intake, name, size) for name, size, _kept in T3_ITEMS}
        for item in items.values():
            _cover(session, item, pool, at=T0)

        # The item rules, in a held delivery before its deadline.
        _clock(monkeypatch, T0 + dt.timedelta(hours=1))
        assert derivation.preview_deadline(session, intake) == DEADLINE
        assert _wrong(session, items) == []
        _set_state(session, intake, RetentionState.RELEASED)
        assert _wrong(session, items) == [], "released"
        for state in CLOSED_STATES:
            _set_state(session, intake, state)
            assert _wrong(session, items, open_window=False) == [], state
        _set_state(session, intake, RetentionState.RELEASED)

        # The clock: open until the deadline, closed at it.
        _clock(monkeypatch, DEADLINE - SECOND)
        assert _wrong(session, items) == [], "one second before the deadline"
        _clock(monkeypatch, DEADLINE)
        assert _wrong(session, items, open_window=False) == [], "at the deadline"
        _clock(monkeypatch, DEADLINE + dt.timedelta(days=30))
        assert _wrong(session, items, open_window=False) == [], "after the deadline"

        # No clock: an original with no verified copy gives no deadline, and the window stays open.
        uncovered, uncovered_items = _t3_delivery(session, None, "uncovered")
        assert derivation.preview_deadline(session, uncovered) is None
        assert _wrong(session, uncovered_items) == [], "clock None"

        # No obligation: the clock is not asked at all.
        def refuse(*_args: object) -> None:
            raise AssertionError("preview_deadline called for an intake with no obligation")

        legacy, legacy_items = _t3_delivery(session, None, "legacy", obligated=False)
        with monkeypatch.context() as patch:
            patch.setattr(derivation, "preview_deadline", refuse)
            assert _wrong(session, legacy_items) == [], "no obligation"
            assert derivation_entries_for_intake(session, legacy) == [
                (legacy_items[name].id, profiles.PROFILES[SEG_KEY][0])
                for name, _size, kept in T3_ITEMS
                if kept
            ]

        # A status other than registered.
        legacy.status = IntakeStatus.QUARANTINED
        session.flush()
        assert _wrong(session, legacy_items, open_window=False) == [], "not registered"
        assert derivation_entries_for_intake(session, legacy) == []

        # A hand-over attempt closes the window, in a released delivery before its deadline.
        _clock(monkeypatch, T0 + dt.timedelta(hours=1))
        assert _wrong(session, items) == []
        _handover_attempted(session, intake)
        assert _wrong(session, items, open_window=False) == [], "handover_attempted"
        _set_state(session, intake, RetentionState.HELD)
        assert _wrong(session, items, open_window=False) == [], "handover_attempted, held"


# --- T4 -----------------------------------------------------------------------------------


def _durable_cases(
    session: Session, pool: Pool, intake: Intake
) -> tuple[IngestItem, IngestItem, IngestItem, IngestItem]:
    """T4's four known-durable items and their twins in an earlier, handed-over delivery."""
    earlier = _add_intake(session, f"earlier-{intake.intake_id}", state=RetentionState.HANDED_OVER)
    good = {"path": "earlier/x.preview.mp4", "sha256": DIGEST, "size": 9}

    def durable(name: str, *, covered: bool, twin: Any = None) -> IngestItem:
        content = f"{intake.intake_id}:{name}".encode()
        item = _add_item(
            session,
            intake,
            name,
            3_000_000,
            content=content,
            disposition=IngestDisposition.KNOWN_DURABLE,
        )
        if covered:
            _cover(session, item, pool, at=T0)
        if twin is not None:
            _add_item(
                session, earlier, name, 3_000_000, content=content, metadata={"preview_v1": twin}
            )
        return item

    no_twin = durable("durable-alone.mov", covered=True)
    with_twin = durable("durable-twin.mov", covered=True, twin=good)
    unqualified = durable("durable-unqualified.mov", covered=False, twin=good)
    malformed = durable("durable-malformed.mov", covered=True, twin={})
    assert work_suppression_safe(session, no_twin)
    assert work_suppression_safe(session, with_twin)
    assert not work_suppression_safe(session, unqualified)
    assert work_suppression_safe(session, malformed)
    return no_twin, with_twin, unqualified, malformed


def test_t4_known_durable_content(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    _clock(monkeypatch, T0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        _policy(session)
        intake = _add_intake(session, "delivery")
        no_twin, with_twin, unqualified, malformed = _durable_cases(session, pool, intake)
        kept = profiles.PROFILES[SEG_KEY]
        assert derivation_entries_for_item(session, no_twin) == kept, "no preview of the content"
        assert derivation_entries_for_item(session, with_twin) == (), "a twin holds a preview"
        assert derivation_entries_for_item(session, unqualified) == kept, "not policy-qualified"
        assert derivation_entries_for_item(session, malformed) == kept, "the twin's fact is {}"
        # A fact on the item itself is a preview of its content too.
        record_index(
            session,
            item=no_twin,
            index_kind="preview-v1",
            metadata_key="preview_v1",
            value={"path": "delivery/durable-alone.mov.preview.mp4", "sha256": DIGEST, "size": 1},
        )
        session.flush()
        assert derivation_entries_for_item(session, no_twin) == ()


# --- T5 -----------------------------------------------------------------------------------


def test_t5_other_entries_keep_todays_rule(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    _clock(monkeypatch, T0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        _policy(session)
        intake = _add_intake(session, "delivery", profile="n1-mixed")
        durable = _add_item(
            session, intake, "durable.mov", 2_000_000, disposition=IngestDisposition.KNOWN_DURABLE
        )
        _cover(session, durable, pool, at=T0)
        fresh = _add_item(session, intake, "fresh.mov", 2_000_000)
        small = _add_item(session, intake, "small.mov", 10)
        assert work_suppression_safe(session, durable)
        assert derivation_entries_for_item(session, durable) == (MIXED_PREVIEW,)
        assert derivation_entries_for_item(session, fresh) == (MIXED_PREVIEW, MIXED_PLAIN)
        assert derivation_entries_for_item(session, small) == (MIXED_PLAIN,)
        _set_state(session, intake, RetentionState.HANDED_OVER)
        assert derivation_entries_for_item(session, durable) == ()
        assert derivation_entries_for_item(session, fresh) == (MIXED_PLAIN,)


# --- T6 -----------------------------------------------------------------------------------


def test_t6_one_rule_two_readers(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        _policy(session)
        # Every item case of T3 to T5 under the mixed profile, each original covered, one derived.
        intake, items = _t3_delivery(session, pool, profile="n1-mixed")
        no_twin, with_twin, _unqualified, malformed = _durable_cases(session, pool, intake)
        unqualified_copy = _cover(session, _unqualified, pool, at=T0)
        unqualified_copy.health = "suspect"
        derived = _add_item(session, intake, "derived/1/preview.mp4", 2_000_000)
        session.add(
            AssetDerivation(
                derived_item_id=derived.id, source_item_id=items["a.mov"].id, kind="preview"
            )
        )
        # The same under the real profile, where rows below the size floor are not read.
        real, real_items = _t3_delivery(session, pool, "real")
        # Names whose suffix is not simply the text after the last dot of the path.
        odd_names = (
            ".mov",
            "clip.",
            "noext",
            "a.b/c",
            "dir/.hidden.mov",
            "UPPER.MOV",
            "two.dots.mp4",
            "sub/._x.mxf",
        )
        odd_kept = {"dir/.hidden.mov", "UPPER.MOV", "two.dots.mp4"}
        for odd in odd_names:
            for delivery in (intake, real):
                odd_item = _add_item(session, delivery, odd, 2_000_000)
                _cover(session, odd_item, pool, at=T0)
                if delivery is real:
                    real_items[odd] = odd_item
        # An uncovered delivery: no clock.
        bare, _bare_items = _t3_delivery(session, None, "bare", profile="n1-mixed")
        session.flush()
        assert derivation_entries_for_item(session, derived) == (MIXED_PLAIN,)

        moments = (T0, DEADLINE - SECOND, DEADLINE, DEADLINE + dt.timedelta(days=2))
        states = (RetentionState.HELD, RetentionState.RELEASED, *CLOSED_STATES)
        compared = 0
        for delivery in (intake, real, bare):
            for state in states:
                _set_state(session, delivery, state)
                for moment in moments:
                    _clock(monkeypatch, moment)
                    expected = _per_item_pairs(session, delivery)
                    # The grouped reader is given the time; the module clock must not be read.
                    _clock(monkeypatch, DEADLINE + dt.timedelta(days=365))
                    grouped = derivation_entries_for_intake(session, delivery, now=moment)
                    assert grouped == expected, (delivery.intake_id, state, moment)
                    assert derived.id not in {item_id for item_id, _entry in grouped}
                    compared += len(expected)
            _set_state(session, delivery, RetentionState.RELEASED)
        assert compared > 0
        # The fixture does hold both answers for each kind of entry.
        _clock(monkeypatch, T0)
        open_pairs = derivation_entries_for_intake(session, intake, now=T0)
        assert (items["a.mov"].id, MIXED_PREVIEW) in open_pairs
        assert (items["b.mov"].id, MIXED_PLAIN) in open_pairs
        assert (items["b.mov"].id, MIXED_PREVIEW) not in open_pairs
        assert (no_twin.id, MIXED_PREVIEW) in open_pairs
        assert (malformed.id, MIXED_PREVIEW) in open_pairs
        assert (_unqualified.id, MIXED_PLAIN) in open_pairs
        assert with_twin.id not in {item_id for item_id, _entry in open_pairs}
        assert [item_id for item_id, _entry in open_pairs] == sorted(
            item_id for item_id, _entry in open_pairs
        )
        kept_names = {name for name, _size, kept in T3_ITEMS if kept} | odd_kept
        assert derivation_entries_for_intake(session, real, now=T0) == [
            (item.id, profiles.PROFILES[SEG_KEY][0])
            for name, item in real_items.items()
            if name in kept_names
        ]

        # The clock left out: nothing else of the window is.
        before = derivation_entries_for_intake(session, real, now=DEADLINE - SECOND)
        assert len(before) == len(kept_names)
        assert derivation_entries_for_intake(session, real, now=DEADLINE + SECOND) == []
        with _Statements(engine) as default:
            derivation_entries_for_intake(session, real, now=DEADLINE - SECOND)
        assert default.clock_reads == 1
        with _Statements(engine) as deferred:
            after = derivation_entries_for_intake(
                session, real, now=DEADLINE + SECOND, with_deadline=False
            )
        assert after == before
        assert deferred.clock_reads == 0
        assert deferred.seen, "the grouped read and the event read are statements"
        mixed_before = derivation_entries_for_intake(session, intake, now=DEADLINE - SECOND)
        assert (
            derivation_entries_for_intake(
                session, intake, now=DEADLINE + SECOND, with_deadline=False
            )
            == mixed_before
        )
        _handover_attempted(session, real)
        _handover_attempted(session, intake)
        for with_deadline in (True, False):
            assert (
                derivation_entries_for_intake(
                    session, real, now=DEADLINE - SECOND, with_deadline=with_deadline
                )
                == []
            ), with_deadline
            remaining = derivation_entries_for_intake(
                session, intake, now=DEADLINE - SECOND, with_deadline=with_deadline
            )
            assert remaining, "plain entries do not depend on the window"
            assert [pair for pair in remaining if _is_preview_mode(pair[1])] == [], with_deadline


def test_cam_t7_one_funnel_keeps_plain_entries(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The two readers drop only the paired proxy's preview-mode entry."""
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy, original = _camera_pair(session, intake)
        orphan = _add_item(session, intake, "card/M4ROOT/SUB/C0002S03.MP4", 2_000_000)
        mixed = _add_intake(session, "mixed-camera", profile="n1-mixed")
        mixed_proxy, _ = _camera_pair(session, mixed)
        preview = profiles.PROFILES[SEG_KEY][0]
        assert derivation_entries_for_item(session, proxy) == ()
        assert derivation_entries_for_item(session, original) == (preview,)
        assert derivation_entries_for_item(session, orphan) == (preview,)
        assert derivation_entries_for_item(session, mixed_proxy) == (MIXED_PLAIN,)
        pairs = derivation_entries_for_intake(session, intake)
        assert not any(item_id == proxy.id for item_id, _ in pairs)
        assert (original.id, preview) in pairs
        assert (orphan.id, preview) in pairs
        mixed_pairs = derivation_entries_for_intake(session, mixed)
        assert (mixed_proxy.id, MIXED_PLAIN) in mixed_pairs
        assert (mixed_proxy.id, MIXED_PREVIEW) not in mixed_pairs


def test_t6_grouped_statement_count_does_not_grow(engine: Engine) -> None:
    counts = {}
    with Session(engine) as session:
        for size in (50, 500):
            intake = _add_intake(session, f"delivery-{size}")
            for index in range(size):
                suffix = "mov" if index % 2 == 0 else "txt"
                _add_item(session, intake, f"clip-{index}.{suffix}", 2_000_000)
            session.flush()
            with _Statements(engine) as statements:
                pairs = derivation_entries_for_intake(session, intake)
            assert len(pairs) == size // 2
            counts[size] = len(statements.seen)
        assert counts[50] == counts[500], counts


# --- T7 -----------------------------------------------------------------------------------


def test_t7_window_memo(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    _clock(monkeypatch, T0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        intake, items = _t3_delivery(session, pool)
        other, other_items = _t3_delivery(session, pool, "other")
        item = items["a.mov"]
        kept = profiles.PROFILES[SEG_KEY]

        with _Statements(engine) as outside:
            for _ in range(10):
                assert derivation_entries_for_item(session, item) == kept
        assert outside.clock_reads == 10

        with intake_window_memo():
            with _Statements(engine) as inside:
                for _ in range(10):
                    assert derivation_entries_for_item(session, item) == kept
                assert len(derivation_entries_for_intake(session, intake)) == 2
            assert inside.clock_reads == 1
            with _Statements(engine) as second:
                assert derivation_entries_for_item(session, other_items["C.MXF"]) == kept
                assert derivation_entries_for_item(session, other_items["a.mov"]) == kept
            assert second.clock_reads == 1, "one evaluation for each intake"
            # The window is evaluated once: a change inside the block is not read again.
            _set_state(session, intake, RetentionState.HANDED_OVER)
            assert derivation_entries_for_item(session, item) == kept

        assert derivation_entries_for_item(session, item) == (), "seen after the block"
        _set_state(session, intake, RetentionState.HELD)
        with intake_window_memo():
            with _Statements(engine) as fresh:
                assert derivation_entries_for_item(session, item) == kept
            assert fresh.clock_reads == 1, "a new block holds nothing of the last"
        assert other.retention_state == RetentionState.HELD


# --- T9 -----------------------------------------------------------------------------------


def test_t9_observation_and_submission(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clock(monkeypatch, T0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        intake, items = _t3_delivery(session, pool)
        item = items["a.mov"]
        key = make_target_key(item.id, "transcode")

        observed = derivation.observe(session, key)
        assert (observed.desired, observed.observed_state) == (True, OBSERVED_MISSING)
        item.item_metadata = {**item.item_metadata, "preview_v1": {}}
        observed = derivation.observe(session, key)
        assert (observed.desired, observed.observed_state) == (True, OBSERVED_MISSING), "malformed"
        record_index(
            session,
            item=item,
            index_kind="preview-v1",
            metadata_key="preview_v1",
            value={"path": "delivery/a.mov.preview.mp4", "sha256": DIGEST, "size": 3},
        )
        observed = derivation.observe(session, key)
        assert (observed.desired, observed.observed_state) == (True, OBSERVED_PRESENT)
        _set_state(session, intake, RetentionState.HANDED_OVER)
        assert not derivation.observe(session, key).desired, "the window is closed"
        _set_state(session, intake, RetentionState.HELD)
        assert not derivation.observe(
            session, make_target_key(items["b.mov"].id, "transcode")
        ).desired

        with override_derivation_cache_root(tmp_path / "previews"):
            derivation.reconcile_target(session, key)
        job = session.scalars(select(Job)).one()
        assert job.kind == "transcode"
        assert job.priority == 10
        assert job.required_resources == [{"pool": "cpu", "count": 8}]
        assert job.params == {
            "ingest_item_id": item.id,
            "output_class": None,
            "cache_root": str((tmp_path / "previews").resolve()),
            "mode": "preview",
            "timeout_seconds": 14400,
            "resource_role": "low",
        }
        assert (job.recon_domain, job.recon_target_key) == ("derivation", key)

        masters = _add_intake(
            session, "masters", artifactclass="s-masters", profile="proxy-review", obligated=False
        )
        master = _add_item(session, masters, "clip.mov", 10)
        master_key = make_target_key(master.id, "transcode")
        with override_derivation_cache_root(tmp_path / "previews"):
            derivation.reconcile_target(session, master_key)
        master_job = session.scalars(select(Job).where(Job.recon_target_key == master_key)).one()
        assert master_job.priority == 0
        assert master_job.params["output_class"] == "s-proxy"
        assert "mode" not in master_job.params


def test_t9_discovery_reads_preview_only_profiles_while_held_or_released(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    _clock(monkeypatch, T0 + dt.timedelta(hours=1))
    with Session(engine) as session:
        held, held_items = _t3_delivery(session, None, "held")
        released, released_items = _t3_delivery(session, None, "released")
        _set_state(session, released, RetentionState.RELEASED)
        gone, gone_items = _t3_delivery(session, None, "gone")
        _set_state(session, gone, RetentionState.HANDED_OVER)
        mixed, mixed_items = _t3_delivery(session, None, "mixed", profile="n1-mixed")
        _set_state(session, mixed, RetentionState.HANDED_OVER)
        masters = _add_intake(
            session, "masters", artifactclass="s-masters", profile="proxy-review", obligated=False
        )
        _set_state(session, masters, RetentionState.HANDED_OVER)
        master = _add_item(session, masters, "clip.mov", 10)
        unprepared, unprepared_items = _t3_delivery(session, None, "unprepared")
        unprepared.requested_profile = None
        session.flush()

        def ids(rows: dict[str, IngestItem]) -> list[int]:
            return [row.id for row in rows.values()]

        readable = sorted([*ids(held_items), *ids(released_items), *ids(mixed_items), master.id])
        read = [row.id for row in derivation._live_prepared_items(session, cursor=None, batch=1000)]
        assert read == readable
        assert not set(read) & set(ids(gone_items)), "a preview-only profile is read while held"
        assert not set(read) & set(ids(unprepared_items))
        page = derivation._live_prepared_items(session, cursor=None, batch=1)[0]
        assert "derived_from_edges" not in page.__dict__, "the edge collections load lazily"
        assert "source_for_edges" not in page.__dict__
        assert page.__dict__["intake"] is held

        # Inside a run the record follows what each page read, to the end and not beyond.
        assert derivation.discovery_upper_bound(session) == max(ids(unprepared_items))
        cursor: int | None = None
        pages = []
        with derivation.discovery_run(readable[-1]) as run:
            assert run.last_item_id is None
            while True:
                rows = derivation._live_prepared_items(session, cursor=cursor, batch=5)
                if not rows:
                    break
                assert run.last_item_id == rows[-1].id
                pages.append([row.id for row in rows])
                cursor = run.last_item_id
            assert run.last_item_id is None, "the page that reads nothing"
        assert [row_id for rows in pages for row_id in rows] == readable
        assert all(len(rows) == 5 for rows in pages[:-1])
        # With the bound in the middle, no page reads past it.
        middle = readable[len(readable) // 2]
        below = [row_id for row_id in readable if row_id <= middle]
        assert 0 < len(below) < len(readable)
        with derivation.discovery_run(middle) as bounded:
            beyond = derivation._live_prepared_items(session, cursor=middle, batch=1000)
            assert beyond == []
            assert bounded.last_item_id is None
            targets = derivation.enumerate_targets(session, None, 1000)
            assert {derivation.parse_target_key(row.target_key)[0] for row in targets} <= set(below)
            rows = derivation._live_prepared_items(session, cursor=None, batch=1000)
            assert [row.id for row in rows] == below
            assert bounded.last_item_id == middle
        # Outside a run the same call is unbounded and leaves a finished record as it was.
        rows = derivation._live_prepared_items(session, cursor=None, batch=1000)
        assert [row.id for row in rows] == readable
        assert derivation._live_prepared_items(session, cursor=readable[-1], batch=5) == []
        assert (run.last_item_id, bounded.last_item_id) == (None, middle)

        # Discovery observes the kept targets of the readable intakes and nothing of the rest.
        observed = discover(session, "derivation", batch=1000)
        # Two previews in each window, the five videos' plain entries, the master's transcode.
        assert observed == 2 + 2 + 5 + 1
        derivation.enumerate_targets(session, None, 1000)
        targets = {row.target_key for row in derivation.enumerate_targets(session, None, 1000)}
        assert make_target_key(held_items["a.mov"].id, "transcode") in targets
        assert make_target_key(gone_items["a.mov"].id, "transcode") not in targets
        assert make_target_key(mixed_items["a.mov"].id, "index") in targets
        assert make_target_key(mixed_items["a.mov"].id, "transcode") not in targets


# --- T8 -----------------------------------------------------------------------------------


def test_t8_release_check_reads_the_clock_only_when_it_can_matter(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    _witnesses(monkeypatch)
    monkeypatch.setattr(retention, "_utcnow", lambda: T0 + dt.timedelta(hours=1))
    # The release check brings its own time: the selector's clock must not decide.
    _clock(monkeypatch, DEADLINE + dt.timedelta(days=365))
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        intake, items = _t3_delivery(session, pool)
        keys = [
            make_target_key(items[name].id, "transcode") for name, _size, kept in T3_ITEMS if kept
        ]

        def holds() -> list[str]:
            return [
                hold
                for hold in retention.retention_status(session, intake).holds
                if hold.startswith("derivation:")
            ]

        def clock_reads() -> int:
            with _Statements(engine) as statements:
                retention._obligated_profile_holds(session, intake)
            assert statements.seen
            return statements.clock_reads

        def set_conditions(*values: str) -> None:
            rows = session.scalars(
                select(ReconciliationCondition).order_by(ReconciliationCondition.id)
            ).all()
            for row, value in zip(rows, values, strict=True):
                row.condition = value
            session.flush()

        assert holds() == [f"derivation:transcode:missing-condition:{len(keys)}"]
        for key in keys:
            _add_condition(session, key, "satisfied")
        assert clock_reads() == 0, "every preview satisfied"
        assert holds() == []
        set_conditions("blocked", "blocked")
        assert clock_reads() == 0, "every preview blocked"
        assert holds() == []
        set_conditions("open", "satisfied")
        assert clock_reads() == 1, "one preview open"
        assert holds() == ["derivation:transcode:open:1"]
        set_conditions("open", "open")
        assert clock_reads() == 1, "the clock is read once however many are open"
        assert holds() == ["derivation:transcode:open:2"]
        set_conditions("backoff", "blocked")
        assert holds() == ["derivation:transcode:backoff:1"]

        # At and after the deadline a preview holds nothing; a second before, it does.
        monkeypatch.setattr(retention, "_utcnow", lambda: DEADLINE)
        assert holds() == []
        monkeypatch.setattr(retention, "_utcnow", lambda: DEADLINE - SECOND)
        assert holds() == ["derivation:transcode:backoff:1"]

        # A hand-over attempt: the previews are no longer wanted, so nothing holds.
        _handover_attempted(session, intake)
        assert holds() == []
        assert clock_reads() == 0


# --- T11 ----------------------------------------------------------------------------------

_ELIGIBLE_SLOTS = {0, 2, 4, 7, 9}


def _t11_file(index: int) -> tuple[str, int]:
    """Twelve kinds of file in turn; five of them are videos a preview is wanted for."""
    slot = index % 12
    if slot in _ELIGIBLE_SLOTS:
        return (f"reel/clip-{index}.mov" if slot else f"clip-{index}.MXF"), 2_000_000
    return {
        1: (f"small-{index}.mov", 999_999),
        3: (f"._clip-{index}.mov", 2_000_000),
        5: (f"notes-{index}.txt", 2_000_000),
        6: (f"sub/._x-{index}.mxf", 2_000_000),
        8: (f"still-{index}.jpg", 2_000_000),
        10: (f"log-{index}.txt", 50),
        11: (f"tiny-{index}.mp4", 10),
    }[slot]


def _t11_intake(
    session: Session, held: Path, intake_id: str, count: int, **kwargs: Any
) -> list[IngestItem]:
    intake = _add_intake(session, intake_id, **kwargs)
    items = []
    for index in range(count):
        name, size = _t11_file(index)
        source = held / intake_id / name
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(f"{intake_id}/{name}".encode())
        items.append(_add_item(session, intake, name, size, metadata={"source_path": str(source)}))
    return items


def test_t11_discovery_pages_to_the_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    scale = os.environ.get("SUTRA_N1_SCALE") == "1"
    per_intake, batch, limit = (3000, 1000, 100) if scale else (300, 50, 20)
    monkeypatch.setenv("SUTRADHARA_FAKE_TRANSCODE", "1")
    monkeypatch.setenv("SUTRADHARA_RESOURCE_CONTROL", "off")
    db_url = f"sqlite:///{tmp_path / 'n1.db'}"
    monkeypatch.setenv("SUTRADHARA_DB_URL", db_url)
    engine = make_engine(db_url)
    create_all(engine)
    cache = tmp_path / "previews"
    held = tmp_path / "held"
    with session_scope(engine) as session:
        first = _t11_intake(session, held, "delivery-a", per_intake)
        gone = _t11_intake(session, held, "gone", 24, state=RetentionState.HANDED_OVER)
        masters = _t11_intake(
            session,
            held,
            "masters",
            4,
            artifactclass="s-masters",
            profile="proxy-review",
            obligated=False,
        )
        second = _t11_intake(session, held, "delivery-b", per_intake)
        wanted = [
            item.id
            for item in (*first, *second)
            if item.size_bytes == 2_000_000 and item.as_received_path.rsplit(".", 1)[-1] != "txt"
            if "._" not in item.as_received_path and not item.as_received_path.endswith(".jpg")
        ]
        # The masters' own profile keeps today's rule: each of its four videos is a target.
        master_videos = [item.id for item in masters]
        gone_ids = {item.id for item in gone}
        readable = sorted(item.id for item in (*first, *masters, *second))
    assert len(wanted) == per_intake * 2 * 5 // 12 == (2500 if scale else 250)
    assert len(readable) == 2 * per_intake + 4
    targets = {*wanted, *master_videos}

    def invoke(*extra: str) -> Any:
        return CliRunner().invoke(
            cli,
            [
                "reconcile",
                "derivation",
                *("--batch", str(batch), "--limit", str(limit)),
                *("--cache-root", str(cache)),
                *extra,
            ],
        )

    def observed_ids() -> set[int]:
        with Session(engine) as session:
            keys = session.scalars(select(ReconciliationCondition.target_key)).all()
        return {derivation.parse_target_key(key)[0] for key in keys}

    def pending_previews() -> int:
        with Session(engine) as session:
            jobs = session.scalars(select(Job).where(Job.status == JobStatus.PENDING)).all()
            return sum(job.params.get("mode") == "preview" for job in jobs)

    def due_rows() -> int:
        with Session(engine) as session:
            return (
                session.scalar(
                    select(func.count())
                    .select_from(ReconciliationCondition)
                    .where(
                        ReconciliationCondition.condition.in_(("open", "backoff")),
                        ReconciliationCondition.next_eligible_at <= dt.datetime.now(dt.UTC),
                    )
                )
                or 0
            )

    def targets_among(ids: list[int]) -> set[int]:
        return targets & set(ids)

    # With a cursor, one page is read, as before this order.
    one_page = invoke("--cursor", "0", "--limit", "0")
    assert one_page.exit_code == 0, one_page.output
    assert observed_ids() == targets_among(readable[:batch])
    assert f"observed {len(targets_among(readable[:batch]))} target(s)" in one_page.output

    # A failure in the fourth page keeps what the first three pages observed.
    pages = []
    real_discover = reconcile_cli.discover

    def failing_discover(*args: Any, **kwargs: Any) -> int:
        pages.append(kwargs["cursor"])
        if len(pages) == 4:
            raise RuntimeError("injected failure in the fourth page")
        return real_discover(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(reconcile_cli, "discover", failing_discover)
        failed = invoke()
    assert observed_ids() == targets_among(readable[: 3 * batch]), "three pages are committed"
    assert isinstance(failed.exception, RuntimeError)
    assert pages == [None, readable[batch - 1], readable[2 * batch - 1], readable[3 * batch - 1]]
    assert pending_previews() == 0, "the failed run processed nothing"

    # One invocation observes every wanted target of the readable intakes and no other.
    complete = invoke()
    assert complete.exit_code == 0, complete.output
    assert f"observed {len(targets)} target(s), processed {limit} condition(s)" in complete.output
    assert observed_ids() == targets
    assert not observed_ids() & gone_ids
    most_pending = pending_previews()
    assert 0 < most_pending <= limit

    # The same command and the worker, until nothing is due.
    config = WorkerConfig(
        capacities={"cpu": 16, "io": 2, "tape_drive": 0, "gpu": 0}, executor_workers=2
    )
    rounds = 0
    while True:
        outcomes = JobWorker(engine, config=config).drain()
        assert all(outcome.result.ok for outcome in outcomes), outcomes
        if not due_rows():
            break
        rounds += 1
        assert rounds <= len(targets) // limit + 3, "the worklist does not drain"
        again = invoke()
        assert again.exit_code == 0, again.output
        most_pending = max(most_pending, pending_previews())
    assert most_pending <= limit, "no more preview jobs pending at once than --limit"
    with Session(engine) as session:
        made = {
            item.id: preview_fact(item)
            for item in session.scalars(select(IngestItem).where(IngestItem.id.in_(wanted)))
        }
        assert len(made) == len(wanted)
        assert all(fact is not None for fact in made.values())
        for fact in list(made.values())[:: max(1, len(made) // 25)]:
            assert fact is not None
            assert (cache / str(fact["path"])).stat().st_size == fact["size"]
        conditions = dict(
            session.execute(
                select(ReconciliationCondition.target_key, ReconciliationCondition.condition)
            ).all()
        )
        assert set(conditions.values()) == {"satisfied"}
        assert {derivation.parse_target_key(key)[0] for key in conditions} == targets
        with_fact = session.scalar(
            select(func.count())
            .select_from(IngestItem)
            .where(func.json_type(IngestItem.item_metadata, "$.preview_v1") == "object")
        )
        assert with_fact == len(wanted)
        preview_jobs = [
            job for job in session.scalars(select(Job)) if job.params.get("mode") == "preview"
        ]
        assert len(preview_jobs) == len(wanted)
        assert {job.priority for job in preview_jobs} == {10}


# --- order N1-FR1 ---------------------------------------------------------------------------
# T23: the release gate of a delivery with no hand-over (H4).


def test_t23_a_delivery_with_no_handover_is_held_only_by_wanted_previews(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    _witnesses(monkeypatch)

    def hold(item: IngestItem, job_kind: str) -> str:
        return f"derivation:{make_target_key(item.id, job_kind)}:missing-condition"

    with Session(engine) as session:

        def holds(intake: Intake) -> list[str]:
            return [
                text
                for text in retention.retention_status(session, intake).holds
                if text.startswith("derivation:")
            ]

        legacy = _add_intake(session, "legacy", obligated=False)
        tiny = _add_item(session, legacy, "tiny.mov", 12)
        fork = _add_item(session, legacy, "._clip.mov", 2_000_000)
        clip = _add_item(session, legacy, "clip.mov", 2_000_000)
        assert not {hold(tiny, "transcode"), hold(fork, "transcode")} & set(holds(legacy)), (
            "a preview that is never made holds the delivery for ever"
        )
        assert (
            hold(clip, "transcode")
            == f"derivation:derivation:{clip.id}:transcode:missing-condition"
        )
        assert holds(legacy) == [hold(clip, "transcode")]
        _add_condition(session, make_target_key(clip.id, "transcode"), "satisfied")
        assert holds(legacy) == []

        # An entry that is not preview-mode is counted as before this order, whether or not
        # the selector returns it: a safely known-durable item's plain entry still holds.
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        _policy(session)
        mixed = _add_intake(session, "mixed", profile="n1-mixed", obligated=False)
        durable = _add_item(
            session, mixed, "durable.mov", 2_000_000, disposition=IngestDisposition.KNOWN_DURABLE
        )
        _cover(session, durable, pool, at=T0)
        assert work_suppression_safe(session, durable)
        assert derivation_entries_for_item(session, durable) == (MIXED_PREVIEW,), "no twin preview"
        assert hold(durable, "index") in holds(mixed), "the plain entry's hold"
        assert holds(mixed) == [hold(durable, "transcode"), hold(durable, "index")]


# T6b: "an original" is asked of the catalogue, never of the item's loaded collection (H2b).


def test_t6b_an_edge_added_after_the_collection_was_loaded_is_still_seen(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(profiles.PROFILES, MIXED_KEY, (MIXED_PREVIEW, MIXED_PLAIN))
    with Session(engine) as session:
        intake = _add_intake(session, "delivery", profile="n1-mixed", obligated=False)
        source = _add_item(session, intake, "a.mov", 2_000_000)
        derived = _add_item(session, intake, "derived/1/preview.mp4", 2_000_000)
        loaded = list(derived.derived_from_edges)
        # The edge is added by its column, as `record_derivation` adds one.
        session.add(
            AssetDerivation(derived_item_id=derived.id, source_item_id=source.id, kind="preview")
        )
        session.flush()
        assert derivation_entries_for_item(session, derived) == (MIXED_PLAIN,), (
            "a derived file was given a preview"
        )
        assert loaded == []
        assert derived.derived_from_edges == [], "the loaded collection does not see the edge"
        assert derivation_entries_for_item(session, source) == (MIXED_PREVIEW, MIXED_PLAIN)


# T24: the page cursor follows what was read (H5).


def _t24_catalogue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Engine:
    db_url = f"sqlite:///{tmp_path / 'n1.db'}"
    monkeypatch.setenv("SUTRADHARA_DB_URL", db_url)
    engine = make_engine(db_url)
    create_all(engine)
    return engine


def _t24_videos(session: Session, intake: Intake, prefix: str, count: int) -> list[int]:
    return [
        _add_item(session, intake, f"{prefix}-{index}.mov", 2_000_000).id for index in range(count)
    ]


def _t24_invoke() -> Any:
    return CliRunner().invoke(cli, ["reconcile", "derivation", "--batch", "10", "--limit", "0"])


def _t24_observed(engine: Engine) -> set[int]:
    with Session(engine) as session:
        keys = session.scalars(select(ReconciliationCondition.target_key)).all()
    return {derivation.parse_target_key(key)[0] for key in keys}


def _act_in_the_first_discover(monkeypatch: pytest.MonkeyPatch, act: Any) -> list[int | None]:
    """Replace the command's `discover` by one that acts once, then calls the real one."""
    real = reconcile_cli.discover
    cursors: list[int | None] = []

    def discover_after_acting(*args: Any, **kwargs: Any) -> int:
        if not cursors:
            act()
        cursors.append(kwargs["cursor"])
        return real(*args, **kwargs)

    monkeypatch.setattr(reconcile_cli, "discover", discover_after_acting)
    return cursors


def test_t24_upper_bound_is_the_highest_item_id(engine: Engine) -> None:
    with Session(engine) as session:
        assert derivation.discovery_upper_bound(session) is None
        readable = _add_intake(session, "readable")
        _t24_videos(session, readable, "clip", 3)
        unprepared = _add_intake(session, "unprepared", profile=None)
        last = _t24_videos(session, unprepared, "clip", 2)[-1]
        assert derivation.discovery_upper_bound(session) == last, "whether or not it is readable"


def test_t24a_the_cursor_moves_only_as_far_as_the_page_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = _t24_catalogue(tmp_path, monkeypatch)
    with session_scope(engine) as session:
        late = _t24_videos(session, _add_intake(session, "late", profile=None), "late", 12)
        notes = _add_intake(session, "notes")
        for index in range(25):
            _add_item(session, notes, f"note-{index}.txt", 2_000_000)
        videos = _t24_videos(session, _add_intake(session, "delivery-a"), "clip", 40)
        every = sorted(session.scalars(select(IngestItem.id)))
    assert len(every) == 77

    def make_late_readable() -> None:
        with sqlite3.connect(tmp_path / "n1.db", timeout=5) as other:
            changed = other.execute(
                "UPDATE intake SET requested_profile = 'seg-preview' WHERE intake_id = 'late'"
            )
            assert changed.rowcount == 1

    cursors = _act_in_the_first_discover(monkeypatch, make_late_readable)
    result = _t24_invoke()

    assert _t24_observed(engine) == {*late, *videos}, (
        "a page moved the cursor past items it never read"
    )
    assert result.exit_code == 0, result.output
    assert "observed 52 target(s), processed 0 condition(s)" in result.output
    # Each page moves the cursor to its own last item, the page with no target included
    # (items 21 to 30 are notes), and the run ends at the page that reads nothing.
    assert cursors == [None, *every[9::10], every[-1]]


def test_t24b_a_run_ends_at_the_items_that_existed_when_it_began(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = _t24_catalogue(tmp_path, monkeypatch)
    with session_scope(engine) as session:
        videos = _t24_videos(session, _add_intake(session, "delivery-a"), "clip", 25)
    added: list[int] = []

    def add_five() -> None:
        with session_scope(engine) as other:
            intake = other.get(Intake, "delivery-a")
            assert intake is not None
            added.extend(_t24_videos(other, intake, "added", 5))

    cursors = _act_in_the_first_discover(monkeypatch, add_five)
    first = _t24_invoke()

    assert not _t24_observed(engine) & set(added), "the run read items added after it began"
    assert len(added) == 5
    assert first.exit_code == 0, first.output
    assert _t24_observed(engine) == set(videos)
    assert cursors == [None, videos[9], videos[19], videos[24]]
    second = _t24_invoke()
    assert second.exit_code == 0, second.output
    assert _t24_observed(engine) == {*videos, *added}


def test_t29_grouped_reader_with_leading_dots(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The suffix cache must agree with the classifier in either row order."""
    from sutradhara.intake import VIDEO_EXTENSIONS

    def classify(path: str) -> MediaKind:
        _, suffix = os.path.splitext(os.path.basename(path))
        return MediaKind.VIDEO if suffix.lower() in VIDEO_EXTENSIONS else MediaKind.OTHER

    _clock(monkeypatch, T0)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        _policy(session)
        deliveries = []
        names = {}
        for label, order in (
            ("dots-first", ("..mov", "clip.mov")),
            ("dots-last", ("clip.mov", "..mov")),
        ):
            intake = _add_intake(session, label)
            deliveries.append(intake)
            for name in order:
                item = _add_item(session, intake, name, 2_000_000)
                _cover(session, item, pool, at=T0)
                names[item.id] = name

        with monkeypatch.context() as patch:
            patch.setattr(derivation, "media_kind_for_path", classify)
            grouped = [
                derivation_entries_for_intake(session, intake, now=T0) for intake in deliveries
            ]
            assert [[names[item_id] for item_id, _ in pairs] for pairs in grouped] == [
                ["clip.mov"],
                ["clip.mov"],
            ]
            assert grouped == [_per_item_pairs(session, intake) for intake in deliveries]

        for intake in deliveries:
            assert derivation_entries_for_intake(session, intake, now=T0) == _per_item_pairs(
                session, intake
            )


# --- CAM-PROXY-1: the camera pair goes through the existing funnel --------------------


def test_cam_t2_per_item(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy, original = _camera_pair(session, intake)
        assert derivation_entries_for_item(session, proxy) == ()
        assert derivation_entries_for_item(session, original) == profiles.PROFILES[SEG_KEY]
        from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

        _set_state(session, intake, RetentionState.HANDED_OVER)
        assert camera_proxy_rule(session, proxy) == "sony-sub", "independent of the window"
        assert camera_proxy_rule(session, original) is None


def test_cam_t3_grouped(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy, original = _camera_pair(session, intake)
        skips: dict[int, str] = {}
        assert derivation_entries_for_intake(session, intake, camera_proxy_skips=skips) == [
            (original.id, profiles.PROFILES[SEG_KEY][0])
        ]
        assert skips == {proxy.id: "sony-sub"}


@pytest.mark.parametrize(
    "absence",
    [
        "no-clip",
        "derived",
        "other-intake",
        "same-size",
        "smaller",
        "stem-case",
        "ancestor-case",
        "other-ancestor",
        "not-video",
    ],
)
def test_cam_t4_absent_original(
    engine: Engine, absence: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy = _add_item(
            session,
            intake,
            "card/M4ROOT/SUB/c0001S03.MP4"
            if absence == "stem-case"
            else "card/M4ROOT/SUB/C0001S03.MP4",
            2_000_000,
        )
        if absence != "no-clip":
            original_intake = (
                _add_intake(session, "elsewhere") if absence == "other-intake" else intake
            )
            path = {
                "ancestor-case": "card/m4root/CLIP/C0001.MP4",
                "other-ancestor": "other/M4ROOT/CLIP/C0001.MP4",
                "not-video": "card/M4ROOT/CLIP/C0001.txt",
            }.get(absence, "card/M4ROOT/CLIP/C0001.MP4")
            size = {"same-size": 2_000_000, "smaller": 1_000_000}.get(absence, 20_000_000)
            original = _add_item(session, original_intake, path, size)
            if absence == "derived":
                session.add(
                    AssetDerivation(
                        source_item_id=proxy.id, derived_item_id=original.id, kind="test"
                    )
                )
                session.flush()
        entry = profiles.PROFILES[SEG_KEY][0]
        assert derivation_entries_for_item(session, proxy) == (entry,)
        assert (proxy.id, entry) in derivation_entries_for_intake(session, intake)


@pytest.mark.parametrize(
    ("proxy_path", "original_path", "unprofiled"),
    [
        ("XDROOT/Sub/C0001S03.MP4", "XDROOT/Clip/C0001.MXF", False),
        ("sub/C0001S03.MP4", "CLIP/C0001.MP4", False),
        ("card/M4ROOT/SUB/C0001S01.MP4", "card/M4ROOT/CLIP/C0001.MP4", False),
        ("card/M4ROOT/SUB/C0001S03.MP4", "card/M4ROOT/CLIP/C0001.MP4", True),
        ("SUB/A%_S03.MP4", "CLIP/A%_.MOV", False),
        ("SUB/A\nBS03.MP4", "CLIP/A\nB.MP4", False),
    ],
    ids=["xdroot", "top-level", "s01", "unprofiled", "wildcards", "newline"],
)
def test_cam_t5_layouts(
    engine: Engine,
    proxy_path: str,
    original_path: str,
    unprofiled: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy = _add_item(session, intake, proxy_path, 2_000_000)
        original = _add_item(session, intake, original_path, 20_000_000)
        if unprofiled:
            original.artifactclass = "unprofiled"
            session.flush()
        assert derivation_entries_for_item(session, proxy) == ()
        assert not any(i == proxy.id for i, _ in derivation_entries_for_intake(session, intake))


@pytest.mark.parametrize("which", ["proxy", "original"], ids=["t6a-proxy", "t6b-original"])
def test_cam_t6_dot(engine: Engine, monkeypatch: pytest.MonkeyPatch, which: str) -> None:
    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES",
        json.dumps(
            [
                {
                    "name": "dot",
                    "proxy_folder": "DCIM",
                    "proxy_name": "{stem}_proxy",
                    "original_folder": ".",
                    "original_name": "{stem}",
                }
            ]
        ),
    )
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        proxy = _add_item(session, intake, "DCIM/A_proxy.MP4", 2_000_000)
        original = _add_item(session, intake, "DCIM/A.MP4", 20_000_000)
        if which == "proxy":
            assert derivation_entries_for_item(session, proxy) == ()
            assert not any(i == proxy.id for i, _ in derivation_entries_for_intake(session, intake))
        else:
            assert derivation_entries_for_item(session, original) == profiles.PROFILES[SEG_KEY]
            assert (original.id, profiles.PROFILES[SEG_KEY][0]) in derivation_entries_for_intake(
                session, intake
            )


def test_cam_t11_obligated_hold(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        _, original = _camera_pair(session, intake)
        _add_condition(session, make_target_key(original.id, "transcode"), "satisfied")
        assert retention._obligated_profile_holds(session, intake) == []


def test_cam_t12_presence_statement_counts(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    rules = [
        {
            "name": name,
            "proxy_folder": "SUB",
            "proxy_name": "{stem}S##",
            "original_folder": "CLIP",
            "original_name": "{stem}",
        }
        for name in ("first", "second")
    ]
    monkeypatch.setenv("SUTRADHARA_CAMERA_PROXY_RULES", json.dumps(rules))
    # Hold the window's answer fixed so total per-item statement differences
    # witness presence alone, whether selection stops before or after it.
    monkeypatch.setattr(derivation, "_window_open", lambda *a, **kw: True)
    with Session(engine) as session:
        intake = _add_intake(session, "camera")
        nonmatch = _add_item(session, intake, "normal.MP4", 2_000_000)
        with _Statements(engine) as without:
            assert derivation_entries_for_intake(
                session, intake, with_window=False, camera_proxy_skips={}
            ) == [(nonmatch.id, profiles.PROFILES[SEG_KEY][0])]
        proxies = []
        for index in range(4):
            proxies.append(_add_item(session, intake, f"SUB/C{index}S03.MP4", 2_000_000))
            _add_item(session, intake, f"CLIP/C{index}.MP4", 20_000_000)
        skips: dict[int, str] = {}
        with _Statements(engine) as with_matches:
            derivation_entries_for_intake(
                session, intake, with_window=False, camera_proxy_skips=skips
            )
        assert skips == {proxy.id: "first" for proxy in proxies}
        assert len(with_matches.seen) == len(without.seen) + 1

        for item, extra in ((proxies[0], 1), (nonmatch, 0)):
            with monkeypatch.context() as disabled:
                disabled.setenv("SUTRADHARA_CAMERA_PROXY_RULES", "[]")
                with _Statements(engine) as base:
                    assert derivation_entries_for_item(session, item) == profiles.PROFILES[SEG_KEY]
            with _Statements(engine) as enabled:
                selected = derivation_entries_for_item(session, item)
            assert selected == (() if extra else profiles.PROFILES[SEG_KEY])
            assert len(enabled.seen) == len(base.seen) + extra

        from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

        for item, count in ((proxies[0], 1), (nonmatch, 0)):
            with _Statements(engine) as direct:
                reason = camera_proxy_rule(session, item)
            assert reason == ("first" if count else None)
            assert len(direct.seen) == count


# --- D-CAM-PROXY-1-1 F2: narrow one occurrence's own column presence read ---------------


def test_cam_f2_presence_returns_only_candidates(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Count actual result rows; literal %, _ and the LIKE escape must stay literal."""
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "camera-candidates")
        proxy = _add_item(session, intake, "SUB/A%_!S03.MP4", 2_000_000)
        original = _add_item(session, intake, "CLIP/A%_!.MP4", 20_000_000)
        # Only an unescaped LIKE would admit this video; it is not the exact base.
        _add_item(session, intake, "CLIP/AwildX!.MP4", 20_000_000)
        _add_item(session, intake, "CLIP/Awild_!.MP4", 20_000_000)
        _add_item(session, intake, "CLIP/A%X!.MP4", 20_000_000)
        # Also exclude a matching base that is not larger than the proxy.
        _add_item(session, intake, "CLIP/A%_!.MOV", 2_000_000)
        for index in range(40):
            _add_item(session, intake, f"CLIP/unrelated-{index}.MP4", 20_000_000)
        session.flush()
        returned: list[list[int]] = []
        execute = session.execute

        def counted(statement: Any, *args: Any, **kwargs: Any) -> Any:
            # freeze() returns an equivalent reusable result after we count its
            # actual column rows, without relying on SQL spelling or predicates.
            result = execute(statement, *args, **kwargs).freeze()
            returned.append([row[0] for row in result()])
            return result()

        monkeypatch.setattr(session, "execute", counted)
        assert camera_proxy_rule(session, proxy) == "sony-sub"
        assert returned == [[original.id]], returned
        # With the exact original removed, the wildcard decoy cannot suppress it.
        session.delete(original)
        session.flush()
        returned.clear()
        assert camera_proxy_rule(session, proxy) is None
        assert returned == [[]], returned


# --- D-CAM-PROXY-1-1 F4: explicit rule and presence edge cases --------------------------


def test_cam_f4a_later_present_rule_wins(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES",
        json.dumps(
            [
                {
                    "name": name,
                    "proxy_folder": "SUB",
                    "proxy_name": "{stem}S##",
                    "original_folder": "CLIP",
                    "original_name": original_name,
                }
                for name, original_name in (("first", "missing-{stem}"), ("later", "{stem}"))
            ]
        ),
    )
    with Session(engine) as session:
        intake = _add_intake(session, "fallback-camera")
        proxy, original = _camera_pair(session, intake)
        assert camera_proxy_rule(session, proxy) == "later"
        assert derivation_entries_for_item(session, proxy) == ()
        skips: dict[int, str] = {}
        assert derivation_entries_for_intake(session, intake, camera_proxy_skips=skips) == [
            (original.id, profiles.PROFILES[SEG_KEY][0])
        ]
        assert skips == {proxy.id: "later"}


def test_cam_f4b_apple_double_is_not_an_original(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES",
        json.dumps(
            [
                {
                    "name": "apple",
                    "proxy_folder": "SUB",
                    "proxy_name": "{stem}S##",
                    "original_folder": "CLIP",
                    "original_name": "._{stem}",
                }
            ]
        ),
    )
    with Session(engine) as session:
        intake = _add_intake(session, "apple-camera")
        proxy = _add_item(session, intake, "SUB/C0001S03.MP4", 2_000_000)
        _add_item(session, intake, "CLIP/._C0001.MP4", 20_000_000)
        assert camera_proxy_rule(session, proxy) is None
        assert derivation_entries_for_item(session, proxy) == profiles.PROFILES[SEG_KEY]
        assert derivation_entries_for_intake(session, intake) == [
            (proxy.id, profiles.PROFILES[SEG_KEY][0])
        ]


def test_cam_f4c_proxy_digits_are_ascii(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    with Session(engine) as session:
        intake = _add_intake(session, "unicode-camera")
        proxy = _add_item(session, intake, "SUB/C0001S0٣.MP4", 2_000_000)
        _add_item(session, intake, "CLIP/C0001.MP4", 20_000_000)
        assert camera_proxy_rule(session, proxy) is None
        assert derivation_entries_for_item(session, proxy) == profiles.PROFILES[SEG_KEY]
        assert (proxy.id, profiles.PROFILES[SEG_KEY][0]) in derivation_entries_for_intake(
            session, intake
        )


def test_cam_f4d_equal_templates_do_not_pair_an_item_with_itself(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES",
        json.dumps(
            [
                {
                    "name": "equal",
                    "proxy_folder": "DCIM",
                    "proxy_name": "{stem}",
                    "original_folder": ".",
                    "original_name": "{stem}",
                }
            ]
        ),
    )
    with Session(engine) as session:
        intake = _add_intake(session, "equal-camera")
        item = _add_item(session, intake, "DCIM/A.MP4", 2_000_000)
        assert camera_proxy_rule(session, item) is None
        assert derivation_entries_for_item(session, item) == profiles.PROFILES[SEG_KEY]
        assert derivation_entries_for_intake(session, intake) == [
            (item.id, profiles.PROFILES[SEG_KEY][0])
        ]


# --- D-CAM-PROXY-1-2: optional SQL narrowing must be safe for every accepted rule --------


def _camera_setting_with_later_original(absent_templates: list[str]) -> str:
    """Accepted matching rules whose last rule alone has an original on the card."""
    return json.dumps(
        [
            {
                "name": f"absent-{index}",
                "proxy_folder": "SUB",
                "proxy_name": "{stem}S##",
                "original_folder": "CLIP",
                "original_name": template,
            }
            for index, template in enumerate(absent_templates)
        ]
        + [
            {
                "name": "present",
                "proxy_folder": "SUB",
                "proxy_name": "{stem}S##",
                "original_folder": "CLIP",
                "original_name": "{stem}",
            }
        ]
    )


@pytest.mark.parametrize("hazard", ["many-bases", "long-pattern", "surrogate"])
def test_cam_g1_unsafe_like_still_finds_later_original(
    engine: Engine, monkeypatch: pytest.MonkeyPatch, hazard: str
) -> None:
    """The per-item funnel must work even when optional SQL LIKE cannot be used."""
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    templates = {
        "many-bases": [f"missing-{index}-{{stem}}" for index in range(1000)],
        # Sort before the present base so SQL cannot short-circuit past the hazard.
        "long-pattern": ["A" * 50_001 + "{stem}"],
        "surrogate": ["\ud800{stem}"],
    }[hazard]
    # json.dumps writes the surrogate as a JSON escape, not an invalid UTF-8 setting.
    raw = _camera_setting_with_later_original(templates)
    if hazard == "surrogate":
        assert r"\ud800" in raw
    monkeypatch.setenv("SUTRADHARA_CAMERA_PROXY_RULES", raw)
    with Session(engine) as session:
        intake = _add_intake(session, "unsafe-like-camera")
        proxy, original = _camera_pair(session, intake)
        assert derivation_entries_for_item(session, proxy) == ()
        assert camera_proxy_rule(session, proxy) == "present"
        assert derivation_entries_for_item(session, original) == profiles.PROFILES[SEG_KEY]


@pytest.mark.parametrize("bases", [32, 33])
def test_cam_g1_base_count_boundary(
    engine: Engine, monkeypatch: pytest.MonkeyPatch, bases: int
) -> None:
    """At 32 bases narrow the read; at 33 omit LIKE, retaining the strict size filter."""
    templates = [f"missing-{index}-{{stem}}" for index in range(bases - 1)]
    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES", _camera_setting_with_later_original(templates)
    )
    _camera_presence_boundary_rows(
        session_engine=engine, monkeypatch=monkeypatch, narrowed=bases == 32
    )


@pytest.mark.parametrize("pattern_bytes", [1000, 1001])
@pytest.mark.parametrize("unit", ["é", "%"])
def test_cam_g1_pattern_utf8_byte_boundary(
    engine: Engine, monkeypatch: pytest.MonkeyPatch, pattern_bytes: int, unit: str
) -> None:
    """Count the escaped pattern's encoded bytes, rather than characters or the unescaped base."""
    # %/ + C0001 + .% contributes nine bytes. Each unit is two bytes in the pattern: "é" is one
    # character of two UTF-8 bytes (catches counting characters); "%" is escaped to "!%" (catches
    # measuring before escaping).
    prefix_bytes = pattern_bytes - 9
    prefix = unit * (prefix_bytes // 2) + ("x" if prefix_bytes % 2 else "")
    monkeypatch.setenv(
        "SUTRADHARA_CAMERA_PROXY_RULES", _camera_setting_with_later_original([prefix + "{stem}"])
    )
    _camera_presence_boundary_rows(
        session_engine=engine, monkeypatch=monkeypatch, narrowed=pattern_bytes == 1000
    )


def _camera_presence_boundary_rows(
    *, session_engine: Engine, monkeypatch: pytest.MonkeyPatch, narrowed: bool
) -> None:
    """Measure the one actual column result and pin both fallback and size semantics."""
    from sutradhara.jobs.reconcilers.derivation import camera_proxy_rule

    with Session(session_engine) as session:
        intake = _add_intake(session, "like-boundary-camera")
        proxy, original = _camera_pair(session, intake)
        unrelated = _add_item(session, intake, "CLIP/unrelated.MP4", 20_000_000)
        _add_item(session, intake, "CLIP/equal-size.MP4", 2_000_000)
        session.flush()
        returned: list[set[int]] = []
        execute = session.execute

        def counted(statement: Any, *args: Any, **kwargs: Any) -> Any:
            result = execute(statement, *args, **kwargs).freeze()
            returned.append({row[0] for row in result()})
            return result()

        with monkeypatch.context() as read_patch:
            read_patch.setattr(session, "execute", counted)
            assert camera_proxy_rule(session, proxy) == "present"
        assert returned == [{original.id} if narrowed else {original.id, unrelated.id}], returned
        assert derivation_entries_for_item(session, proxy) == ()
