"""Order N1: the preview fact, its profile entry and the one selection rule."""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from sutradhara.catalog import facts
from sutradhara.catalog.facts import PREVIEW_INDEX_KIND, preview_fact, record_index
from sutradhara.catalog.models import (
    AssetDerivation,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
)
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.catalog.types import (
    IngestDisposition,
    IntakeSourceKind,
    IntakeStatus,
    MediaKind,
    RetentionState,
)
from sutradhara.jobs.reconcilers import profiles
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, FactSpec, validate_profiles

SEG_KEY = ("seg-original", "seg-preview")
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
    artifactclass: str = "seg-original",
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
