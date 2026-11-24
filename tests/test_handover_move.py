"""The hand-over: the move of a verified delivery to the team's folder.

Every test runs on the local file system with ``SUTRA_SHARE_KIND=local`` and
replaces nothing unless it says so: the real ``share_identity``, the real
``rename_noreplace``, every real ``fsync`` and the real probe.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import shutil
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue, handover_fs, retention
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetDerivation,
    AssetLocator,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine, session_scope
from sutradhara.catalog.types import CopyHealth, CopySource, RetentionState
from sutradhara.retention import HandoverResult
from tests.test_handover_gate import _cover, _seed, _witnesses
from tests.test_retention import _add_pool

CIFS_MAGIC = 0xFE534D42
TMPFS_MAGIC = 0x01021994


@dataclass
class Site:
    engine: Engine
    held: Path
    team: Path
    sentinel: Path


@pytest.fixture(scope="module")
def catalog_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One empty file-backed catalogue, copied for each test."""
    path = tmp_path_factory.mktemp("catalog") / "template.db"
    engine = make_engine(f"sqlite:///{path}")
    create_all(engine)
    engine.dispose()
    return path


def _catalog(template: Path, tmp_path: Path) -> Engine:
    shutil.copy(template, tmp_path / "catalog.db")
    return make_engine(f"sqlite:///{tmp_path}/catalog.db")


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, catalog_template: Path) -> Iterator[Site]:
    held, team, sentinel = tmp_path / "held", tmp_path / "team", tmp_path / "sentinel"
    held.mkdir()
    team.mkdir()
    sentinel.write_bytes(b"share")
    monkeypatch.setenv("SUTRA_SHARE_KIND", "local")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(sentinel)]))
    monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(held))
    if handover_fs.share_identity(tmp_path).magic not in handover_fs.LOCAL_MAGICS:
        print("tmp_path is neither xfs nor ext4: share_identity reports ext4 for these tests")
        _replace_identity(monkeypatch, magic=0xEF53)
    _witnesses(monkeypatch)
    engine = _catalog(catalog_template, tmp_path)
    yield Site(engine, held, team, sentinel)
    engine.dispose()


def _replace_identity(
    monkeypatch: pytest.MonkeyPatch,
    *,
    magic: int | None = None,
    server_inodes: bool | None = None,
    device: Callable[[Path, int], int] | None = None,
) -> None:
    real = handover_fs.share_identity

    def identity(path: Path | str) -> handover_fs.ShareIdentity:
        found = real(path)
        return handover_fs.ShareIdentity(
            found.magic if magic is None else magic,
            found.device if device is None else device(Path(path), found.device),
            found.server_inodes if server_inodes is None else server_inodes,
        )

    monkeypatch.setattr(handover_fs, "share_identity", identity)


def _cifs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Kind ``cifs``: the variable unset and an identity that reports an SMB mount."""
    monkeypatch.delenv("SUTRA_SHARE_KIND")
    _replace_identity(monkeypatch, magic=CIFS_MAGIC, server_inodes=True)


def _pool(session: Session, pool_id: str) -> Pool:
    return session.get(Pool, pool_id) or _add_pool(
        session, artifactclass="original", pool_id=pool_id
    )


def _release(session: Session, intake: Intake) -> None:
    intake.retention_state = RetentionState.RELEASED
    intake.released_at = dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
    intake.release_policy_fingerprint = retention._intake_policy_fingerprint(session, intake)


def _deliver(
    site: Site,
    identifier: str = "delivery",
    *,
    label: str | None = None,
    pools: tuple[str, ...] = ("a",),
) -> None:
    """One released, obligated delivery of one original, covered in every pool."""
    with Session(site.engine) as session:
        rows = [_pool(session, pool_id) for pool_id in pools]
        intake, item = _seed(session, site.held, identifier)
        intake.handover_team_root = str(site.team)
        intake.label = label
        for pool in rows:
            _cover(session, item, pool, suffix=pool.id)
        _release(session, intake)
        session.commit()


def _handover(site: Site, identifier: str = "delivery", **private: Any) -> HandoverResult:
    with session_scope(site.engine) as session:
        return retention.handover_staging(session, identifier, actor="ops", **private)


def _state(site: Site, identifier: str = "delivery") -> RetentionState:
    with Session(site.engine) as session:
        row = session.get(Intake, identifier)
        assert row is not None
        return row.retention_state


def _events(site: Site, identifier: str = "delivery") -> list[tuple[str, dict[str, Any]]]:
    with Session(site.engine) as session:
        return [
            (event.action, dict(event.detail or {}))
            for event in session.scalars(
                select(RetentionEvent)
                .where(RetentionEvent.intake_id == identifier)
                .order_by(RetentionEvent.event_id)
            )
        ]


def _actions(site: Site, identifier: str = "delivery") -> list[str]:
    return [action for action, _ in _events(site, identifier)]


def _event_count(site: Site) -> int:
    with Session(site.engine) as session:
        return int(session.scalar(select(func.count()).select_from(RetentionEvent)) or 0)


def _receipt(site: Site, identifier: str = "delivery") -> dict[str, Any]:
    loaded = json.loads((site.held / identifier / "handed-over.json").read_text())
    assert isinstance(loaded, dict)
    return loaded


def _before_lock(
    monkeypatch: pytest.MonkeyPatch, actions: dict[int, Callable[[], None]]
) -> list[int]:
    """Run ``actions[n]`` immediately before the n-th ``BEGIN IMMEDIATE`` of a pass."""
    real = retention._begin_immediate
    calls: list[int] = []

    def wrapped(session: Session) -> None:
        calls.append(len(calls) + 1)
        action = actions.get(calls[-1])
        if action is not None:
            action()
        real(session)

    monkeypatch.setattr(retention, "_begin_immediate", wrapped)
    return calls


def _suspect(site: Site, copy_id: int) -> None:
    with Session(site.engine) as other:
        copy = other.get(Copy, copy_id)
        assert copy is not None
        copy.health = CopyHealth.SUSPECT
        other.commit()


def _extra_copy(session: Session, item: IngestItem, first: Copy) -> Copy:
    """Another covering copy of the same bundle in the same pool."""
    locator = {"object": f"{first.bundle_id}-{session.query(Copy).count()}"}
    copy = Copy(
        bundle_id=first.bundle_id,
        pool_id=first.pool_id,
        backend_id=first.backend_id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        integrity_hash=first.integrity_hash,
        last_measured_digest=first.integrity_hash,
        last_measured_at=dt.datetime.now(dt.UTC),
        health=CopyHealth.OK,
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    copy.native_locator = {**locator, "copy_id": copy.id}
    session.add(
        AssetLocator(
            logical_asset_hash=item.logical_asset_hash,
            pool_id=first.pool_id,
            copy_id=copy.id,
            bundle_id=first.bundle_id,
            native_locator=locator,
            member_path=f"{item.intake_id}/{item.as_received_path}",
            representation="raw-bytes",
        )
    )
    session.flush()
    return copy


def _add_original(
    session: Session, site: Site, intake: Intake, name: str, metadata: dict[str, Any]
) -> IngestItem:
    source = site.held / intake.intake_id / "data" / name
    source.write_bytes(name.encode())
    digest = hashlib.sha256(name.encode()).digest()
    session.add(LogicalAsset(content_sha256=digest, size_bytes=len(name)))
    session.flush()
    item = IngestItem(
        intake_id=intake.intake_id,
        logical_asset_hash=digest,
        as_received_path=name,
        virtual_path=name,
        size_bytes=len(name),
        artifactclass="original",
        item_metadata={"source_path": str(source), **metadata},
    )
    session.add(item)
    session.flush()
    return item


@pytest.mark.parametrize("kind", ["local", "cifs"])
def test_first_move(site: Site, monkeypatch: pytest.MonkeyPatch, kind: str) -> None:
    """H1: the data moves, the tags and the receipt stay, the state is handed over."""
    if kind == "cifs":
        _cifs(monkeypatch)
    _check_first_move(site)


def _check_first_move(site: Site) -> None:
    _deliver(site, label="Wedding 12")
    staging_root = site.held / "delivery"
    inode = (staging_root / "data").stat().st_ino
    result = _handover(site)
    assert not (staging_root / "data").exists(), "S is gone"
    destination = site.team / "Wedding 12"
    assert destination.stat().st_ino == inode
    assert (destination / "clip.mov").read_bytes() == b"delivery"
    assert sorted(os.listdir(staging_root)) == [
        "handed-over.json",
        "intake.json",
        "manifest-sha256.txt",
    ]
    assert result == HandoverResult("delivery", True, str(destination), "handed-over")
    assert _state(site) == RetentionState.HANDED_OVER
    events = _events(site)
    assert [action for action, _ in events] == ["handover_attempted", "staging_handed_over"]
    paths = {"source_path": str(staging_root / "data"), "destination_path": str(destination)}
    assert events[0][1] == {**paths, "source_inode": inode}
    assert events[1][1] == {**paths, "outcome": "moved"}
    assert _handover(site).reason == "state=handed_over"
    assert _actions(site) == ["handover_attempted", "staging_handed_over"]


def test_attempt_is_durable_before_the_rename(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H2: a rename that fails leaves the attempt, the state and the source."""
    _deliver(site)

    def failing(source: Path, destination: Path) -> None:
        raise OSError(errno.EIO, "simulated share fault")

    monkeypatch.setattr(handover_fs, "rename_noreplace", failing)
    result = _handover(site)
    assert _actions(site) == ["handover_attempted"], "a new session sees handover_attempted"
    assert _state(site) == RetentionState.RELEASED
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert not (site.team / "delivery").exists()
    assert result == HandoverResult("delivery", False, None, "share-transient")


@pytest.mark.parametrize("failure", ["crash", "EACCES", "EIO"])
def test_receipt_is_durable_before_completion(
    site: Site, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """H3: a failed publication leaves ``released``; the next pass completes."""
    _deliver(site)
    staging_root = site.held / "delivery"
    real_replace = os.replace

    def failing(source: Any, destination: Any) -> None:
        if str(destination).endswith("handed-over.json"):
            if failure == "crash":
                raise RuntimeError("simulated crash at the receipt's replace")
            raise OSError(getattr(errno, failure), "simulated")
        real_replace(source, destination)

    monkeypatch.setattr(os, "replace", failing)
    if failure == "crash":
        with pytest.raises(RuntimeError, match="simulated crash"):
            _handover(site)
    else:
        result = _handover(site)
    monkeypatch.setattr(os, "replace", real_replace)
    assert _state(site) == RetentionState.RELEASED, "state RELEASED"
    assert "staging_handed_over" not in _actions(site)
    assert (site.team / "delivery" / "clip.mov").exists(), "data at D"
    assert not (staging_root / "handed-over.json").exists()
    if failure == "EACCES":
        assert result.reasons == ("handover-receipt:EACCES",)
        assert _events(site)[-1] == (
            "staging_purge_held",
            {"reasons": ["handover-receipt:EACCES"]},
        )
    elif failure == "EIO":
        assert result.reason == "share-transient"
        assert _actions(site) == ["handover_attempted"]
    completed = _handover(site)
    assert completed == HandoverResult("delivery", True, str(site.team / "delivery"), "recovered")
    assert _state(site) == RetentionState.HANDED_OVER
    assert _events(site)[-1][0] == "staging_handed_over"
    assert _events(site)[-1][1]["outcome"] == "recovered"
    assert _receipt(site)["destination_path"] == str(site.team / "delivery")
    assert _actions(site).count("handover_attempted") == 1


def test_no_replace(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H4: a destination that appears at the last moment is never replaced."""
    _check_no_replace(site, monkeypatch)


def _check_no_replace(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site)
    source = site.held / "delivery" / "data"
    foreign = site.team / "delivery"
    inode = source.stat().st_ino
    real = handover_fs.rename_noreplace

    def racing(old: Path, new: Path) -> None:
        Path(new).mkdir()
        real(old, new)

    monkeypatch.setattr(handover_fs, "rename_noreplace", racing)
    result = _handover(site)
    assert source.is_dir(), "S intact"
    assert source.stat().st_ino == inode
    assert (source / "clip.mov").read_bytes() == b"delivery"
    assert foreign.is_dir()
    assert os.listdir(foreign) == []
    assert result.reasons == ("handover-destination:taken",)
    assert _state(site) == RetentionState.RELEASED
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]


def test_the_renaming_lock_rederives_the_gate(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H5: a hold that appears after the receipt is prepared stops the rename."""
    _deliver(site)
    staging_root = site.held / "delivery"
    prepared: list[bool] = []

    def second_writer() -> None:
        prepared.append((staging_root / "handed-over.json.tmp").exists())
        with Session(site.engine) as other:
            row = other.get(Intake, "delivery")
            assert row is not None
            row.skipped_count = 7
            other.commit()

    calls = _before_lock(monkeypatch, {2: second_writer})
    result = _handover(site)
    assert (staging_root / "data" / "clip.mov").exists(), "no rename"
    assert not (site.team / "delivery").exists(), "no rename"
    assert prepared == [True]
    assert calls == [1, 2]
    assert result.reasons == ("skipped-entries:7",)
    assert _state(site) == RetentionState.RELEASED
    assert _events(site)[-1] == ("staging_purge_held", {"reasons": ["skipped-entries:7"]})


def _other_device(path: Path, device: int) -> int:
    return device + (1 if path.name == "team" else 0)


_SHARE_REFUSALS: list[tuple[str, str, dict[str, Any], str]] = [
    ("cifs with an ext4 magic", "cifs", {"magic": 0xEF53, "server_inodes": True}, "wrong"),
    ("local with a CIFS magic", "local", {"magic": CIFS_MAGIC}, "wrong"),
    ("local with a tmpfs magic", "local", {"magic": TMPFS_MAGIC}, "wrong"),
    (
        "cifs on two devices",
        "cifs",
        {"magic": CIFS_MAGIC, "server_inodes": True, "device": _other_device},
        "different",
    ),
    ("local on two devices", "local", {"device": _other_device}, "different"),
    (
        "cifs without server inodes",
        "cifs",
        {"magic": CIFS_MAGIC, "server_inodes": False},
        "no-server-inodes",
    ),
    ("local with the sentinel elsewhere", "local", {"device": lambda _p, d: d + 1}, "sentinel"),
]
_SHARE_HOLDS = {
    "wrong": "handover-share:wrong-filesystem",
    "different": "handover-share:different-filesystems",
    "no-server-inodes": "handover-share:no-server-inodes",
    "sentinel": "handover-share:no-sentinel-on-this-share",
}


@pytest.mark.parametrize(
    ("case", "kind", "identity", "hold"), _SHARE_REFUSALS, ids=[c[0] for c in _SHARE_REFUSALS]
)
def test_share_identity_refusals(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    kind: str,
    identity: dict[str, Any],
    hold: str,
) -> None:
    """H6: each kind's own refusals write no attempt and leave the source."""
    if kind == "cifs":
        monkeypatch.delenv("SUTRA_SHARE_KIND")
    _replace_identity(monkeypatch, **identity)
    _deliver(site)
    result = _handover(site)
    assert "handover_attempted" not in _actions(site), "writes no attempt"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert not (site.team / "delivery").exists()
    assert result.reasons == (_SHARE_HOLDS[hold],), case
    assert _actions(site) == ["staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED


def test_local_kind_needs_no_server_inodes(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6: a local file system's inode numbers are its own."""
    _replace_identity(monkeypatch, server_inodes=False)
    _deliver(site)
    result = _handover(site)
    assert result.handed_over, "kind local with server_inodes=False moves"
    assert (site.team / "delivery" / "clip.mov").exists()


def test_no_sentinel_means_no_handover(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6: an unprobed share is never acted on, and nothing is written."""
    _deliver(site)
    before = _event_count(site)
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS")
    assert _handover(site) == HandoverResult("delivery", False, None, "share-unavailable")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.held / "absent")]))
    assert _handover(site) == HandoverResult("delivery", False, None, "share-unavailable")
    assert _event_count(site) == before
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    monkeypatch.setenv("SUTRA_SHARE_KIND", "smb")
    with pytest.raises(ValueError, match="SUTRA_SHARE_KIND must be 'cifs' or 'local'"):
        _handover(site)
    assert _event_count(site) == before


def test_path_errors_are_holds(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6b: a bad path holds its own delivery and stops nothing else."""
    for identifier in ("missing", "file", "linked", "no-folder", "fine"):
        _deliver(site, identifier)
    (site.team.parent / "a-file").write_bytes(b"not a directory")
    (site.team.parent / "link").symlink_to(site.team)
    with Session(site.engine) as session:
        for identifier, root in (
            ("missing", site.team.parent / "absent"),
            ("file", site.team.parent / "a-file"),
            ("linked", site.team.parent / "link"),
        ):
            row = session.get(Intake, identifier)
            assert row is not None
            row.handover_team_root = str(root)
        session.commit()
    (site.held / "no-folder").rename(site.held.parent / "taken-away")
    # One of two sentinels is missing; the other is on the share.
    monkeypatch.setenv(
        "SUTRA_SHARE_SENTINELS", json.dumps([str(site.held / "absent"), str(site.sentinel)])
    )
    monkeypatch.setattr(retention.share_probe, "probe_share", lambda paths, timeout: True)
    reasons = {
        identifier: _handover(site, identifier).reasons
        for identifier in ("missing", "file", "linked", "no-folder")
    }
    assert reasons == {
        "missing": ("handover-destination:team-root",),
        "file": ("handover-destination:team-root",),
        "linked": ("handover-destination:team-root",),
        "no-folder": ("staging-path:ENOENT",),
    }
    assert _handover(site, "fine").handed_over
    assert (site.team / "fine" / "clip.mov").exists()
    for identifier in ("missing", "file", "linked"):
        assert (site.held / identifier / "data" / "clip.mov").exists()
        assert _actions(site, identifier) == ["staging_purge_held"]


def test_names(site: Site) -> None:
    """H7: the label, the fallback to the id, the second choice, and both taken."""
    for identifier, label in (
        ("labelled", "Wedding 12"),
        ("unsafe", "a:b"),
        ("dotted", "trailing."),
        ("second", "Wedding 12"),
        ("third", "Wedding 12"),
    ):
        _deliver(site, identifier, label=label)
    assert _handover(site, "labelled").destination_path == str(site.team / "Wedding 12")
    assert _handover(site, "unsafe").destination_path == str(site.team / "unsafe")
    assert _handover(site, "dotted").destination_path == str(site.team / "dotted")
    assert _handover(site, "second").destination_path == str(site.team / "Wedding 12 (second)")
    (site.team / "Wedding 12 (third)").write_bytes(b"theirs")
    held = _handover(site, "third")
    assert held.reasons == ("handover-destination:taken",)
    assert "handover_attempted" not in _actions(site, "third")
    assert (site.held / "third" / "data" / "clip.mov").exists()
    assert (site.team / "Wedding 12 (third)").read_bytes() == b"theirs"
    assert sorted(os.listdir(site.team)) == [
        "Wedding 12",
        "Wedding 12 (second)",
        "Wedding 12 (third)",
        "dotted",
        "unsafe",
    ]


@pytest.mark.parametrize("name", ["EACCES", "EBUSY", "EPERM", "EINVAL", "EXDEV", "ENOSYS"])
def test_rename_errors_hold(site: Site, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """H10: a refused rename is a hold naming its errno; nothing is worked around."""
    _deliver(site)

    def refused(source: Path, destination: Path) -> None:
        raise OSError(getattr(errno, name), "simulated")

    monkeypatch.setattr(handover_fs, "rename_noreplace", refused)
    result = _handover(site)
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert not (site.team / "delivery").exists()
    assert result.reasons == (f"handover-rename:{name}",)
    assert _state(site) == RetentionState.RELEASED
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]


def test_transient_rename_error_is_no_verdict(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H10: a transient errno writes no hold."""
    _deliver(site)

    def timed_out(source: Path, destination: Path) -> None:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(handover_fs, "rename_noreplace", timed_out)
    result = _handover(site)
    assert "staging_purge_held" not in _actions(site), "writes no hold"
    assert result == HandoverResult("delivery", False, None, "share-transient")
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED


def test_receipt(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H11: the version-1 receipt, bound to each file's lowest covering copy."""
    captured: dict[int, str] = {}

    def capture(_session: Session, **kwargs: Any) -> None:
        captured.update({item.ingest_item_id: item.stored_archive_path for item in kwargs["items"]})

    monkeypatch.setattr(archive_enqueue, "scan_enqueue_batch", capture)
    with Session(site.engine) as session:
        # Pool b first: a file covered in both pools has its lower copy id there.
        b, a = _pool(session, "b"), _pool(session, "a")
        intake, plain = _seed(session, site.held, "delivery")
        intake.handover_team_root = str(site.team)
        payload_root = str(site.held / "delivery" / "data")
        plain.item_metadata = {**plain.item_metadata, "payload_root": payload_root}
        stored = _add_original(
            session,
            site,
            intake,
            "received.mov",
            {"payload_root": payload_root, "stored_member_path": "kept/stored.mov"},
        )
        derived = _add_original(session, site, intake, "preview.jpg", {})
        session.add(
            AssetDerivation(derived_item_id=derived.id, source_item_id=plain.id, kind="preview")
        )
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
        session.flush()
        archive_enqueue.enqueue_intake_batch(session, intake_id="delivery")
        low = _cover(session, plain, b, suffix="b")
        high = _cover(session, plain, a, suffix="a")
        low.native_locator = {**low.native_locator, "tape_uuid": "TAPE-B"}
        name = "delivery/kept/stored.mov"
        stored_b = _cover(session, stored, b, suffix="b", name=name)
        _cover(session, stored, a, suffix="a", name=name)
        _cover(session, derived, a, suffix="a")
        _release(session, intake)
        session.commit()
        expected = [
            {
                "as_received_path": "clip.mov",
                "member_name": captured[plain.id],
                "sha256": plain.logical_asset_hash.hex(),
                "size_bytes": plain.size_bytes,
                "bundle_id": low.bundle_id,
                "copy_id": low.id,
                "tape_uuid": "TAPE-B",
            },
            {
                "as_received_path": "received.mov",
                "member_name": captured[stored.id],
                "sha256": stored.logical_asset_hash.hex(),
                "size_bytes": stored.size_bytes,
                "bundle_id": stored_b.bundle_id,
                "copy_id": stored_b.id,
                "tape_uuid": None,
            },
        ]
        assert low.id < high.id
        assert captured[stored.id] == "delivery/kept/stored.mov"
    staging_root = site.held / "delivery"
    (staging_root / "handed-over.json.tmp").write_bytes(b"{half a receipt")
    (staging_root / "handed-over.json").write_bytes(b"an older receipt, not JSON")
    result = _handover(site)
    assert result.handed_over
    receipt = _receipt(site)
    assert receipt["files"][0]["copy_id"] == expected[0]["copy_id"], "lowest covering copy id"
    assert list(receipt) == ["version", "intake_id", "handed_over_at", "destination_path", "files"]
    assert receipt["files"] == expected
    assert [list(entry) for entry in receipt["files"]] == [list(expected[0])] * 2
    assert receipt["version"] == 1
    assert receipt["intake_id"] == "delivery"
    assert receipt["destination_path"] == str(site.team / "delivery") == result.destination_path
    assert not (staging_root / "handed-over.json.tmp").exists()
    with Session(site.engine) as session:
        completion = session.scalars(
            select(RetentionEvent).where(RetentionEvent.action == "staging_handed_over")
        ).one()
        at = completion.at if completion.at.tzinfo else completion.at.replace(tzinfo=dt.UTC)
    handed_over_at = dt.datetime.fromisoformat(receipt["handed_over_at"])
    assert handed_over_at.utcoffset() == dt.timedelta(0)
    assert handed_over_at == at


def _three_copies(site: Site) -> list[int]:
    """One delivery whose one file has three covering copies of one bundle in one pool."""
    with Session(site.engine) as session:
        pool = _pool(session, "a")
        intake, item = _seed(session, site.held, "delivery")
        intake.handover_team_root = str(site.team)
        first = _cover(session, item, pool)
        ids = [first.id, _extra_copy(session, item, first).id, _extra_copy(session, item, first).id]
        _release(session, intake)
        session.commit()
    assert ids == sorted(ids)
    return ids


def test_receipt_is_bound_to_the_gate_under_the_lock(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H11b: a named copy that stops covering after preparation is never published."""
    ids = _three_copies(site)
    calls = _before_lock(monkeypatch, {2: lambda: _suspect(site, ids[0])})
    result = _handover(site)
    assert result.handed_over
    assert [entry["copy_id"] for entry in _receipt(site)["files"]] == [ids[1]], (
        "the published receipt names a covering copy, not the SUSPECT one"
    )
    assert calls == [1, 2, 3], "prepared again once"


def test_a_second_stale_receipt_holds(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H11b: the receipt is prepared again once; a second mismatch holds."""
    ids = _three_copies(site)
    writers = {2: lambda: _suspect(site, ids[0]), 3: lambda: _suspect(site, ids[1])}
    calls = _before_lock(monkeypatch, writers)
    result = _handover(site)
    assert (site.held / "delivery" / "data" / "clip.mov").exists(), "nothing moved"
    assert not (site.team / "delivery").exists()
    assert result.reasons == ("handover-receipt:stale",)
    assert calls == [1, 2, 3]
    assert _state(site) == RetentionState.RELEASED
    assert not (site.held / "delivery" / "handed-over.json").exists()
    # The third copy still covers: the next pass hands the delivery over.
    writers.clear()
    assert _handover(site).handed_over
    assert [entry["copy_id"] for entry in _receipt(site)["files"]] == [ids[2]]


def test_an_original_that_becomes_derived_is_prepared_again(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H11b: the count of originals binds the receipt as the copies do."""
    with Session(site.engine) as session:
        pool = _pool(session, "a")
        intake, first = _seed(session, site.held, "delivery")
        intake.handover_team_root = str(site.team)
        second = _add_original(session, site, intake, "second.mov", {})
        _cover(session, first, pool)
        _cover(session, second, pool)
        _release(session, intake)
        session.commit()
        first_id, second_id = first.id, second.id

    def derive() -> None:
        with Session(site.engine) as other:
            other.add(
                AssetDerivation(derived_item_id=second_id, source_item_id=first_id, kind="preview")
            )
            other.commit()

    calls = _before_lock(monkeypatch, {2: derive})
    result = _handover(site)
    assert result.handed_over
    assert [entry["as_received_path"] for entry in _receipt(site)["files"]] == ["clip.mov"]
    assert calls == [1, 2, 3]


def test_witness_age_is_checked_in_the_lock(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H14: stale answers are refreshed once, outside any transaction."""
    _deliver(site)
    # Fresh at the reservation, stale under the first lock, fresh after the refresh.
    stale = iter([False, True, False])
    monkeypatch.setattr(retention, "_witness_answers_stale", lambda answers: next(stale))
    refreshed: list[bool] = []
    real = retention._execute_witness_requests
    sessions: list[Session] = []

    def execute(requests: Any) -> Any:
        refreshed.append(sessions[0].in_transaction())
        return real(requests)

    monkeypatch.setattr(retention, "_execute_witness_requests", execute)
    with session_scope(site.engine) as session:
        sessions.append(session)
        result = retention.handover_staging(session, "delivery", actor="ops")
    assert result.handed_over
    # The pre-pass collects inside the caller's read transaction; the refresh does not.
    assert refreshed[-1] is False
    assert len(refreshed) == 2


def test_a_second_staleness_holds(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H14: answers that are stale again after the one refresh move nothing."""
    _deliver(site)
    monkeypatch.setattr(retention, "WITNESS_MAX_AGE", dt.timedelta(0))
    result = _handover(site)
    assert (site.held / "delivery" / "data" / "clip.mov").exists(), "moves nothing"
    assert not (site.team / "delivery").exists()
    assert result.reasons == ("rem-unconfirmed",)
    assert _state(site) == RetentionState.RELEASED
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]


@pytest.fixture
def cifs_site(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, catalog_template: Path
) -> Iterator[Site]:
    """H18's opt-in arm: a real SMB mount, kind ``cifs``, nothing replaced."""
    configured = os.environ.get("SUTRA_C3A2_CIFS_ROOT")
    if not configured or not Path(configured).is_dir():
        pytest.skip("SUTRA_C3A2_CIFS_ROOT does not name a directory on a CIFS mount")
    identity = handover_fs.share_identity(configured)
    if identity.magic not in handover_fs.CIFS_MAGICS:
        pytest.skip(f"SUTRA_C3A2_CIFS_ROOT is on a file system of type {identity.magic:#x}")
    root = Path(configured) / f"c3a2-{os.getpid()}-{tmp_path.name}"
    held, team, sentinel = root / "held", root / "team", root / "sentinel"
    held.mkdir(parents=True)
    team.mkdir()
    sentinel.write_bytes(b"share")
    monkeypatch.delenv("SUTRA_SHARE_KIND", raising=False)
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(sentinel)]))
    monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(held))
    _witnesses(monkeypatch)
    engine = _catalog(catalog_template, tmp_path)
    yield Site(engine, held, team, sentinel)
    engine.dispose()
    shutil.rmtree(root, ignore_errors=True)


def test_first_move_on_a_cifs_mount(cifs_site: Site) -> None:
    """H18: H1 on the real share, with the real ``share_identity``."""
    _check_first_move(cifs_site)


def test_no_replace_on_a_cifs_mount(cifs_site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H18: H4 on the real share, with the real ``share_identity``."""
    _check_no_replace(cifs_site, monkeypatch)


def _attempted(site: Site, monkeypatch: pytest.MonkeyPatch, identifier: str = "delivery") -> int:
    """Record an attempt and leave the source in place: the rename fails once."""
    real = handover_fs.rename_noreplace

    def failing(source: Path, destination: Path) -> None:
        raise OSError(errno.EIO, "simulated share fault")

    monkeypatch.setattr(handover_fs, "rename_noreplace", failing)
    assert _handover(site, identifier).reason == "share-transient"
    monkeypatch.setattr(handover_fs, "rename_noreplace", real)
    assert _actions(site, identifier) == ["handover_attempted"]
    return (site.held / identifier / "data").stat().st_ino


def _renames(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    real = handover_fs.rename_noreplace
    calls: list[tuple[str, str]] = []

    def recording(source: Path, destination: Path) -> None:
        calls.append((str(source), str(destination)))
        real(source, destination)

    monkeypatch.setattr(handover_fs, "rename_noreplace", recording)
    return calls


def _hold(site: Site, identifier: str = "delivery", skipped: int = 7) -> None:
    with Session(site.engine) as other:
        row = other.get(Intake, identifier)
        assert row is not None
        row.skipped_count = skipped
        other.commit()


def test_recovery_retries_the_recorded_destination(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8: the source with its recorded inode and no destination is renamed again."""
    _deliver(site, label="Wedding 12")
    inode = _attempted(site, monkeypatch)
    # A label changed after the attempt chooses nothing: the recorded D stands.
    with Session(site.engine) as other:
        row = other.get(Intake, "delivery")
        assert row is not None
        row.label = "Another name"
        other.commit()
    result = _handover(site)
    destination = site.team / "Wedding 12"
    assert result == HandoverResult("delivery", True, str(destination), "handed-over")
    assert destination.stat().st_ino == inode
    assert os.listdir(site.team) == ["Wedding 12"]
    assert _events(site)[-1][1]["outcome"] == "moved"


def test_recovery_completes_a_move_already_made(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8: the source is absent when the pass starts; the attempt's values are read."""
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source, destination = site.held / "delivery" / "data", site.team / "delivery"
    os.rename(source, destination)
    renames = _renames(monkeypatch)
    _hold(site)
    held = _handover(site)
    # Completion permits wiping the disk, so it needs the gate to pass.
    assert held.reasons == ("skipped-entries:7",)
    assert _state(site) == RetentionState.RELEASED
    _hold(site, skipped=0)
    result = _handover(site)
    assert renames == [], "S is not touched"
    assert result == HandoverResult("delivery", True, str(destination), "recovered")
    assert destination.stat().st_ino == inode
    assert not source.exists()
    assert _state(site) == RetentionState.HANDED_OVER
    assert _events(site)[-1] == (
        "staging_handed_over",
        {"source_path": str(source), "destination_path": str(destination), "outcome": "recovered"},
    )
    assert _receipt(site)["destination_path"] == str(destination)


@pytest.mark.parametrize("occupant", ["directory", "file"])
def test_recovery_holds_on_a_taken_destination(
    site: Site, monkeypatch: pytest.MonkeyPatch, occupant: str
) -> None:
    """H8: with the source intact nothing is ambiguous, whatever sits at D."""
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    destination = site.team / "delivery"
    if occupant == "directory":
        destination.mkdir()
    else:
        destination.write_bytes(b"theirs")
    renames = _renames(monkeypatch)
    result = _handover(site)
    assert (site.held / "delivery" / "data").stat().st_ino == inode, "S intact"
    assert renames == []
    assert result.reasons == ("handover-destination:taken",)
    assert _state(site) == RetentionState.RELEASED
    assert (
        destination.is_dir() if occupant == "directory" else destination.read_bytes() == b"theirs"
    )


def _replace_source(site: Site) -> None:
    source = site.held / "delivery" / "data"
    os.rename(source, site.held.parent / "the-original-data")
    source.mkdir()
    (source / "other.mov").write_bytes(b"another directory")


def _remove_source(site: Site) -> None:
    os.rename(site.held / "delivery" / "data", site.held.parent / "the-original-data")


def _foreign_destination(site: Site) -> None:
    _remove_source(site)
    (site.team / "delivery").mkdir()


def _file_source(site: Site) -> None:
    _remove_source(site)
    (site.held / "delivery" / "data").write_bytes(b"a file where the folder was")


_UNRESOLVED: list[tuple[str, Callable[[Site], None]]] = [
    ("S replaced by another directory", _replace_source),
    ("S and D absent", _remove_source),
    ("D with another inode and S absent", _foreign_destination),
    ("S present but not a directory", _file_source),
]


@pytest.mark.parametrize("held_by_the_gate", [False, True])
@pytest.mark.parametrize(("case", "change"), _UNRESOLVED, ids=[c[0] for c in _UNRESOLVED])
def test_recovery_records_an_unresolved_move(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    change: Callable[[Site], None],
    held_by_the_gate: bool,
) -> None:
    """H8: existence alone never proves identity; the gate is not consulted."""
    _deliver(site)
    _attempted(site, monkeypatch)
    change(site)
    if held_by_the_gate:
        _hold(site)
    renames = _renames(monkeypatch)
    before = sorted(os.listdir(site.team))
    result = _handover(site)
    assert renames == [], "never renamed"
    assert sorted(os.listdir(site.team)) == before
    assert result == HandoverResult("delivery", False, None, "unresolved"), case
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    paths = {
        "source_path": str(site.held / "delivery" / "data"),
        "destination_path": str(site.team / "delivery"),
    }
    assert _events(site)[-1] == ("handover_unresolved", paths)
    # No later pass touches an unresolved intake.
    count = _event_count(site)
    assert _handover(site).reason == "state=handover_unresolved"
    assert renames == []
    assert _event_count(site) == count


def test_a_move_that_becomes_unresolved_inside_the_lock(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8: the lock that renames classifies again from fresh ``lstat``s."""
    _deliver(site)
    _attempted(site, monkeypatch)
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: lambda: _replace_source(site)})
    result = _handover(site)
    assert renames == [], "never renamed"
    assert result.reason == "unresolved"
    assert calls == [1, 2]
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert _actions(site) == ["handover_attempted", "handover_unresolved"]


def _resolve(site: Site, identifier: str = "delivery", reason: str = "moved by hand") -> Any:
    with session_scope(site.engine) as session:
        return retention.resolve_handover(session, identifier, actor="ops", reason=reason)


def test_resolve_completes_an_unresolved_move(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H9: the gate must pass; then the receipt, both events and ``handed_over``."""
    _deliver(site)
    _attempted(site, monkeypatch)
    _remove_source(site)
    assert _handover(site).reason == "unresolved"
    renames = _renames(monkeypatch)
    _hold(site)
    count = _event_count(site)
    refused: retention.RetentionError | None = None
    try:
        _resolve(site)
    except retention.RetentionError as exc:
        refused = exc
    assert refused is not None, "refused while the gate holds"
    assert "skipped-entries:7" in str(refused)
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert _event_count(site) == count
    assert not (site.held / "delivery" / "handed-over.json").exists()
    _hold(site, skipped=0)
    for blank in ("", " \t"):
        with pytest.raises(ValueError, match="non-blank"):
            _resolve(site, reason=blank)
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.held / "absent")]))
    with pytest.raises(retention.RetentionError, match="share-unavailable"):
        _resolve(site)
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.sentinel)]))
    assert _event_count(site) == count
    before = sorted(os.listdir(site.team))
    result = _resolve(site)
    destination = site.team / "delivery"
    assert result == HandoverResult("delivery", True, str(destination), "handed-over")
    assert _state(site) == RetentionState.HANDED_OVER
    paths = {
        "source_path": str(site.held / "delivery" / "data"),
        "destination_path": str(destination),
    }
    assert _events(site)[-2:] == [
        ("handover_resolved", {"resolution": "moved-by-team", "reason": "moved by hand"}),
        ("staging_handed_over", {**paths, "outcome": "moved-by-team"}),
    ]
    receipt = _receipt(site)
    assert receipt["destination_path"] == str(destination)
    assert [entry["as_received_path"] for entry in receipt["files"]] == ["clip.mov"]
    assert renames == [], "resolve calls no rename"
    assert sorted(os.listdir(site.team)) == before, "resolve creates no directory"
    with pytest.raises(retention.RetentionError, match="state=handed_over"):
        _resolve(site)


def test_resolve_refuses_other_states_and_a_missing_attempt(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H9: only an unresolved intake with a recorded attempt; nothing is written."""
    _deliver(site)
    _deliver(site, "no-attempt")
    with Session(site.engine) as session:
        row = session.get(Intake, "no-attempt")
        assert row is not None
        row.retention_state = RetentionState.HANDOVER_UNRESOLVED
        session.commit()
    count = _event_count(site)
    with pytest.raises(retention.RetentionError, match="state=released"):
        _resolve(site)
    with pytest.raises(retention.RetentionError, match="no recorded hand-over attempt"):
        _resolve(site, "no-attempt")
    assert _event_count(site) == count
    assert _state(site, "no-attempt") == RetentionState.HANDOVER_UNRESOLVED
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
