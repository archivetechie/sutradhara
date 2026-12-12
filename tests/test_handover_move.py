"""The hand-over: the move of a verified delivery to the team's folder.

Every test runs on the local file system with ``SUTRA_SHARE_KIND=local`` and
replaces nothing unless it says so: the real ``share_mount``, the real
``rename_noreplace``, every real ``fsync`` and the real probe.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import shutil
import stat
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue, handover_fs, retention
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetDerivation,
    AssetLocator,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine, session_scope
from sutradhara.catalog.types import CopyHealth, CopySource, RetentionState
from sutradhara.cli.main import cli
from sutradhara.occurrence import obligated_member_name
from sutradhara.retention import HandoverResult
from tests.test_handover_gate import DAY, _cover, _seed, _witnesses
from tests.test_retention import _add_cloud_copy, _add_pool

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
    _default_date_settings(monkeypatch)
    if handover_fs.share_mount(tmp_path).magic not in handover_fs.LOCAL_MAGICS:
        print("tmp_path is neither xfs nor ext4: share_mount reports ext4 for these tests")
        _replace_identity(monkeypatch, magic=0xEF53)
    _witnesses(monkeypatch)
    engine = _catalog(catalog_template, tmp_path)
    yield Site(engine, held, team, sentinel)
    engine.dispose()


def _default_date_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """The zone and the date format at their defaults, and no incoming root, whatever the host sets."""
    for name in ("SUTRA_WINDOW_TIMEZONE", "SUTRA_HANDOVER_DATE_FORMAT", "SUTRA_INCOMING_ROOT"):
        monkeypatch.delenv(name, raising=False)


def _replace_identity(
    monkeypatch: pytest.MonkeyPatch,
    *,
    magic: int | None = None,
    server_inodes: bool | None = None,
    device: Callable[[Path, int], int] | None = None,
) -> None:
    real = handover_fs.share_mount

    def mount(path: Path | str) -> handover_fs.ShareMount:
        found = real(path)
        return handover_fs.ShareMount(
            found.magic if magic is None else magic,
            found.device if device is None else device(Path(path), found.device),
        )

    monkeypatch.setattr(handover_fs, "share_mount", mount)
    if server_inodes is not None:
        monkeypatch.setattr(
            handover_fs,
            "_mount_options",
            lambda path: frozenset({"serverino" if server_inodes else "noserverino"}),
        )


def _cifs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Simulate server numbers independent of the client inode and mount options."""
    monkeypatch.delenv("SUTRA_SHARE_KIND")
    _replace_identity(monkeypatch, magic=CIFS_MAGIC, server_inodes=True)
    monkeypatch.setattr(handover_fs, "_fstatfs_magic", lambda fd: CIFS_MAGIC)

    def server(
        path: Path, kind: str, expected_device: int, *, share_root_fd: int | None = None
    ) -> handover_fs.FolderIdentity | None:
        assert kind == "cifs"
        assert share_root_fd is not None
        found = os.lstat(path)
        if not stat.S_ISDIR(found.st_mode):
            return None
        assert found.st_dev == expected_device
        return handover_fs.FolderIdentity(found.st_ino ^ (1 << 63), 2**63 + 42)

    monkeypatch.setattr(handover_fs, "folder_identity", server)


def _folder_pair(path: Path) -> handover_fs.FolderIdentity:
    if handover_fs.storage_kind() == "local":
        return handover_fs.FolderIdentity(path.stat().st_ino, None)
    root = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        pair = handover_fs.folder_identity(path, "cifs", os.fstat(root).st_dev, share_root_fd=root)
        assert pair is not None
        assert pair.created is not None
        return pair
    finally:
        os.close(root)


def _pair_from_event(site: Site) -> handover_fs.FolderIdentity:
    action, detail = _events(site)[0]
    assert action == "handover_attempted"
    return handover_fs.FolderIdentity(detail["source_inode"], detail["source_created"])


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
    released: bool = True,
) -> None:
    """One obligated delivery of one original, covered in every pool, released."""
    with Session(site.engine) as session:
        rows = [_pool(session, pool_id) for pool_id in pools]
        intake, item = _seed(session, site.held, identifier)
        intake.handover_team_root = str(site.team)
        intake.label = label
        for pool in rows:
            _cover(session, item, pool, suffix=pool.id)
        if released:
            _release(session, intake)
        session.commit()


def _run_cli(site: Site, monkeypatch: pytest.MonkeyPatch, *args: str) -> Any:
    import sutradhara.cli.retention as retention_cli

    monkeypatch.setattr(retention_cli, "make_engine", lambda: site.engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    return CliRunner().invoke(cli, ["retention", *args])


def _batch_events(site: Site) -> list[tuple[str, dict[str, Any]]]:
    with Session(site.engine) as session:
        return [
            (event.action, dict(event.detail or {}))
            for event in session.scalars(
                select(RetentionEvent)
                .where(RetentionEvent.subject_type == "batch")
                .order_by(RetentionEvent.event_id)
            )
        ]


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
            member_path=obligated_member_name(item.intake_id, item.as_received_path),
            representation="raw-bytes",
        )
    )
    session.flush()
    return copy


def _cache_path(site: Site, name: str) -> Path:
    """Keep generated files outside the held delivery."""
    cache = site.held.parent / "cache"
    cache.mkdir(exist_ok=True)
    return cache / name


def _add_original(
    session: Session,
    site: Site,
    intake: Intake,
    name: str,
    metadata: dict[str, Any],
    *,
    cached: bool = False,
) -> IngestItem:
    if cached:
        source = _cache_path(site, name)
    else:
        source = site.held / intake.intake_id / "data" / metadata.get("stored_member_path", name)
        source.parent.mkdir(parents=True, exist_ok=True)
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
    _check_first_move(site, monkeypatch)


def _check_first_move(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site, label="Wedding 12")
    staging_root = site.held / "delivery"
    pair = _folder_pair(staging_root / "data")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert not (staging_root / "data").exists(), "S is gone"
    destination = site.team / DAY / "Wedding 12"
    assert _folder_pair(destination) == pair
    assert (destination / "clip.mov").read_bytes() == b"delivery"
    assert sorted(os.listdir(staging_root)) == [
        "handed-over.json",
        "intake.json",
        "manifest-sha256.txt",
    ]
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [f"delivery: handed over to {destination}"]
    assert _state(site) == RetentionState.HANDED_OVER
    assert _batch_events(site) == [
        (
            "batch_invoked",
            {
                "action": "handover",
                "limit": 50,
                "candidate_count": 1,
                "dry_run": False,
                "refused": False,
            },
        )
    ]
    events = _events(site)
    assert [action for action, _ in events] == ["handover_attempted", "staging_handed_over"]
    paths = {"source_path": str(staging_root / "data"), "destination_path": str(destination)}
    assert events[0][1] == {**paths, "source_inode": pair.inode, "source_created": pair.created}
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
    assert not (site.team / DAY / "delivery").exists()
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
    assert (site.team / DAY / "delivery" / "clip.mov").exists(), "data at D"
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
    assert completed == HandoverResult(
        "delivery", True, str(site.team / DAY / "delivery"), "recovered"
    )
    assert _state(site) == RetentionState.HANDED_OVER
    assert _events(site)[-1][0] == "staging_handed_over"
    assert _events(site)[-1][1]["outcome"] == "recovered"
    assert _receipt(site)["destination_path"] == str(site.team / DAY / "delivery")
    assert _actions(site).count("handover_attempted") == 1


def test_no_replace(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H4: a destination that appears at the last moment is never replaced."""
    _check_no_replace(site, monkeypatch)


def _check_no_replace(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site)
    source = site.held / "delivery" / "data"
    foreign = site.team / DAY / "delivery"
    pair = _folder_pair(source)
    real = handover_fs.rename_noreplace

    def racing(old: Path, new: Path) -> None:
        Path(new).mkdir()
        real(old, new)

    monkeypatch.setattr(handover_fs, "rename_noreplace", racing)
    result = _handover(site)
    assert source.is_dir(), "S intact"
    assert _folder_pair(source) == pair
    assert _pair_from_event(site) == pair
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
        prepared.append(len(list(staging_root.glob("handed-over.json.*.tmp"))) == 1)
        with Session(site.engine) as other:
            row = other.get(Intake, "delivery")
            assert row is not None
            row.skipped_count = 7
            other.commit()

    calls = _before_lock(monkeypatch, {2: second_writer})
    result = _handover(site)
    assert (staging_root / "data" / "clip.mov").exists(), "no rename"
    assert not (site.team / DAY / "delivery").exists(), "no rename"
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
        "moves",
    ),
    ("local with the sentinel elsewhere", "local", {"device": lambda _p, d: d + 1}, "sentinel"),
]
_SHARE_HOLDS = {
    "wrong": "handover-share:wrong-filesystem",
    "different": "handover-share:different-filesystems",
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
    """H6: the numbering option alone permits hand-over. Other refusals stand."""
    if kind == "cifs":
        _cifs(monkeypatch)
    _replace_identity(monkeypatch, **identity)
    _deliver(site)
    result = _handover(site)
    if hold == "moves":
        assert result.handed_over
        assert _state(site) == RetentionState.HANDED_OVER
        assert not (site.held / "delivery" / "data").exists()
        assert (site.team / DAY / "delivery" / "clip.mov").read_bytes() == b"delivery"
        assert _pair_from_event(site) == _folder_pair(site.team / DAY / "delivery")
        return
    assert "handover_attempted" not in _actions(site), "writes no attempt"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert not (site.team / DAY / "delivery").exists()
    assert result.reasons == (_SHARE_HOLDS[hold],), case
    assert _actions(site) == ["staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED


def test_local_kind_needs_no_server_inodes(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6: a local file system's inode numbers are its own."""
    _replace_identity(monkeypatch, server_inodes=False)
    _deliver(site)
    result = _handover(site)
    assert result.handed_over, "kind local with server_inodes=False moves"
    assert (site.team / DAY / "delivery" / "clip.mov").exists()


def test_no_sentinel_means_no_handover(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6: an unprobed share is never acted on, and nothing is written."""
    _deliver(site)
    before = _event_count(site)
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS")
    assert _handover(site) == HandoverResult("delivery", False, None, "share-unavailable")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.held / "absent")]))
    assert _handover(site) == HandoverResult("delivery", False, None, "share-unavailable")
    unavailable = _run_cli(site, monkeypatch, "handover", "run")
    assert unavailable.exit_code == 0, unavailable.output
    assert unavailable.output.splitlines() == ["share unavailable: no hand-over this pass"]
    assert _event_count(site) == before
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.sentinel)]))
    monkeypatch.setenv("SUTRA_SHARE_KIND", "smb")
    with pytest.raises(ValueError, match="SUTRA_SHARE_KIND must be 'cifs' or 'local'"):
        _handover(site)
    wrong = _run_cli(site, monkeypatch, "handover", "run")
    assert wrong.exit_code == 1, wrong.output
    assert "SUTRA_SHARE_KIND must be 'cifs' or 'local'" in wrong.output
    assert _event_count(site) == before
    assert (site.held / "delivery" / "data" / "clip.mov").exists()


def test_path_errors_are_holds(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H6b: a bad path holds its own delivery and never ends the pass as a failure."""
    roots = {
        "t-missing": site.team.parent / "absent",
        "t-file": site.team.parent / "a-file",
        "t-linked": site.team.parent / "link",
        "t-under-a-file": site.team.parent / "a-file" / "team",
    }
    for identifier in (*roots, "no-folder", "fine"):
        _deliver(site, identifier)
    (site.team.parent / "a-file").write_bytes(b"not a directory")
    (site.team.parent / "link").symlink_to(site.team)
    with Session(site.engine) as session:
        for identifier, root in roots.items():
            row = session.get(Intake, identifier)
            assert row is not None
            row.handover_team_root = str(root)
        session.commit()
    (site.held / "no-folder").rename(site.held.parent / "taken-away")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert sorted(result.output.splitlines()) == sorted(
        [
            *[f"{identifier}: held: handover-destination:team-root" for identifier in roots],
            "no-folder: held: staging-path:ENOENT",
            f"fine: handed over to {site.team / DAY / 'fine'}",
        ]
    )
    assert (site.team / DAY / "fine" / "clip.mov").exists()
    for identifier in roots:
        assert (site.held / identifier / "data" / "clip.mov").exists()
        assert _actions(site, identifier) == ["staging_purge_held"]
    # A second pass is quiet about the same holds and still exits 0.
    count = _event_count(site)
    again = _run_cli(site, monkeypatch, "handover", "run")
    assert again.exit_code == 0, again.output
    assert _event_count(site) == count


def test_a_sentinel_that_cannot_be_read_does_not_count(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T6: the search for a sentinel on the device goes on past a missing one.

    The probe refuses a missing sentinel, so each pass is told the share was probed
    (``_share_probed=True``, as the batch tells it); nothing is replaced.
    """
    _deliver(site)
    _deliver(site, "second")
    missing = str(site.held / "absent")
    # The missing one first: the search returns at the first sentinel on the device.
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([missing, str(site.sentinel)]))
    result = _handover(site, _share_probed=True)
    assert result.handed_over, "hands the delivery over"
    assert (site.team / DAY / "delivery" / "clip.mov").exists()
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([missing]))
    held = _handover(site, "second", _share_probed=True)
    assert held.reasons == ("handover-share:no-sentinel-on-this-share",)
    assert _actions(site, "second") == ["staging_purge_held"], "records no attempt"
    assert (site.held / "second" / "data" / "clip.mov").exists()
    assert _state(site, "second") == RetentionState.RELEASED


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
    assert _handover(site, "labelled").destination_path == str(site.team / DAY / "Wedding 12")
    assert _handover(site, "unsafe").destination_path == str(site.team / DAY / "unsafe")
    assert _handover(site, "dotted").destination_path == str(site.team / DAY / "dotted")
    assert _handover(site, "second").destination_path == str(
        site.team / DAY / "Wedding 12 (second)"
    )
    (site.team / DAY).mkdir(exist_ok=True)
    (site.team / DAY / "Wedding 12 (third)").write_bytes(b"theirs")
    held = _handover(site, "third")
    assert held.reasons == ("handover-destination:taken",)
    assert "handover_attempted" not in _actions(site, "third")
    assert (site.held / "third" / "data" / "clip.mov").exists()
    assert (site.team / DAY / "Wedding 12 (third)").read_bytes() == b"theirs"
    assert sorted(os.listdir(site.team / DAY)) == [
        "Wedding 12",
        "Wedding 12 (second)",
        "Wedding 12 (third)",
        "dotted",
        "unsafe",
    ]


def test_the_second_name_must_be_safe_too(site: Site) -> None:
    """D-C3a2-2: a taken name whose second choice the server would not store holds."""
    label = "L" * 195
    _deliver(site, "long-label", label=label)
    (site.team / DAY).mkdir(exist_ok=True)
    (site.team / DAY / label).mkdir()
    assert handover_fs.safe_component(label)
    assert not handover_fs.safe_component(f"{label} (long-label)")
    result = _handover(site, "long-label")
    assert "handover_attempted" not in _actions(site, "long-label"), "no attempt row"
    assert (site.held / "long-label" / "data" / "clip.mov").exists(), "nothing renamed"
    assert os.listdir(site.team / DAY) == [label]
    assert os.listdir(site.team / DAY / label) == []
    assert result.reasons == ("handover-destination:taken",)
    assert _state(site, "long-label") == RetentionState.RELEASED


@pytest.mark.parametrize("name", ["EACCES", "EBUSY", "EPERM", "EINVAL", "EXDEV", "ENOSYS"])
def test_rename_errors_hold(site: Site, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """H10: a refused rename is a hold naming its errno; nothing is worked around."""
    _deliver(site)

    def refused(source: Path, destination: Path) -> None:
        raise OSError(getattr(errno, name), "simulated")

    monkeypatch.setattr(handover_fs, "rename_noreplace", refused)
    result = _handover(site)
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert not (site.team / DAY / "delivery").exists()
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
        derived = _add_original(session, site, intake, "preview.jpg", {}, cached=True)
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
        name = "delivery/data/kept/stored.mov"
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
        assert captured[stored.id] == "delivery/data/kept/stored.mov"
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
    assert (
        receipt["destination_path"] == str(site.team / DAY / "delivery") == result.destination_path
    )
    assert not list(staging_root.glob("handed-over.json.*.tmp"))
    assert (staging_root / "handed-over.json.tmp").read_bytes() == b"{half a receipt"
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
    assert not (site.team / DAY / "delivery").exists()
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
            item = other.get(IngestItem, second_id)
            assert item is not None
            cached = Path(item.item_metadata["source_path"]).rename(_cache_path(site, "second.mov"))
            item.item_metadata = {**item.item_metadata, "source_path": str(cached)}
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
    monkeypatch.setattr(
        retention, "_witness_answers_stale", lambda answers, *, now=None: next(stale)
    )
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
    assert not (site.team / DAY / "delivery").exists()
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
    identity = handover_fs.share_mount(configured)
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
    _default_date_settings(monkeypatch)
    _witnesses(monkeypatch)
    engine = _catalog(catalog_template, tmp_path)
    yield Site(engine, held, team, sentinel)
    engine.dispose()
    shutil.rmtree(root, ignore_errors=True)


def test_first_move_on_a_cifs_mount(cifs_site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H18: H1 on the real share, with the real ``share_mount``."""
    _check_first_move(cifs_site, monkeypatch)


def test_no_replace_on_a_cifs_mount(cifs_site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H18: H4 on the real share, with the real ``share_mount``."""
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
    destination = site.team / DAY / "Wedding 12"
    assert result == HandoverResult("delivery", True, str(destination), "handed-over")
    assert destination.stat().st_ino == inode
    assert os.listdir(site.team / DAY) == ["Wedding 12"]
    assert _events(site)[-1][1]["outcome"] == "moved"


def test_recovery_completes_a_move_already_made(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H8: the source is absent when the pass starts; the attempt's values are read."""
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source, destination = site.held / "delivery" / "data", site.team / DAY / "delivery"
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
    destination = site.team / DAY / "delivery"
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
    (site.team / DAY).mkdir(exist_ok=True)
    (site.team / DAY / "delivery").mkdir()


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
        "destination_path": str(site.team / DAY / "delivery"),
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


_DRIFT = ("handover-identity:EXDEV",)


def _flipping_mount(
    monkeypatch: pytest.MonkeyPatch, site: Site, *, failing: tuple[str, int] | None = None
) -> Callable[[], None]:
    """Flip as Team's admission returns in the chosen lock. Optionally fail the reread."""
    _cifs(monkeypatch)
    serving = handover_fs.share_mount
    armed: list[bool] = []
    flipped: list[bool] = []

    def mount(path: Path | str) -> handover_fs.ShareMount:
        found = serving(path)
        if flipped:
            folder = "team" if Path(path) == site.team else "held"
            if failing is not None and failing[0] == folder:
                raise OSError(failing[1], "simulated", str(path))
        elif armed and Path(path) == site.team:
            flipped.append(True)
        return found

    monkeypatch.setattr(
        handover_fs,
        "_mount_options",
        lambda path: frozenset({"noserverino" if flipped else "serverino"}),
    )
    monkeypatch.setattr(handover_fs, "share_mount", mount)
    return lambda: armed.append(True)


def test_a_flip_under_the_locked_confirmation_records_no_unresolved_move(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T1: the replacement remains a mismatch across the flip."""
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    _attempted(site, monkeypatch)
    _replace_source(site)
    source, original = site.held / "delivery" / "data", site.held.parent / "the-original-data"
    inodes = (source.stat().st_ino, original.stat().st_ino)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert result == HandoverResult("delivery", False, None, "unresolved")
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert calls == [1], "the confirmation's lock"
    assert _actions(site) == ["handover_attempted", "handover_unresolved"]
    assert (source.stat().st_ino, original.stat().st_ino) == inodes, "both untouched"
    assert os.listdir(source) == ["other.mov"]
    assert (source / "other.mov").read_bytes() == b"another directory"
    assert (original / "clip.mov").read_bytes() == b"delivery"
    assert os.listdir(site.team) == [DAY]
    assert os.listdir(site.team / DAY) == []


def test_a_flip_in_the_lock_that_renames_renames_nothing(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T2 (i): the recorded pair still matches at retry under lock two."""
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source = site.held / "delivery" / "data"
    destination = site.team / DAY / "delivery"
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert renames == [(str(source), str(destination))]
    assert not source.exists()
    assert destination.stat().st_ino == inode
    assert (destination / "clip.mov").read_bytes() == b"delivery"
    assert os.listdir(site.team) == [DAY]
    assert os.listdir(site.team / DAY) == ["delivery"]
    assert _state(site) == RetentionState.HANDED_OVER
    assert result.reason == "handed-over"
    assert calls == [1, 2]
    assert _actions(site) == ["handover_attempted", "staging_handed_over"]


def test_a_flip_in_the_lock_that_renames_completes_nothing(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T2 (ii): a matching destination is recovered under lock two."""
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source, destination = site.held / "delivery" / "data", site.team / DAY / "delivery"
    os.rename(source, destination)
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert _state(site) == RetentionState.HANDED_OVER
    assert result.reason == "recovered"
    assert calls == [1, 2]
    assert _actions(site) == ["handover_attempted", "staging_handed_over"]
    assert renames == []
    assert destination.stat().st_ino == inode
    assert not source.exists()
    assert _receipt(site)["destination_path"] == str(destination)


def test_a_flip_inside_the_reservation_records_no_attempt(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T3: the first lock reserves the server pair even after a flip."""
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    source = site.held / "delivery" / "data"
    pair = _folder_pair(source)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert _actions(site) == ["handover_attempted", "staging_handed_over"]
    assert _pair_from_event(site) == pair
    assert not source.exists()
    assert os.listdir(site.team) == [DAY]
    assert (site.team / DAY / "delivery" / "clip.mov").read_bytes() == b"delivery"
    assert _state(site) == RetentionState.HANDED_OVER
    assert result.handed_over
    assert calls == [1, 2]
    assert _handover(site).reason == "state=handed_over"
    assert _actions(site) == ["handover_attempted", "staging_handed_over"]


@pytest.mark.parametrize("folder", ["held", "team"])
def test_a_transient_error_of_the_re_read_is_no_verdict(
    site: Site, monkeypatch: pytest.MonkeyPatch, folder: str
) -> None:
    """FR1: the re-read maps its own errors as the share check maps its identity reads.

    The flip is placed as in T3, inside ``reserve`` after its own share check; from
    then on a read of the named folder's identity times out.
    """
    arm = _flipping_mount(monkeypatch, site, failing=(folder, errno.ETIMEDOUT))
    _deliver(site)
    _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert _actions(site) == [], "writes no hold and no attempt"
    assert result == HandoverResult("delivery", False, None, "share-transient")
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED


@pytest.mark.parametrize(
    ("folder", "hold"),
    [("held", "staging-path:EACCES"), ("team", "handover-destination:team-root")],
)
def test_an_error_of_the_re_read_is_the_hold_of_its_folder(
    site: Site, monkeypatch: pytest.MonkeyPatch, folder: str, hold: str
) -> None:
    """FR1: an error that is not transient holds as the share check's own read does."""
    arm = _flipping_mount(monkeypatch, site, failing=(folder, errno.EACCES))
    _deliver(site)
    _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert result.reasons == (hold,)
    assert _actions(site) == ["staging_purge_held"], "no handover_attempted"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED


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
    resolve = ("handover", "resolve", "delivery", "--reason", "moved by hand")
    usage = _run_cli(site, monkeypatch, *resolve)
    assert usage.exit_code == 2, usage.output
    assert "--moved-by-team" in usage.output
    assert _event_count(site) == count
    result = _run_cli(site, monkeypatch, *resolve, "--moved-by-team")
    destination = site.team / DAY / "delivery"
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == ["delivery: resolved (moved-by-team)"]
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
    refused_again = _run_cli(site, monkeypatch, *resolve, "--moved-by-team")
    assert refused_again.exit_code == 1, refused_again.output
    assert "state=handed_over" in refused_again.output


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


def _bad_storage_kind(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRA_SHARE_KIND", "smb")


def _failing_prepass(monkeypatch: pytest.MonkeyPatch) -> None:
    def failing(session: Session, items: Any, answers: Any) -> Any:
        raise RuntimeError("simulated failure in the pre-pass")

    monkeypatch.setattr(retention, "_fresh_witness_answers", failing)


def _nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    return None


def _staging(session: Session) -> Any:
    return retention.handover_staging(session, "delivery", actor="ops")


def _batch(session: Session) -> Any:
    return retention.handover_staging_batch(session, actor="ops")


def _resolving(session: Session) -> Any:
    return retention.resolve_handover(session, "delivery", actor="ops", reason="moved by hand")


_RAISING: list[tuple[str, Callable[..., None], Callable[[Session], Any], type[Exception], str]] = [
    ("handover_staging, a bad storage kind", _bad_storage_kind, _staging, ValueError, "SUTRA_"),
    ("handover_staging_batch, a bad storage kind", _bad_storage_kind, _batch, ValueError, "SUTRA_"),
    ("handover_staging_batch, its pre-pass fails", _failing_prepass, _batch, RuntimeError, "simul"),
    ("resolve_handover, a released delivery", _nothing, _resolving, retention.RetentionError, "="),
]


@pytest.mark.parametrize(
    ("case", "arrange", "call", "error", "match"), _RAISING, ids=[c[0] for c in _RAISING]
)
def test_no_exception_leaves_a_transaction_open(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    arrange: Callable[..., None],
    call: Callable[[Session], Any],
    error: type[Exception],
    match: str,
) -> None:
    """FR1 T5: a batch shares one session, so each function rolls back before it raises."""
    _deliver(site)
    arrange(monkeypatch)
    with Session(site.engine) as session:
        with pytest.raises(error, match=match):
            call(session)
        assert not session.in_transaction(), case


def test_a_share_fault_ends_the_pass(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H10: a transient errno ends the batch before the next candidate."""
    _deliver(site, "first")
    _deliver(site, "second")

    def timed_out(source: Path, destination: Path) -> None:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(handover_fs, "rename_noreplace", timed_out)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert _actions(site, "second") == [], "the next candidate is not tried"
    assert _actions(site, "first") == ["handover_attempted"]
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == ["first: share fault, pass ended"]
    assert (site.held / "second" / "data" / "clip.mov").exists()


def test_the_brake(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H12: more candidates than the limit refuses the whole stage before any move."""
    _deliver(site, "first")
    _deliver(site, "second")
    refused = _run_cli(site, monkeypatch, "handover", "run", "--limit", "1")
    for identifier in ("first", "second"):
        assert (site.held / identifier / "data" / "clip.mov").exists(), "nothing moves"
        assert _actions(site, identifier) == []
    assert os.listdir(site.team) == []
    assert refused.exit_code == 2, refused.output
    assert refused.output.splitlines() == [
        "handover batch refused: 2 eligible deliveries exceed the limit 1; "
        "to proceed run: sutra retention handover run --limit 2"
    ]
    detail = {
        "action": "handover",
        "limit": 1,
        "candidate_count": 2,
        "dry_run": False,
        "refused": True,
    }
    assert _batch_events(site) == [
        ("batch_invoked", detail),
        ("batch_refused", {**detail, "reason": "batch-limit-exceeded"}),
    ]
    assert _run_cli(site, monkeypatch, "handover", "run", "--limit", "0").exit_code == 2
    moved = _run_cli(site, monkeypatch, "handover", "run", "--limit", "2")
    assert moved.exit_code == 0, moved.output
    assert moved.output.splitlines() == [
        f"first: handed over to {site.team / DAY / 'first'}",
        f"second: handed over to {site.team / DAY / 'second'}",
    ]
    assert sorted(os.listdir(site.team / DAY)) == ["first", "second"]
    assert _batch_events(site)[-1] == (
        "batch_invoked",
        {**detail, "limit": 2, "refused": False},
    )


def test_quiet_passes(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H13: a pass with nothing new to say writes no event at all."""
    empty = _run_cli(site, monkeypatch, "handover", "run")
    assert (empty.exit_code, empty.output, _event_count(site)) == (0, "", 0)
    _deliver(site)
    _hold(site)
    # Not releasable either: the release step has no candidate and stays quiet.
    _deliver(site, "waiting", released=False)
    _hold(site, "waiting", skipped=3)
    first = _run_cli(site, monkeypatch, "handover", "run")
    assert _event_count(site) == 1, "one staging_purge_held and no batch event"
    assert first.exit_code == 0, first.output
    assert first.output.splitlines() == ["delivery: held: skipped-entries:7"]
    with Session(site.engine) as session:
        held = session.scalars(select(RetentionEvent)).one()
        assert (held.action, held.operation_id, held.intake_id, held.detail) == (
            "staging_purge_held",
            "handover:delivery",
            "delivery",
            {"reasons": ["skipped-entries:7"]},
        )
    second = _run_cli(site, monkeypatch, "handover", "run")
    assert _event_count(site) == 1, "unchanged reasons write nothing"
    assert (second.exit_code, second.output) == (0, first.output)
    _hold(site, skipped=9)
    third = _run_cli(site, monkeypatch, "handover", "run")
    assert _event_count(site) == 2, "a changed reason writes one more"
    assert third.exit_code == 0, third.output
    assert _events(site)[-1] == ("staging_purge_held", {"reasons": ["skipped-entries:9"]})
    assert _batch_events(site) == []
    assert (site.held / "delivery" / "data" / "clip.mov").exists()


def test_release_and_handover_in_one_pass(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """G8: the release step, then the hand-over stage, each with its own batch event."""
    _deliver(site, released=False)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "delivery: released",
        f"delivery: handed over to {site.team / DAY / 'delivery'}",
    ]
    assert [detail["action"] for _, detail in _batch_events(site)] == ["release", "handover"]
    assert _state(site) == RetentionState.HANDED_OVER
    _deliver(site, "second", released=False)
    _deliver(site, "third", released=False)
    refused = _run_cli(site, monkeypatch, "handover", "run", "--limit", "1")
    assert refused.exit_code == 2, refused.output
    assert refused.output.splitlines() == [
        "release batch refused: 2 eligible deliveries exceed the limit 1; "
        "to proceed run: sutra retention handover run --limit 2"
    ]
    assert _state(site, "second") == RetentionState.HELD


def test_the_second_lock_of_run_retention_rederives_the_gate(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H15: a covering copy that turns between the two locks keeps the intake held."""
    for identifier in ("delivery", "cloudy"):
        _deliver(site, identifier, released=False)
    with Session(site.engine) as session:
        covering = {
            copy.bundle_id: copy.id
            for copy in session.scalars(select(Copy).where(Copy.bundle_id.like("bundle-%")))
        }
        cloud_id = _add_cloud_copy(session, "cloudy", {"key": "cloud-cloudy"}).id
        items = {item.intake_id: item.id for item in session.scalars(select(IngestItem))}
        session.commit()
    copy_of = {name: covering[f"bundle-{items[name]}-a"] for name in items}
    run = ("run", "--json", "--intake")
    real_begin_immediate = retention._begin_immediate
    calls = _before_lock(monkeypatch, {2: lambda: _suspect(site, copy_of["delivery"])})
    result = _run_cli(site, monkeypatch, *run, "delivery")
    assert result.exit_code == 2, result.output
    payload = json.loads(result.output)
    assert payload["results"][0]["released"] is False
    assert "occurrence-not-on-tape:1" in payload["results"][0]["reason"]
    assert calls == [1, 2]
    assert _state(site) == RetentionState.HELD
    assert _actions(site) == ["release_attempted"]
    # With a cloud copy deleted in that window, the deletion is recorded.
    monkeypatch.setattr(retention, "_begin_immediate", real_begin_immediate)
    _before_lock(monkeypatch, {2: lambda: _suspect(site, copy_of["cloudy"])})
    held = _run_cli(site, monkeypatch, *run, "cloudy")
    assert held.exit_code == 2, held.output
    held_result = json.loads(held.output)["results"][0]
    assert held_result["released"] is False
    assert held_result["deleted_copy_ids"] == [cloud_id]
    assert _state(site, "cloudy") == RetentionState.HELD
    assert _actions(site, "cloudy") == ["release_attempted", "cloud_blob_deleted"]
    with Session(site.engine) as session:
        cloud = session.get(Copy, cloud_id)
        assert cloud is not None
        assert cloud.deleted_at is not None
        turned = session.get(Copy, copy_of["cloudy"])
        assert turned is not None
        turned.health = CopyHealth.OK
        session.commit()
    released = _run_cli(site, monkeypatch, *run, "cloudy")
    assert released.exit_code == 0, released.output
    assert _state(site, "cloudy") == RetentionState.RELEASED
    events = _events(site, "cloudy")
    assert [action for action, _ in events] == [
        "release_attempted",
        "cloud_blob_deleted",
        "released",
    ]
    assert events[-1][1] == {"copy_ids": [cloud_id]}


def test_a_derived_item_of_another_class_does_not_hold(site: Site) -> None:
    """H20: the release fingerprint reads the classes of the originals only."""
    _deliver(site)
    with Session(site.engine) as session:
        intake = session.get(Intake, "delivery")
        assert intake is not None
        source = session.scalars(select(IngestItem)).one()
        derived = _add_original(session, site, intake, "clip.jpg", {}, cached=True)
        derived.artifactclass = "proxy"
        session.add(
            AssetDerivation(derived_item_id=derived.id, source_item_id=source.id, kind="preview")
        )
        session.commit()
    result = _handover(site)
    assert result.handed_over, "handed over"
    assert "policy-changed" not in result.reasons
    assert [entry["as_received_path"] for entry in _receipt(site)["files"]] == ["clip.mov"]


def _offsite_gate_on(site: Site) -> None:
    """Another writer turns the offsite gate of pool ``a`` on, and commits."""
    with Session(site.engine) as other:
        pool = other.get(Pool, "a")
        assert pool is not None
        pool.offsite_gate = True
        other.commit()


def test_the_renaming_lock_reads_the_catalogue_not_the_session(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T7: a hold another writer committed is seen although the session holds the pool.

    The calling session loads pool ``a`` first and keeps it referenced for the whole
    call; the other writer commits immediately before the second lock of the pass.
    """
    _deliver(site)
    calls = _before_lock(monkeypatch, {2: lambda: _offsite_gate_on(site)})
    with session_scope(site.engine) as session:
        kept = session.get(Pool, "a")
        assert kept is not None
        assert kept.offsite_gate is False
        result = retention.handover_staging(session, "delivery", actor="ops")
        assert not result.handed_over, "not handed over"
        assert kept.offsite_gate is True, "the kept instance was read again under the lock"
    assert (site.held / "delivery" / "data" / "clip.mov").exists(), "S in place"
    assert not (site.team / DAY / "delivery").exists(), "D absent"
    assert result.reasons == ("offsite-unconfirmed", "policy-changed")
    assert _state(site) == RetentionState.RELEASED
    assert calls == [1, 2]


def test_the_second_lock_of_the_release_reads_the_catalogue_not_the_session(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T7b: the same under the release's second lock, for an intake still held."""
    _deliver(site, released=False)
    calls = _before_lock(monkeypatch, {2: lambda: _offsite_gate_on(site)})
    with session_scope(site.engine) as session:
        kept = session.get(Pool, "a")
        assert kept is not None
        assert kept.offsite_gate is False
        result = retention.run_retention(session, "delivery", actor="ops")
        assert not result.released, "not released"
    assert _state(site) == RetentionState.HELD
    assert result.reason == "offsite-unconfirmed"
    assert calls == [1, 2]


def test_the_funnel_refuses_an_unflushed_change(site: Site) -> None:
    """FR2 T13: no deciding lock is opened over a change the session has not flushed.

    No production route reaches the funnel with one, so this calls it itself: with
    a changed instance, with a new one and with a deleted one. Nothing is committed.
    """
    _deliver(site)
    with Session(site.engine) as session:
        row = session.get(Intake, "delivery")
        assert row is not None
        row.label = "set and not flushed"
        with pytest.raises(RuntimeError, match="unflushed change"):
            retention._begin_immediate(session)
        with Session(site.engine) as other:
            seen = other.get(Intake, "delivery")
            assert seen is not None
            assert seen.label is None, "the old label"
    digest = hashlib.sha256(b"added and not flushed").digest()
    with Session(site.engine) as session:
        session.add(LogicalAsset(content_sha256=digest, size_bytes=1))
        with pytest.raises(RuntimeError, match="unflushed change"):
            retention._begin_immediate(session)
        with Session(site.engine) as other:
            assert other.get(LogicalAsset, digest) is None
    with Session(site.engine) as session:
        item = session.scalars(select(IngestItem)).one()
        session.delete(item)
        with pytest.raises(RuntimeError, match="unflushed change"):
            retention._begin_immediate(session)
        with Session(site.engine) as other:
            assert len(other.scalars(select(IngestItem)).all()) == 1


def _share_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fault a share call maps: the look's share check turns it into a share fault."""

    def down(path: Path | str) -> handover_fs.ShareMount:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(handover_fs, "share_mount", down)


def _prepass_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fault no share call maps: the pre-pass's own handler finds it transient."""

    def failing(session: Session, items: Any, answers: Any) -> Any:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(retention, "_fresh_witness_answers", failing)


@pytest.mark.parametrize(
    "fault",
    [_share_times_out, _prepass_times_out],
    ids=["mapped by a share call", "mapped by the pre-pass"],
)
def test_a_share_fault_of_the_batch_pre_pass_leaves_no_transaction_open(
    site: Site, monkeypatch: pytest.MonkeyPatch, fault: Callable[[pytest.MonkeyPatch], None]
) -> None:
    """FR2 T12 (i), (ii): the batch's result names the delivery from a read before the rollback."""
    _deliver(site)
    fault(monkeypatch)
    with Session(site.engine) as session:
        result = retention.handover_staging_batch(session, actor="ops")
        assert not session.in_transaction(), "no transaction is left open"
    assert result.share_fault == "delivery"
    assert result.results == ()
    assert _actions(site) == []


def _set_state(site: Site, state: RetentionState) -> None:
    """Another writer changes the delivery's state, and commits."""
    with Session(site.engine) as other:
        row = other.get(Intake, "delivery")
        assert row is not None
        row.retention_state = state
        other.commit()


@pytest.mark.parametrize(
    "attempted", [False, True], ids=["at the reservation", "at the locked confirmation"]
)
def test_a_state_another_writer_set_leaves_no_transaction_open(
    site: Site, monkeypatch: pytest.MonkeyPatch, attempted: bool
) -> None:
    """FR2 T12 (iii), (iv): ``state=<state>`` is read before the rollback that follows it.

    The other writer commits immediately before the first lock of the pass: the
    reservation's for a first move, and the locked confirmation's for a recorded
    attempt whose source was replaced.
    """
    _deliver(site)
    if attempted:
        _attempted(site, monkeypatch)
        _replace_source(site)
    before = _actions(site)
    calls = _before_lock(monkeypatch, {1: lambda: _set_state(site, RetentionState.HELD)})
    with Session(site.engine) as session:
        result = retention.handover_staging(session, "delivery", actor="ops")
        assert not session.in_transaction(), "no transaction is left open"
    assert result == HandoverResult("delivery", False, None, "state=held")
    assert calls == [1]
    assert _actions(site) == before
    assert _state(site) == RetentionState.HELD


def _two_originals_on_one_copy(site: Site) -> tuple[int, int, int]:
    """Originals x and y on copy c1, and x on a second copy c2 with a higher id.

    No fixture makes one copy cover two originals: y joins c1 by the two rows
    ``_cover`` writes for its own item, a member of c1's bundle and a locator on c1.
    Returns the ids of c1, c2 and x.
    """
    with Session(site.engine) as session:
        pool = _pool(session, "a")
        intake, x = _seed(session, site.held, "delivery")
        intake.handover_team_root = str(site.team)
        y = _add_original(session, site, intake, "second.mov", {})
        c1 = _cover(session, x, pool)
        name = obligated_member_name(y.intake_id, y.as_received_path)
        session.add(
            BundleMember(
                bundle_id=c1.bundle_id,
                logical_asset_hash=y.logical_asset_hash,
                artifactclass=y.artifactclass,
                member_path=name,
                size_bytes=y.size_bytes,
                file_sha256=y.logical_asset_hash,
            )
        )
        session.add(
            AssetLocator(
                logical_asset_hash=y.logical_asset_hash,
                pool_id=pool.id,
                copy_id=c1.id,
                bundle_id=c1.bundle_id,
                native_locator={"object": c1.bundle_id},
                member_path=name,
                representation="raw-bytes",
            )
        )
        session.flush()
        c2 = _extra_copy(session, x, c1)
        _release(session, intake)
        session.commit()
        assert c1.id < c2.id
        return c1.id, c2.id, x.id


def _uncover(site: Site, copy_id: int, item_id: int) -> None:
    """Another writer takes away one copy's coverage of one original, and commits."""
    with Session(site.engine) as other:
        item = other.get(IngestItem, item_id)
        assert item is not None
        locator = other.scalars(
            select(AssetLocator).where(
                AssetLocator.copy_id == copy_id,
                AssetLocator.logical_asset_hash == item.logical_asset_hash,
            )
        ).one()
        other.delete(locator)
        other.commit()


def _named_copies(site: Site) -> dict[str, int]:
    return {entry["as_received_path"]: entry["copy_id"] for entry in _receipt(site)["files"]}


def test_a_named_copy_that_stops_covering_one_of_its_files_is_not_published(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T8: the receipt is bound by which originals each named copy covers.

    Immediately before the second lock of the pass, c1 stops covering x and still
    covers y, so the gate still passes and c1 is still a covering copy.
    """
    c1, c2, x = _two_originals_on_one_copy(site)
    calls = _before_lock(monkeypatch, {2: lambda: _uncover(site, c1, x)})
    result = _handover(site)
    assert _named_copies(site)["clip.mov"] == c2, "names c2 for x"
    assert _named_copies(site) == {"clip.mov": c2, "second.mov": c1}
    assert result.handed_over
    assert calls == [1, 2, 3], "prepared again once"


def test_the_rows_and_the_figures_of_one_preparation_are_one_snapshot(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T8c: a commit between the preparation's two reads does not split them.

    The first time the rows are read, c1 stops covering x before they are returned:
    the change lands between the rows statement and the figures statement, and
    nothing is done at any lock.
    """
    c1, c2, x = _two_originals_on_one_copy(site)
    real = retention._receipt_rows
    landed: list[bool] = []

    def rows(session: Session, intake: Intake) -> Any:
        found = real(session, intake)
        if not landed:
            landed.append(True)
            _uncover(site, c1, x)
        return found

    monkeypatch.setattr(retention, "_receipt_rows", rows)
    calls = _before_lock(monkeypatch, {})
    result = _handover(site)
    assert _named_copies(site)["clip.mov"] == c2, "names c2 for x"
    assert _named_copies(site) == {"clip.mov": c2, "second.mov": c1}
    assert result.handed_over
    assert calls == [1, 2, 3], "prepared again once"


def _temporaries(site: Site, identifier: str = "delivery") -> list[str]:
    """The names of the temporary receipts in a delivery's held folder."""
    return sorted(path.name for path in (site.held / identifier).glob("handed-over.json.*.tmp"))


def _bytes_of(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def test_the_receipt_opens_nothing_that_already_exists(site: Site) -> None:
    """FR2 T9a: a name planted where the temporary used to be is not written through."""
    _deliver(site)
    staging_root = site.held / "delivery"
    kept, link = staging_root / "kept.bin", staging_root / "handed-over.json.tmp"
    kept.write_bytes(b"the team's own bytes")
    os.link(kept, link)
    result = _handover(site)
    assert _bytes_of(kept) == b"the team's own bytes", "F still holds its bytes"
    assert result.handed_over
    assert link.samefile(kept), "the link is still there"
    assert _temporaries(site) == []


def test_the_temporary_is_created_exclusively(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """FR2 T9b: a file at the preparation's own name is never opened, and never removed."""
    _deliver(site)
    monkeypatch.setattr(retention, "_receipt_token", lambda: "0" * 32)
    planted = site.held / "delivery" / f"handed-over.json.{'0' * 32}.tmp"
    planted.write_bytes(b"theirs")
    renames = _renames(monkeypatch)
    result = _handover(site)
    assert _bytes_of(planted) == b"theirs", "the planted file still holds its bytes"
    assert result.reasons == ("handover-receipt:EEXIST",)
    assert renames == [], "nothing renamed"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]


def test_the_publisher_publishes_its_own_bytes(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """FR2 T9c: another worker's preparation of the same delivery is not what is published.

    Immediately before the second lock of the pass, a second preparation runs in a
    session of its own, a moment after the publisher's.
    """
    _deliver(site)
    theirs: list[Any] = []

    def other_worker() -> None:
        with Session(site.engine) as other:
            row = other.get(Intake, "delivery")
            assert row is not None
            receipt, stopped = retention._prepare_receipt(
                other, row, site.held / "delivery", destination=site.team / DAY / "delivery"
            )
            assert stopped is None
            theirs.append(receipt)

    calls = _before_lock(monkeypatch, {2: other_worker})
    result = _handover(site)
    with Session(site.engine) as session:
        completion = session.scalars(
            select(RetentionEvent).where(RetentionEvent.action == "staging_handed_over")
        ).one()
        at = completion.at if completion.at.tzinfo else completion.at.replace(tzinfo=dt.UTC)
    published = dt.datetime.fromisoformat(_receipt(site)["handed_over_at"])
    assert published == at, "the published receipt's handed_over_at equals the event's"
    assert theirs[0].handed_over_at > published, "the other preparation is the later one"
    assert result.handed_over
    assert calls == [1, 2]
    assert _temporaries(site) == [theirs[0].temporary.name], "theirs is left, untouched"
    assert json.loads(theirs[0].temporary.read_text())["handed_over_at"] == (
        theirs[0].handed_over_at.isoformat()
    )


def test_a_hold_after_preparation_leaves_no_temporary(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T9d (i): the call removes the temporary it created and did not publish."""
    _deliver(site)
    prepared: list[list[str]] = []

    def second_writer() -> None:
        prepared.append(_temporaries(site))
        _hold(site)

    _before_lock(monkeypatch, {2: second_writer})
    result = _handover(site)
    assert _temporaries(site) == [], "no name matching handed-over.json.*.tmp"
    assert len(prepared[0]) == 1, "one was there when the hold was committed"
    assert result.reasons == ("skipped-entries:7",)
    assert not (site.held / "delivery" / "handed-over.json").exists()


def test_a_re_preparation_leaves_no_temporary(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """FR2 T9d (ii): the earlier temporary of a receipt prepared again is removed."""
    ids = _three_copies(site)
    calls = _before_lock(monkeypatch, {2: lambda: _suspect(site, ids[0])})
    result = _handover(site)
    assert _temporaries(site) == [], "no name matching handed-over.json.*.tmp"
    assert result.handed_over
    assert calls == [1, 2, 3], "prepared again once"
    assert sorted(os.listdir(site.held / "delivery")) == [
        "handed-over.json",
        "intake.json",
        "manifest-sha256.txt",
    ]


def _unresolved(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """An unresolved delivery with its recorded attempt: the team moved the data."""
    _deliver(site)
    _attempted(site, monkeypatch)
    _remove_source(site)
    assert _handover(site).reason == "unresolved"


def test_a_refused_resolve_leaves_no_temporary(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """FR2 T9d (iii): a hold committed after ``resolve`` prepared its receipt."""
    _unresolved(site, monkeypatch)
    prepared: list[list[str]] = []

    def second_writer() -> None:
        prepared.append(_temporaries(site))
        _hold(site)

    _before_lock(monkeypatch, {2: second_writer})
    with pytest.raises(retention.RetentionError, match="skipped-entries:7"):
        _resolve(site)
    assert _temporaries(site) == [], "no name matching handed-over.json.*.tmp"
    assert len(prepared[0]) == 1, "one was there when the hold was committed"
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert not (site.held / "delivery" / "handed-over.json").exists()


def test_a_write_that_fails_after_the_create_leaves_no_temporary(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T9d (iv): the temporary of a preparation that failed is known to the call.

    This test alone replaces an ``fsync``: one that fails for a regular file and
    calls the real one for anything else, so that every directory still syncs.
    """
    _deliver(site)
    real = os.fsync

    def failing(descriptor: int) -> None:
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise OSError(errno.ENOSPC, "simulated")
        real(descriptor)

    monkeypatch.setattr(os, "fsync", failing)
    result = _handover(site)
    monkeypatch.setattr(os, "fsync", real)
    assert _temporaries(site) == [], "no name matching handed-over.json.*.tmp"
    assert result.reasons == ("handover-receipt:ENOSPC",)
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED
    assert (site.held / "delivery" / "data" / "clip.mov").exists()


def _move_team_root(site: Site) -> None:
    """Another writer points the delivery at another existing directory, and commits."""
    another = site.team.parent / "another-team"
    another.mkdir(exist_ok=True)
    with Session(site.engine) as other:
        row = other.get(Intake, "delivery")
        assert row is not None
        row.handover_team_root = str(another)
        other.commit()


def _preparations(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """Count the receipts prepared from here on: the held folder of each call."""
    real = retention._prepare_receipt
    seen: list[Path] = []

    def counting(session: Session, row: Intake, staging_root: Path, **kwargs: Any) -> Any:
        seen.append(staging_root)
        return real(session, row, staging_root, **kwargs)

    monkeypatch.setattr(retention, "_prepare_receipt", counting)
    return seen


def test_resolve_refuses_an_attempt_that_names_another_team_root(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T10 (i): the pre-pass compares the recorded attempt's folders and refuses."""
    _unresolved(site, monkeypatch)
    _move_team_root(site)
    prepared = _preparations(monkeypatch)
    count = _event_count(site)
    with pytest.raises(retention.RetentionError, match="handover-destination:team-root"):
        _resolve(site)
    assert prepared == [], "no receipt was prepared"
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert "handover_resolved" not in _actions(site)
    assert _event_count(site) == count
    assert not (site.held / "delivery" / "handed-over.json").exists()


def test_resolve_refuses_a_team_root_changed_before_its_second_lock(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T10 (ii): the lock that publishes compares the folders again."""
    _unresolved(site, monkeypatch)
    count = _event_count(site)
    calls = _before_lock(monkeypatch, {2: lambda: _move_team_root(site)})
    with pytest.raises(retention.RetentionError, match="handover-destination:team-root"):
        _resolve(site)
    assert calls == [1, 2]
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert "handover_resolved" not in _actions(site)
    assert _event_count(site) == count
    assert not (site.held / "delivery" / "handed-over.json").exists()
    assert _temporaries(site) == []


def test_a_wrong_storage_kind_is_an_error_before_the_release(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T11 (i): ``handover run`` reads the setting before it releases anything."""
    _deliver(site, released=False)
    count = _event_count(site)
    monkeypatch.setenv("SUTRA_SHARE_KIND", "smb")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert _state(site) == RetentionState.HELD, "the state is still HELD"
    assert result.exit_code == 1, result.output
    assert "SUTRA_SHARE_KIND must be 'cifs' or 'local'" in result.output
    assert _event_count(site) == count


def test_a_wrong_storage_kind_is_an_error_on_an_empty_catalogue(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR2 T11 (ii): the same on a pass with no delivery."""
    monkeypatch.setenv("SUTRA_SHARE_KIND", "smb")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 1, result.output
    assert "SUTRA_SHARE_KIND must be 'cifs' or 'local'" in result.output
    assert _event_count(site) == 0


def _relocate_covering_copy(site: Site) -> None:
    with Session(site.engine) as other:
        copy = other.scalars(select(Copy)).one()
        copy.native_locator = {"object": "elsewhere", "copy_id": copy.id}
        other.commit()


def test_handover_rejects_a_witness_for_the_previous_locator(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _deliver(site)
    calls = _before_lock(monkeypatch, {2: lambda: _relocate_covering_copy(site)})
    result = _handover(site)
    assert not result.handed_over, "not handed over"
    assert result.reasons == ("rem-unconfirmed",)
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert os.listdir(site.team) == []
    assert _state(site) == RetentionState.RELEASED
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert calls == [1, 2]


def test_obligated_release_rejects_a_witness_for_the_previous_locator(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _deliver(site, released=False)
    calls = _before_lock(monkeypatch, {2: lambda: _relocate_covering_copy(site)})
    with session_scope(site.engine) as session:
        result = retention.run_retention(session, "delivery", actor="ops")
    assert not result.released, "not released"
    assert result.reason == "rem-unconfirmed"
    assert _state(site) == RetentionState.HELD
    assert calls == [1, 2]


def test_witness_matches_each_part_of_the_request(site: Site) -> None:
    _deliver(site)
    with Session(site.engine) as session:
        copy = session.scalars(select(Copy)).one()
        request = retention._prepare_copy_witness(copy)
        answer = retention._execute_witness_requests((request,))[copy.id]
        assert retention._witness_matches_copy(answer, copy)
        copy.native_locator = {**request.locator, "object": "elsewhere"}
        assert not retention._witness_matches_copy(answer, copy), "locator changed"
        copy.native_locator = request.locator
        copy.integrity_hash = hashlib.sha256(b"other bytes").digest()
        assert not retention._witness_matches_copy(answer, copy), "hash changed"
        copy.integrity_hash = request.expected_hash
        copy.backend_id += 1
        assert not retention._witness_matches_copy(answer, copy), "backend changed"


def test_abandon_reloads_a_kept_intake(site: Site) -> None:
    _deliver(site)
    with Session(site.engine) as session:
        kept = session.get(Intake, "delivery")
        assert kept is not None
        assert kept.retention_state == RetentionState.RELEASED
        _set_state(site, RetentionState.HANDED_OVER)
        with pytest.raises(retention.RetentionError, match="cannot abandon"):
            retention.abandon_retention(session, kept, actor="ops", reason="cancelled")
        assert not session.in_transaction()
    assert _state(site) == RetentionState.HANDED_OVER
    assert "abandoned" not in _actions(site)


def test_abandon_by_id_reads_under_the_lock(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site)
    calls = _before_lock(monkeypatch, {1: lambda: _set_state(site, RetentionState.HANDED_OVER)})
    with Session(site.engine) as session:
        with pytest.raises(retention.RetentionError, match="cannot abandon"):
            retention.abandon_retention(session, "delivery", actor="ops", reason="cancelled")
        assert not session.in_transaction()
    assert _state(site) == RetentionState.HANDED_OVER
    assert "abandoned" not in _actions(site)
    assert calls == [1]


def test_abandon_ends_the_transaction_on_both_returns(site: Site) -> None:
    _deliver(site)
    with Session(site.engine) as session:
        assert retention.abandon_retention(session, "delivery", actor="ops", reason="cancelled")
        assert not session.in_transaction(), "the write was committed"
        assert not retention.abandon_retention(session, "delivery", actor="ops", reason="cancelled")
        assert not session.in_transaction()
    assert _state(site) == RetentionState.ABANDONED
    assert _actions(site) == ["abandoned"]


def test_abandon_of_unknown_id_ends_the_transaction(site: Site) -> None:
    _deliver(site)
    with Session(site.engine) as session:
        with pytest.raises(retention.RetentionError, match="does not exist"):
            retention.abandon_retention(session, "no-such-intake", actor="ops", reason="cancelled")
        assert not session.in_transaction(), "no transaction left open"
    assert _state(site) == RetentionState.RELEASED
    assert "abandoned" not in _actions(site)


@pytest.mark.parametrize("expired", [False, True], ids=["by-id", "expired-instance"])
def test_abandon_refuses_an_unflushed_change(site: Site, expired: bool) -> None:
    from sqlalchemy import inspect

    _deliver(site)
    with Session(site.engine) as session:
        row = session.get(Intake, "delivery")
        assert row is not None
        previous = row.requested_profile
        if expired:
            session.commit()
            assert "intake_id" in inspect(row).unloaded
        row.requested_profile = "changed-and-not-flushed"
        with pytest.raises(RuntimeError, match="unflushed change"):
            retention.abandon_retention(
                session, row if expired else "delivery", actor="ops", reason="cancelled"
            )
        assert not session.in_transaction()
    with Session(site.engine) as other:
        fresh = other.get(Intake, "delivery")
        assert fresh is not None
        assert fresh.requested_profile == previous
    assert _state(site) == RetentionState.RELEASED
    assert "abandoned" not in _actions(site)


def _raise_from_move_constructor(*args: Any, **kwargs: Any) -> None:
    raise RuntimeError("move constructor failed")


def test_handover_rolls_back_a_constructor_failure(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _deliver(site)
    monkeypatch.setattr(retention, "_HandoverMove", _raise_from_move_constructor)
    with Session(site.engine) as session:
        with pytest.raises(RuntimeError, match="move constructor failed"):
            retention.handover_staging(session, "delivery", actor="ops")
        assert not session.in_transaction(), "no transaction left open"


def test_resolve_rolls_back_a_constructor_failure(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _deliver(site)
    _attempted(site, monkeypatch)
    _remove_source(site)
    assert _handover(site).reason == "unresolved"
    monkeypatch.setattr(retention, "_ResolveMove", _raise_from_move_constructor)
    with Session(site.engine) as session:
        with pytest.raises(RuntimeError, match="move constructor failed"):
            retention.resolve_handover(session, "delivery", actor="ops", reason="moved by hand")
        assert not session.in_transaction(), "no transaction left open"


@pytest.mark.parametrize("fail_fsync", [False, True], ids=["success", "fsync-fails"])
def test_publishing_releases_the_temporary_name(
    site: Site, monkeypatch: pytest.MonkeyPatch, fail_fsync: bool
) -> None:
    _deliver(site)
    token = "0" * 32
    temporary = site.held / "delivery" / f"handed-over.json.{token}.tmp"
    contents = b"another creator's file"
    monkeypatch.setattr(retention, "_receipt_token", lambda: token)
    replace = os.replace
    fsync = os.fsync
    published = False

    def replace_and_recreate(source: Path, destination: Path) -> None:
        nonlocal published
        replace(source, destination)
        if source == temporary:
            temporary.write_bytes(contents)
            published = True

    def fail_directory_fsync(descriptor: int) -> None:
        if published and stat.S_ISDIR(os.fstat(descriptor).st_mode):
            raise OSError(errno.ENOSPC, "simulated")
        fsync(descriptor)

    monkeypatch.setattr(os, "replace", replace_and_recreate)
    if fail_fsync:
        monkeypatch.setattr(os, "fsync", fail_directory_fsync)
    result = _handover(site)
    remaining = temporary.read_bytes() if temporary.is_file() else None
    assert remaining == contents, "the file still holds its bytes"
    if fail_fsync:
        assert result.reasons == ("handover-fsync:ENOSPC",)
    else:
        assert result.handed_over


def _flip_after_lookup(
    monkeypatch: pytest.MonkeyPatch, site: Site, target: Path
) -> Callable[[], None]:
    """Only the trailing held reread sees a different mount ID, even after ENOENT."""
    _cifs(monkeypatch)
    lookup = handover_fs.folder_identity
    mount = handover_fs.share_mount
    mount_id = handover_fs._mount_id
    seen = False
    trailing = False
    held = site.held / "delivery"

    def watched(path: Path, *args: Any, **kwargs: Any) -> handover_fs.FolderIdentity | None:
        nonlocal seen
        try:
            return lookup(path, *args, **kwargs)
        finally:
            if path == target:
                seen = True

    def reread(path: Path | str) -> handover_fs.ShareMount:
        nonlocal trailing
        trailing = seen and path == held
        return mount(path)

    def drift(fd: int) -> int:
        return mount_id(fd) + int(trailing and os.readlink(f"/proc/self/fd/{fd}") == str(held))

    def arm() -> None:
        monkeypatch.setattr(handover_fs, "folder_identity", watched)
        monkeypatch.setattr(handover_fs, "share_mount", reread)
        monkeypatch.setattr(handover_fs, "_mount_id", drift)

    return arm


def test_retry_rereads_the_mount_after_the_destination_lookup(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    arm = _flip_after_lookup(monkeypatch, site, site.team / DAY / "delivery")
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source = site.held / "delivery" / "data"
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert renames == [], "nothing is renamed"
    assert source.stat().st_ino == inode
    assert os.listdir(site.team) == [DAY]
    assert os.listdir(site.team / DAY) == []
    assert result.reasons == _DRIFT
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED
    assert calls == [1, 2]


def test_reservation_rereads_the_mount_after_the_source_lookup(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = site.held / "delivery" / "data"
    arm = _flip_after_lookup(monkeypatch, site, source)
    _deliver(site)
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert "handover_attempted" not in _actions(site), "no handover_attempted"
    assert (source / "clip.mov").exists()
    assert os.listdir(site.team) == []
    assert result.reasons == _DRIFT
    assert renames == []
    assert _state(site) == RetentionState.RELEASED
    assert calls == [1]


def _pin_adoption_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Adoption's clock at 11:30 site time, so the id's day and the sentinel's UTC day are one."""
    from sutradhara import intake_adopt

    instant = dt.datetime(2026, 12, 1, 6, 0, tzinfo=dt.UTC)

    class Pinned(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return instant

    monkeypatch.setattr(
        intake_adopt, "dt", SimpleNamespace(UTC=dt.UTC, timedelta=dt.timedelta, datetime=Pinned)
    )


@pytest.mark.parametrize("case", ["label", "collision", "unsafe-id-boundary"])
def test_adopt_real_handover_preserves_original_folder(site, tmp_path, monkeypatch, case):
    """T11 fixture coverage witnesses exercise hand-over, not a real tape read-back."""
    _pin_adoption_clock(monkeypatch)
    from sutradhara.catalog.session import make_read_only_engine
    from sutradhara.intake_adopt import adopt_intake
    from sutradhara.intake_watch import process_landing_once

    label = "Unsafe?" if case == "unsafe-id-boundary" else "Original Folder"
    source = tmp_path / label
    source.mkdir()
    (source / "clip.mov").write_bytes(b"adopt hand-over")
    (source / "empty").mkdir()
    inode = source.stat().st_ino
    restored, previews = tmp_path / "restored", tmp_path / "previews"
    restored.mkdir()
    previews.mkdir()
    with session_scope(site.engine) as session:
        _pool(session, "a")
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
                handover_team_root=str(site.team),
                handover_name_rule="label-or-id",
            )
        )
    ro = make_read_only_engine(str(site.engine.url))
    try:
        result = adopt_intake(
            source,
            landing_root=site.held,
            share_root=tmp_path,
            restored_root=restored,
            previews_root=previews,
            artifactclass="original",
            operator="a" * 181 if case == "unsafe-id-boundary" else "human",
            engine=ro,
        )
    finally:
        ro.dispose()
    events = process_landing_once(
        site.held,
        engine=site.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=previews,
        cloud_backend_name="none",
        use_lock=False,
    )
    assert [event.event for event in events] == ["intake-registered"]
    with session_scope(site.engine) as session:
        intake = session.get(Intake, result.intake_id)
        assert intake.source_kind == "share"
        assert intake.fixity_origin == "landed_read"
        assert intake.label == label
        assert intake.receive_started_at is not None
        folder = handover_fs.date_folder(intake.receive_started_at)
        item = session.scalars(
            select(IngestItem).where(IngestItem.intake_id == result.intake_id)
        ).one()
        _cover(session, item, _pool(session, "a"), suffix="adopt")
        _release(session, intake)
    if case == "collision":
        occupied = site.team / folder / label
        occupied.mkdir(parents=True)
        (occupied / "foreign").write_bytes(b"foreign")
        expected = site.team / folder / f"{label} ({result.intake_id})"
    elif case == "unsafe-id-boundary":
        assert len(result.intake_id.encode()) == 200
        expected = site.team / folder / result.intake_id
    else:
        expected = site.team / folder / label
    moved = _handover(site, result.intake_id)
    assert moved.handed_over, moved
    assert moved.destination_path == str(expected)
    assert expected.stat().st_ino == inode
    assert (expected / "clip.mov").read_bytes() == b"adopt hand-over"
    assert {path.name for path in expected.iterdir()} == {"clip.mov", "empty"}
    assert not (result.path / "data").exists()
    if case == "collision":
        assert (site.team / folder / label / "foreign").read_bytes() == b"foreign"


# --- Dated backup-done folders (HANDOVER-DATED-1) -------------------------------------


def _set_start(site: Site, identifier: str, started: dt.datetime | None) -> None:
    with Session(site.engine) as session:
        row = session.get(Intake, identifier)
        assert row is not None
        row.receive_started_at = started
        session.commit()


def _set_source(site: Site, identifier: str, source_ref: str) -> None:
    with Session(site.engine) as session:
        row = session.get(Intake, identifier)
        assert row is not None
        row.source_ref = source_ref
        session.commit()


@pytest.fixture
def process_zone(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str], None]]:
    """Set the process's own zone (``TZ``), which the date folder must never follow."""
    import time

    def use(name: str) -> None:
        monkeypatch.setenv("TZ", name)
        time.tzset()

    yield use
    monkeypatch.undo()
    time.tzset()


_ZONE_CASES: list[tuple[str, str | None, str | None, tuple[str, str]]] = [
    ("the default zone", None, None, ("2026-Dec-01", "2026-Dec-02")),
    ("the site in UTC", "UTC", None, ("2026-Dec-01", "2026-Dec-01")),
    ("a process in Kolkata", None, "Asia/Kolkata", ("2026-Dec-01", "2026-Dec-02")),
    ("a process in New York", None, "America/New_York", ("2026-Dec-01", "2026-Dec-02")),
    ("the site in UTC, a process in Kolkata", "UTC", "Asia/Kolkata", ("2026-Dec-01",) * 2),
]


@pytest.mark.parametrize(
    ("case", "site_zone", "process", "folders"), _ZONE_CASES, ids=[c[0] for c in _ZONE_CASES]
)
def test_date_folder_is_the_site_day_of_the_start(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    process_zone: Callable[[str], None],
    case: str,
    site_zone: str | None,
    process: str | None,
    folders: tuple[str, str],
) -> None:
    """T3: 13:30Z and 20:00Z are 19:00 and 01:30 the next day at the site's default zone."""
    if site_zone is not None:
        monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", site_zone)
    if process is not None:
        process_zone(process)
    _deliver(site, "afternoon")
    _deliver(site, "night")
    _set_start(site, "afternoon", dt.datetime(2026, 12, 1, 13, 30, tzinfo=dt.UTC))
    _set_start(site, "night", dt.datetime(2026, 12, 1, 20, 0, tzinfo=dt.UTC))
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    expected = [site.team / folders[0] / "afternoon", site.team / folders[1] / "night"]
    assert result.output.splitlines() == [
        f"afternoon: handed over to {expected[0]}",
        f"night: handed over to {expected[1]}",
    ]
    for destination in expected:
        assert (destination / "clip.mov").exists(), case
    assert sorted(os.listdir(site.team)) == sorted(set(folders))
    assert _events(site, "night")[0][1]["destination_path"] == str(expected[1])


def test_no_start_dates_by_the_ids_day_or_holds(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T3: the day an id names is formatted as it is; with no day nothing is guessed."""
    minted = "20261201-ops-" + "ab" * 16
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "America/New_York")
    for identifier in (minted, "delivery"):
        _deliver(site, identifier)
        _set_start(site, identifier, None)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert sorted(result.output.splitlines()) == sorted(
        [
            f"{minted}: handed over to {site.team / '2026-Dec-01' / minted}",
            "delivery: held: handover-destination:no-receive-start",
        ]
    )
    assert os.listdir(site.team) == ["2026-Dec-01"]
    assert os.listdir(site.team / "2026-Dec-01") == [minted]
    assert _actions(site) == ["staging_purge_held"], "no attempt is recorded"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED


def test_date_format_setting(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """T3: the format is the site's; a directive outside the five is refused before any write."""
    _deliver(site)
    before = _event_count(site)
    for wrong in ("%a", "%Y/%m", "", "%Y-%b-%d."):
        monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", wrong)
        refused = _run_cli(site, monkeypatch, "handover", "run")
        assert refused.exit_code == 1, refused.output
        assert "SUTRA_HANDOVER_DATE_FORMAT" in refused.output
        assert _event_count(site) == before, "no event"
        assert os.listdir(site.team) == []
        with pytest.raises(ValueError, match="SUTRA_HANDOVER_DATE_FORMAT"):
            _handover(site)
    monkeypatch.delenv("SUTRA_HANDOVER_DATE_FORMAT")
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Mars/Phobos")
    refused = _run_cli(site, monkeypatch, "handover", "run")
    assert refused.exit_code == 1, refused.output
    assert "SUTRA_WINDOW_TIMEZONE must be an IANA time zone name; got 'Mars/Phobos'" in (
        refused.output
    )
    assert _event_count(site) == before
    assert _state(site) == RetentionState.RELEASED
    monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE")
    monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", "%d.%m.%Y")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        f"delivery: handed over to {site.team / '01.12.2026' / 'delivery'}"
    ]
    assert os.listdir(site.team) == ["01.12.2026"]


def test_month_names_are_english_whatever_the_locale(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T3: all twelve ``%b`` names, pinned; a literal percent sign and text pass through."""
    names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", "%b %Y 100%% done")
    for month in range(1, 13):
        _deliver(site, f"m{month:02d}")
        _set_start(site, f"m{month:02d}", dt.datetime(2026, month, 15, 6, 0, tzinfo=dt.UTC))
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        f"m{month:02d}: handed over to {site.team / f'{name} 2026 100% done' / f'm{month:02d}'}"
        for month, name in enumerate(names, 1)
    ]
    assert sorted(os.listdir(site.team)) == sorted(f"{name} 2026 100% done" for name in names)


def test_a_name_differing_only_in_capitals_is_taken(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T4: the team's server compares names without case; the local kind must as well."""
    (site.team / DAY).mkdir()
    (site.team / DAY / "wedding 12").mkdir()
    _deliver(site, label="Wedding 12")
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    destination = site.team / DAY / "Wedding 12 (delivery)"
    assert result.output.splitlines() == [f"delivery: handed over to {destination}"]
    assert sorted(os.listdir(site.team / DAY)) == ["Wedding 12 (delivery)", "wedding 12"]
    assert os.listdir(site.team / DAY / "wedding 12") == []
    # Both names taken under other capitals: nothing is chosen.
    (site.team / DAY / "WEDDING 12 (SECOND)").mkdir()
    _deliver(site, "second", label="Wedding 12")
    held = _handover(site, "second")
    assert held.reasons == ("handover-destination:taken",)
    assert "handover_attempted" not in _actions(site, "second")


def _record_elsewhere(site: Site, action: str, destination: Path) -> None:
    """Another delivery's hand-over event naming ``destination``."""
    _deliver(site, "other")
    detail: dict[str, object] = {
        "source_path": str(site.held / "other" / "data"),
        "destination_path": str(destination),
    }
    if action == "handover_attempted":
        pair = _folder_pair(site.held / "other" / "data")
        detail["source_inode"] = pair.inode
        detail["source_created"] = pair.created
    else:
        detail["outcome"] = "moved"
    with Session(site.engine) as session:
        retention._add_once_event(
            session,
            intake_id="other",
            action=action,
            operation_id="handover:other",
            actor="ops",
            detail=detail,
        )
        row = session.get(Intake, "other")
        assert row is not None
        if action == "staging_handed_over":
            row.retention_state = RetentionState.HANDED_OVER
        else:
            # Kept out of this pass: only its recorded destination matters here.
            row.retention_state = RetentionState.HANDOVER_UNRESOLVED
        session.commit()


_DATE_FOLDER_REFUSALS = [
    "link",
    "file",
    "another delivery's folder",
    "another delivery's folder in other capitals",
    "another delivery's recorded attempt",
    "another delivery's recorded attempt in other capitals",
]


@pytest.mark.parametrize("occupant", _DATE_FOLDER_REFUSALS)
def test_a_date_folder_that_is_something_else_holds(
    site: Site, monkeypatch: pytest.MonkeyPatch, occupant: str
) -> None:
    """T5: a date folder is absent or a real directory, and never a delivery's own folder."""
    elsewhere = site.team.parent / "elsewhere"
    elsewhere.mkdir()
    spelled = site.team / (DAY.lower() if "capitals" in occupant else DAY)
    if occupant == "link":
        (site.team / DAY).symlink_to(elsewhere)
    elif occupant == "file":
        (site.team / DAY).write_bytes(b"theirs")
    else:
        spelled.mkdir()
        (spelled / "theirs.mov").write_bytes(b"another delivery")
        action = "handover_attempted" if "attempt" in occupant else "staging_handed_over"
        _record_elsewhere(site, action, spelled)
    _deliver(site)
    before = sorted(os.listdir(site.team))
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == ["delivery: held: handover-destination:date-folder"]
    assert _actions(site) == ["staging_purge_held"], "no attempt is recorded"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert os.listdir(elsewhere) == [], "nothing in the link's target"
    assert sorted(os.listdir(site.team)) == before
    assert _state(site) == RetentionState.RELEASED


def test_a_date_folder_on_another_device_holds(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """T5: a mount point inside the team root is not the team's share."""
    (site.team / DAY).mkdir()
    real = os.lstat

    def elsewhere(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        found = real(path, *args, **kwargs)
        if Path(path) != site.team / DAY:
            return found
        fields = list(found)
        fields[stat.ST_DEV] = found.st_dev + 1
        return os.stat_result(fields)

    _deliver(site)
    monkeypatch.setattr(os, "lstat", elsewhere)
    result = _handover(site)
    monkeypatch.setattr(os, "lstat", real)
    assert result.reasons == ("handover-destination:date-folder",)
    assert "handover_attempted" not in _actions(site)
    assert os.listdir(site.team / DAY) == []


def test_a_link_planted_after_the_reservation_holds(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T5: the lock that renames checks the recorded date folder again; nothing is renamed."""
    elsewhere = site.team.parent / "elsewhere"
    elsewhere.mkdir()
    _deliver(site)
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: lambda: (site.team / DAY).symlink_to(elsewhere)})
    result = _handover(site)
    assert calls == [1, 2]
    assert renames == [], "nothing is renamed"
    assert os.listdir(elsewhere) == [], "nothing in the target"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert result.reasons == ("handover-destination:date-folder",)
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED
    # The attempt stands: once the link is gone the same destination is retried.
    (site.team / DAY).unlink()
    assert _handover(site) == HandoverResult(
        "delivery", True, str(site.team / DAY / "delivery"), "handed-over"
    )


def test_a_link_that_wins_the_race_for_the_date_folder_holds(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T5 (R6): after the ``mkdir`` the date folder is checked with a fresh ``lstat``."""
    elsewhere = site.team.parent / "elsewhere"
    elsewhere.mkdir()
    _deliver(site)
    renames = _renames(monkeypatch)
    real = os.mkdir

    def racing(path: Any, *args: Any, **kwargs: Any) -> None:
        if Path(path) == site.team / DAY:
            os.symlink(elsewhere, path)
        real(path, *args, **kwargs)

    monkeypatch.setattr(os, "mkdir", racing)
    result = _handover(site)
    monkeypatch.setattr(os, "mkdir", real)
    assert renames == [], "nothing is renamed"
    assert os.listdir(elsewhere) == [], "nothing in the target"
    assert result.reasons == ("handover-destination:date-folder",)
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert _state(site) == RetentionState.RELEASED


def test_resolve_refuses_a_date_folder_that_became_a_link(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T5 (R7): resolve checks a dated recorded attempt's date folder as the move does."""
    elsewhere = site.team.parent / "elsewhere"
    elsewhere.mkdir()
    _deliver(site)
    _attempted(site, monkeypatch)
    _remove_source(site)
    assert _handover(site).reason == "unresolved"
    os.rmdir(site.team / DAY)
    (site.team / DAY).symlink_to(elsewhere)
    count = _event_count(site)
    with pytest.raises(retention.RetentionError, match="handover-destination:date-folder"):
        _resolve(site)
    assert _event_count(site) == count
    assert _state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert not (site.held / "delivery" / "handed-over.json").exists()
    (site.team / DAY).unlink()
    assert _resolve(site).handed_over, "an absent date folder is no refusal"


@pytest.mark.parametrize(
    ("name", "reasons"),
    [
        ("EACCES", ("handover-date-folder:EACCES",)),
        ("ENOSPC", ("handover-date-folder:ENOSPC",)),
        ("EIO", None),
        ("ETIMEDOUT", None),
    ],
)
def test_a_date_folder_that_cannot_be_made(
    site: Site, monkeypatch: pytest.MonkeyPatch, name: str, reasons: tuple[str, ...] | None
) -> None:
    """T5 (R6): a refused ``mkdir`` is the date folder's hold; a transient one is a share fault."""
    _deliver(site)
    renames = _renames(monkeypatch)
    real = os.mkdir

    def refused(path: Any, *args: Any, **kwargs: Any) -> None:
        if Path(path) == site.team / DAY:
            raise OSError(getattr(errno, name), "simulated")
        real(path, *args, **kwargs)

    monkeypatch.setattr(os, "mkdir", refused)
    result = _handover(site)
    monkeypatch.setattr(os, "mkdir", real)
    assert renames == []
    assert os.listdir(site.team) == []
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED
    if reasons is None:
        assert result == HandoverResult("delivery", False, None, "share-transient")
        assert _actions(site) == ["handover_attempted"]
    else:
        assert result.reasons == reasons
        assert _actions(site) == ["handover_attempted", "staging_purge_held"]


def test_a_date_folder_that_cannot_be_listed_or_read(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T5 (R5): an error of the date folder's listing or ``lstat`` names the date folder."""
    (site.team / DAY).mkdir()
    _deliver(site)
    real_listdir, real_lstat = os.listdir, os.lstat

    def unlistable(path: Any = ".") -> list[str]:
        if Path(path) == site.team / DAY:
            raise OSError(errno.EACCES, "simulated")
        return real_listdir(path)

    monkeypatch.setattr(os, "listdir", unlistable)
    listed = _handover(site)
    monkeypatch.setattr(os, "listdir", real_listdir)
    assert listed.reasons == ("handover-date-folder:EACCES",)

    def unreadable(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        if Path(path) == site.team / DAY:
            raise OSError(errno.ELOOP, "simulated")
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", unreadable)
    read = _handover(site)
    monkeypatch.setattr(os, "lstat", real_lstat)
    assert read.reasons == ("handover-date-folder:ELOOP",)
    assert "handover_attempted" not in _actions(site)
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert real_listdir(site.team / DAY) == []


@pytest.mark.parametrize(("name", "reason"), [("EACCES", "handover-fsync:EACCES"), ("EIO", None)])
def test_a_team_root_that_cannot_be_synced_after_the_mkdir(
    site: Site, monkeypatch: pytest.MonkeyPatch, name: str, reason: str | None
) -> None:
    """T5 (R6): the date folder's entry is made durable before anything is renamed into it."""
    _deliver(site)
    renames = _renames(monkeypatch)
    real_mkdir, real_fsync = os.mkdir, retention._fsync_directory
    made: list[Path] = []

    def mkdir(path: Any, *args: Any, **kwargs: Any) -> None:
        real_mkdir(path, *args, **kwargs)
        made.append(Path(path))

    def fsync(path: Path) -> None:
        if made and Path(path) == site.team:
            raise OSError(getattr(errno, name), "simulated")
        real_fsync(path)

    monkeypatch.setattr(os, "mkdir", mkdir)
    monkeypatch.setattr(retention, "_fsync_directory", fsync)
    result = _handover(site)
    monkeypatch.setattr(os, "mkdir", real_mkdir)
    monkeypatch.setattr(retention, "_fsync_directory", real_fsync)
    assert made == [site.team / DAY]
    assert renames == [], "nothing is renamed"
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert _state(site) == RetentionState.RELEASED
    if reason is None:
        assert result == HandoverResult("delivery", False, None, "share-transient")
    else:
        assert result.reasons == (reason,)


def _flat_attempt(site: Site, identifier: str = "delivery", name: str | None = None) -> int:
    """A hand-over attempt recorded before date folders: its destination is in the team root."""
    source = site.held / identifier / "data"
    pair = _folder_pair(source)
    with Session(site.engine) as session:
        retention._add_once_event(
            session,
            intake_id=identifier,
            action="handover_attempted",
            operation_id=f"handover:{identifier}",
            actor="ops",
            detail={
                "source_path": str(source),
                "destination_path": str(site.team / (name or identifier)),
                "source_inode": pair.inode,
                "source_created": pair.created,
            },
        )
        session.commit()
    return pair.inode


@pytest.mark.parametrize("plan", ["retry", "recovered"])
def test_a_flat_recorded_attempt_is_completed_flat(
    site: Site, monkeypatch: pytest.MonkeyPatch, plan: str
) -> None:
    """T6 (R7): a recorded attempt stands; it never gets a date."""
    _deliver(site)
    inode = _flat_attempt(site)
    destination = site.team / "delivery"
    if plan == "recovered":
        os.rename(site.held / "delivery" / "data", destination)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    verb = "handed over to" if plan == "retry" else "recovered at"
    assert result.output.splitlines() == [f"delivery: {verb} {destination}"]
    assert os.listdir(site.team) == ["delivery"]
    assert destination.stat().st_ino == inode
    assert _state(site) == RetentionState.HANDED_OVER
    assert _events(site)[-1] == (
        "staging_handed_over",
        {
            "source_path": str(site.held / "delivery" / "data"),
            "destination_path": str(destination),
            "outcome": "moved" if plan == "retry" else "recovered",
        },
    )
    assert _receipt(site)["destination_path"] == str(destination)


def test_a_flat_recorded_attempt_is_resolved_flat(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T6 (R7): unresolved and resolved exactly as recorded, creating no directory."""
    _deliver(site)
    _flat_attempt(site)
    _remove_source(site)
    assert _handover(site).reason == "unresolved"
    assert _events(site)[-1] == (
        "handover_unresolved",
        {
            "source_path": str(site.held / "delivery" / "data"),
            "destination_path": str(site.team / "delivery"),
        },
    )
    assert _resolve(site).destination_path == str(site.team / "delivery")
    assert os.listdir(site.team) == []


@pytest.mark.parametrize("below", ["two levels", "outside"])
def test_a_recorded_destination_deeper_than_a_date_folder_holds(
    site: Site, monkeypatch: pytest.MonkeyPatch, below: str
) -> None:
    """R7: every other recorded path keeps the team root's hold."""
    _deliver(site)
    inode = (site.held / "delivery" / "data").stat().st_ino
    destination = (
        site.team / DAY / "deeper" / "delivery"
        if below == "two levels"
        else site.team.parent / "elsewhere" / DAY / "delivery"
    )
    with Session(site.engine) as session:
        retention._add_once_event(
            session,
            intake_id="delivery",
            action="handover_attempted",
            operation_id="handover:delivery",
            actor="ops",
            detail={
                "source_path": str(site.held / "delivery" / "data"),
                "destination_path": str(destination),
                "source_inode": inode,
                "source_created": None,
            },
        )
        session.commit()
    result = _handover(site)
    assert result.reasons == ("handover-destination:team-root",)
    assert os.listdir(site.team) == []
    assert (site.held / "delivery" / "data").stat().st_ino == inode


_ANCESTOR_CASES: list[tuple[str, str | None, str]] = [
    ("a dated parent", "{root}/2026-Nov-22/eve prog", "2026-Nov-22"),
    ("a dated grandparent", "{root}/2026-Nov-22/Kailash 2026/day 3", "2026-Nov-22"),
    (
        "the nearest of two dated ancestors",
        "{root}/2026-Nov-20/2026-Nov-22/eve prog",
        "2026-Nov-22",
    ),
    ("a name that is no date", "{root}/Kailash 2026/day 3", DAY),
    ("a date in another format", "{root}/2026-11-22/eve prog", DAY),
    ("a date in other capitals", "{root}/2026-nov-22/eve prog", DAY),
    ("a date that does not exist", "{root}/2026-Feb-30/eve prog", DAY),
    ("a source outside the root", "{outside}/2026-Nov-22/eve prog", DAY),
    ("a root that is only a prefix of the path", "{root}-old/2026-Nov-22/eve prog", DAY),
    ("no ancestor below the root", "{root}/eve prog", DAY),
    ("a received folder that is itself named as a date", "{root}/2026-Nov-22", DAY),
    ("no source", None, DAY),
]


@pytest.mark.parametrize(
    ("case", "source", "folder"), _ANCESTOR_CASES, ids=[c[0] for c in _ANCESTOR_CASES]
)
def test_a_dated_ancestor_of_the_received_folder_is_the_date_folder(
    site: Site, monkeypatch: pytest.MonkeyPatch, case: str, source: str | None, folder: str
) -> None:
    """Addendum 2: first the dated folder the delivery came from, else the day of its start."""
    root = site.team.parent / "01-incoming"
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", f"{root}/")
    _deliver(site)
    if source is None:
        with Session(site.engine) as session:
            row = session.get(Intake, "delivery")
            assert row is not None
            row.source_ref = None
            session.commit()
    else:
        _set_source(site, "delivery", source.format(root=root, outside=site.team.parent / "desk"))
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    destination = site.team / folder / "delivery"
    assert result.output.splitlines() == [f"delivery: handed over to {destination}"], case
    assert (destination / "clip.mov").exists()
    assert os.listdir(site.team) == [folder]


def test_a_dated_ancestor_follows_the_site_format_and_needs_the_root(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Addendum 2: the ancestor's name is a date in the site's own format, below a set root."""
    root = site.team.parent / "01-incoming"
    for identifier in ("iso", "unset"):
        _deliver(site, identifier)
        _set_source(site, identifier, f"{root}/22.11.2026/eve prog")
    monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", "%d.%m.%Y")
    # With no incoming root set there is no ancestor rule: the start decides.
    assert _handover(site, "unset").destination_path == str(site.team / "01.12.2026" / "unset")
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(root))
    assert _handover(site, "iso").destination_path == str(site.team / "22.11.2026" / "iso")
    # A root that is set but is no absolute path is refused before anything is written.
    _deliver(site, "later")
    before = _event_count(site)
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", "01-incoming")
    refused = _run_cli(site, monkeypatch, "handover", "run")
    assert refused.exit_code == 1, refused.output
    assert "SUTRA_INCOMING_ROOT must be an absolute path" in refused.output
    assert _event_count(site) == before
    assert (site.held / "later" / "data" / "clip.mov").exists()


_NAME_CASES: list[tuple[str, str, str | None, str | None, str]] = [
    ("a share delivery with no label", "share", "/share/01-incoming/eve prog", None, "eve prog"),
    (
        "a share delivery with an empty label",
        "share",
        "/share/01-incoming/eve prog",
        "",
        "eve prog",
    ),
    (
        "a share delivery with a label",
        "share",
        "/share/01-incoming/eve prog",
        "Wedding 12",
        "Wedding 12",
    ),
    (
        "a share delivery with an unsafe label",
        "share",
        "/share/01-incoming/eve prog",
        "a:b",
        "delivery",
    ),
    ("an unsafe folder name", "share", "/share/01-incoming/a:b", None, "delivery"),
    ("a folder name ending in a dot", "share", "/share/01-incoming/eve prog.", None, "delivery"),
    ("a card delivery with a source", "card", "/Volumes/CARD/eve prog", None, "delivery"),
    ("a share delivery with no source", "share", None, None, "delivery"),
]


@pytest.mark.parametrize(
    ("case", "kind", "source", "label", "name"), _NAME_CASES, ids=[c[0] for c in _NAME_CASES]
)
def test_a_received_folder_with_no_label_keeps_its_own_name(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    kind: str,
    source: str | None,
    label: str | None,
    name: str,
) -> None:
    """Addendum 2: only a share delivery's source is a folder; every other route keeps the id."""
    _deliver(site)
    with Session(site.engine) as session:
        row = session.get(Intake, "delivery")
        assert row is not None
        row.source_kind = kind
        row.source_ref = source
        row.label = label
        session.commit()
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    destination = site.team / DAY / name
    assert result.output.splitlines() == [f"delivery: handed over to {destination}"], case
    assert os.listdir(site.team / DAY) == [name]


def test_an_adopted_folder_received_with_an_empty_label_keeps_its_name(
    site: Site, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Addendum 2: the route of the owner's case, from adopt to the team's folder."""
    _pin_adoption_clock(monkeypatch)
    from sutradhara.catalog.session import make_read_only_engine
    from sutradhara.intake_adopt import adopt_intake
    from sutradhara.intake_watch import process_landing_once

    source = tmp_path / "eve prog"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"adopt hand-over")
    inode = source.stat().st_ino
    restored, previews = tmp_path / "restored", tmp_path / "previews"
    restored.mkdir()
    previews.mkdir()
    with session_scope(site.engine) as session:
        _pool(session, "a")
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
                handover_team_root=str(site.team),
                handover_name_rule="label-or-id",
            )
        )
    ro = make_read_only_engine(str(site.engine.url))
    try:
        adopted = adopt_intake(
            source,
            landing_root=site.held,
            share_root=tmp_path,
            restored_root=restored,
            previews_root=previews,
            artifactclass="original",
            operator="human",
            engine=ro,
        )
    finally:
        ro.dispose()
    events = process_landing_once(
        site.held,
        engine=site.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=previews,
        cloud_backend_name="none",
        use_lock=False,
    )
    assert [event.event for event in events] == ["intake-registered"]
    with session_scope(site.engine) as session:
        intake = session.get(Intake, adopted.intake_id)
        assert intake.source_kind == "share"
        assert intake.source_ref == str(source)
        # The console's Receive may leave the name empty: the catalogue then holds no label.
        intake.label = None
        folder = handover_fs.date_folder(intake.receive_started_at)
        item = session.scalars(
            select(IngestItem).where(IngestItem.intake_id == adopted.intake_id)
        ).one()
        _cover(session, item, _pool(session, "a"), suffix="adopt")
        _release(session, intake)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    destination = site.team / folder / "eve prog"
    assert result.output.splitlines() == [f"{adopted.intake_id}: handed over to {destination}"]
    assert destination.stat().st_ino == inode


# --- The catch-up: flat hand-overs into their date folders (R8) ------------------------


def _handed_over_flat(
    site: Site,
    monkeypatch: pytest.MonkeyPatch,
    identifier: str = "delivery",
    name: str | None = None,
) -> Path:
    """A delivery handed over before date folders: its folder lies in the team root."""
    _deliver(site, identifier)
    _flat_attempt(site, identifier, name)
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert result.exit_code == 0, result.output
    assert _state(site, identifier) == RetentionState.HANDED_OVER
    return site.team / (name or identifier)


def _catch_up(site: Site, monkeypatch: pytest.MonkeyPatch, *options: str) -> Any:
    return _run_cli(site, monkeypatch, "handover", "date-folders", *options)


def _catalogue(site: Site) -> list[str]:
    import sqlite3

    with sqlite3.connect(str(site.engine.url.database)) as conn:
        return list(conn.iterdump())


def _team_tree(site: Site) -> dict[str, int]:
    """Every name under the team root with its inode."""
    return {str(path.relative_to(site.team)): path.lstat().st_ino for path in site.team.rglob("*")}


def _completion_time(site: Site, identifier: str = "delivery") -> dt.datetime:
    with Session(site.engine) as session:
        return session.scalars(
            select(RetentionEvent.at).where(
                RetentionEvent.intake_id == identifier,
                RetentionEvent.action == "staging_handed_over",
            )
        ).one()


def test_catch_up_plans_without_writing_then_moves(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T7: the dry run changes nothing; ``--apply`` moves each folder under its own name."""
    flat = _handed_over_flat(site, monkeypatch)
    named = _handed_over_flat(site, monkeypatch, "second", "Wedding 12 (second)")
    inodes = (flat.stat().st_ino, named.stat().st_ino)
    # A label given after the hand-over renames nothing.
    with Session(site.engine) as session:
        row = session.get(Intake, "second")
        assert row is not None
        row.label = "Another name"
        session.commit()
    handed_over_at = _completion_time(site)
    receipt = _receipt(site)
    before = (_catalogue(site), _team_tree(site))
    planned = _catch_up(site, monkeypatch)
    assert planned.exit_code == 0, planned.output
    assert planned.output.splitlines() == [
        f"delivery: would move to {site.team / DAY / 'delivery'}",
        f"second: would move to {site.team / DAY / 'Wedding 12 (second)'}",
    ]
    assert (_catalogue(site), _team_tree(site)) == before, "the dry run wrote something"

    renames = _renames(monkeypatch)
    applied = _catch_up(site, monkeypatch, "--apply")
    assert applied.exit_code == 0, applied.output
    assert applied.output.splitlines() == [
        f"delivery: moved to {site.team / DAY / 'delivery'}",
        f"second: moved to {site.team / DAY / 'Wedding 12 (second)'}",
    ]
    assert renames == [
        (str(flat), str(site.team / DAY / "delivery")),
        (str(named), str(site.team / DAY / "Wedding 12 (second)")),
    ]
    assert os.listdir(site.team) == [DAY]
    assert sorted(os.listdir(site.team / DAY)) == ["Wedding 12 (second)", "delivery"]
    assert (site.team / DAY / "delivery").stat().st_ino == inodes[0]
    assert (site.team / DAY / "Wedding 12 (second)").stat().st_ino == inodes[1]
    assert (site.team / DAY / "delivery" / "clip.mov").read_bytes() == b"delivery"
    assert _events(site)[-1] == (
        "handover_relocated",
        {"source_path": str(flat), "destination_path": str(site.team / DAY / "delivery")},
    )
    with Session(site.engine) as session:
        relocation = session.scalars(
            select(RetentionEvent).where(
                RetentionEvent.intake_id == "delivery",
                RetentionEvent.action == "handover_relocated",
            )
        ).one()
        assert relocation.subject_type == "intake"
        assert relocation.subject_id == "delivery"
        prefix, identifier, token = relocation.operation_id.split(":")
        assert (prefix, identifier, len(token)) == ("handover-relocate", "delivery", 36)
    assert _completion_time(site) == handed_over_at, "the hand-over's time is unchanged"
    assert _receipt(site) == receipt, "the receipt keeps the hand-over's path"
    assert _state(site) == RetentionState.HANDED_OVER
    # Safe to run again: nothing is left to do, and nothing more is written.
    count = _event_count(site)
    again = _catch_up(site, monkeypatch, "--apply")
    assert again.exit_code == 0, again.output
    assert again.output == ""
    assert renames[2:] == []
    assert _event_count(site) == count


_LEFT_CASES = [
    ("renamed away", "absent"),
    ("another inode", "other-inode"),
    ("named like its date folder", "named-like-its-date-folder"),
    ("name taken", "taken"),
    ("name taken in other capitals", "taken"),
    ("date folder is a file", "handover-destination:date-folder"),
    ("no start and no day in the id", "no-receive-start"),
]


@pytest.mark.parametrize(("case", "reason"), _LEFT_CASES, ids=[c[0] for c in _LEFT_CASES])
def test_catch_up_leaves_what_it_cannot_move(
    site: Site, monkeypatch: pytest.MonkeyPatch, case: str, reason: str
) -> None:
    """T7: a delivery that is left is listed, nothing is touched, and the run exits 1."""
    name = DAY if case == "named like its date folder" else None
    flat = _handed_over_flat(site, monkeypatch, name=name)
    if case == "renamed away":
        os.rename(flat, site.team / "renamed by the team")
    elif case == "another inode":
        os.rename(flat, site.team.parent / "the-original-folder")
        flat.mkdir()
        (flat / "other.mov").write_bytes(b"another folder")
    elif case.startswith("name taken"):
        (site.team / DAY).mkdir()
        (site.team / DAY / ("DELIVERY" if "capitals" in case else "delivery")).mkdir()
    elif case == "date folder is a file":
        (site.team / DAY).write_bytes(b"theirs")
    elif case.startswith("no start"):
        _set_start(site, "delivery", None)
    renames = _renames(monkeypatch)
    before = (_catalogue(site), _team_tree(site))
    for options in ((), ("--apply",)):
        result = _catch_up(site, monkeypatch, *options)
        assert result.exit_code == 1, result.output
        assert result.output.splitlines() == [f"delivery: left: {reason}", "left: 1"]
        assert (_catalogue(site), _team_tree(site)) == before, options
    assert renames == []


def test_catch_up_completes_a_move_whose_record_was_lost(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T7: a crash after the rename is completed by the next run without a rename."""
    flat = _handed_over_flat(site, monkeypatch)
    inode = flat.stat().st_ino
    real = retention._add_event
    crashed: list[str] = []

    def crashing(session: Session, **fields: Any) -> RetentionEvent:
        if fields["action"] == "handover_relocated" and not crashed:
            crashed.append(fields["action"])
            raise RuntimeError("simulated crash at the relocation's event")
        return real(session, **fields)

    monkeypatch.setattr(retention, "_add_event", crashing)
    first = _catch_up(site, monkeypatch, "--apply")
    assert isinstance(first.exception, RuntimeError), first.output
    destination = site.team / DAY / "delivery"
    assert destination.stat().st_ino == inode, "the folder was renamed"
    assert "handover_relocated" not in _actions(site)
    renames = _renames(monkeypatch)
    planned = _catch_up(site, monkeypatch)
    assert planned.exit_code == 0, planned.output
    assert planned.output.splitlines() == [f"delivery: would record at {destination}"]
    assert "handover_relocated" not in _actions(site)
    second = _catch_up(site, monkeypatch, "--apply")
    assert second.exit_code == 0, second.output
    assert second.output.splitlines() == [f"delivery: recorded at {destination}"]
    assert renames == [], "no rename"
    assert _events(site)[-1] == (
        "handover_relocated",
        {"source_path": str(flat), "destination_path": str(destination)},
    )
    assert destination.stat().st_ino == inode


def _write_sentinel(site: Site, identifier: str, created_at: str) -> None:
    (site.held / identifier / "intake.json").write_text(
        json.dumps({"intake_id": identifier, "created_at": created_at})
    )


def test_catch_up_fills_a_missing_start_by_registrations_rule(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T7: a start is filled from ``intake.json``; one that left the id's day is not counted."""
    counted, resumed, pending = (f"20261201-ops-{letter * 32}" for letter in "abc")
    for identifier in (counted, resumed):
        _handed_over_flat(site, monkeypatch, identifier)
    _deliver(site, pending, released=False)
    for identifier in (counted, resumed, pending):
        _set_start(site, identifier, None)
    _write_sentinel(site, counted, "2026-12-01T20:00:00+00:00")
    _write_sentinel(site, resumed, "2026-12-02T01:00:00+00:00")
    _write_sentinel(site, pending, "2026-12-01T06:00:00+00:00")
    moves = [
        (counted, site.team / "2026-Dec-02" / counted),
        (resumed, site.team / "2026-Dec-01" / resumed),
    ]
    before = (_catalogue(site), _team_tree(site))
    planned = _catch_up(site, monkeypatch)
    assert planned.exit_code == 0, planned.output
    assert planned.output.splitlines() == [
        f"{counted}: would fill start 2026-12-01T20:00:00+00:00",
        f"{counted}: would move to {moves[0][1]}",
        f"{resumed}: would move to {moves[1][1]}",
        f"{pending}: would fill start 2026-12-01T06:00:00+00:00",
    ]
    assert (_catalogue(site), _team_tree(site)) == before
    applied = _catch_up(site, monkeypatch, "--apply")
    assert applied.exit_code == 0, applied.output
    assert applied.output.splitlines() == [
        f"{counted}: start filled 2026-12-01T20:00:00+00:00",
        f"{counted}: moved to {moves[0][1]}",
        f"{resumed}: moved to {moves[1][1]}",
        f"{pending}: start filled 2026-12-01T06:00:00+00:00",
    ]
    for _, destination in moves:
        assert (destination / "clip.mov").exists()
    with Session(site.engine) as session:
        starts = {
            identifier: session.get(Intake, identifier).receive_started_at
            for identifier in (counted, resumed, pending)
        }
    assert starts == {
        counted: dt.datetime(2026, 12, 1, 20, 0),
        resumed: None,
        pending: dt.datetime(2026, 12, 1, 6, 0),
    }
    assert (site.held / pending / "data" / "clip.mov").exists(), "a pending delivery stays held"
    again = _catch_up(site, monkeypatch, "--apply")
    assert (again.exit_code, again.output) == (0, "")


def test_catch_up_leaves_a_flat_attempt_to_the_hand_over(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T7: a recorded flat attempt is completed flat by the hand-over, then moved."""
    _deliver(site)
    _flat_attempt(site)
    for options in ((), ("--apply",)):
        left = _catch_up(site, monkeypatch, *options)
        assert left.exit_code == 1, left.output
        assert left.output.splitlines() == ["delivery: left: pending", "left: 1"]
    assert (site.held / "delivery" / "data" / "clip.mov").exists()
    assert os.listdir(site.team) == []
    assert _run_cli(site, monkeypatch, "handover", "run").exit_code == 0
    assert os.listdir(site.team) == ["delivery"]
    moved = _catch_up(site, monkeypatch, "--apply")
    assert moved.exit_code == 0, moved.output
    assert moved.output.splitlines() == [f"delivery: moved to {site.team / DAY / 'delivery'}"]
    assert os.listdir(site.team) == [DAY]


@pytest.mark.parametrize("name", ["EBUSY", "EACCES"])
def test_catch_up_goes_on_past_a_folder_in_use(
    site: Site, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """T7: a rename the server refuses leaves that folder; the next one still moves."""
    _handed_over_flat(site, monkeypatch, "busy")
    _handed_over_flat(site, monkeypatch, "fine")
    real = handover_fs.rename_noreplace

    def in_use(source: Path, destination: Path) -> None:
        if Path(source).name == "busy":
            raise OSError(getattr(errno, name), "simulated")
        real(source, destination)

    monkeypatch.setattr(handover_fs, "rename_noreplace", in_use)
    result = _catch_up(site, monkeypatch, "--apply")
    assert result.exit_code == 1, result.output
    assert result.output.splitlines() == [
        f"busy: left: busy {name}",
        f"fine: moved to {site.team / DAY / 'fine'}",
        "left: 1",
    ]
    assert sorted(os.listdir(site.team)) == sorted([DAY, "busy"])
    assert _actions(site, "busy")[-1] == "staging_handed_over"
    monkeypatch.setattr(handover_fs, "rename_noreplace", real)
    last = _catch_up(site, monkeypatch, "--apply")
    assert last.exit_code == 0, last.output
    assert last.output.splitlines() == [f"busy: moved to {site.team / DAY / 'busy'}"]
    assert os.listdir(site.team) == [DAY]


def test_catch_up_ends_at_a_share_fault(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """T7: a transient share error is no verdict: the run ends and a rerun goes on."""
    _handed_over_flat(site, monkeypatch, "first")
    _handed_over_flat(site, monkeypatch, "second")
    real = handover_fs.rename_noreplace

    def timed_out(source: Path, destination: Path) -> None:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(handover_fs, "rename_noreplace", timed_out)
    result = _catch_up(site, monkeypatch, "--apply")
    assert result.exit_code == 1, result.output
    assert result.output.splitlines() == ["first: share fault, run ended"]
    assert "handover_relocated" not in _actions(site, "first") + _actions(site, "second")
    monkeypatch.setattr(handover_fs, "rename_noreplace", real)
    again = _catch_up(site, monkeypatch, "--apply")
    assert again.exit_code == 0, again.output
    assert sorted(os.listdir(site.team / DAY)) == ["first", "second"]


def test_catch_up_checks_its_settings_and_the_share_first(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R8: a wrong setting or an unavailable share ends the run before anything is written."""
    _handed_over_flat(site, monkeypatch)
    before = (_catalogue(site), _team_tree(site))
    wrong = [
        ("SUTRA_SHARE_KIND", "smb"),
        ("SUTRA_HANDOVER_DATE_FORMAT", "%a"),
        ("SUTRA_WINDOW_TIMEZONE", "Mars/Phobos"),
        ("SUTRA_INCOMING_ROOT", "01-incoming"),
    ]
    for variable, value in wrong:
        with monkeypatch.context() as patch:
            patch.setenv(variable, value)
            refused = _catch_up(site, patch, "--apply")
        assert refused.exit_code == 1, refused.output
        assert variable in refused.output
        assert (_catalogue(site), _team_tree(site)) == before
    with monkeypatch.context() as patch:
        patch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(site.held / "absent")]))
        unavailable = _catch_up(site, patch, "--apply")
    assert unavailable.exit_code == 1, unavailable.output
    assert unavailable.output.splitlines() == ["share unavailable: nothing read, nothing moved"]
    assert (_catalogue(site), _team_tree(site)) == before


def test_catch_up_uses_the_dated_ancestor_too(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """Addendum 2: the catch-up dates a delivery by the same rule as the hand-over."""
    root = site.team.parent / "01-incoming"
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(root))
    flat = _handed_over_flat(site, monkeypatch)
    _set_source(site, "delivery", f"{root}/2026-Nov-22/eve prog")
    inode = flat.stat().st_ino
    applied = _catch_up(site, monkeypatch, "--apply")
    assert applied.exit_code == 0, applied.output
    destination = site.team / "2026-Nov-22" / "delivery"
    assert applied.output.splitlines() == [f"delivery: moved to {destination}"]
    assert destination.stat().st_ino == inode
