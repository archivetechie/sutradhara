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
import stat
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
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
from tests.test_handover_gate import _cover, _seed, _witnesses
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
    _check_first_move(site, monkeypatch)


def _check_first_move(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site, label="Wedding 12")
    staging_root = site.held / "delivery"
    inode = (staging_root / "data").stat().st_ino
    result = _run_cli(site, monkeypatch, "handover", "run")
    assert not (staging_root / "data").exists(), "S is gone"
    destination = site.team / "Wedding 12"
    assert destination.stat().st_ino == inode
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
        prepared.append(len(list(staging_root.glob("handed-over.json.*.tmp"))) == 1)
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
            f"fine: handed over to {site.team / 'fine'}",
        ]
    )
    assert (site.team / "fine" / "clip.mov").exists()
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
    assert (site.team / "delivery" / "clip.mov").exists()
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


def test_the_second_name_must_be_safe_too(site: Site) -> None:
    """D-C3a2-2: a taken name whose second choice the server would not store holds."""
    label = "L" * 195
    _deliver(site, "long-label", label=label)
    (site.team / label).mkdir()
    assert handover_fs.safe_component(label)
    assert not handover_fs.safe_component(f"{label} (long-label)")
    result = _handover(site, "long-label")
    assert "handover_attempted" not in _actions(site, "long-label"), "no attempt row"
    assert (site.held / "long-label" / "data" / "clip.mov").exists(), "nothing renamed"
    assert os.listdir(site.team) == [label]
    assert os.listdir(site.team / label) == []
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
    assert receipt["destination_path"] == str(site.team / "delivery") == result.destination_path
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


def test_first_move_on_a_cifs_mount(cifs_site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    """H18: H1 on the real share, with the real ``share_identity``."""
    _check_first_move(cifs_site, monkeypatch)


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


_NO_SERVER_INODES = ("handover-share:no-server-inodes",)


def _flipping_mount(
    monkeypatch: pytest.MonkeyPatch, site: Site, *, failing: tuple[str, int] | None = None
) -> Callable[[], None]:
    """Kind ``cifs`` on a mount that stops giving the server's inode numbers.

    Returns ``arm``. A share check reads the identity of the held folder and then
    of the team root. Once armed, the mount flips as that read of the team root
    returns: the share check of that look or reservation still passes, and every
    read after it reports ``server_inodes=False``, as a mount does until the share
    is mounted again. With ``failing=(folder, errno)`` a read of that folder
    (``"held"`` or ``"team"``) after the flip raises that error instead.
    """
    _cifs(monkeypatch)
    serving = handover_fs.share_identity
    armed: list[bool] = []
    flipped: list[bool] = []

    def identity(path: Path | str) -> handover_fs.ShareIdentity:
        found = serving(path)
        if flipped:
            folder = "team" if Path(path) == site.team else "held"
            if failing is not None and failing[0] == folder:
                raise OSError(failing[1], "simulated", str(path))
            return handover_fs.ShareIdentity(found.magic, found.device, False)
        if armed and Path(path) == site.team:
            flipped.append(True)
        return found

    monkeypatch.setattr(handover_fs, "share_identity", identity)
    return lambda: armed.append(True)


def test_a_flip_under_the_locked_confirmation_records_no_unresolved_move(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T1: a mismatch seen after the mount flipped proves nothing.

    The look with no lock classifies ``unresolved`` while the mount still gives
    the server's numbers. The flip is armed before the first lock of the pass, the
    one ``confirm_unresolved`` takes, so it comes in that lock's own look: after
    its share check has passed and before the re-read behind its two ``lstat``s.
    """
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    _attempted(site, monkeypatch)
    _replace_source(site)
    source, original = site.held / "delivery" / "data", site.held.parent / "the-original-data"
    inodes = (source.stat().st_ino, original.stat().st_ino)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert "handover_unresolved" not in _actions(site), "no handover_unresolved"
    assert _state(site) == RetentionState.RELEASED
    assert result.reasons == _NO_SERVER_INODES
    assert calls == [1], "the confirmation's lock, then the hold at the pre-pass"
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert (source.stat().st_ino, original.stat().st_ino) == inodes, "both untouched"
    assert os.listdir(source) == ["other.mov"]
    assert (source / "other.mov").read_bytes() == b"another directory"
    assert (original / "clip.mov").read_bytes() == b"delivery"
    assert os.listdir(site.team) == []


def test_a_flip_in_the_lock_that_renames_renames_nothing(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T2 (i): an apparent match seen after the mount flipped is no match.

    The source has its recorded inode and the destination is absent: a retry. The
    flip is armed before the second lock of the pass, the one that renames, so it
    comes in ``validate``: after its share check has passed and before the re-read
    behind the classification's two ``lstat``s.
    """
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source = site.held / "delivery" / "data"
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert renames == [], "nothing is renamed"
    assert source.stat().st_ino == inode, "S in place"
    assert os.listdir(site.team) == []
    assert "staging_handed_over" not in _actions(site)
    assert _state(site) == RetentionState.RELEASED
    assert result.reasons == _NO_SERVER_INODES
    assert calls == [1, 2]
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]


def test_a_flip_in_the_lock_that_renames_completes_nothing(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T2 (ii): a move made by hand is not completed on a flipped mount.

    The source was renamed to the recorded destination: a completion. The flip is
    placed as in (i), in ``validate`` under the second lock of the pass.
    """
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source, destination = site.held / "delivery" / "data", site.team / "delivery"
    os.rename(source, destination)
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert "staging_handed_over" not in _actions(site), "no staging_handed_over"
    assert _state(site) == RetentionState.RELEASED
    assert result.reasons == _NO_SERVER_INODES
    assert calls == [1, 2]
    assert _actions(site) == ["handover_attempted", "staging_purge_held"]
    assert renames == []
    assert destination.stat().st_ino == inode
    assert not source.exists()
    assert not (site.held / "delivery" / "handed-over.json").exists()


def test_a_flip_inside_the_reservation_records_no_attempt(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T3: a first move records no inode number read from a flipped mount.

    The flip is armed before the first lock of the pass, the reservation's, so it
    comes inside ``reserve``: after its own share check has passed and before the
    re-read that precedes the ``handover_attempted`` event.
    """
    arm = _flipping_mount(monkeypatch, site)
    _deliver(site)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert _actions(site) == ["staging_purge_held"], "no handover_attempted"
    assert (site.held / "delivery" / "data" / "clip.mov").exists(), "S in place"
    assert os.listdir(site.team) == []
    assert _state(site) == RetentionState.RELEASED
    assert result.reasons == _NO_SERVER_INODES
    assert calls == [1]
    # The share check holds every later pass, and the change rule keeps it quiet.
    assert _handover(site).reasons == _NO_SERVER_INODES
    assert _actions(site) == ["staging_purge_held"]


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
    destination = site.team / "delivery"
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
        f"first: handed over to {site.team / 'first'}",
        f"second: handed over to {site.team / 'second'}",
    ]
    assert sorted(os.listdir(site.team)) == ["first", "second"]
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
        f"delivery: handed over to {site.team / 'delivery'}",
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
        derived = _add_original(session, site, intake, "clip.jpg", {})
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
    assert not (site.team / "delivery").exists(), "D absent"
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

    def down(path: Path | str) -> handover_fs.ShareIdentity:
        raise OSError(errno.ETIMEDOUT, "simulated")

    monkeypatch.setattr(handover_fs, "share_identity", down)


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
                other, row, site.held / "delivery", destination=site.team / "delivery"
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
    monkeypatch: pytest.MonkeyPatch, lookup_name: str, target: Path
) -> Callable[[], None]:
    """Arm at a deciding lock, then flip CIFS inode reporting after the target's lookup."""
    _cifs(monkeypatch)
    lookup = getattr(retention, lookup_name)

    def watched(path: Path, *args: str) -> tuple[os.stat_result | None, str | None]:
        result = lookup(path, *args)
        if path == target:
            _replace_identity(monkeypatch, server_inodes=False)
            monkeypatch.setattr(retention, lookup_name, lookup)
        return result

    return lambda: monkeypatch.setattr(retention, lookup_name, watched)


def test_retry_rereads_the_mount_after_the_destination_lookup(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    arm = _flip_after_lookup(monkeypatch, "_lstat_or_absent", site.team / "delivery")
    _deliver(site)
    inode = _attempted(site, monkeypatch)
    source = site.held / "delivery" / "data"
    renames = _renames(monkeypatch)
    calls = _before_lock(monkeypatch, {2: arm})
    result = _handover(site)
    assert renames == [], "nothing is renamed"
    assert source.stat().st_ino == inode
    assert os.listdir(site.team) == []
    assert result.reasons == _NO_SERVER_INODES
    assert _state(site) == RetentionState.RELEASED
    assert calls == [1, 2]


def test_reservation_rereads_the_mount_after_the_source_lookup(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = site.held / "delivery" / "data"
    arm = _flip_after_lookup(monkeypatch, "_lstat_source", source)
    _deliver(site)
    calls = _before_lock(monkeypatch, {1: arm})
    result = _handover(site)
    assert "handover_attempted" not in _actions(site), "no handover_attempted"
    assert (source / "clip.mov").exists()
    assert os.listdir(site.team) == []
    assert result.reasons == _NO_SERVER_INODES
    assert _state(site) == RetentionState.RELEASED
    assert calls == [1]


@pytest.mark.parametrize("case", ["label", "collision", "unsafe-id-boundary"])
def test_adopt_real_handover_preserves_original_folder(site, tmp_path, case):
    """T11 fixture coverage witnesses exercise hand-over, not a real tape read-back."""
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
        item = session.scalars(
            select(IngestItem).where(IngestItem.intake_id == result.intake_id)
        ).one()
        _cover(session, item, _pool(session, "a"), suffix="adopt")
        _release(session, intake)
    if case == "collision":
        occupied = site.team / label
        occupied.mkdir()
        (occupied / "foreign").write_bytes(b"foreign")
        expected = site.team / f"{label} ({result.intake_id})"
    elif case == "unsafe-id-boundary":
        assert len(result.intake_id.encode()) == 200
        expected = site.team / result.intake_id
    else:
        expected = site.team / label
    moved = _handover(site, result.intake_id)
    assert moved.handed_over, moved
    assert moved.destination_path == str(expected)
    assert expected.stat().st_ino == inode
    assert (expected / "clip.mov").read_bytes() == b"adopt hand-over"
    assert {path.name for path in expected.iterdir()} == {"clip.mov", "empty"}
    assert not (result.path / "data").exists()
    if case == "collision":
        assert (site.team / label / "foreign").read_bytes() == b"foreign"
