"""Exercise receive staging cleanup through sweep, listing, commit and upload.

The plants model both Samba-visible directories and client-visible links. Assert
surviving content before logs, so a warning cannot conceal a destructive cleanup.
"""

from __future__ import annotations

import datetime as dt
import errno
import logging
import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine

from sutradhara._proto import intake_pb2
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc import server as server_module
from sutradhara.grpc import servicer as servicer_module
from sutradhara.grpc import store
from sutradhara.grpc.incoming import TEMP_NAME, new_temp_name
from sutradhara.grpc.server import sweep_landing_once
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
from tests.test_grpc_servicer import _authorize_receive_intent, _c1_upload, _FakeContext

LOGGER = "sutradhara.grpc.incoming"
OLD_TEMP = "0123456789abcdef0123456789abcdef.tmp"
FRESH_TEMP = "fedcba9876543210fedcba9876543210.tmp"
DIRECTORY_TEMP = "11111111111111111111111111111111.tmp"


def _age(path: Path) -> None:
    old = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=25)).timestamp()
    os.utime(path, (old, old))


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == LOGGER and record.levelno == logging.WARNING
    ]


def test_g1_sweep_preserves_server_side_link_contents(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    landing = tmp_path / "landing"
    incoming = landing / "I1" / ".incoming"
    delivery = incoming / "OLD"
    (delivery / "data").mkdir(parents=True)
    (delivery / "intake.json").write_bytes(b'{"status":"complete"}')
    (delivery / "data" / "clip.mov").write_bytes(b"delivery video")
    _age(delivery)
    team = incoming / "team.mov"
    team.write_bytes(b"team video")
    _age(team)
    directory = incoming / DIRECTORY_TEMP
    directory.mkdir()
    (directory / "f").write_bytes(b"directory content")
    _age(directory)
    old_temp = incoming / OLD_TEMP
    old_temp.write_bytes(b"old partial")
    _age(old_temp)
    fresh_temp = incoming / FRESH_TEMP
    fresh_temp.write_bytes(b"fresh partial")

    sweep_landing_once(landing)

    assert (delivery / "data" / "clip.mov").read_bytes() == b"delivery video"
    assert (delivery / "intake.json").read_bytes() == b'{"status":"complete"}'
    assert team.read_bytes() == b"team video"
    assert (directory / "f").read_bytes() == b"directory content"
    assert not old_temp.exists()
    assert fresh_temp.read_bytes() == b"fresh partial"
    assert sorted(_warnings(caplog)) == sorted(
        f"incoming guard left an entry in place: {path}" for path in (delivery, team, directory)
    )


def test_g2_sweep_refuses_visible_directory_links(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    landing = tmp_path / "landing"
    delivery = landing / "D"
    (delivery / "data").mkdir(parents=True)
    (delivery / "intake.json").write_bytes(b'{"status":"complete"}')
    (delivery / "data" / "clip.mov").write_bytes(b"delivery video")
    _age(delivery)
    team = tmp_path / "team" / "T1"
    team.mkdir(parents=True)
    (team / "f").write_bytes(b"team content")
    _age(team)
    first = landing / "I1" / ".incoming"
    first.parent.mkdir()
    first.symlink_to("..", target_is_directory=True)
    second = landing / "I2" / ".incoming"
    second.parent.mkdir()
    second.symlink_to("../../team", target_is_directory=True)
    outside = tmp_path / "outside" / ".incoming" / OLD_TEMP
    outside.parent.mkdir(parents=True)
    outside.write_bytes(b"outside partial")
    _age(outside)
    alias = landing / "alias"
    alias.symlink_to("../outside", target_is_directory=True)

    sweep_landing_once(landing)

    assert (delivery / "data" / "clip.mov").read_bytes() == b"delivery video"
    assert (delivery / "intake.json").read_bytes() == b'{"status":"complete"}'
    assert (team / "f").read_bytes() == b"team content"
    assert outside.read_bytes() == b"outside partial"
    assert first.is_symlink()
    assert second.is_symlink()
    assert alias.is_symlink()
    assert sorted(_warnings(caplog)) == sorted(
        f"incoming guard left a link in place: {path}" for path in (first, second, alias)
    )


def test_g3_sweep_preserves_leaf_links(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    landing = tmp_path / "landing"
    incoming = landing / "A" / ".incoming"
    incoming.mkdir(parents=True)
    outside = tmp_path / "outside"
    directory = outside / "keepdir"
    directory.mkdir(parents=True)
    (directory / "f").write_bytes(b"outside directory content")
    _age(directory)
    target = outside / "keep.mov"
    target.write_bytes(b"outside video")
    _age(target)
    file_link = incoming / OLD_TEMP
    file_link.symlink_to(target)
    directory_link = incoming / "escape"
    directory_link.symlink_to(directory, target_is_directory=True)

    sweep_landing_once(landing)

    assert target.read_bytes() == b"outside video"
    assert (directory / "f").read_bytes() == b"outside directory content"
    assert file_link.is_symlink()
    assert directory_link.is_symlink()
    assert sorted(_warnings(caplog)) == sorted(
        f"incoming guard left an entry in place: {path}" for path in (file_link, directory_link)
    )


def test_g4_sweep_hidden_and_search_only_children(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    landing = tmp_path / "landing"
    hidden = landing / ".hid" / ".incoming" / OLD_TEMP
    hidden.parent.mkdir(parents=True)
    hidden.write_bytes(b"hidden partial")
    _age(hidden)
    search_only = landing / "xonly"
    temporary = search_only / ".incoming" / OLD_TEMP
    temporary.parent.mkdir(parents=True)
    temporary.write_bytes(b"search-only partial")
    _age(temporary)
    search_only.chmod(0o111)
    try:
        sweep_landing_once(landing)

        assert not hidden.exists()
        assert hidden.parent.is_dir()
        assert not temporary.exists()
        assert temporary.parent.is_dir()
        assert _warnings(caplog) == []
    finally:
        search_only.chmod(0o755)


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def receive(engine: Engine, tmp_path: Path):
    """Claim a fresh streaming intake; callers upload before planting staging."""
    fingerprint = "AA" * 32
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session, device_id="mac-1", cert_fingerprint=fingerprint, operator="ada"
        )
    _authorize_receive_intent(engine, key="guard", device_id="mac-1")
    service = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
        )
    )
    context = _FakeContext("mac-1", fingerprint)
    start = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="guard",
            source_plan_digest="a" * 64,
            artifactclass="video-master",
            source_kind="card",
        ),
        context,
    )
    request = intake_pb2.CommitIntakeRequest(
        intake_id=start.intake_id,
        receive_facts=intake_pb2.ReceiveFacts(
            canonicalization_version="receive-bagit-path-v2", skipped_count=0
        ),
    )
    return service, context, request


def _plant_foreign_entries(incoming: Path) -> Path:
    (incoming / "OLD").mkdir()
    (incoming / "OLD" / "f").write_bytes(b"old folder content")
    (incoming / "notes.txt").write_bytes(b"notes content")
    temporary = incoming / FRESH_TEMP
    temporary.write_bytes(b"fresh partial")
    return temporary


def test_g5_listing_preserves_foreign_entries(receive, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    service, context, request = receive
    _c1_upload(service, context, request)
    incoming = service.config.landing_root / request.intake_id / ".incoming"
    temporary = _plant_foreign_entries(incoming)

    service.ListIntakeFiles(intake_pb2.ListIntakeFilesRequest(intake_id=request.intake_id), context)

    assert (incoming / "OLD" / "f").read_bytes() == b"old folder content"
    assert (incoming / "notes.txt").read_bytes() == b"notes content"
    assert not temporary.exists()
    assert sorted(_warnings(caplog)) == sorted(
        f"incoming guard left an entry in place: {incoming / name}" for name in ("OLD", "notes.txt")
    )


def test_g6_commit_preserves_foreign_entries_and_inode(
    receive, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    service, context, request = receive
    _c1_upload(service, context, request)
    incoming = service.config.landing_root / request.intake_id / ".incoming"
    temporary = _plant_foreign_entries(incoming)
    inode = incoming.stat().st_ino

    result = service.CommitIntake(request, context)

    assert (incoming / "OLD" / "f").read_bytes() == b"old folder content"
    assert (incoming / "notes.txt").read_bytes() == b"notes content"
    assert not temporary.exists()
    assert incoming.is_dir()
    assert incoming.stat().st_ino == inode
    assert result.status == "verifying"
    assert sorted(_warnings(caplog)) == sorted(
        f"incoming guard left an entry in place: {incoming / name}" for name in ("OLD", "notes.txt")
    )


def test_g6_commit_refuses_incoming_link(
    receive, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    service, context, request = receive
    _c1_upload(service, context, request)
    intake_dir = service.config.landing_root / request.intake_id
    incoming = intake_dir / ".incoming"
    incoming.rmdir()
    target = tmp_path / "outside"
    target.mkdir()
    (target / "g").write_bytes(b"outside content")
    incoming.symlink_to(target, target_is_directory=True)

    # Direct RPC invocation re-raises OSError; the network would map it to UNKNOWN.
    with pytest.raises(OSError, match=r"Not a directory|Cannot call rmtree on a symbolic link"):
        service.CommitIntake(request, context)

    assert (target / "g").read_bytes() == b"outside content"
    assert not (intake_dir / "intake.json").exists()
    assert _warnings(caplog) == [f"incoming guard left a link in place: {incoming}"]


def test_g7_generated_names_match_guard() -> None:
    for _ in range(100):
        assert TEMP_NAME.fullmatch(new_temp_name())


def test_g7_upload_uses_shared_name(receive, monkeypatch: pytest.MonkeyPatch) -> None:
    service, context, request = receive
    incoming = service.config.landing_root / request.intake_id / ".incoming"
    monkeypatch.setattr(servicer_module, "new_temp_name", lambda: FRESH_TEMP, raising=False)
    observed = False

    def chunks():
        nonlocal observed
        yield intake_pb2.FileChunk(
            intake_id=request.intake_id,
            relpath="clip.mov",
            data=b"video",
            offset=0,
            file_size=5,
            is_last=False,
        )
        observed = True
        assert sorted(path.name for path in incoming.iterdir()) == [FRESH_TEMP]
        yield intake_pb2.FileChunk(
            intake_id=request.intake_id,
            relpath="clip.mov",
            offset=5,
            is_last=True,
        )

    service.UploadFile(chunks(), context)
    assert observed


def test_g8_sweep_skips_replaced_incoming(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A different real directory must not inherit the pre-open sweep decision."""
    caplog.set_level(logging.WARNING, logger=LOGGER)
    landing = tmp_path / "landing"
    incoming = landing / "I1" / ".incoming"
    incoming.mkdir(parents=True)
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    (replacement / OLD_TEMP).write_bytes(b"replacement partial")
    _age(replacement / OLD_TEMP)
    original = tmp_path / "original"
    real_open = server_module.open_incoming
    swapped = False

    def swap_before_open(parent_fd: int, path: Path, *, log_entry: bool = True) -> int:
        nonlocal swapped
        assert path == incoming
        incoming.rename(original)
        replacement.rename(incoming)
        swapped = True
        return real_open(parent_fd, path, log_entry=log_entry)

    monkeypatch.setattr(server_module, "open_incoming", swap_before_open)

    sweep_landing_once(landing)

    assert (incoming / OLD_TEMP).read_bytes() == b"replacement partial"
    assert swapped
    assert _warnings(caplog) == [f"incoming guard left a link in place: {incoming}"]


def test_g9_listing_closes_child_when_parent_close_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Inject a parent-close error without leaking test-owned descriptors."""
    intake_dir = tmp_path / "landing" / "I1"
    (intake_dir / ".incoming").mkdir(parents=True)
    real_open_child = servicer_module.open_child_directory
    real_close = os.close
    opened: dict[str, int] = {}
    closed: list[int] = []
    raised = False

    def record_child(parent_fd: int, name: str, path: Path) -> int:
        child_fd = real_open_child(parent_fd, name, path)
        opened.update(parent=parent_fd, child=child_fd)
        return child_fd

    def fail_parent_close(fd: int) -> None:
        nonlocal raised
        real_close(fd)
        closed.append(fd)
        if fd == opened.get("parent") and not raised:
            raised = True
            raise OSError(errno.EIO, "parent close failed")

    monkeypatch.setattr(servicer_module, "open_child_directory", record_child)
    monkeypatch.setattr(servicer_module.os, "close", fail_parent_close)

    try:
        with pytest.raises(OSError, match="parent close failed"):
            servicer_module._clear_incoming(intake_dir)

        assert raised
        assert opened["child"] in closed
        with pytest.raises(OSError, match="Bad file descriptor") as child_error:
            os.fstat(opened["child"])
        assert child_error.value.errno == errno.EBADF
    finally:
        if "child" in opened and opened["child"] not in closed:
            real_close(opened["child"])
