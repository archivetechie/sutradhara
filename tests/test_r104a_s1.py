"""R104(a) step 1. File-backed hand-over with simulated mount facts and SMB answers."""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
import stat
import struct
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from sqlalchemy import Engine
from sqlalchemy.orm import Session

from sutradhara import handover_fs as fs
from sutradhara import retention as r
from sutradhara import retention_journal as journal
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import RetentionState
from sutradhara.cli import retention as cli_retention
from sutradhara.cli.main import cli
from sutradhara_receive.transient import ShareTransientError
from tests import test_archive_report as reports
from tests import test_handover_move as moves
from tests import test_u5_5b_no_server_inodes_words as words
from tests.api.conftest import api_engine as api_engine
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_delivery_journey import TIMES, _event, _s1_now
from tests.test_archive_report import world as world
from tests.test_grpc_readback import _AUTOFS_ROW, _AUTOMOUNTED_ROW, _BIND_ROW
from tests.test_handover_gate import DAY
from tests.test_handover_move import Site
from tests.test_handover_move import catalog_template as catalog_template
from tests.test_handover_move import site as site
from tests.test_occurrence_coverage import _intake

MAX = (1 << 64) - 1
TICKS = MAX - 2
PAIR = MAX - 1, TICKS
R1 = "no-recorded-creation-time"
WRONG = "handover-identity:EXDEV"
FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_link = os.readlink
_share_mount = getattr(fs, "share_mount", None)


def _path(fd: int) -> Path:
    return Path(_link(f"/proc/self/fd/{fd}"))


def _source(site: Site, identifier: str = "delivery") -> Path:
    return site.held / identifier / "data"


def _dest(site: Site, identifier: str = "delivery") -> Path:
    return site.team / DAY / identifier


def _receipt(site: Site) -> Path:
    return _source(site).parent / "handed-over.json"


def _reply(data: bytearray, pair: tuple[int, int], name: bytes) -> None:
    struct.pack_into("=I", data, 16, max(104, 100 + len(name)))
    struct.pack_into("<Q", data, 24, pair[1])
    struct.pack_into("<I", data, 24 + 32, 0x10)
    data[24 + 61] = 1
    struct.pack_into("<Q", data, 24 + 64, pair[0])
    struct.pack_into("<I", data, 24 + 96, len(name))
    data[124 : 124 + len(name)] = name


class _Server:
    """Map real descriptors to replies. Only explicitly seeded objects share a number."""

    def __init__(self, patch: pytest.MonkeyPatch, root: Path) -> None:
        self.root = root
        self.calls: list[Path] = []
        self.fds: list[int] = []
        self.pairs: dict[int, tuple[int, int]] = {}
        self.edit: Callable[[Path, bytearray], None] | None = None
        self.mounts = root / "mount table"
        fd = os.open(root, FLAGS)
        try:
            self.mid = next(
                line.split()[1]
                for line in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
                if line.startswith("mnt_id:")
            )
        finally:
            os.close(fd)
        self.device = root.stat().st_dev
        self.flag(True)
        patch.setenv("SUTRA_SHARE_KIND", "cifs")
        patch.setattr(fs, "_MOUNTINFO", str(self.mounts))
        patch.setattr(fs, "_statfs_magic", lambda path: moves.CIFS_MAGIC)
        if hasattr(fs, "_fstatfs_magic"):
            patch.setattr(fs, "_fstatfs_magic", lambda fd: moves.CIFS_MAGIC)
        # The base site fixture can override the host's magic on overlayfs.
        patch.setattr(
            fs,
            "share_identity",
            lambda path: fs.ShareIdentity(
                moves.CIFS_MAGIC, os.stat(path).st_dev, "serverino" in fs._mount_options(str(path))
            ),
        )
        if hasattr(fs, "share_mount"):
            patch.setattr(
                fs,
                "share_mount",
                lambda path: fs.ShareMount(moves.CIFS_MAGIC, os.stat(path).st_dev),
            )
        patch.setattr(fcntl, "ioctl", self.answer)

    def flag(self, on: bool) -> None:
        mount = str(self.root).replace(" ", r"\040")
        options = "serverino" if on else "noserverino"
        self.mounts.write_text(
            f"{self.mid} 1 {os.major(self.device)}:{os.minor(self.device)} / {mount} rw - cifs //example/store rw,{options}\n"
        )

    def answer(self, fd: int, code: int, data: bytearray, mutate: bool = True) -> int:
        path = _path(fd)
        self.calls.append(path)
        self.fds.append(fd)
        assert code == 0xC018CF07
        assert mutate
        assert isinstance(data, bytearray)
        request = struct.unpack_from("=6I", data)
        assert data[24:] == bytes(16384)
        if request[1] in (6, 4):
            # A split reader would get the number of A and creation of B.
            struct.pack_into("<Q", data, 24, PAIR[0] if request[1] == 6 else 42)
            struct.pack_into("=I", data, 16, 8 if request[1] == 6 else 40)
            return 0
        assert request == (1, 18, 0, 0, 16384, 0)
        inode = os.fstat(fd).st_ino
        pair = self.pairs.setdefault(inode, (inode, TICKS))
        name = ("\\" + "\\".join(path.relative_to(self.root).parts)).encode("utf-16le")
        _reply(data, pair, name)
        if self.edit:
            self.edit(path, data)
        return 0

    def fail(self, target: Path, number: int) -> None:
        def edit(path: Path, data: bytearray) -> None:
            if path == target:
                if number == errno.EPROTO:
                    data[24 + 60] = 1
                else:
                    raise OSError(number, "reader failure", str(path))

        self.edit = edit


@pytest.fixture
def server(site: Site, monkeypatch: pytest.MonkeyPatch) -> _Server:
    return _Server(monkeypatch, site.team.parent)


def _stored(
    site: Site,
    *,
    flat: bool = False,
    variant: str = "valid",
    identifier: str = "delivery",
    day: str = DAY,
    destination_name: str | None = None,
    completed: bool = False,
    released: bool = True,
) -> Path:
    """Simulate previously stored events, without sending them through the write validator."""
    moves._deliver(site, identifier, released=released)
    source = _source(site, identifier)
    destination = site.team / identifier if flat else site.team / day / identifier
    if destination_name is not None:
        destination = destination.with_name(destination_name)
    paths = {"source_path": str(source), "destination_path": str(destination)}
    detail: dict[str, Any] = {
        **paths,
        "source_inode": source.stat().st_ino,
        "source_created": TICKS,
    }
    if variant == "missing":
        del detail["source_created"]
    elif variant == "null":
        detail["source_created"] = None
    elif variant == "invalid":
        detail["source_inode"] = True
    elif variant == "ticks":
        detail["source_created"] = TICKS - 1
    elif variant == "bad-created":
        detail["source_created"] = "5"
    elif variant == "zero":
        detail["source_inode"] = 0
    with session_scope(site.engine) as session:
        row = r._require_intake(session, identifier)
        if variant != "none":
            _event(session, row, action="handover_attempted", detail=detail)
        if completed:
            source.rename(destination)
            row.retention_state = RetentionState.HANDED_OVER
            _event(session, row, detail={**paths, "outcome": "moved"})
    return destination


def _relocate(site: Site, *, apply: bool = True) -> r._Relocations:
    with Session(site.engine) as session:
        return r.relocate_flat_handovers(session, actor="ops", apply=apply)


def _lines(site: Site, *, apply: bool = True) -> list[str]:
    result = _relocate(site, apply=apply)
    assert result.share_available
    assert result.share_fault is None
    return [line.text for line in result.lines]


def _intact(site: Site) -> None:
    assert (_source(site) / "clip.mov").read_bytes() == b"delivery"
    assert not _receipt(site).exists()
    assert "staging_handed_over" not in moves._actions(site)
    assert moves._state(site) == RetentionState.RELEASED


def test_one_reply_per_name(site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch) -> None:
    moves._deliver(site)
    source = _source(site)
    server.pairs[source.stat().st_ino] = PAIR
    prior: list[Path] = []
    lstat = os.lstat

    def watch(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        if path == source:
            prior.append(path)
        return lstat(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", watch)
    result = moves._handover(site)
    assert server.calls.count(source) == 3, "one class 18 reply in prepare, reserve and validate"
    assert not prior
    assert result.handed_over
    assert moves._events(site)[0] == (
        "handover_attempted",
        {
            "source_path": str(source),
            "destination_path": str(_dest(site)),
            "source_inode": PAIR[0],
            "source_created": PAIR[1],
        },
    )
    assert (_dest(site) / "clip.mov").read_bytes() == b"delivery"
    assert moves._receipt(site)["destination_path"] == str(_dest(site))


def test_reader_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "space here"
    target = root / "One" / "Straße"
    target.mkdir(parents=True)
    st = target.stat()
    seen: list[Path] = []
    lstat = os.lstat

    def local(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        seen.append(path)
        return lstat(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "lstat", local)
        assert fs.folder_identity(target, "local", st.st_dev) == fs.FolderIdentity(st.st_ino, None)
    assert seen == [target]
    server = _Server(monkeypatch, root)
    server.pairs[st.st_ino] = PAIR
    opened: list[tuple[Path, int]] = []
    real_open = os.open

    def observed(path: Any, flags: int, *args: Any, **kw: Any) -> int:
        if Path(path) == target:
            opened.append((Path(path), flags))
        return real_open(path, flags, *args, **kw)

    monkeypatch.setattr(os, "open", observed)
    root_fd = os.open(root, FLAGS)

    def read() -> fs.FolderIdentity | None:
        return fs.folder_identity(target, "cifs", st.st_dev, share_root_fd=root_fd)

    def refused(code: int) -> None:
        with pytest.raises(OSError, match=r".") as exc:
            read()
        assert exc.value.errno == code
        os.fstat(root_fd)
        with pytest.raises(OSError, match=r".") as closed:
            os.fstat(server.fds[-1])
        assert closed.value.errno == errno.EBADF

    try:
        assert read() == fs.FolderIdentity(*PAIR)
        assert opened == [(target, FLAGS)]
        assert server.calls == [target]

        def casefolded(path: Path, data: bytearray) -> None:
            _reply(data, (1, 1), r"\ONE\STRASSE".encode("utf-16le"))

        server.edit = casefolded
        assert read() == fs.FolderIdentity(1, 1)
        for offset, fmt, value in [
            (16, "=I", 99),
            (16, "=I", 16384),
            (16, "=I", 16385),
            (56, "<I", 0),
            (56, "<I", 0x410),
            (84, "B", 1),
            (85, "B", 0),
            (85, "B", 2),
            (120, "<I", 3),
            (120, "<I", 1000),
            (24, "<Q", 0),
            (88, "<Q", 0),
            (24, "<Q", MAX),
            (88, "<Q", MAX),
        ]:

            def bad(
                path: Path, data: bytearray, at: int = offset, form: str = fmt, n: int = value
            ) -> None:
                struct.pack_into(form, data, at, n)

            server.edit = bad
            refused(errno.EPROTO)
        for name in [
            b"\x00\xd8",
            *(
                s.encode("utf-16le")
                for s in (
                    "Straße",
                    r"\Straße",
                    r"\other\One\Straße",
                    r"\One\\Straße",
                    r"\One/ Straße",
                    "\\One\\Straße\x00",
                    r"\..\One\Straße",
                )
            ),
        ]:

            def bad_name(path: Path, data: bytearray, raw: bytes = name) -> None:
                _reply(data, PAIR, raw)

            server.edit = bad_name
            refused(errno.EPROTO)
        server.edit = None
        count = len(server.calls)
        with monkeypatch.context() as patch:
            patch.setattr(
                fs,
                "_fstatfs_magic",
                lambda fd: moves.TMPFS_MAGIC if _path(fd) == target else moves.CIFS_MAGIC,
            )
            refused(errno.EXDEV)
        for bad_path in (
            root / "One" / ".." / "One" / "Straße",
            root / "bad\\name",
            root / "bad\0name",
            root / "\ud800",
            tmp_path / "outside",
        ):
            with pytest.raises(OSError, match=r"."):
                fs.folder_identity(bad_path, "cifs", st.st_dev, share_root_fd=root_fd)
        with pytest.raises(OSError, match=r"."):
            fs.folder_identity(target, "cifs", st.st_dev)
        row = server.mounts.read_text()
        for bad_map in (
            row + row,
            row.replace(" / ", " /subtree "),
            row.replace(" - cifs ", " - ext4 "),
            row.replace(f" {os.major(st.st_dev)}:{os.minor(st.st_dev)} ", " 1:2 "),
            "",
        ):
            server.mounts.write_text(bad_map)
            with pytest.raises(OSError, match=r"."):
                read()
        assert len(server.calls) == count
    finally:
        os.close(root_fd)


def test_windows_empty_name(site: Site, server: _Server) -> None:
    def windows(path: Path, data: bytearray) -> None:
        _reply(data, PAIR, b"")
        assert struct.unpack_from("=I", data, 16) == (104,)

    server.edit = windows
    fd = os.open(server.root, FLAGS)
    try:
        assert fs.folder_identity(
            site.team, "cifs", server.device, share_root_fd=fd
        ) == fs.FolderIdentity(*PAIR)
        assert server.calls == [site.team]
    finally:
        os.close(fd)


@pytest.mark.parametrize("case", ["on", "off", "bind", "unrelated", "two-parents", "second-cifs"])
def test_automount_parent(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    # Keep the recorded mount IDs and parent links, using the test directory's device.
    monkeypatch.setattr(fs, "_mount_id", lambda fd: 1719)
    device = f"{os.major(server.device)}:{os.minor(server.device)}"
    child = _AUTOMOUNTED_ROW.replace("0:172", device)
    rows = [_AUTOFS_ROW, child]
    if case == "off":
        rows = [child.replace("serverino", "noserverino"), _AUTOFS_ROW]
    elif case == "bind":
        rows[0] = _BIND_ROW.replace("r-bind", "r-auto")
    elif case == "unrelated":
        rows[0] = _AUTOFS_ROW.replace("1677 ", "1678 ", 1)
    elif case == "two-parents":
        rows.append(_AUTOFS_ROW)
    elif case == "second-cifs":
        rows.append(child.replace("1719 ", "1720 ", 1))
    point = _AUTOMOUNTED_ROW.split()[4]
    server.mounts.write_text("\n".join(rows).replace(point, str(server.root)) + "\n")
    fd = os.open(server.root, FLAGS)
    try:
        if case in {"on", "off"}:
            assert fs.folder_identity(
                site.team, "cifs", server.device, share_root_fd=fd
            ) == fs.FolderIdentity(site.team.stat().st_ino, TICKS)
            assert server.calls == [site.team]
        else:
            with pytest.raises(OSError, match="cannot map directory") as exc:
                fs.folder_identity(site.team, "cifs", server.device, share_root_fd=fd)
            assert exc.value.errno == errno.EPROTO
            assert not server.calls
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "source",
    [
        r"//h/share\134sub",
        "//h/..",
        "//h/.",
        "//./s",
        "//../s",
        "//h/",
        r"//h\134x/s",
        r"//h/s\000x",
        r"//h/s\057x",
        "//h/share",
    ],
)
def test_full_share_source(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    server.mounts.write_text(server.mounts.read_text().replace("//example/store", source))
    server.edit = lambda path, data: _reply(data, PAIR, b"")
    fd = os.open(server.root, FLAGS)
    try:
        if source == "//h/share":
            assert fs.folder_identity(
                site.team, "cifs", server.device, share_root_fd=fd
            ) == fs.FolderIdentity(*PAIR)
            assert server.calls == [site.team]
            return
        opened: list[Path] = []
        real_open = os.open

        def observe(path: Path, flags: int) -> int:
            opened.append(path)
            return real_open(path, flags)

        monkeypatch.setattr(os, "open", observe)
        with pytest.raises(OSError, match="cannot prove a full share") as exc:
            fs.folder_identity(site.team, "cifs", server.device, share_root_fd=fd)
        assert exc.value.errno == errno.EPROTO
        assert not opened
        assert not server.calls
    finally:
        os.close(fd)


@pytest.mark.parametrize("mode", ["on", "off", "flip"])
@pytest.mark.parametrize(
    "route", ["first", "retry", "taken", "mismatch", "recovered", "flat", "dated"]
)
def test_off_matches_on(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, route: str, mode: str
) -> None:
    source, dest = _source(site), _dest(site)
    flat = route in {"flat", "dated"}
    if route == "first":
        moves._deliver(site)
    else:
        _stored(site, flat=flat, completed=flat)
        if route in {"recovered", "dated", "taken"}:
            dest.parent.mkdir()
            if route == "taken":
                dest.mkdir()
            else:
                (site.team / "delivery" if flat else source).rename(dest)
        if route == "mismatch":
            moves._replace_source(site)
    if mode == "off":
        server.flag(False)
    if mode == "flip":

        def flip(path: Path, data: bytearray) -> None:
            server.flag(False)

        server.edit = flip
    renames = moves._renames(monkeypatch)
    if flat:
        before = moves._catalogue(site), moves._team_tree(site)
        verb = "move to" if route == "flat" else "record at"
        assert _lines(site, apply=False) == [f"would {verb} {dest}"]
        assert (moves._catalogue(site), moves._team_tree(site)) == before
        assert _lines(site) == [("moved to " if route == "flat" else "recorded at ") + str(dest)]
        assert _lines(site) == []
        assert moves._actions(site) == [
            "handover_attempted",
            "staging_handed_over",
            "handover_relocated",
        ]
        assert (dest / "clip.mov").read_bytes() == b"delivery"
        assert not _receipt(site).exists()
    else:
        result = moves._handover(site)
        assert result.reason == {
            "taken": "handover-destination:taken",
            "mismatch": "unresolved",
            "recovered": "recovered",
        }.get(route, "handed-over")
        assert "no-server-inodes" not in repr(moves._events(site))
        if route == "taken":
            _intact(site)
        elif route == "mismatch":
            assert result.reasons == ()
            assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
            assert not _receipt(site).exists()
        else:
            assert moves._receipt(site)["destination_path"] == str(dest)
            assert (dest / "clip.mov").read_bytes() == b"delivery"
            payload = _receipt(site).read_bytes()
            assert moves._handover(site).reason == "state=handed_over"
            assert _receipt(site).read_bytes() == payload
            assert moves._actions(site) == ["handover_attempted", "staging_handed_over"]
    assert len(renames) == int(route in {"first", "retry", "flat"})


@pytest.mark.parametrize("batch", [False, True])
def test_first_pair_survives_reopen(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, *, batch: bool
) -> None:
    moves._deliver(site)
    source = _source(site)
    old = site.held.parent / "original"

    def substitute() -> None:
        source.rename(old)
        shutil.copytree(old, source)

    if batch:
        real = r.handover_staging

        def act(*args: Any, **kw: Any) -> r.HandoverResult:
            substitute()
            return real(*args, **kw)

        monkeypatch.setattr(r, "handover_staging", act)
        with Session(site.engine) as session:
            (result,) = r.handover_staging_batch(session, actor="ops").results
    else:
        moves._before_lock(monkeypatch, {1: substitute})
        result = moves._handover(site)
    if result.handed_over:
        substitute_id = _dest(site).stat().st_ino
        assert moves._events(site)[0][1]["source_inode"] != substitute_id, "reserved substitute"
    assert result.reasons == ("handover-source:changed",)
    assert moves._actions(site) == ["staging_purge_held"]
    assert (old / "clip.mov").read_bytes() == b"delivery"
    _intact(site)


@pytest.mark.parametrize("which", [1, 2])
@pytest.mark.parametrize("suffix", [" (deleted)", "-away"])
def test_dentry_move_refuses(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, which: int, suffix: str
) -> None:
    moves._deliver(site)
    source = _source(site)
    links: list[str] = []

    def moved(path: Any, *args: Any, **kw: Any) -> Any:
        value = _link(path, *args, **kw)
        if value == str(source):
            links.append(value)
            if len(links) == which:
                return value + suffix
        return value

    monkeypatch.setattr(os, "readlink", moved)
    result = moves._handover(site)
    assert result.reasons == ("handover-identity:EPROTO",)
    assert len(links) == which
    assert server.calls.count(source) == which - 1
    _intact(site)


@pytest.mark.parametrize("route", ["source", "recovered", "flat", "dated"])
def test_new_ticks_refuse(site: Site, server: _Server, route: str) -> None:
    flat = route in {"flat", "dated"}
    path = _stored(site, flat=flat, completed=flat, variant="ticks")
    dest = _dest(site)
    if route in {"dated", "recovered"}:
        dest.parent.mkdir()
        (path if flat else _source(site)).rename(dest)
    if flat:
        before = moves._catalogue(site), moves._team_tree(site)
        for apply in (False, True):
            assert _lines(site, apply=apply) == [
                "left: other-inode" if route == "flat" else "left: absent"
            ]
            assert (moves._catalogue(site), moves._team_tree(site)) == before
    else:
        assert moves._handover(site) == r.HandoverResult("delivery", False, None, "unresolved")
        assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
        assert moves._actions(site) == ["handover_attempted", "handover_unresolved"]
        assert not _receipt(site).exists()


@pytest.mark.parametrize(
    "number",
    [
        errno.ENOTTY,
        errno.EOPNOTSUPP,
        errno.ENOENT,
        errno.EACCES,
        errno.EPROTO,
        errno.EIO,
        errno.ENOTDIR,
        errno.ELOOP,
    ],
)
def test_reader_failure_holds(site: Site, server: _Server, number: int) -> None:
    _stored(site)
    first = moves._events(site)
    server.fail(_source(site), number)
    result = moves._handover(site)
    if number == errno.EIO:
        assert result == r.HandoverResult("delivery", False, None, "share-transient")
        assert moves._events(site) == first
    else:
        assert result.reasons == ("handover-identity:" + errno.errorcode[number],)
        assert moves._events(site) == [
            *first,
            ("staging_purge_held", {"reasons": list(result.reasons)}),
        ]
    assert server.calls == [_source(site)]
    _intact(site)


@pytest.mark.parametrize("flag", [True, False])
@pytest.mark.parametrize(
    ("name", "number"),
    [("Camera (os error 5)", errno.EACCES), ("Camera", errno.EACCES), ("Camera", errno.EIO)],
)
def test_batch_reader_error(
    site: Site,
    server: _Server,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    number: int,
    *,
    flag: bool,
) -> None:
    server.flag(flag)
    occupied = _stored(site, destination_name=name)
    occupied.mkdir(parents=True)
    occupant = occupied.lstat()
    before = moves._events(site)
    moves._deliver(site, "second")
    real_open = os.open
    denied: list[Path] = []

    def fail_open(path: Any, flags: int, *args: Any, **kw: Any) -> int:
        if Path(path) == occupied:
            assert flags == FLAGS
            denied.append(occupied)
            raise OSError(number, "open failed", str(path))
        return real_open(path, flags, *args, **kw)

    monkeypatch.setattr(os, "open", fail_open)
    with Session(site.engine) as session:
        batch = r.handover_staging_batch(session, actor="ops")
    assert denied == [occupied]
    assert os.path.samestat(occupied.lstat(), occupant)
    _intact(site)
    if number == errno.EIO:
        assert batch.share_fault == "delivery"
        assert batch.results == ()
        assert moves._events(site) == before
        assert moves._events(site, "second") == []
        assert (_source(site, "second") / "clip.mov").read_bytes() == b"second"
        return
    assert batch.share_fault is None
    reason = "handover-identity:EACCES"
    destination = _dest(site, "second")
    assert batch.results == (
        r.HandoverResult("delivery", False, None, reason, (reason,)),
        r.HandoverResult("second", True, str(destination), "handed-over"),
    )
    assert moves._events(site) == [*before, ("staging_purge_held", {"reasons": [reason]})]
    assert moves._actions(site, "second") == ["handover_attempted", "staging_handed_over"]
    assert moves._state(site, "second") == RetentionState.HANDED_OVER
    assert moves._receipt(site, "second")["destination_path"] == str(destination)
    assert not _source(site, "second").exists()
    assert (destination / "clip.mov").read_bytes() == b"second"


@pytest.mark.parametrize(
    ("native", "hold"),
    [(True, "handover-date-folder:EXDEV"), (False, "handover-destination:date-folder")],
)
def test_date_folder_exdev(
    site: Site, monkeypatch: pytest.MonkeyPatch, hold: str, *, native: bool
) -> None:
    moves._deliver(site)
    folder = site.team / DAY
    folder.mkdir()
    lstat = os.lstat

    def lookup(path: Any, *args: Any, **kw: Any) -> os.stat_result:
        if Path(path) != folder:
            return lstat(path, *args, **kw)
        if native:
            raise OSError(errno.EXDEV, "lstat failed", str(path))
        fields = list(lstat(path, *args, **kw))
        fields[stat.ST_DEV] += 1
        return os.stat_result(fields)

    monkeypatch.setattr(os, "lstat", lookup)
    assert moves._handover(site).reasons == (hold,)
    assert moves._actions(site) == ["staging_purge_held"]
    assert not list(folder.iterdir())
    _intact(site)


@pytest.mark.parametrize(
    ("role", "hold"),
    [("held", "staging-path:EXDEV"), ("team", "handover-destination:team-root"), ("drift", WRONG)],
)
def test_reservation_root_exdev(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, role: str, hold: str
) -> None:
    moves._deliver(site)
    target = site.team if role == "team" else _source(site).parent
    locks = moves._before_lock(monkeypatch, {})
    choose = r._handover_destination
    failures: list[Path] = []

    def statfs(name: str) -> int:
        if Path(name) == target and role != "drift":
            failures.append(target)
            raise OSError(errno.EXDEV, "statfs failed", name)
        return moves.CIFS_MAGIC

    def fstatfs(fd: int) -> int:
        if _path(fd) == target and role == "drift":
            failures.append(target)
            return moves.TMPFS_MAGIC
        return moves.CIFS_MAGIC

    def select(*args: Any, **kw: Any) -> tuple[Path | None, str | None]:
        chosen = choose(*args, **kw)
        if locks == [1]:
            assert chosen == (_dest(site), None)
            # Exercise the production statfs path for the trailing reread.
            monkeypatch.setattr(fs, "share_mount", _share_mount)
            monkeypatch.setattr(fs, "_statfs_magic", statfs)
            monkeypatch.setattr(fs, "_fstatfs_magic", fstatfs)
        return chosen

    monkeypatch.setattr(r, "_handover_destination", select)
    result = moves._handover(site)
    assert failures == [target]
    assert result.reasons == (hold,)
    assert locks == [1]
    assert moves._actions(site) == ["staging_purge_held"]
    assert not _dest(site).exists()
    _intact(site)


def test_samba_wrong_name(site: Site, server: _Server) -> None:
    _stored(site)

    def substitute(path: Path, data: bytearray) -> None:
        _reply(data, (path.stat().st_ino, TICKS), r"\elsewhere\delivery\data".encode("utf-16le"))

    server.edit = substitute
    assert moves._handover(site).reasons == ("handover-identity:EPROTO",)
    _intact(site)


def _other_device(monkeypatch: pytest.MonkeyPatch, target: Path) -> None:
    fstat = os.fstat

    def device(fd: int) -> os.stat_result:
        st = fstat(fd)
        if _path(fd) != target:
            return st
        result = list(st)
        result[stat.ST_DEV] += 1
        return os.stat_result(result)

    monkeypatch.setattr(os, "fstat", device)


@pytest.mark.parametrize("fact", ["device", "mount"])
def test_open_fd_wrong_device_refuses_junction(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, fact: str
) -> None:
    moves._deliver(site)
    source = _source(site)
    if fact == "device":
        _other_device(monkeypatch, source)
    elif hasattr(fs, "_mount_id"):
        read = fs._mount_id
        monkeypatch.setattr(fs, "_mount_id", lambda fd: read(fd) + int(_path(fd) == source))
    assert moves._handover(site).reasons == (WRONG,)
    assert server.calls == []
    _intact(site)


@pytest.mark.parametrize(
    "case",
    [
        "candidate",
        "second",
        "date",
        "recovery",
        "flat",
        "relook",
        "open",
        "verify",
        "list",
        "control",
    ],
)
def test_stale_negative_never_proves_absence(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    dest = _dest(site)
    source = _source(site)
    target = dest
    if case == "flat":
        target = _stored(site, flat=True, completed=True)
        dest.parent.mkdir()
        target.rename(dest)
    elif case == "recovery":
        _stored(site)
        dest.parent.mkdir()
        source.rename(dest)
        target = source
    else:
        moves._deliver(site)
        if case == "date":
            target = dest.parent
        else:
            dest.parent.mkdir()
        if case == "second":
            dest.mkdir()
            target = dest.with_name("delivery (delivery)")
    before = moves._events(site)
    listing = os.listdir
    real_open = os.open
    reads: list[str] = []

    def observe(path: Any, flags: int, *args: Any, **kw: Any) -> int:
        if Path(path) == target:
            reads.append("lookup")
            if case == "relook" and reads == ["lookup", "list", "lookup"]:
                target.mkdir()
        if Path(path) == target.parent and flags == FLAGS and reads and case == "open":
            raise PermissionError(errno.EACCES, "parent")
        return real_open(path, flags, *args, **kw)

    def fresh(fd: Any) -> list[str]:
        if isinstance(fd, int) and _path(fd) == target.parent and reads:
            reads.append("list")
            if case == "list":
                raise PermissionError(errno.EACCES, "list")
            if case in {"candidate", "second", "date", "flat", "recovery"}:
                return [*listing(fd), target.name if case == "candidate" else target.name.upper()]
        return list(listing(fd))

    if case == "verify":
        real_link = os.readlink

        def changed(path: Any, *args: Any, **kw: Any) -> Any:
            value = real_link(path, *args, **kw)
            return value + " (deleted)" if value == str(target.parent) and reads else value

        monkeypatch.setattr(os, "readlink", changed)
    monkeypatch.setattr(os, "open", observe)
    monkeypatch.setattr(os, "listdir", fresh)
    renames = moves._renames(monkeypatch)
    if case == "flat":
        result = _relocate(site)
        assert result.share_fault == "delivery"
        assert not result.lines
    else:
        observed = moves._handover(site)
        if case == "control":
            assert observed.handed_over
            assert reads[:3] == ["lookup", "list", "lookup"]
            return
        assert observed == r.HandoverResult("delivery", False, None, "share-transient")
    assert moves._events(site) == before
    assert not renames
    assert not _receipt(site).exists()
    assert (
        (dest if case in {"recovery", "flat"} else source) / "clip.mov"
    ).read_bytes() == b"delivery"


@pytest.mark.parametrize("make", [True, False])
def test_ready_date_missing(site: Site, monkeypatch: pytest.MonkeyPatch, *, make: bool) -> None:
    monkeypatch.setattr(os, "mkdir", lambda path: None)
    with Session(site.engine) as session:
        assert (
            r._ready_date_folder(session, site.team, site.team / DAY, make=make)
            == "handover-destination:date-folder"
        )


@pytest.mark.parametrize("flat", [True, False])
@pytest.mark.parametrize("alias", ["delivery", "DELIVERY"])
def test_peer_after_mkdir(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, alias: str, *, flat: bool
) -> None:
    if flat:
        _stored(site, flat=True, completed=True)
    else:
        moves._deliver(site)
    mkdir = os.mkdir

    def peer(path: Any, *args: Any, **kw: Any) -> None:
        mkdir(path, *args, **kw)
        if Path(path) == site.team / DAY:
            mkdir(Path(path) / alias)

    monkeypatch.setattr(os, "mkdir", peer)
    renames = moves._renames(monkeypatch)
    if flat:
        assert _lines(site) == ["left: taken"]
        assert "handover_relocated" not in moves._actions(site)
    else:
        assert moves._handover(site).reasons == ("handover-destination:taken",)
        _intact(site)
    assert not renames
    assert (site.team / DAY / alias).is_dir()


@pytest.mark.parametrize("flat", [False, True], ids=["act", "relocate"])
@pytest.mark.parametrize("failure", ["removed", "verify", "list", "local-removed"])
def test_parent_fault_after_mkdir(
    site: Site, monkeypatch: pytest.MonkeyPatch, failure: str, *, flat: bool
) -> None:
    local = failure == "local-removed"
    if not local:
        _Server(monkeypatch, site.team.parent)
    # Transaction A has already committed. No new attempt or verdict may be written on a fault.
    recorded = _stored(site, flat=flat, completed=flat, variant="null" if local else "valid")
    before = moves._events(site)
    renames = moves._renames(monkeypatch)
    parent = _dest(site).parent
    ready = r._ready_date_folder
    checked: list[Path] = []

    def changed(path: str) -> str:
        value = _link(path)
        return value + " (deleted)" if value == str(parent) else value

    def fail_listing(fd: int) -> list[str]:
        assert _path(fd) == parent
        raise PermissionError(errno.EACCES, "list")

    def after_ready(*args: Any, **kwargs: Any) -> None:
        assert ready(*args, **kwargs) is None
        assert parent.is_dir()
        checked.append(parent)
        if failure == "verify":
            monkeypatch.setattr(os, "readlink", changed)
        elif failure == "list":
            monkeypatch.setattr(os, "listdir", fail_listing)
        else:
            parent.rmdir()

    monkeypatch.setattr(r, "_ready_date_folder", after_ready)
    reason = "handover-date-folder:ENOENT"
    if flat:
        result = _relocate(site)
        if local:
            assert result.share_fault is None
            assert [line.text for line in result.lines] == [f"left: {reason}"]
        else:
            assert result == r._Relocations(True, "delivery", ())
        assert (recorded / "clip.mov").read_bytes() == b"delivery"
        assert moves._state(site) == RetentionState.HANDED_OVER
    else:
        observed = moves._handover(site)
        if local:
            assert observed.reasons == (reason,)
            before.append(("staging_purge_held", {"reasons": [reason]}))
        else:
            assert observed == r.HandoverResult("delivery", False, None, "share-transient")
        _intact(site)
    assert checked == [parent]
    assert moves._events(site) == before
    assert not renames
    assert not _receipt(site).exists()
    assert not _dest(site).exists()


def _batch(site: Site) -> r.HandoverBatchResult:
    with Session(site.engine) as session:
        return r.handover_staging_batch(session, actor="ops")


def _held_then_moved(site: Site, batch: r.HandoverBatchResult, hold: str, second: Path) -> None:
    assert batch.share_fault is None
    assert batch.results == (
        r.HandoverResult("delivery", False, None, hold, (hold,)),
        r.HandoverResult("second", True, str(second), "handed-over"),
    )
    _intact(site)
    assert moves._actions(site) == ["handover_attempted", "staging_purge_held"]
    assert moves._events(site)[-1][1] == {"reasons": [hold]}
    assert moves._actions(site, "second") == ["handover_attempted", "staging_handed_over"]
    assert moves._receipt(site, "second")["destination_path"] == str(second)
    assert not _source(site, "second").exists()
    assert (second / "clip.mov").read_bytes() == b"second"


@pytest.mark.parametrize(
    ("route", "number"),
    [
        ("handover", errno.EEXIST),
        ("flat", errno.EEXIST),
        ("handover", errno.EACCES),
        ("handover", errno.EBUSY),
    ],
)
def test_batch_rename_errno(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, route: str, number: int
) -> None:
    name = "Camera (os error 5)"
    dest = site.team / DAY / name
    second = _dest(site, "second")
    if route == "flat":
        source = _stored(site, flat=True, completed=True, destination_name=name)
        other = _stored(site, flat=True, completed=True, identifier="second")
    else:
        source = _source(site)
        other = _source(site, "second")
        moves._deliver(site, label=name)
        moves._deliver(site, "second")
    real = fs.rename_noreplace
    calls: list[tuple[Path, Path]] = []

    def rename(s: Path, d: Path) -> None:
        calls.append((s, d))
        if s == source:
            assert d == dest
            assert not d.exists()
            raise OSError(number, os.strerror(number), str(s), None, str(d))
        real(s, d)

    monkeypatch.setattr(fs, "rename_noreplace", rename)
    if route == "flat":
        result = _relocate(site)
        assert result.share_fault is None
        assert result.lines == (
            r._RelocationLine("delivery", "left: busy EEXIST", True),
            r._RelocationLine("second", f"moved to {second}"),
        )
        assert "handover_relocated" not in moves._actions(site)
        assert moves._actions(site, "second").count("handover_relocated") == 1
        assert not other.exists()
        assert (second / "clip.mov").read_bytes() == b"second"
    else:
        _held_then_moved(site, _batch(site), f"handover-rename:{errno.errorcode[number]}", second)
    assert calls == [(source, dest), (other, second)]
    assert (source / "clip.mov").read_bytes() == b"delivery"
    assert not dest.exists()


@pytest.mark.parametrize(
    ("failure", "hold"),
    [("listdir", "handover-date-folder:EACCES"), ("lstat", "handover-destination:team-root")],
)
def test_batch_local_absence_errno(
    site: Site, monkeypatch: pytest.MonkeyPatch, failure: str, hold: str
) -> None:
    day = "2026-Dec-01 (os error 5)"
    monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", "%Y-%b-%d (os error 5)")
    root = site.team / "Camera (os error 5)"
    dest = _stored(Site(site.engine, site.held, root, site.sentinel), variant="null", day=day)
    dest.parent.mkdir(parents=True)
    moves._deliver(site, "second")
    listdir, lstat = os.listdir, os.lstat
    listed: list[Path] = []

    def listing(path: Any) -> list[str]:
        if path == dest.parent:
            listed.append(path)
            if failure == "listdir":
                raise OSError(errno.EACCES, os.strerror(errno.EACCES), str(path))
        return listdir(path)

    def lookup(path: Any, *args: Any, **kw: Any) -> os.stat_result:
        if listed and path == root and failure == "lstat":
            raise OSError(errno.EACCES, os.strerror(errno.EACCES), str(path))
        return lstat(path, *args, **kw)

    monkeypatch.setattr(os, "listdir", listing)
    monkeypatch.setattr(os, "lstat", lookup)
    _held_then_moved(site, _batch(site), hold, site.team / day / "second")
    assert listed == [dest.parent]
    assert not dest.exists()


@pytest.mark.parametrize(
    "number", [errno.ENOTDIR, errno.ELOOP, errno.ENOENT, errno.EIO, errno.ETIMEDOUT, None]
)
def test_batch_initial_lookup_fault(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, number: int | None
) -> None:
    dest = _stored(site)
    dest.parent.mkdir()
    moves._deliver(site, "second")
    before = moves._events(site)
    real = os.open
    opened: list[Path] = []

    def lookup(path: Any, flags: int, *args: Any, **kw: Any) -> int:
        if path == dest:
            assert flags == FLAGS
            opened.append(path)
            fault = ShareTransientError("share unavailable")
            if number is None:
                raise fault
            error = OSError(number, os.strerror(number), str(path))
            if number in {errno.EIO, errno.ETIMEDOUT}:
                raise error
            raise error from fault
        return real(path, flags, *args, **kw)

    monkeypatch.setattr(os, "open", lookup)
    batch = _batch(site)
    assert batch.share_fault == "delivery"
    assert batch.results == ()
    assert opened == [dest]
    assert moves._events(site) == before
    assert moves._events(site, "second") == []
    _intact(site)
    assert not dest.exists()
    assert (_source(site, "second") / "clip.mov").read_bytes() == b"second"


def test_batch_rename_errno_chain(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    moves._deliver(site)
    moves._deliver(site, "second")
    real = fs.rename_noreplace

    def rename(s: Path, d: Path) -> None:
        if s == _source(site):
            cause = OSError(errno.EBUSY, "busy (os error 5)", str(s), None, str(d))
            wrapper = RuntimeError("rename refused")
            wrapper.__context__ = cause
            cause.__cause__ = wrapper
            raise OSError(
                errno.EACCES, os.strerror(errno.EACCES), str(s), None, str(d)
            ) from wrapper
        real(s, d)

    monkeypatch.setattr(fs, "rename_noreplace", rename)
    _held_then_moved(site, _batch(site), "handover-rename:EACCES", _dest(site, "second"))


def test_batch_tool_text_fault(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    moves._deliver(site)
    moves._deliver(site, "second")

    def rename(s: Path, d: Path) -> None:
        error = OSError(errno.EACCES, os.strerror(errno.EACCES), str(s), None, str(d))
        error.__context__ = RuntimeError("tool failed (os error 005)")
        error.__cause__ = error
        raise error

    monkeypatch.setattr(fs, "rename_noreplace", rename)
    batch = _batch(site)
    assert batch.share_fault == "delivery"
    assert batch.results == ()
    assert moves._actions(site) == ["handover_attempted"]
    assert moves._events(site, "second") == []
    _intact(site)
    assert (_source(site, "second") / "clip.mov").read_bytes() == b"second"


@pytest.mark.parametrize("route", ["handover", "flat"])
@pytest.mark.parametrize(
    ("effect", "number"),
    [
        ("moved", errno.EAGAIN),
        ("moved", errno.EEXIST),
        ("moved", errno.EIO),
        ("unchanged", errno.EEXIST),
        ("unchanged", errno.EACCES),
        ("unchanged", errno.EAGAIN),
        ("unchanged", errno.ETIMEDOUT),
        ("occupied", errno.EIO),
        ("both", errno.EEXIST),
        ("gone", errno.EAGAIN),
        ("foreign", errno.EIO),
        ("substitute", errno.EIO),
        ("unreadable", errno.EAGAIN),
        ("uncertain", errno.EEXIST),
    ],
)
def test_rename_error_after_effect(
    site: Site,
    server: _Server,
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    effect: str,
    number: int,
) -> None:
    flat = route == "flat"
    if flat:
        source = _stored(site, flat=True, completed=True)
    else:
        moves._deliver(site)
        source = _source(site)
    dest = _dest(site)
    real = fs.rename_noreplace
    renamed: list[tuple[Path, Path]] = []

    def failed(s: Path, d: Path) -> None:
        assert moves._actions(site).count("handover_attempted") == 1
        renamed.append((s, d))
        if effect == "moved":
            real(s, d)
        if effect in {"gone", "foreign", "substitute"}:
            s.rename(site.held.parent / "away")
        if effect == "substitute":
            s.mkdir()
        if effect in {"occupied", "both", "foreign"}:
            d.mkdir()
            if effect == "both":
                server.pairs[d.stat().st_ino] = (s.stat().st_ino, TICKS)
        if effect in {"unreadable", "uncertain"}:
            server.fail(s, errno.EACCES if effect == "unreadable" else errno.EIO)
        raise OSError(number, os.strerror(number), str(s), None, str(d))

    monkeypatch.setattr(fs, "rename_noreplace", failed)
    transient = effect == "uncertain" or (
        effect == "unchanged" and number in {errno.EAGAIN, errno.ETIMEDOUT}
    )
    error = errno.errorcode[number]
    if flat:
        relocation = _relocate(site)
        if transient:
            assert relocation.share_fault == "delivery"
            assert not relocation.lines
        else:
            assert relocation.share_fault is None
            expected = {
                "moved": f"recorded at {dest}",
                "occupied": "left: taken",
                "unchanged": f"left: busy {error}",
                "unreadable": "left: handover-identity:EACCES",
                "gone": "left: absent",
                "foreign": "left: absent",
            }.get(effect, "left: other-inode")
            assert [line.text for line in relocation.lines] == [expected]
        assert moves._actions(site).count("handover_relocated") == int(effect == "moved")
        assert moves._state(site) == RetentionState.HANDED_OVER
        if effect == "moved":
            assert _lines(site) == []
            assert (dest / "clip.mov").read_bytes() == b"delivery"
    else:
        result = moves._handover(site)
        if effect == "moved":
            assert result == r.HandoverResult("delivery", True, str(dest), "recovered")
            assert moves._actions(site) == ["handover_attempted", "staging_handed_over"]
            assert moves._events(site)[1][1]["outcome"] == "recovered"
            assert moves._receipt(site)["destination_path"] == str(dest)
            assert (dest / "clip.mov").read_bytes() == b"delivery"
            assert moves._handover(site).reason == "state=handed_over"
        elif transient:
            assert result == r.HandoverResult("delivery", False, None, "share-transient")
            assert moves._actions(site) == ["handover_attempted"]
            _intact(site)
        elif effect in {"unchanged", "occupied", "unreadable"}:
            hold = {
                "unchanged": f"handover-rename:{error}",
                "occupied": "handover-destination:taken",
                "unreadable": "handover-identity:EACCES",
            }[effect]
            assert result.reasons == (hold,)
            assert moves._actions(site) == ["handover_attempted", "staging_purge_held"]
            _intact(site)
        else:
            assert result == r.HandoverResult("delivery", False, None, "unresolved")
            assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
            assert moves._actions(site) == ["handover_attempted", "handover_unresolved"]
    assert _receipt(site).exists() == (effect == "moved" and not flat)
    assert renamed == [(source, dest)]


@pytest.mark.parametrize("effect", ["final", "temporary", "uncertain", "reused", "symlink", "both"])
@pytest.mark.parametrize("resolve", [True, False])
def test_receipt_error_rechecks_both_names(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, effect: str, *, resolve: bool
) -> None:
    if resolve:
        _stored(site, variant="ticks")
        moves._remove_source(site)
        assert moves._handover(site).reason == "unresolved"
    else:
        moves._deliver(site)
    replace = os.replace
    real_open = os.open
    calls: list[Path] = []
    reads: list[Path] = []
    payload: list[bytes] = []
    final = _receipt(site)

    def failed(temp: Path, out: Path) -> None:
        assert out == final
        payload.append(temp.read_bytes())
        if effect in {"final", "reused", "symlink"}:
            replace(temp, out)
        if effect == "symlink":
            temp.symlink_to(out)
        if effect == "both":
            out.write_bytes(payload[0])
        if effect in {"uncertain", "reused"}:
            temp.write_bytes(b"other")
        calls.append(temp)
        raise PermissionError(errno.EACCES, "replace")

    def recheck(path: Any, flags: int, *args: Any, **kw: Any) -> int:
        if calls and Path(path) in {final, calls[0]}:
            assert flags & os.O_NOFOLLOW
            reads.append(Path(path))
        return real_open(path, flags, *args, **kw)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", failed)
        patch.setattr(os, "open", recheck)
        if resolve:
            with pytest.raises(r.RetentionError, match="handover-receipt:EACCES"):
                moves._resolve(site)
            assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
        else:
            assert moves._handover(site).reasons == ("handover-receipt:EACCES",)
            assert moves._state(site) == RetentionState.RELEASED
    (temp,) = calls
    assert set(reads) == {temp, final}
    assert "staging_handed_over" not in moves._actions(site)
    if effect in {"final", "reused", "both", "symlink"}:
        assert final.read_bytes() == payload[0]
    else:
        assert not final.exists()
    if effect in {"uncertain", "reused"}:
        assert temp.read_bytes() == b"other"
    elif effect == "symlink":
        assert temp.is_symlink()
    elif effect == "both":
        assert temp.read_bytes() == payload[0]
    else:
        assert not temp.exists()
    assert (moves._resolve(site) if resolve else moves._handover(site)).handed_over
    assert moves._actions(site).count("staging_handed_over") == 1


def _resolve_cli(site: Site, monkeypatch: pytest.MonkeyPatch) -> Any:
    return moves._run_cli(
        site,
        monkeypatch,
        "handover",
        "resolve",
        "delivery",
        "--moved-by-team",
        "--reason",
        "team confirmed",
    )


@pytest.mark.parametrize("variant", ["missing", "null"])
def test_old_attempt_then_resolve(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    dest = _stored(site, variant=variant)
    before = moves._events(site)
    renames = moves._renames(monkeypatch)
    run = moves._run_cli(site, monkeypatch, "handover", "run")
    assert run.exit_code == 0
    assert run.output.splitlines() == [f"delivery: unresolved: {R1}"]
    assert moves._events(site) == [
        *before,
        ("handover_unresolved", {"source_path": str(_source(site)), "destination_path": str(dest)}),
    ]
    assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
    assert not _receipt(site).exists()
    dest.parent.mkdir()
    _source(site).rename(dest)
    result = _resolve_cli(site, monkeypatch)
    assert result.exit_code == 0
    assert result.output.splitlines() == ["delivery: resolved (moved-by-team)"]
    assert not renames
    assert dest not in server.calls
    assert _source(site) not in server.calls
    assert moves._actions(site) == [
        "handover_attempted",
        "handover_unresolved",
        "handover_resolved",
        "staging_handed_over",
    ]
    assert moves._state(site) == RetentionState.HANDED_OVER
    assert moves._receipt(site)["destination_path"] == str(dest)
    assert (dest / "clip.mov").read_bytes() == b"delivery"


@pytest.mark.parametrize("variant", ["missing", "null", "new", "valid", "invalid", "bad-created"])
def test_local_history(site: Site, variant: str) -> None:
    if variant == "new":
        moves._deliver(site)
    else:
        _stored(site, variant=variant)
    inode = _source(site).stat().st_ino
    result = moves._handover(site)
    if variant in {"valid", "invalid", "bad-created"}:
        assert result.reasons == ("handover-identity:EINVAL",)
        _intact(site)
    else:
        assert result.handed_over
        detail = moves._events(site)[0][1]
        assert detail["source_inode"] == inode
        assert ("source_created" in detail) == (variant != "missing")
        assert detail.get("source_created") is None


@pytest.mark.parametrize("variant", ["missing", "null", "invalid", "none", "bad-created", "zero"])
@pytest.mark.parametrize("at", ["flat", "dated"])
@pytest.mark.parametrize("dated_id", [True, False])
def test_old_flat_before_start(
    site: Site,
    server: _Server,
    monkeypatch: pytest.MonkeyPatch,
    variant: str,
    at: str,
    *,
    dated_id: bool,
) -> None:
    identifier = "20261201-ops-" + "a" * 32 if dated_id else "delivery"
    path = _stored(site, flat=True, completed=True, variant=variant, identifier=identifier)
    if at == "dated":
        dest = _dest(site, identifier)
        dest.parent.mkdir()
        path.rename(dest)
        path = dest
    moves._set_start(site, identifier, None)
    if dated_id:
        moves._write_sentinel(site, identifier, "2026-12-01T06:00:00+00:00")
    reason = {"none": "other-inode", "missing": R1, "null": R1}.get(
        variant, "handover-identity:EINVAL"
    )
    before = moves._catalogue(site), moves._team_tree(site)
    runs = [moves._catch_up(site, monkeypatch, *options) for options in ((), ("--apply",))]
    for result in runs:
        assert result.output.splitlines()[0].startswith(f"{identifier}: left: {reason}"), [
            run.output for run in runs
        ]
        assert result.exit_code == 1
        assert result.output.splitlines()[1:] == ["left: 1"]
        assert (moves._catalogue(site), moves._team_tree(site)) == before
    assert (path / "clip.mov").read_bytes() == identifier.encode()


def test_comparison_refusal_keeps_results(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _stored(site, variant="invalid", released=False)
    replica = journal.LocalAppendOnlyDestination(tmp_path / "replica")
    directory = tmp_path / "journal"
    exported: list[Engine] = []

    def export(engine: Engine) -> None:
        exported.append(engine)
        journal.export_journal(engine, journal_dir=directory, destination=replica)

    monkeypatch.setattr(cli_retention, "make_engine", lambda: site.engine)
    monkeypatch.setattr(cli_retention, "_export_after_mutation", export)
    result = CliRunner().invoke(cli, ["retention", "handover", "run"])
    assert result.exit_code == 0, result.output
    released, held = result.output.splitlines()
    assert released == "delivery: released"
    assert exported == [site.engine]
    assert not journal.check_journal(site.engine, journal_dir=directory, destination=replica).issues
    assert held.startswith("delivery: held: handover-identity:EINVAL"), result.output
    assert moves._actions(site)[-1] == "staging_purge_held"
    _intact(site)


@pytest.mark.parametrize("kind", ["file", "link"])
def test_wrong_type_is_present(site: Site, server: _Server, kind: str) -> None:
    path = _stored(site, flat=True, completed=True)
    dest = _dest(site)
    dest.parent.mkdir()
    path.rename(dest)
    if kind == "file":
        path.write_bytes(b"other")
    else:
        path.symlink_to(dest)
    before = moves._catalogue(site), moves._team_tree(site)
    assert _lines(site) == ["left: other-inode"]
    assert (moves._catalogue(site), moves._team_tree(site)) == before
    assert "handover_relocated" not in moves._actions(site)
    assert (dest / "clip.mov").read_bytes() == b"delivery"


def test_root_lost_during_choice(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    moves._deliver(site)
    real = r._handover_destination
    calls = moves._before_lock(monkeypatch, {})

    def removed(*args: Any, **kw: Any) -> tuple[Path | None, str | None]:
        found = real(*args, **kw)
        if calls == [1]:
            site.team.rmdir()
        return found

    monkeypatch.setattr(r, "_handover_destination", removed)
    assert moves._handover(site).reasons == ("handover-destination:team-root",)
    assert moves._actions(site) == ["staging_purge_held"]
    assert calls == [1]
    _intact(site)


OLD = (
    "The archive could not confirm the folder at the earlier check.",
    "Ask the archive administrator to check the latest hand-over.",
)
NEW = (
    "The archive could not confirm the folder.",
    "Ask the archive administrator to check the share.",
)


@pytest.mark.parametrize(
    "reason",
    [
        "no-server-inodes",
        "handover-share:no-server-inodes",
        WRONG,
        "handover-identity:E12345",
        "handover-identity:UNKNOWN",
    ],
)
def test_current_and_recorded_words(reason: str) -> None:
    old = reason.endswith("no-server-inodes")
    assert r.handover_file_number_words(
        ["other", reason, WRONG if old else "no-server-inodes"]
    ) == (OLD if old else NEW)
    for bad in [
        "",
        "E",
        "EXDEV:",
        "E5.",
        "EXDEV:ENOENT",
        "EXDEV\n",
        "ENOENT /secret",
        "NOTREAL",
        "EFAKE",
        "E1a",
    ]:
        assert (
            r.handover_file_number_words(["handover-identity:" + bad, "other:no-server-inodes"])
            is None
        )


def test_current_and_recorded_words_journey(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        row = _intake(session)
        row.retention_state = RetentionState.RELEASED
        row.released_at = TIMES[4]
        _event(
            session,
            row,
            action="staging_purge_held",
            at=TIMES[5],
            detail={"reasons": [WRONG, "unknown /secret/name"]},
        )
    with TestClient(make_api_app(api_engine)) as client:
        for path in ("/api/ui/intakes?limit=200", "/api/ui/intakes/delivery"):
            response = client.get(path, headers=auth_headers("viewer"))
            assert response.status_code == 200
            payload = response.json()
            if "intakes" in payload:
                payload = next(
                    item for item in payload["intakes"] if item["intake_id"] == "delivery"
                )
            assert payload["attention"] == {
                "reason": NEW[0],
                "next_action": NEW[1],
                "holds": [WRONG, "unknown <path>"],
                "code": "handover_held",
            }


def test_current_and_recorded_words_report(world: reports._World) -> None:
    words._report_hold(world, [WRONG], masked=True)
    before = world.db_path.read_bytes(), world.log_path.read_bytes()
    assert words._released_lines(world, world.render()) == [
        "Wednesday (d-released): released, waiting for hand-over",
        f"reason: {WRONG} {NEW[0]} {NEW[1]}",
    ]
    assert (world.db_path.read_bytes(), world.log_path.read_bytes()) == before


@pytest.mark.parametrize("route", ["run", "date", "resolve"])
def test_current_and_recorded_words_cli(
    site: Site, server: _Server, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    if route == "resolve":
        _stored(site, variant="ticks")
        moves._remove_source(site)
        assert moves._handover(site).reason == "unresolved"
        date = site.team / DAY
        date.mkdir()
        server.fail(date, errno.EACCES)
        before = moves._events(site)
        result = _resolve_cli(site, monkeypatch)
        assert result.exit_code == 1
        assert result.output.splitlines() == [
            f"Error: cannot resolve the hand-over of 'delivery': handover-identity:EACCES {NEW[0]} {NEW[1]}"
        ]
        assert moves._events(site) == before
        assert moves._state(site) == RetentionState.HANDOVER_UNRESOLVED
        assert not _receipt(site).exists()
        assert date in server.calls
    elif route == "date":
        path = _stored(site, flat=True, completed=True)
        _other_device(monkeypatch, path)
        before_db = moves._catalogue(site)
        result = moves._catch_up(site, monkeypatch, "--apply")
        assert result.exit_code == 1
        assert result.output.splitlines() == [
            f"delivery: left: {WRONG} {NEW[0]} {NEW[1]}",
            "left: 1",
        ]
        assert moves._catalogue(site) == before_db
    else:
        moves._deliver(site)
        _other_device(monkeypatch, _source(site))
        result = moves._run_cli(site, monkeypatch, "handover", "run")
        assert result.exit_code == 0
        assert result.output.splitlines() == [f"delivery: held: {WRONG} {NEW[0]} {NEW[1]}"]
        _intact(site)
