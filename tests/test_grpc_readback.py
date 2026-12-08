"""Read-back verification in the receive path: a file is receipted only when what was read back equals what arrived."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import logging
import os
import stat
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import grpc
import pytest
from sqlalchemy import Engine

import sutradhara
from sutradhara._proto import intake_pb2
from sutradhara.api import store as api_store
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc import readback, store
from sutradhara.grpc import servicer as servicer_module
from sutradhara.grpc.assembly import manifest_digest
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer

ALIGN = 4096
# Small multiples of the alignment, so that a file of a few hundred KiB has several segments.
SEGMENT = 16 * ALIGN
BLOCK = 4 * ALIGN
READER_THREAD = "sutra-readback"


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _insert_intake(engine: Engine, intake_id: str = "rbv-1") -> None:
    with session_scope(engine) as session:
        store.insert_intake(
            session,
            intake_id=intake_id,
            operator="ada",
            device_id="mac-1",
            idempotency_key=intake_id,
            source_plan_digest="a" * 64,
            artifactclass="pre-archive-backup",
            source_kind="card",
            source_ref=None,
            label=None,
            landing_root="/landing",
        )


def test_t12_setter_stores_both_counts_and_nothing_else(engine: Engine) -> None:
    """The counts are null until set; the setter writes the two columns and leaves the state alone."""
    _insert_intake(engine)
    with session_scope(engine) as session:
        row = store.get_intake(session, "rbv-1")
        assert row is not None
        assert (row.committed_file_count, row.readback_file_count) == (None, None)
        before = (row.state, row.manifest_digest)
    with session_scope(engine) as session:
        store.set_readback_counts(session, "rbv-1", committed_file_count=7, readback_file_count=5)
    with session_scope(engine) as session:
        row = store.get_intake(session, "rbv-1")
        assert row is not None
        assert (row.committed_file_count, row.readback_file_count) == (7, 5)
        assert (row.state, row.manifest_digest) == before


def test_t12_setter_is_undone_with_its_transaction(engine: Engine) -> None:
    """The setter opens no transaction of its own: a caller that fails after it leaves both null."""
    _insert_intake(engine)

    def set_then_fail() -> None:
        with session_scope(engine) as session:
            store.set_readback_counts(
                session, "rbv-1", committed_file_count=3, readback_file_count=3
            )
            session.flush()
            raise RuntimeError("later statement failed")

    with pytest.raises(RuntimeError, match="later statement failed"):
        set_then_fail()
    with session_scope(engine) as session:
        row = store.get_intake(session, "rbv-1")
        assert row is not None
        assert (row.committed_file_count, row.readback_file_count) == (None, None)


def test_t12_setter_refuses_an_unknown_intake(engine: Engine) -> None:
    with pytest.raises(KeyError), session_scope(engine) as session:
        store.set_readback_counts(session, "absent", committed_file_count=1, readback_file_count=0)


# ---- T11: the mount check, on rows recorded on akash (journal: orders/RBV-1/mountinfo-recorded.json)

_WRITER_ROW = "610 29 0:162 / /var/tmp/rbv-bench/w rw,relatime shared:1063 - cifs //127.0.0.1/held rw,vers=3.1.1,cache=strict,upcall_target=app,username=svc,uid=1000,forceuid,gid=1000,forcegid,addr=127.0.0.1,file_mode=0755,dir_mode=0755,soft,nounix,serverino,mapposix,rsize=4194304,wsize=4194304,bsize=1048576,echo_interval=10,actimeo=1,closetimeo=1"
_READBACK_ROW = "1608 29 0:170 / /var/tmp/rbv-bench/r ro,relatime shared:1659 - cifs //127.0.0.1/held rw,vers=3.1.1,cache=none,upcall_target=app,username=svc,uid=1000,forceuid,gid=1000,forcegid,addr=127.0.0.1,file_mode=0755,dir_mode=0755,soft,nounix,serverino,mapposix,rsize=4194304,wsize=4194304,bsize=1048576,echo_interval=10,nosharesock,actimeo=1,closetimeo=1"
_BIND_ROW = "1677 29 0:170 / /var/tmp/rbv-bench/r-bind ro,relatime shared:1659 - cifs //127.0.0.1/held rw,vers=3.1.1,cache=none,upcall_target=app,username=svc,uid=1000,forceuid,gid=1000,forcegid,addr=127.0.0.1,file_mode=0755,dir_mode=0755,soft,nounix,serverino,mapposix,rsize=4194304,wsize=4194304,bsize=1048576,echo_interval=10,nosharesock,actimeo=1,closetimeo=1"
_AUTOFS_ROW = "1677 29 0:171 / /var/tmp/rbv-bench/r-auto rw,relatime shared:1676 - autofs systemd-1 rw,fd=114,pgrp=1,timeout=0,minproto=5,maxproto=5,direct,pipe_ino=306443370"
_AUTOMOUNTED_ROW = "1719 1677 0:172 / /var/tmp/rbv-bench/r-auto ro,relatime shared:1688 - cifs //127.0.0.1/held rw,vers=3.1.1,cache=none,upcall_target=app,username=svc,uid=1000,forceuid,gid=1000,forcegid,addr=127.0.0.1,file_mode=0755,dir_mode=0755,soft,nounix,serverino,mapposix,rsize=4194304,wsize=4194304,bsize=1048576,echo_interval=10,nosharesock,actimeo=1,closetimeo=1"
# Not recorded: an ordinary local row, for the filesystem-type reason.
_EXT4_ROW = "29 1 9:2 / / rw,relatime shared:1 - ext4 /dev/md2 rw,errors=remount-ro"
# The descriptor facts as recorded: an O_DIRECT file descriptor beneath the read-back mount.
_FDINFO = "pos:\t0\nflags:\t02140000\nmnt_id:\t{mnt_id}\nino:\t45238847\n"


def _mount_reason(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    rows: list[str],
    mnt_id: int,
    *,
    same_device: bool = False,
) -> str | None:
    """Run ``check_mount`` on a real descriptor whose /proc facts are the given ones."""
    probe = tmp_path / "probe.bin"
    probe.write_bytes(b"x")
    fd = os.open(probe, os.O_RDONLY)

    def read_proc(path: str) -> str:
        if path == f"/proc/self/fdinfo/{fd}":
            return _FDINFO.format(mnt_id=mnt_id)
        assert path == "/proc/self/mountinfo", path
        return "".join(row + "\n" for row in rows)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(readback, "_read_proc", read_proc)
            device = os.fstat(fd).st_dev
            readback.check_mount(fd, device if same_device else device + 1)
    except readback.ReadbackMountError as exc:
        refused = exc
    else:
        return None
    finally:
        os.close(fd)
    assert str(refused) == refused.reason
    return refused.reason


def test_t11_mount_rows(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The row is the one the descriptor's mount id names; the first reason that applies is given."""

    def reason(rows: list[str], mnt_id: int, **kwargs: bool) -> str | None:
        return _mount_reason(monkeypatch, tmp_path, rows, mnt_id, **kwargs)

    pair = [_WRITER_ROW, _READBACK_ROW]
    assert reason(pair, 1608) is None
    assert reason(pair, 610) == "not-uncached"
    assert reason([_EXT4_ROW, *pair], 29) == "not-cifs"
    read_write = _READBACK_ROW.replace(" ro,relatime ", " rw,relatime ")
    assert read_write != _READBACK_ROW
    assert reason([_WRITER_ROW, read_write], 1608) == "not-read-only"
    assert reason(pair, 1608, same_device=True) == "same-device"
    assert reason(pair, 9999) == "no-mount-row"
    # Under the automount one mount point carries two rows: the descriptor names the CIFS one.
    automount = [_AUTOFS_ROW, _AUTOMOUNTED_ROW]
    assert _AUTOFS_ROW.split()[4] == _AUTOMOUNTED_ROW.split()[4]
    assert reason(automount, 1719) is None
    assert reason(automount, 1677) == "not-cifs"
    # Before its first access the mount point carries the autofs row alone, under the id the
    # bind mount had before: ids are reused, so the row is read afresh.
    assert reason([_AUTOFS_ROW], 1677) == "not-cifs"
    # The bind row and the read-back row share a device and are told apart by id.
    assert _BIND_ROW.split()[2] == _READBACK_ROW.split()[2] == "0:170"
    bind_read_write = _BIND_ROW.replace(" ro,relatime ", " rw,relatime ")
    assert bind_read_write != _BIND_ROW
    with_bind = [_WRITER_ROW, _READBACK_ROW, bind_read_write]
    assert reason(with_bind, 1677) == "not-read-only"
    assert reason(with_bind, 1608) is None


def test_t11_read_only_in_the_superblock_options_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """``ro`` counts in either list; a descriptor with no mount id has no row."""
    superblock_only = _READBACK_ROW.replace(" ro,relatime ", " rw,relatime ").replace(
        " rw,vers=3.1.1,cache=none", " ro,vers=3.1.1,cache=none"
    )
    assert _mount_reason(monkeypatch, tmp_path, [superblock_only], 1608) is None
    probe = tmp_path / "bare.bin"
    probe.write_bytes(b"x")
    fd = os.open(probe, os.O_RDONLY)
    try:
        monkeypatch.setattr(readback, "_read_proc", lambda path: "pos:\t0\nflags:\t02100000\n")
        with pytest.raises(readback.ReadbackMountError) as refused:
            readback.check_mount(fd, 0)
        assert refused.value.reason == "no-mount-row"
    finally:
        os.close(fd)


def test_t11_the_real_proc_names_a_row_for_a_real_descriptor(tmp_path: Path) -> None:
    """Unpatched: a local file's descriptor has a row, and it is not CIFS."""
    probe = tmp_path / "local.bin"
    probe.write_bytes(b"x")
    fd = os.open(probe, os.O_RDONLY)
    try:
        with pytest.raises(readback.ReadbackMountError) as refused:
            readback.check_mount(fd, os.fstat(fd).st_dev)
        assert refused.value.reason == "not-cifs"
    finally:
        os.close(fd)


def _writer_row_under(mnt_id: int) -> str:
    assert _WRITER_ROW.startswith("610 ")
    return f"{mnt_id}{_WRITER_ROW.removeprefix('610')}"


@pytest.mark.parametrize(
    "character", ["\u00a0", "\u2003", "\x0b", "\x1f"], ids=["U+00A0", "U+2003", "0x0b", "0x1f"]
)
def test_t11_only_a_space_separates_two_fields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, character: str
) -> None:
    """White space the kernel writes as it is inside a mount point is text of that field."""
    # (a) A read-write row whose mount point goes on with the character and "ro": cut at the
    # character, "ro" would stand where the per-mount options do.
    read_write = _READBACK_ROW.replace(" ro,relatime ", " rw,relatime ")
    assert read_write != _READBACK_ROW
    posing_read_only = read_write.replace(
        " /var/tmp/rbv-bench/r ", f" /var/tmp/rbv-bench/r{character}ro "
    )
    assert posing_read_only != read_write
    rows = [_WRITER_ROW, posing_read_only]
    assert _mount_reason(monkeypatch, tmp_path, rows, 1608) == "not-read-only"
    # (b) The writer's cached row whose mount point goes on with a separator, a filesystem
    # type, a source and superblock options: cut at the character, they would be read as the
    # row's own.
    mount_point = character.join(["/var/tmp/rbv-bench/w", "ro", "-", "cifs", "s", "ro,cache=none"])
    writer = _writer_row_under(1608)
    posing_uncached = writer.replace(" /var/tmp/rbv-bench/w ", f" {mount_point} ")
    assert posing_uncached != writer
    assert _mount_reason(monkeypatch, tmp_path, [posing_uncached], 1608) == "not-uncached"


@pytest.mark.parametrize(
    "character",
    ["\r", "\x0c", "\x1c", "\x85", "\u2028"],
    ids=["CR", "0x0c", "0x1c", "0x85", "U+2028"],
)
def test_t11_only_a_line_feed_ends_a_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, character: str
) -> None:
    """A line boundary other than LF inside a mount point starts no row; the real open is used."""
    # The first row is another mount's: after the character its mount point holds the whole
    # text of a good row for 1608. The row the kernel wrote for 1608 comes second, and is cached.
    forged = _EXT4_ROW.replace(" / / ", f" / /mnt/x{character}{_READBACK_ROW} ", 1)
    assert forged != _EXT4_ROW
    table = f"{forged}\n{_writer_row_under(1608)}\n"
    table_file = tmp_path / "mountinfo"
    table_file.write_text(table, encoding="utf-8", newline="")
    assert table_file.read_bytes() == table.encode("utf-8")
    fdinfo_file = tmp_path / "fdinfo"
    fdinfo_file.write_text(_FDINFO.format(mnt_id=1608), encoding="utf-8", newline="")
    probe = tmp_path / "probe.bin"
    probe.write_bytes(b"x")
    fd = os.open(probe, os.O_RDONLY)
    real_read_proc = readback._read_proc

    def read_proc(path: str) -> str:
        # The real open and read, on these files in place of /proc.
        if path == f"/proc/self/fdinfo/{fd}":
            return real_read_proc(str(fdinfo_file))
        assert path == "/proc/self/mountinfo", path
        return real_read_proc(str(table_file))

    try:
        monkeypatch.setattr(readback, "_read_proc", read_proc)
        with pytest.raises(readback.ReadbackMountError) as refused:
            readback.check_mount(fd, os.fstat(fd).st_dev + 1)
        assert refused.value.reason == "not-uncached"
    finally:
        os.close(fd)


# ---- T14 (the appender's part): whole lines from two threads


def test_t14_two_threads_append_whole_lines(tmp_path: Path) -> None:
    events = tmp_path / "events.jsonl"
    per_thread = 60
    start = threading.Barrier(2)

    def append(name: str) -> None:
        start.wait()
        for index in range(per_thread):
            readback.append_event(events, {"thread": name, "index": index, "pad": "x" * 300})

    threads = [threading.Thread(target=append, args=(name,)) for name in ("a", "b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not any(thread.is_alive() for thread in threads)
    data = events.read_bytes()
    assert data.endswith(b"\n")
    lines = data.decode("utf-8").splitlines()
    parsed = [json.loads(line) for line in lines]
    assert len(parsed) == 2 * per_thread
    for name in ("a", "b"):
        assert [item["index"] for item in parsed if item["thread"] == name] == list(
            range(per_thread)
        )
    # Compact and key-sorted, and an append never rewrites what is there.
    assert lines[0] == json.dumps(parsed[0], sort_keys=True, separators=(",", ":"))
    readback.append_event(events, {"last": True})
    assert events.read_bytes() == data + b'{"last":true}\n'


# ---- the aligned reader on real files (ext4 under tmp_path stands for the read-back mount)


def _aligned_reader(path: Path) -> readback._AlignedReader:
    return readback._AlignedReader(
        path,
        0,
        lambda fd, written_dev: None,
        before_block=lambda: None,
        after_block=lambda: None,
    )


@pytest.mark.parametrize("size", [0, 1, ALIGN - 1, ALIGN, ALIGN + 1, 5 * ALIGN, 9 * ALIGN + 1234])
def test_aligned_reader_reads_a_whole_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, size: int
) -> None:
    """Every byte is read once at aligned offsets and lengths, then the end is proven."""
    monkeypatch.setattr(readback, "BLOCK_BYTES", 2 * ALIGN)
    payload = os.urandom(size)
    path = tmp_path / "file.bin"
    path.write_bytes(payload)
    reads: list[tuple[int, int, int]] = []
    real_preadv = os.preadv

    def preadv(fd: int, buffers: list[memoryview], offset: int) -> int:
        got = real_preadv(fd, buffers, offset)
        reads.append((offset, sum(len(buffer) for buffer in buffers), got))
        return got

    monkeypatch.setattr(os, "preadv", preadv)
    reader = _aligned_reader(path)
    try:
        assert reader.finish(size) is None
        assert reader.digest.hexdigest() == hashlib.sha256(payload).hexdigest()
        assert (reader.bytes_read, reader.position) == (size, size)
    finally:
        reader.close()
    assert all(offset % ALIGN == 0 and length % ALIGN == 0 for offset, length, _ in reads)
    assert all(length <= 2 * ALIGN for _, length, _ in reads)
    covered = 0
    for offset, _, got in reads[:-1]:
        assert offset == covered
        covered += got
    assert covered == size
    # The last read is the one after the end, and it returned nothing.
    assert reads[-1] == ((size + ALIGN - 1) // ALIGN * ALIGN, ALIGN, 0)
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(reader.fd)


@pytest.mark.parametrize(
    ("size", "on_disk", "kind"),
    [
        (5 * ALIGN, 3 * ALIGN, "short"),  # a read inside the flushed region comes back short
        (5 * ALIGN + 100, 5 * ALIGN + 40, "short"),  # the tail returns fewer bytes than remain
        (5 * ALIGN + 100, 5 * ALIGN, "short"),
        (5 * ALIGN + 100, 5 * ALIGN + 101, "long"),  # the tail returns more than remain
        (5 * ALIGN, 5 * ALIGN + 1, "long"),  # only the read after the end can see this
        (0, 1, "long"),
    ],
)
def test_aligned_reader_names_a_wrong_length(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, size: int, on_disk: int, kind: str
) -> None:
    monkeypatch.setattr(readback, "BLOCK_BYTES", 2 * ALIGN)
    path = tmp_path / "file.bin"
    path.write_bytes(os.urandom(on_disk))
    reader = _aligned_reader(path)
    try:
        assert reader.finish(size) == kind
    finally:
        reader.close()


def test_aligned_reader_stops_at_a_short_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A read that returns some bytes but fewer than asked ends the reading at once."""
    monkeypatch.setattr(readback, "BLOCK_BYTES", 2 * ALIGN)
    path = tmp_path / "file.bin"
    path.write_bytes(os.urandom(3 * ALIGN + 10))
    calls: list[int] = []
    real_preadv = os.preadv

    def preadv(fd: int, buffers: list[memoryview], offset: int) -> int:
        calls.append(offset)
        return real_preadv(fd, buffers, offset)

    monkeypatch.setattr(os, "preadv", preadv)
    reader = _aligned_reader(path)
    try:
        assert reader.read_to(6 * ALIGN) is False
    finally:
        reader.close()
    assert calls == [0, 2 * ALIGN]
    assert reader.bytes_read == 3 * ALIGN + 10


@pytest.mark.parametrize(
    ("on_disk", "kind"),
    [
        (5 * ALIGN, None),  # left as it was
        (5 * ALIGN - 100, "short"),  # cut inside its last aligned unit
        (4 * ALIGN, "short"),  # cut by the whole of that unit
        (0, "short"),
        (5 * ALIGN + 1, "long"),  # extended: the read after the end still decides
    ],
    ids=["left", "cut-100", "cut-a-unit", "cut-to-nothing", "extended"],
)
def test_aligned_reader_proves_the_end_of_a_file_it_had_read_whole(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, on_disk: int, kind: str | None
) -> None:
    """With every byte read before ``finish``, the last aligned unit is read once more.

    The read after the end returns nothing for a file cut short as for a whole one; only
    bytes returned from the end of the file prove that the end is still there.
    """
    monkeypatch.setattr(readback, "BLOCK_BYTES", 2 * ALIGN)
    size = 5 * ALIGN
    payload = os.urandom(size)
    path = tmp_path / "file.bin"
    path.write_bytes(payload)
    reads: list[tuple[int, int, int]] = []
    real_preadv = os.preadv

    def preadv(fd: int, buffers: list[memoryview], offset: int) -> int:
        got = real_preadv(fd, buffers, offset)
        reads.append((offset, sum(len(buffer) for buffer in buffers), got))
        return got

    reader = _aligned_reader(path)
    try:
        assert reader.read_to(size) is True
        assert (reader.position, reader.bytes_read) == (size, size)
        # Between the read-back of the last boundary and the end: the file changes length.
        if on_disk < size:
            os.truncate(path, on_disk)
        elif on_disk > size:
            with open(path, "ab") as handle:
                handle.write(b"\0" * (on_disk - size))
        monkeypatch.setattr(os, "preadv", preadv)
        assert reader.finish(size) == kind
        # In every case the first read is of the file's last aligned unit.
        assert reads[0][:2] == (size - ALIGN, ALIGN)
        last_unit = min(ALIGN, max(0, on_disk - (size - ALIGN)))
        if kind == "short":
            # Fewer bytes than the unit came back, and no further read is made.
            assert reads == [(size - ALIGN, ALIGN, last_unit)]
        else:
            # The read after the end follows, and returns what lies there.
            assert reads == [(size - ALIGN, ALIGN, ALIGN), (size, ALIGN, on_disk - size)]
        # The second read of the unit is counted; it is not hashed and moves nothing.
        assert reader.bytes_read == size + sum(got for _, _, got in reads)
        assert reader.position == size
        if kind != "long":
            assert reader.digest.hexdigest() == hashlib.sha256(payload).hexdigest()
    finally:
        reader.close()


def test_aligned_reader_closes_a_descriptor_that_fails_the_mount_check(tmp_path: Path) -> None:
    path = tmp_path / "file.bin"
    path.write_bytes(b"x" * ALIGN)
    seen: list[int] = []

    def refuse(fd: int, written_dev: int) -> None:
        seen.append(fd)
        assert written_dev == 77
        raise readback.ReadbackMountError("not-uncached")

    with pytest.raises(readback.ReadbackMountError):
        readback._AlignedReader(
            path, 77, refuse, before_block=lambda: None, after_block=lambda: None
        )
    assert len(seen) == 1
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(seen[0])


def test_options_error(tmp_path: Path) -> None:
    root, events = tmp_path / "absent-root", tmp_path / "events.jsonl"
    assert readback.options_error(None, None) is None
    assert readback.options_error(root, events) is None
    assert "together" in (readback.options_error(root, None) or "")
    assert "together" in (readback.options_error(None, events) or "")
    assert "parent" in (readback.options_error(root, tmp_path / "absent" / "events.jsonl") or "")


# ---- the receive path: a servicer on real files, with every os call on a temporary file recorded


class _Abort(Exception):
    def __init__(self, code: grpc.StatusCode, details: str) -> None:
        super().__init__(details)
        self.code = code
        self.details = details


class _Context:
    """A call's context: the peer's identity, ``abort`` and ``is_active``."""

    def __init__(self) -> None:
        self.device_id = "mac-1"
        self.fingerprint = "AA" * 32
        self.active = True

    def abort(self, code: grpc.StatusCode, details: str) -> None:
        raise _Abort(code, details)

    def is_active(self) -> bool:
        return self.active


class _BaseContext:
    """The context of the tests at the base: it has no ``is_active`` at all."""

    def __init__(self) -> None:
        self.device_id = "mac-1"
        self.fingerprint = "AA" * 32

    def abort(self, code: grpc.StatusCode, details: str) -> None:
        raise _Abort(code, details)


def _is_temp(path: Any) -> Path | None:
    try:
        candidate = Path(os.fspath(path))
    except TypeError:
        return None
    if candidate.suffix == ".tmp" and candidate.parent.name == ".incoming":
        return candidate
    return None


class _Recorder:
    """Wrappers on the one ``os`` module: they see every caller, the servicer's and the reader's.

    A temporary file's descriptors are told from others by ``(st_dev, st_ino)``, since a
    descriptor's path changes when the file is renamed or unlinked. ``log`` keeps, in the
    order the real calls returned: ``("fsync", name, size)`` of the writing handle,
    ``("open", name, flags)`` and ``("read", name, offset, asked, got, thread)`` and
    ``("close", name)`` of the read-back descriptor, ``("replace", name)`` and
    ``("unlink", name)`` of the temporary file as each begins, ``("receipt", relpath)`` as the
    ledger append begins, and ``("thread", name)`` when a reader thread is started.
    """

    def __init__(self, landing: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.landing = landing
        self.log: list[tuple[Any, ...]] = []
        self.identities: dict[tuple[int, int], str] = {}
        self.opened: list[tuple[int, int]] = []
        self.after_fsync: Callable[[Path, int], None] | None = None
        self.before_read: Callable[[str, int], None] | None = None
        self.before_open: Callable[[Path], None] | None = None
        self.fsync_delay = 0.0
        self.close_delay = 0.0
        self.real = SimpleNamespace(
            fsync=os.fsync,
            preadv=os.preadv,
            open=os.open,
            close=os.close,
            replace=os.replace,
            unlink=os.unlink,
            append_receipt=servicer_module._append_receipt,
            start=threading.Thread.start,
        )
        monkeypatch.setattr(os, "fsync", self._fsync)
        monkeypatch.setattr(os, "preadv", self._preadv)
        monkeypatch.setattr(os, "open", self._open)
        monkeypatch.setattr(os, "close", self._close)
        monkeypatch.setattr(os, "replace", self._replace)
        monkeypatch.setattr(os, "unlink", self._unlink)
        monkeypatch.setattr(servicer_module, "_append_receipt", self._append_receipt)
        record = self

        def start(thread: threading.Thread) -> None:
            if thread.name == READER_THREAD:
                record.log.append(("thread", thread.name))
            record.real.start(thread)

        monkeypatch.setattr(threading.Thread, "start", start)

    @staticmethod
    def identity(fd: int) -> tuple[int, int] | None:
        try:
            status = os.fstat(fd)
        except OSError:
            return None
        if not stat.S_ISREG(status.st_mode):
            return None
        return (status.st_dev, status.st_ino)

    def temp_files(self) -> list[Path]:
        return sorted(self.landing.glob("*/.incoming/*.tmp"))

    def _temp_of(self, fd: int) -> Path | None:
        """The temporary file this descriptor is open on now, by identity."""
        identity = self.identity(fd)
        if identity is None:
            return None
        for path in self.temp_files():
            try:
                status = os.stat(path)
            except OSError:
                continue
            if (status.st_dev, status.st_ino) == identity:
                self.identities[identity] = path.name
                return path
        return None

    def _fsync(self, fd: int) -> None:
        path = self._temp_of(fd)
        if path is None:
            self.real.fsync(fd)
            return
        size = os.fstat(fd).st_size
        self.real.fsync(fd)
        if self.fsync_delay:
            time.sleep(self.fsync_delay)
        self.log.append(("fsync", path.name, size))
        if self.after_fsync is not None:
            self.after_fsync(path, size)

    def _open(self, path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        temp = _is_temp(path)
        if temp is not None and self.before_open is not None:
            self.before_open(temp)
        fd = self.real.open(path, flags, *args, **kwargs)
        if temp is not None:
            identity = self.identity(fd)
            if identity is not None:
                self.identities[identity] = temp.name
                self.opened.append(identity)
            self.log.append(("open", temp.name, flags))
        return fd

    def _preadv(self, fd: int, buffers: Any, offset: int) -> int:
        name = self.identities.get(self.identity(fd) or (-1, -1))
        if name is None:
            return self.real.preadv(fd, buffers, offset)
        if self.before_read is not None:
            self.before_read(name, offset)
        got = self.real.preadv(fd, buffers, offset)
        asked = sum(len(buffer) for buffer in buffers)
        self.log.append(("read", name, offset, asked, got, threading.current_thread().name))
        return got

    def _close(self, fd: int) -> None:
        name = self.identities.get(self.identity(fd) or (-1, -1))
        if name is None:
            self.real.close(fd)
            return
        if self.close_delay:
            time.sleep(self.close_delay)
        self.real.close(fd)
        self.log.append(("close", name))

    def _replace(self, src: Any, dst: Any, *args: Any, **kwargs: Any) -> None:
        temp = _is_temp(src)
        if temp is not None:
            self.log.append(("replace", temp.name))
        self.real.replace(src, dst, *args, **kwargs)

    def _unlink(self, path: Any, *args: Any, **kwargs: Any) -> None:
        temp = _is_temp(path)
        if temp is not None and temp.exists():
            self.log.append(("unlink", temp.name))
        self.real.unlink(path, *args, **kwargs)

    def _append_receipt(self, intake_dir: Path, **kwargs: Any) -> None:
        self.log.append(("receipt", kwargs["relpath"]))
        self.real.append_receipt(intake_dir, **kwargs)

    def held_descriptors(self) -> list[int]:
        """Descriptors of this process on any temporary file a read-back opened."""
        held = []
        for entry in os.listdir("/proc/self/fd"):
            if self.identity(int(entry)) in self.opened:
                held.append(int(entry))
        return held


def _reader_threads() -> list[threading.Thread]:
    return [thread for thread in threading.enumerate() if thread.name == READER_THREAD]


def _assert_nothing_outlives(record: _Recorder) -> None:
    """T6: no reader thread, and no descriptor on a temporary file a read-back opened."""
    assert _reader_threads() == []
    assert record.held_descriptors() == []


@dataclass
class _Upload:
    receipt: Any
    pulled: list[int]
    chunks: int
    log: list[tuple[Any, ...]]

    def of(self, kind: str) -> list[tuple[Any, ...]]:
        return [entry for entry in self.log if entry[0] == kind]


@dataclass
class _Rig:
    service: IntakeServicer
    context: Any
    intake_id: str
    landing: Path
    events: Path
    record: _Recorder
    engine: Engine
    checks: list[tuple[str, int]] = field(default_factory=list)

    @property
    def intake_dir(self) -> Path:
        return self.landing / self.intake_id

    def chunks(
        self,
        relpath: str,
        payload: bytes,
        chunk_size: int,
        pulled: list[int],
        before_chunk: Callable[[int], None] | None = None,
    ) -> Iterator[Any]:
        offsets = list(range(0, len(payload), chunk_size)) or [0]
        for index, offset in enumerate(offsets):
            if before_chunk is not None:
                before_chunk(index)
            pulled.append(index)
            yield intake_pb2.FileChunk(
                intake_id=self.intake_id,
                relpath=relpath,
                data=payload[offset : offset + chunk_size],
                offset=offset,
                file_size=len(payload),
                is_last=index == len(offsets) - 1,
            )

    def upload(
        self,
        relpath: str,
        payload: bytes,
        *,
        chunk_size: int = 24_000,
        service: Any = None,
        before_chunk: Callable[[int], None] | None = None,
    ) -> _Upload:
        pulled: list[int] = []
        mark = len(self.record.log)
        receipt = (service or self.service).UploadFile(
            self.chunks(relpath, payload, chunk_size, pulled, before_chunk), self.context
        )
        chunks = max(1, -(-len(payload) // chunk_size))
        return _Upload(receipt=receipt, pulled=pulled, chunks=chunks, log=self.record.log[mark:])

    def ledger(self) -> list[dict[str, Any]]:
        path = self.intake_dir / "receive-receipts.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines()]

    def ledger_lines(self) -> list[str]:
        path = self.intake_dir / "receive-receipts.jsonl"
        return path.read_text().splitlines(keepends=True) if path.exists() else []

    def event_lines(self) -> list[dict[str, Any]]:
        if not self.events.exists():
            return []
        return [json.loads(line) for line in self.events.read_text().splitlines()]

    def listed(self, service: Any = None) -> list[str]:
        response = (service or self.service).ListIntakeFiles(
            intake_pb2.ListIntakeFilesRequest(intake_id=self.intake_id), self.context
        )
        return [item.relpath for item in response.files]

    def commit(self, files: dict[str, bytes], service: Any = None) -> Any:
        entries = [
            intake_pb2.ManifestEntry(
                relpath=relpath,
                client_sha256=hashlib.sha256(payload).hexdigest(),
                bytes=len(payload),
            )
            for relpath, payload in sorted(files.items())
        ]
        request = intake_pb2.CommitIntakeRequest(
            intake_id=self.intake_id,
            files=entries,
            receive_facts=intake_pb2.ReceiveFacts(
                canonicalization_version="receive-bagit-path-v2", skipped_count=0
            ),
            manifest_digest=manifest_digest(entries),
        )
        return (service or self.service).CommitIntake(request, self.context)

    def in_flight(self) -> int:
        return self.service._runtime_for(self.intake_id).in_flight

    def row(self) -> store.GrpcIntake:
        with session_scope(self.engine) as session:
            row = store.get_intake(session, self.intake_id)
            assert row is not None
            session.expunge(row)
            return row


@pytest.fixture
def make_rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[..., _Rig]]:
    """Build a servicer whose read-back root is its landing root: one ext4 directory for both mounts."""
    monkeypatch.setattr(readback, "SEGMENT_BYTES", SEGMENT)
    monkeypatch.setattr(readback, "BLOCK_BYTES", BLOCK)
    eng = make_engine(f"sqlite:///{tmp_path / 'rbv.db'}")
    create_all(eng)
    with session_scope(eng) as session:
        store.record_device_enrollment(
            session, device_id="mac-1", cert_fingerprint="AA" * 32, operator="ada"
        )
    landing = tmp_path / "landing"
    rigs: list[_Rig] = []

    def build(
        *,
        configured: bool = True,
        check: Callable[[int, int], None] | None = None,
        readback_root: Path | None = None,
        events: Path | None = None,
        context: Any = None,
    ) -> _Rig:
        key = f"rbv-{len(rigs)}"
        decision = api_store.begin_device_receive_intent(
            eng,
            operator_username="ada",
            device_id="mac-1",
            card_identity=f"card-{key}",
            card_label="Card",
            idempotency_key=key,
            request_hash=f"hash-{key}",
            acknowledge_duplicate=False,
        )
        assert decision.state == "authorized"
        events_path = events or tmp_path / "readback-events.jsonl"
        checks: list[tuple[str, int]] = []

        def recording_check(fd: int, written_dev: int) -> None:
            kind = "dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"
            checks.append((kind, written_dev))
            if check is not None:
                check(fd, written_dev)

        if configured:
            config = GrpcIntakeConfig(
                engine=eng,
                landing_root=landing,
                validate_artifactclass=False,
                lease_renewal_floor=dt.timedelta(0),
                readback_root=readback_root or landing,
                readback_events=events_path,
                readback_mount_check=recording_check,
            )
        else:
            config = GrpcIntakeConfig(
                engine=eng,
                landing_root=landing,
                validate_artifactclass=False,
                lease_renewal_floor=dt.timedelta(0),
            )
        service = IntakeServicer(config)
        call_context = context or _Context()
        started = service.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key=key,
                source_plan_digest="a" * 64,
                artifactclass="pre-archive-backup",
                source_kind="card",
            ),
            call_context,
        )
        rig = _Rig(
            service=service,
            context=call_context,
            intake_id=started.intake_id,
            landing=landing,
            events=events_path,
            record=record,
            engine=eng,
            checks=checks,
        )
        rigs.append(rig)
        return rig

    landing.mkdir()
    record = _Recorder(landing, monkeypatch)
    yield build
    # T6, after every call of every test here: nothing of a read-back outlives its call.
    for thread in _reader_threads():
        thread.join(10)
    _assert_nothing_outlives(record)
    eng.dispose()


@pytest.fixture
def rig(make_rig: Callable[..., _Rig]) -> _Rig:
    return make_rig()


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _covered(upload: _Upload) -> int:
    """How far from byte 0 the read-back reads returned bytes without a gap."""
    end = 0
    for offset, got in sorted((entry[2], entry[4]) for entry in upload.of("read")):
        if offset > end:
            break
        end = max(end, offset + got)
    return end


def _assert_ordinary_answer(upload: _Upload, relpath: str, payload: bytes) -> None:
    """Every chunk was taken and the answer is the one an upload always gets."""
    assert upload.pulled == list(range(upload.chunks))
    assert upload.receipt == intake_pb2.FileReceipt(
        relpath=relpath, server_sha256=_sha(payload), received_bytes=len(payload)
    )


def _errors(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.levelno >= logging.ERROR]


def _flip_byte(path: Path, offset: int) -> None:
    with open(path, "r+b") as handle:
        handle.seek(offset)
        byte = handle.read(1)
        handle.seek(offset)
        handle.write(bytes([byte[0] ^ 0xFF]))


T1_FILES = {
    "small.bin": 10_000,  # below one segment, and not a multiple of 4096
    "several.bin": 3 * SEGMENT + 5_000,  # several segments and a tail
    "two-segments.bin": 2 * SEGMENT,  # its last byte lands on a boundary
    "empty.bin": 0,
}


def test_t1_evidence(rig: _Rig) -> None:
    """Each file is read back whole before it lands, and its receipt carries the read-back hash."""
    main_thread = threading.current_thread().name
    for relpath, size in T1_FILES.items():
        payload = os.urandom(size)
        upload = rig.upload(relpath, payload)
        # First: the read-back reads cover every byte.
        assert _covered(upload) == size, relpath
        reads = upload.of("read")
        assert reads, relpath
        assert all(
            offset % ALIGN == 0 and asked % ALIGN == 0 for _, _, offset, asked, _, _ in reads
        )
        # A file that ends on a segment boundary had been read whole before its end was handed
        # over: its last aligned unit is read once more, counted and not hashed.
        repeated = ALIGN if size and size % SEGMENT == 0 else 0
        assert sum(entry[4] for entry in reads) == size + repeated
        if repeated:
            assert reads[-2][2:5] == (size - ALIGN, ALIGN, ALIGN)
        # The last read is the one after the end, and it returned nothing.
        assert reads[-1][2:5] == ((size + ALIGN - 1) // ALIGN * ALIGN, ALIGN, 0)
        _assert_ordinary_answer(upload, relpath, payload)
        assert (rig.intake_dir / "data" / relpath).read_bytes() == payload
        assert rig.record.temp_files() == []
        line = rig.ledger()[-1]
        assert line == {
            "relpath": relpath,
            "bytes": size,
            "server_sha256": _sha(payload),
            "readback_sha256": _sha(payload),
            "ino": os.lstat(rig.intake_dir / "data" / relpath).st_ino,
            "mtime_ns": os.lstat(rig.intake_dir / "data" / relpath).st_mtime_ns,
            "server_session": rig.service.server_session,
        }
        assert rig.ledger_lines()[-1] == (
            json.dumps(line, sort_keys=True, separators=(",", ":")) + "\n"
        )
        threads = {entry[5] for entry in reads}
        if size < SEGMENT:
            # A file that ends before its first boundary is read back by the handler itself.
            assert upload.of("thread") == []
            assert threads == {main_thread}
        else:
            assert upload.of("thread") == [("thread", READER_THREAD)]
            assert threads == {READER_THREAD}
        assert len(upload.of("open")) == 1
        assert len(upload.of("close")) == 1
    assert rig.listed() == sorted(T1_FILES)
    assert rig.event_lines() == []
    # The mount is checked afresh for every file: the folder before the first byte, then the
    # reader's own descriptor, each against the device the file is written on.
    device = os.stat(rig.intake_dir).st_dev
    assert rig.checks == [("dir", device), ("file", device)] * len(T1_FILES)
    assert rig.in_flight() == 0


def test_t2_a_difference_is_healed(rig: _Rig) -> None:
    """A byte that changed on disk costs the file its receipt, and the commit asks for it again."""
    relpath = "clip.mov"
    payload = os.urandom(4 * SEGMENT + 7_000)
    changed: list[int] = []

    def tamper(path: Path, size: int) -> None:
        # Once, after the fsync that made the second segment durable, before it is read back.
        if not changed and size >= 2 * SEGMENT:
            _flip_byte(path, SEGMENT + 100)
            changed.append(size)

    rig.record.after_fsync = tamper
    upload = rig.upload(relpath, payload)
    rig.record.after_fsync = None
    assert len(changed) == 1
    tampered = bytearray(payload)
    tampered[SEGMENT + 100] ^= 0xFF
    events = rig.event_lines()
    assert len(events) == 1
    event = dict(events[0])
    assert dt.datetime.fromisoformat(event.pop("at")).utcoffset() == dt.timedelta(0)
    assert event == {
        "intake_id": rig.intake_id,
        "relpath": relpath,
        "kind": "mismatch",
        "segment_start": SEGMENT,
        "segment_end": 2 * SEGMENT,
        "expected_prefix_sha256": _sha(payload[: 2 * SEGMENT]),
        "observed_prefix_sha256": _sha(bytes(tampered[: 2 * SEGMENT])),
        "bytes_read": 2 * SEGMENT,
        "service_version": sutradhara.__version__,
    }
    assert rig.events.read_text() == (
        json.dumps(events[0], sort_keys=True, separators=(",", ":")) + "\n"
    )
    # The call consumes every chunk and returns the ordinary FileReceipt.
    _assert_ordinary_answer(upload, relpath, payload)
    # No receipt line.
    assert rig.ledger() == []
    assert upload.of("receipt") == []
    # No temporary file, and nothing in data/.
    assert rig.record.temp_files() == []
    assert not (rig.intake_dir / "data" / relpath).exists()
    assert rig.service.progress_registry.snapshot(rig.intake_id).files == ()
    # Nothing was read back after the difference was found.
    assert max(entry[2] + entry[4] for entry in upload.of("read")) == 2 * SEGMENT
    assert rig.listed() == []
    response = rig.commit({relpath: payload})
    assert response.status == "streaming"
    assert list(response.reupload_relpaths) == [relpath]
    # The second arrival lands, and the commit goes through.
    again = rig.upload(relpath, payload)
    _assert_ordinary_answer(again, relpath, payload)
    assert [line["readback_sha256"] for line in rig.ledger()] == [_sha(payload)]
    assert rig.commit({relpath: payload}).status == "verifying"
    assert len(rig.event_lines()) == 1


@pytest.mark.parametrize(
    ("size", "on_disk", "kind", "segment"),
    [
        # Truncated inside the tail: the tail's read returns fewer bytes than remain.
        (2 * SEGMENT + 5_000, 2 * SEGMENT + 4_500, "short", (2 * SEGMENT, 2 * SEGMENT + 5_000)),
        # Truncated inside the aligned part: a read of a flushed region returns too few.
        (2 * SEGMENT + 3 * ALIGN + 5, 2 * SEGMENT + ALIGN, "short", None),
        # A file below one segment, read back by the handler.
        (3 * ALIGN + 9, 2 * ALIGN, "short", (0, 3 * ALIGN + 9)),
        # A size that is a multiple of 4096, extended: only the read after the end can see it.
        (SEGMENT + 2 * ALIGN, SEGMENT + 2 * ALIGN + 1, "long", (SEGMENT, SEGMENT + 2 * ALIGN)),
        (3 * ALIGN, 3 * ALIGN + 1, "long", (0, 3 * ALIGN)),
        # A tail that returns more than remain.
        (SEGMENT + 100, SEGMENT + 101, "long", (SEGMENT, SEGMENT + 100)),
    ],
)
def test_t3_short_and_long(
    rig: _Rig, size: int, on_disk: int, kind: str, segment: tuple[int, int] | None
) -> None:
    """A temporary file that is not the length that arrived is never receipted."""
    assert size % SEGMENT
    relpath = "clip.mov"
    payload = os.urandom(size)
    resized: list[int] = []

    def resize(path: Path, synced: int) -> None:
        # After the final fsync: the only one made when the file holds every byte.
        if synced == size:
            if on_disk < size:
                os.truncate(path, on_disk)
            else:
                with open(path, "ab") as handle:
                    handle.write(b"\0" * (on_disk - size))
            resized.append(synced)

    rig.record.after_fsync = resize
    upload = rig.upload(relpath, payload)
    assert resized == [size]
    events = rig.event_lines()
    assert [event["kind"] for event in events] == [kind]
    event = events[0]
    if segment is not None:
        assert (event["segment_start"], event["segment_end"]) == segment
    assert event["segment_end"] == size
    assert event["expected_prefix_sha256"] == _sha(payload)
    assert event["bytes_read"] == sum(entry[4] for entry in upload.of("read"))
    assert rig.ledger() == []
    _assert_ordinary_answer(upload, relpath, payload)
    assert rig.record.temp_files() == []
    assert list(rig.commit({relpath: payload}).reupload_relpaths) == [relpath]


@pytest.mark.parametrize(
    "on_disk",
    [2 * SEGMENT - 100, 2 * SEGMENT - ALIGN, SEGMENT],
    ids=["cut-100", "cut-a-unit", "cut-a-segment"],
)
def test_t3_short_after_the_last_boundary_was_read_back(rig: _Rig, on_disk: int) -> None:
    """A file that ends on a boundary and is cut once that boundary read back is not receipted."""
    relpath = "clip.mov"
    size = 2 * SEGMENT
    payload = os.urandom(size)
    at_full_size: list[int] = []

    def read_back_to_the_end() -> bool:
        return any(
            entry[0] == "read" and entry[4] and entry[2] + entry[4] == size
            for entry in tuple(rig.record.log)
        )

    def cut(path: Path, synced: int) -> None:
        # Two fsyncs are made with the file at its full size: the one that makes the last
        # boundary durable, then the final one. At the final one the reader is first let read
        # that boundary back, which is every byte of the file, and then the file is cut.
        if synced != size:
            return
        at_full_size.append(synced)
        if len(at_full_size) == 2:
            _wait_until(read_back_to_the_end)
            os.truncate(path, on_disk)

    rig.record.after_fsync = cut
    upload = rig.upload(relpath, payload)
    rig.record.after_fsync = None
    assert at_full_size == [size, size]
    events = rig.event_lines()
    assert [event["kind"] for event in events] == ["short"]
    event = events[0]
    assert (event["segment_start"], event["segment_end"]) == (size, size)
    assert event["expected_prefix_sha256"] == _sha(payload)
    assert event["observed_prefix_sha256"] == _sha(payload)
    reads = upload.of("read")
    assert event["bytes_read"] == sum(entry[4] for entry in reads)
    # The read that found it is the last one made: the last aligned unit, asked for whole.
    assert reads[-1][2:5] == (size - ALIGN, ALIGN, max(0, on_disk - (size - ALIGN)))
    # No receipt line, and the ordinary answer with every chunk taken.
    assert rig.ledger() == []
    assert upload.of("receipt") == []
    _assert_ordinary_answer(upload, relpath, payload)
    # No temporary file, and nothing in data/.
    assert rig.record.temp_files() == []
    assert not (rig.intake_dir / "data" / relpath).exists()
    assert list(rig.commit({relpath: payload}).reupload_relpaths) == [relpath]


def _raise_once(error: BaseException, *, at_call: int = 1) -> Callable[..., None]:
    calls: list[int] = []

    def hook(*args: Any) -> None:
        calls.append(1)
        if len(calls) == at_call:
            raise error

    return hook


@pytest.mark.parametrize("size", [10_000, 3 * SEGMENT + 5_000], ids=["handler", "thread"])
@pytest.mark.parametrize("fault", ["read", "open", "mount"])
def test_t4_a_fault(
    make_rig: Callable[..., _Rig], caplog: pytest.LogCaptureFixture, fault: str, size: int
) -> None:
    """A read-back that cannot be made is no evidence and no difference: no event, no receipt."""
    relpath = "clip.mov"
    payload = os.urandom(size)
    if fault == "mount":
        # The injected check passes for the folder and raises for the verifier's descriptor.
        rig = make_rig(check=_raise_once(readback.ReadbackMountError("not-uncached"), at_call=2))
    else:
        rig = make_rig()
    if fault == "read":
        rig.record.before_read = _raise_once(OSError(errno.EIO, "injected read failure"))
    elif fault == "open":
        rig.record.before_open = _raise_once(OSError(errno.EIO, "injected open failure"))
    with caplog.at_level(logging.WARNING):
        upload = rig.upload(relpath, payload)
    # No event.
    assert not rig.events.exists()
    # No receipt, the ordinary answer, one error log.
    assert rig.ledger() == []
    _assert_ordinary_answer(upload, relpath, payload)
    errors = _errors(caplog)
    assert len(errors) == 1
    message = errors[0].getMessage()
    assert rig.intake_id in message
    assert relpath in message
    assert {"read": "injected read failure", "open": "injected open failure"}.get(
        fault, "not-uncached"
    ) in message
    assert rig.record.temp_files() == []
    assert rig.in_flight() == 0
    assert list(rig.commit({relpath: payload}).reupload_relpaths) == [relpath]
    # The fault is not remembered: the next arrival is read back and lands.
    rig.record.before_read = rig.record.before_open = None
    if fault != "mount":
        rig.upload(relpath, payload)
        assert [line["readback_sha256"] for line in rig.ledger()] == [_sha(payload)]


class _Gate:
    """Holds the read-back reader inside a read until it is released."""

    def __init__(self, on_block: Callable[[], None] | None = None) -> None:
        self.blocked = threading.Event()
        self.released = threading.Event()
        self.on_block = on_block

    def __call__(self, name: str, offset: int) -> None:
        if not self.blocked.is_set():
            self.blocked.set()
            if self.on_block is not None:
                self.on_block()
        if not self.released.wait(60):
            raise AssertionError("the test never released the reader")


def _wait_until(done: Callable[[], bool], seconds: float = 10.0) -> None:
    limit = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < limit, "condition not reached"
        time.sleep(0.005)


def test_t5_the_writer_waits_at_the_bound(rig: _Rig) -> None:
    """With the reader held, the writer takes no chunk beyond the bound, and goes on when released."""
    relpath = "clip.mov"
    payload = os.urandom(6 * SEGMENT)
    gate = _Gate()
    rig.record.before_read = gate
    pulled: list[int] = []
    result: dict[str, Any] = {}

    def run() -> None:
        try:
            result["receipt"] = rig.service.UploadFile(
                rig.chunks(relpath, payload, SEGMENT, pulled), rig.context
            )
        except BaseException as exc:
            result["error"] = exc

    upload = threading.Thread(target=run, name="rbv-test-upload")
    upload.start()
    try:
        assert gate.blocked.wait(10)
        _wait_until(lambda: len(pulled) >= 3)
        time.sleep(0.3)
        # Each chunk is one segment: the third hand-over leaves three unverified, and the
        # writer waits there.
        assert len(pulled) == 3
        assert upload.is_alive()
        assert rig.in_flight() == 1
    finally:
        gate.released.set()
        upload.join(30)
    assert not upload.is_alive()
    assert "error" not in result
    assert pulled == list(range(6))
    assert result["receipt"].server_sha256 == _sha(payload)
    assert [line["readback_sha256"] for line in rig.ledger()] == [_sha(payload)]
    assert (rig.intake_dir / "data" / relpath).read_bytes() == payload
    assert rig.in_flight() == 0


@pytest.mark.parametrize("size", [10_000, 3 * SEGMENT + 5_000], ids=["handler", "thread"])
def test_t5_a_reader_that_raises_ends_the_call(rig: _Rig, size: int) -> None:
    """An exception of the reader that is not a read-back fault is raised in the writer."""
    relpath = "clip.mov"
    payload = os.urandom(size)
    rig.record.before_read = _raise_once(ValueError("the reader broke"), at_call=2)
    with pytest.raises(ValueError, match="the reader broke"):
        rig.upload(relpath, payload)
    assert rig.ledger() == []
    assert not rig.events.exists()
    assert rig.record.temp_files() == []
    assert rig.in_flight() == 0


@pytest.mark.parametrize("where", ["bound", "end"])
@pytest.mark.parametrize("cause", ["inactive", "deadline"])
def test_t5_a_wait_ends_as_a_fault_and_a_blocked_reader_keeps_the_upload_in_flight(
    rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    cause: str,
    where: str,
) -> None:
    relpath = "clip.mov"
    # At the bound: six one-segment chunks. At the end: one boundary, then the end.
    payload = os.urandom(6 * SEGMENT if where == "bound" else SEGMENT + 9_000)
    monkeypatch.setattr(readback, "JOIN_GRACE_SECONDS", 0.2)
    if cause == "deadline":
        monkeypatch.setattr(readback, "READER_DEADLINE_SECONDS", 0.3)
        gate = _Gate()
    else:
        gate = _Gate(on_block=lambda: setattr(rig.context, "active", False))
    rig.record.before_read = gate

    def reader_is_held(index: int) -> None:
        # The first chunk hands over a boundary; no later chunk is offered before the reader
        # is inside its first read, so the wait that follows meets a blocked reader.
        if index:
            assert gate.blocked.wait(10)

    try:
        with caplog.at_level(logging.WARNING):
            upload = rig.upload(relpath, payload, chunk_size=SEGMENT, before_chunk=reader_is_held)
        # The wait ended as a fault: no event, no receipt, the ordinary answer, one error log.
        _assert_ordinary_answer(upload, relpath, payload)
        assert not rig.events.exists()
        assert rig.ledger() == []
        errors = _errors(caplog)
        assert len(errors) == 1
        assert ("no longer active" if cause == "inactive" else "no block read back") in errors[
            0
        ].getMessage()
        # The reader is still blocked past the grace: the temporary file is left in place...
        assert gate.blocked.is_set()
        assert len(_reader_threads()) == 1
        temps = rig.record.temp_files()
        assert len(temps) == 1
        assert upload.of("unlink") == upload.of("replace") == []
        # ...and the upload stays counted as in flight, once.
        assert rig.in_flight() == 1
        rig.context.active = True
        assert rig.listed() == []
        assert temps[0].exists()
        with pytest.raises(_Abort) as refused:
            rig.commit({relpath: payload})
        assert (refused.value.code, refused.value.details) == (
            grpc.StatusCode.FAILED_PRECONDITION,
            "upload in flight",
        )
    finally:
        gate.released.set()
    for thread in _reader_threads():
        thread.join(10)
    # Once the reader is released the count is given back, its descriptor is closed...
    assert rig.in_flight() == 0
    assert rig.record.log[-1] == ("close", temps[0].name)
    _assert_nothing_outlives(rig.record)
    # ...and ListIntakeFiles clears the file.
    assert rig.listed() == []
    assert rig.record.temp_files() == []


@pytest.mark.parametrize("blocked", [False, True], ids=["reader-ends", "reader-blocked"])
def test_t5_an_error_of_the_upload_stops_the_reader_before_it_removes_the_file(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, blocked: bool
) -> None:
    """An error raised as today first stops and joins the reader, then unlinks only if it ended."""
    monkeypatch.setattr(readback, "JOIN_GRACE_SECONDS", 0.2)
    relpath = "clip.mov"
    payload = os.urandom(3 * SEGMENT)
    gate = _Gate()
    if blocked:
        rig.record.before_read = gate
    else:
        rig.record.close_delay = 0.03

    def chunks() -> Iterator[Any]:
        good = list(rig.chunks(relpath, payload, SEGMENT, []))
        yield good[0]
        if blocked:
            assert gate.blocked.wait(10)
        yield good[1]
        # The third chunk claims an offset the file has not reached.
        yield intake_pb2.FileChunk(
            intake_id=rig.intake_id, relpath=relpath, data=b"x", offset=7, is_last=True
        )

    mark = len(rig.record.log)
    try:
        with pytest.raises(_Abort) as refused:
            rig.service.UploadFile(chunks(), rig.context)
        assert (refused.value.code, refused.value.details) == (
            grpc.StatusCode.INVALID_ARGUMENT,
            "unexpected chunk offset",
        )
        kinds = [entry[0] for entry in rig.record.log[mark:]]
        assert rig.ledger() == []
        if blocked:
            # The reader could not be joined: nothing is removed, and the count is held once.
            assert "unlink" not in kinds
            assert "close" not in kinds
            assert len(rig.record.temp_files()) == 1
            assert rig.in_flight() == 1
        else:
            assert kinds.count("close") == kinds.count("unlink") == 1
            assert kinds.index("close") < kinds.index("unlink")
            assert rig.record.temp_files() == []
            assert rig.in_flight() == 0
    finally:
        gate.released.set()
    for thread in _reader_threads():
        thread.join(10)
    assert rig.in_flight() == 0
    _assert_nothing_outlives(rig.record)
    assert rig.listed() == []
    assert rig.record.temp_files() == []


def test_t6_nothing_outlives_the_call(rig: _Rig, caplog: pytest.LogCaptureFixture) -> None:
    """After agreement, a difference and a fault: no reader thread, no descriptor on the file."""
    rig.upload("small.bin", os.urandom(10_000))
    _assert_nothing_outlives(rig.record)
    rig.upload("several.bin", os.urandom(3 * SEGMENT + 5_000))
    _assert_nothing_outlives(rig.record)
    rig.record.after_fsync = lambda path, size: _flip_byte(path, 10)
    rig.upload("different.bin", os.urandom(2 * SEGMENT + 1))
    rig.record.after_fsync = None
    _assert_nothing_outlives(rig.record)
    rig.record.before_read = _raise_once(OSError(errno.EIO, "injected"), at_call=3)
    rig.upload("faulted.bin", os.urandom(2 * SEGMENT + 1))
    _assert_nothing_outlives(rig.record)
    assert sorted(rig.listed()) == ["several.bin", "small.bin"]
    # One descriptor was opened for each file, and each was closed.
    assert len(rig.record.opened) == 4
    assert len([entry for entry in rig.record.log if entry[0] == "close"]) == 4


def test_t7_order(rig: _Rig) -> None:
    """Flush before read; the reader's descriptor closed before rename or removal; the receipt last."""
    rig.record.fsync_delay = 0.03
    rig.record.close_delay = 0.03
    uploads = {
        "several.bin": rig.upload("several.bin", os.urandom(3 * SEGMENT + 5_000)),
        "two-segments.bin": rig.upload("two-segments.bin", os.urandom(2 * SEGMENT)),
        "small.bin": rig.upload("small.bin", os.urandom(10_000)),
    }
    rig.record.after_fsync = lambda path, size: _flip_byte(path, 10)
    uploads["different.bin"] = rig.upload("different.bin", os.urandom(2 * SEGMENT + 1))
    rig.record.after_fsync = None
    for relpath, upload in uploads.items():
        log = upload.log
        final_size = max(entry[2] for entry in upload.of("fsync"))
        # First: every read-back read of bytes up to b follows an fsync of the writing handle
        # made when the file held at least b bytes.
        for index, entry in enumerate(log):
            if entry[0] != "read":
                continue
            upto = entry[2] + entry[4] if entry[4] else final_size
            synced = [earlier[2] for earlier in log[:index] if earlier[0] == "fsync"]
            assert synced, (relpath, entry)
            assert max(synced) >= upto, (relpath, entry)
        # Second: the reader's descriptor is closed before the temporary file is renamed or
        # removed.
        kinds = [entry[0] for entry in log]
        moved = [index for index, kind in enumerate(kinds) if kind in {"replace", "unlink"}]
        assert len(moved) == 1, (relpath, kinds)
        assert kinds.count("close") == 1, (relpath, kinds)
        assert kinds.index("close") < moved[0], (relpath, kinds)
        # Third: the receipt line is appended after the last read, and after the rename.
        last_read = max(index for index, kind in enumerate(kinds) if kind == "read")
        if relpath == "different.bin":
            assert "receipt" not in kinds
            assert kinds[moved[0]] == "unlink"
        else:
            assert kinds.count("receipt") == 1
            assert kinds.index("receipt") > last_read
            assert kinds.index("receipt") > moved[0]
            assert kinds[moved[0]] == "replace"
    assert sorted(rig.listed()) == ["several.bin", "small.bin", "two-segments.bin"]


def test_t8_pre_check(make_rig: Callable[..., _Rig], tmp_path: Path) -> None:
    """A read-back mount that is not usable refuses the file before its first byte."""
    payload = os.urandom(SEGMENT + 100)

    def refuse(fd: int, written_dev: int) -> None:
        raise readback.ReadbackMountError("not-uncached")

    rig = make_rig(check=refuse)
    pulled: list[int] = []
    with pytest.raises(_Abort) as refused:
        rig.service.UploadFile(rig.chunks("clip.mov", payload, 24_000, pulled), rig.context)
    assert refused.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert refused.value.details == "read-back mount unusable: not-uncached"
    # Nothing is written: no temporary file, no progress entry, no descriptor opened on a file.
    assert list((rig.intake_dir / ".incoming").iterdir()) == []
    assert rig.service.progress_registry.snapshot(rig.intake_id).files == ()
    assert pulled == [0]
    assert rig.checks == [("dir", os.stat(rig.intake_dir).st_dev)]
    assert rig.record.log == []
    assert rig.in_flight() == 0

    # A missing <readback_root>/<intake_id>.
    elsewhere = tmp_path / "another-mount"
    elsewhere.mkdir()
    missing = make_rig(readback_root=elsewhere)
    with pytest.raises(_Abort) as refused:
        missing.upload("clip.mov", payload)
    assert refused.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert (
        refused.value.details == "read-back mount unusable: open-failed: No such file or directory"
    )
    assert missing.checks == []
    assert list((missing.intake_dir / ".incoming").iterdir()) == []

    # An OSError of the check itself is named the same way.
    broken = make_rig(check=_raise_once(OSError(errno.ESTALE, "Stale file handle")))
    with pytest.raises(_Abort) as refused:
        broken.upload("clip.mov", payload)
    assert refused.value.details == "read-back mount unusable: open-failed: Stale file handle"
    # No verdict is remembered: the next file is checked afresh, and lands.
    broken.upload("clip.mov", payload)
    assert broken.listed() == ["clip.mov"]
    assert [kind for kind, _ in broken.checks] == ["dir", "dir", "file"]


def test_t9_the_receipt_rule(make_rig: Callable[..., _Rig]) -> None:
    """With read-back configured, a receipt without evidence is not landed."""
    rig = make_rig()
    plain = IntakeServicer(
        GrpcIntakeConfig(
            engine=rig.engine,
            landing_root=rig.landing,
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    files = {name: os.urandom(SEGMENT + 77) for name in ("both.mov", "checked.mov", "plain.mov")}
    rig.upload("plain.mov", files["plain.mov"], service=plain)
    rig.upload("checked.mov", files["checked.mov"])
    # An earlier line with evidence, then a later line without, for the same relpath.
    rig.upload("both.mov", files["both.mov"])
    rig.upload("both.mov", files["both.mov"], service=plain)
    assert [(line["relpath"], "readback_sha256" in line) for line in rig.ledger()] == [
        ("plain.mov", False),
        ("checked.mov", True),
        ("both.mov", True),
        ("both.mov", False),
    ]
    # Configured: only the file whose latest line has the evidence is listed...
    assert rig.listed() == ["checked.mov"]
    # ...and the commit asks for the others again.
    response = rig.commit(files)
    assert response.status == "streaming"
    assert list(response.reupload_relpaths) == ["both.mov", "plain.mov"]
    # Evidence that does not equal the arrival hash is no evidence.
    ledger = rig.intake_dir / "receive-receipts.jsonl"
    forged = dict(rig.ledger()[1], readback_sha256="0" * 64)
    with ledger.open("a") as handle:
        handle.write(json.dumps(forged, sort_keys=True, separators=(",", ":")) + "\n")
    assert rig.listed() == []
    # Unconfigured: a line without the key, and a line that has it, are landed, as at the base.
    assert rig.listed(service=plain) == ["both.mov", "checked.mov", "plain.mov"]
    assert rig.commit(files, service=plain).status == "verifying"


def test_t10_unset(make_rig: Callable[..., _Rig], monkeypatch: pytest.MonkeyPatch) -> None:
    """Both options unset: the receive path is the base's, and calls nothing of the read-back."""

    def forbidden(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("an unconfigured servicer must not touch the read-back")

    monkeypatch.setattr(readback, "Verifier", forbidden)
    monkeypatch.setattr(readback, "check_mount", forbidden)
    monkeypatch.setattr(readback, "append_event", forbidden)
    rig = make_rig(configured=False, context=_BaseContext())
    assert rig.service.config.readback_root is None
    assert rig.service.config.readback_events is None
    payload = os.urandom(3 * SEGMENT + 5_000)
    upload = rig.upload("clip.mov", payload)
    _assert_ordinary_answer(upload, "clip.mov", payload)
    assert (rig.intake_dir / "data" / "clip.mov").read_bytes() == payload
    # The receipt line is the base's three keys, byte for byte.
    assert rig.ledger_lines() == [
        f'{{"bytes":{len(payload)},"relpath":"clip.mov","server_sha256":"{_sha(payload)}"}}\n'
    ]
    # The temporary file is fsynced once, never read back, and renamed.
    assert [entry[0] for entry in upload.log] == ["fsync", "replace", "receipt"]
    assert upload.of("fsync")[0][2] == len(payload)
    assert rig.checks == []
    assert not rig.events.exists()
    assert rig.listed() == ["clip.mov"]
    assert rig.commit({"clip.mov": payload}).status == "verifying"


def test_t14_alignment_and_the_unbuffered_open(rig: _Rig) -> None:
    """Every read-back read is aligned, into an aligned length, on a descriptor opened O_DIRECT."""
    sizes = {"a.bin": 0, "b.bin": 1, "c.bin": ALIGN, "d.bin": SEGMENT + 1, "e.bin": 3 * SEGMENT - 1}
    for relpath, size in sizes.items():
        rig.upload(relpath, os.urandom(size), chunk_size=10_001)
    opens = [entry for entry in rig.record.log if entry[0] == "open"]
    assert len(opens) == len(sizes)
    for _, name, flags in opens:
        assert flags & os.O_DIRECT, name
        assert flags & os.O_ACCMODE == os.O_RDONLY, name
    reads = [entry for entry in rig.record.log if entry[0] == "read"]
    assert reads
    for _, _, offset, asked, got, _ in reads:
        assert offset % 4096 == 0
        assert asked % 4096 == 0
        assert 0 < asked <= BLOCK
        assert got <= asked
    assert rig.listed() == sorted(sizes)


def test_t14_an_event_that_cannot_be_appended_is_logged(
    make_rig: Callable[..., _Rig], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """An OSError on append is logged with the whole event, and the upload ends as a difference."""
    blocked = tmp_path / "events-is-a-directory"
    blocked.mkdir()
    rig = make_rig(events=blocked)
    relpath = "clip.mov"
    payload = os.urandom(2 * SEGMENT + 100)
    rig.record.after_fsync = lambda path, size: _flip_byte(path, 5)
    with caplog.at_level(logging.WARNING):
        upload = rig.upload(relpath, payload)
    rig.record.after_fsync = None
    errors = _errors(caplog)
    assert len(errors) == 1
    logged = errors[0].getMessage()
    event = json.loads(logged[logged.index("{") :])
    assert event["kind"] == "mismatch"
    assert (event["intake_id"], event["relpath"]) == (rig.intake_id, relpath)
    assert set(event) == {
        "at",
        "intake_id",
        "relpath",
        "kind",
        "segment_start",
        "segment_end",
        "expected_prefix_sha256",
        "observed_prefix_sha256",
        "bytes_read",
        "service_version",
    }
    assert errors[0].exc_info is not None
    assert isinstance(errors[0].exc_info[1], OSError)
    # The upload goes on as a difference.
    _assert_ordinary_answer(upload, relpath, payload)
    assert rig.ledger() == []
    assert rig.record.temp_files() == []
    assert list(blocked.iterdir()) == []
    assert list(rig.commit({relpath: payload}).reupload_relpaths) == [relpath]


# ---- T12: the two counts, measured at commit and stored in the commit's transaction


def _counts(rig: _Rig) -> tuple[int | None, int | None]:
    row = rig.row()
    return (row.committed_file_count, row.readback_file_count)


def test_t12_counts_at_commit(
    make_rig: Callable[..., _Rig], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both counts become durable with the commit, and with nothing else."""
    files = {name: os.urandom(SEGMENT + 77) for name in ("a.mov", "b.mov", "c.mov")}

    # With read-back, both counts equal the file count.
    rig = make_rig()
    for relpath, payload in files.items():
        rig.upload(relpath, payload)
    assert _counts(rig) == (None, None)

    def refuse(*args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EIO, "the digest could not be stored")

    # A commit whose set_committed_digest raises leaves both null.
    with monkeypatch.context() as patch:
        patch.setattr(store, "set_committed_digest", refuse)
        with pytest.raises(OSError, match="the digest could not be stored"):
            rig.commit(files)
    assert rig.row().state == "streaming"
    assert _counts(rig) == (None, None)

    assert rig.commit(files).status == "verifying"
    assert rig.row().state == "committed"
    assert _counts(rig) == (3, 3)

    # A replayed commit leaves them as they were, whatever the ledger says by then.
    ledger = rig.intake_dir / "receive-receipts.jsonl"
    bare = {key: value for key, value in rig.ledger()[0].items() if key != "readback_sha256"}
    with ledger.open("a") as handle:
        handle.write(json.dumps(bare, sort_keys=True, separators=(",", ":")) + "\n")
    assert rig.commit(files).status == "verifying"
    assert _counts(rig) == (3, 3)

    # Unconfigured: the file count, and no read-back.
    plain = make_rig(configured=False)
    for relpath, payload in files.items():
        plain.upload(relpath, payload)
    assert plain.commit(files).status == "verifying"
    assert _counts(plain) == (3, 0)


def test_t12_the_readback_count_is_measured_from_the_ledger(make_rig: Callable[..., _Rig]) -> None:
    """The count is of the commit's files whose latest receipt line carries equal evidence."""
    rig = make_rig()
    plain = IntakeServicer(
        GrpcIntakeConfig(
            engine=rig.engine,
            landing_root=rig.landing,
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    files = {name: os.urandom(5_000) for name in ("a.mov", "b.mov", "c.mov", "d.mov")}
    rig.upload("a.mov", files["a.mov"])
    rig.upload("b.mov", files["b.mov"])
    rig.upload("c.mov", files["c.mov"], service=plain)
    rig.upload("d.mov", files["d.mov"])
    rig.upload("d.mov", files["d.mov"], service=plain)
    # A receipted file that this commit does not name is not counted.
    rig.upload("left-out.mov", os.urandom(5_000))
    assert rig.commit(files, service=plain).status == "verifying"
    assert _counts(rig) == (4, 2)


# ---- T13: the two start-up options (no servicer)


class _Sentinel(Exception):
    """Raised by the recorder that stands for ``make_server``: nothing is served."""


@pytest.mark.parametrize("command", ["serve", "serve-grpc"])
def test_t13_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str) -> None:
    """One option without the other is a usage error; both reach ``GrpcServerConfig``."""
    from click.testing import CliRunner

    from sutradhara.cli import grpc as cli_grpc
    from sutradhara.cli import serve as cli_serve
    from sutradhara.cli.main import cli

    seen: list[Any] = []

    def recorder(config: Any) -> None:
        seen.append(config)
        raise _Sentinel

    monkeypatch.setattr(cli_serve if command == "serve" else cli_grpc, "make_server", recorder)
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{tmp_path / 'cli.db'}")
    monkeypatch.delenv("SUTRA_RECEIVE_READBACK_ROOT", raising=False)
    monkeypatch.delenv("SUTRA_RECEIVE_READBACK_EVENTS", raising=False)
    landing = tmp_path / "landing"
    base = [command, "--landing-root", str(landing), "--pki-dir", str(tmp_path / "pki")]
    if command == "serve":
        base += ["--api-socket", str(tmp_path / "api.sock")]
    root = tmp_path / "readback-mount-not-there-yet"
    events = tmp_path / "events.jsonl"
    orphan = tmp_path / "absent" / "events.jsonl"
    runner = CliRunner()

    refused = [
        (["--readback-root", str(root)], {}),
        (["--readback-events", str(events)], {}),
        (["--readback-root", str(root), "--readback-events", str(orphan)], {}),
        ([], {"SUTRA_RECEIVE_READBACK_ROOT": str(root)}),
        ([], {"SUTRA_RECEIVE_READBACK_EVENTS": str(events)}),
        (
            [],
            {
                "SUTRA_RECEIVE_READBACK_ROOT": str(root),
                "SUTRA_RECEIVE_READBACK_EVENTS": str(orphan),
            },
        ),
    ]
    for arguments, environment in refused:
        result = runner.invoke(cli, base + arguments, env=environment)
        assert result.exit_code == 2, (arguments, environment, result.output)
        assert "readback" in result.output
    # A usage error comes before anything is started.
    assert seen == []
    assert not landing.exists()
    assert not (tmp_path / "cli.db").exists()

    given = [
        (["--readback-root", str(root), "--readback-events", str(events)], {}),
        (
            [],
            {
                "SUTRA_RECEIVE_READBACK_ROOT": str(root),
                "SUTRA_RECEIVE_READBACK_EVENTS": str(events),
            },
        ),
    ]
    for arguments, environment in given:
        result = runner.invoke(cli, base + arguments, env=environment)
        assert isinstance(result.exception, _Sentinel), result.output
        assert (seen[-1].readback_root, seen[-1].readback_events) == (root, events)
    # The root is not checked at start-up: it may be an automount.
    assert not root.exists()
    # Unset, both are None: no read-back.
    result = runner.invoke(cli, base)
    assert isinstance(result.exception, _Sentinel), result.output
    assert (seen[-1].readback_root, seen[-1].readback_events) == (None, None)
    assert len(seen) == 3
    assert not events.exists()


def test_t13_an_admin_action_is_not_refused_for_the_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``serve-grpc`` checks the two options only after its admin branch."""
    from click.testing import CliRunner

    from sutradhara.cli.main import cli

    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{tmp_path / 'cli.db'}")
    monkeypatch.setenv("SUTRA_RECEIVE_READBACK_ROOT", str(tmp_path / "root-alone"))
    monkeypatch.delenv("SUTRA_RECEIVE_READBACK_EVENTS", raising=False)
    result = CliRunner().invoke(cli, ["serve-grpc", "--revoke-device", "mac-1"])
    assert result.exit_code == 0, result.output
    assert "revoked 0 enrollment(s) for mac-1" in result.output


def test_t13_make_server_hands_both_to_the_intake_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sutradhara.grpc import server as server_module

    seen: list[GrpcIntakeConfig] = []

    class Recording(IntakeServicer):
        def __init__(self, config: GrpcIntakeConfig) -> None:
            seen.append(config)
            super().__init__(config)

    monkeypatch.setattr(server_module, "IntakeServicer", Recording)
    eng = make_engine(f"sqlite:///{tmp_path / 'server.db'}")
    create_all(eng)
    root, events = tmp_path / "readback", tmp_path / "events.jsonl"
    try:
        for expected in ((root, events), (None, None)):
            parts = server_module.make_server(
                server_module.GrpcServerConfig(
                    engine=eng,
                    landing_root=tmp_path / "landing",
                    pki_dir=tmp_path / "pki",
                    port=0,
                    readback_root=expected[0],
                    readback_events=expected[1],
                )
            )
            try:
                assert (seen[-1].readback_root, seen[-1].readback_events) == expected
                assert seen[-1].readback_mount_check is readback.check_mount
            finally:
                parts.server.stop(grace=None)
        assert len(seen) == 2
    finally:
        eng.dispose()
