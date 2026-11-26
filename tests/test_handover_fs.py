"""The hand-over's file-system facts, on the local file system (H7's table, H18)."""

from __future__ import annotations

import errno
import os
import subprocess
from pathlib import Path

import pytest

from sutradhara import handover_fs

# One accepted and one refused example for each rule of ``safe_component``.
_NAMES = [
    ("one component", "delivery", True),
    ("one component", "", False),
    ("dot", "a.b", True),
    ("dot", ".", False),
    ("dot dot", "a..b", True),
    ("dot dot", "..", False),
    ("leading dot", "hid.den", True),
    ("leading dot", ".hidden", False),
    ("slash", "a-b", True),
    ("slash", "a/b", False),
    ("backslash", "a_b", True),
    ("backslash", "a\\b", False),
    ("NUL", "a0b", True),
    ("NUL", "a\0b", False),
    ("control character", "a b", True),
    ("control character", "a\tb", False),
    ("control character", "a\x7fb", False),
    ("control character", "a\u0085b", False),
    ("200 bytes", "a" * 200, True),
    ("200 bytes", "a" * 201, False),
    ("200 bytes", "é" * 100, True),
    ("200 bytes", "é" * 101, False),
    ("Windows characters", "a(b)'c&d", True),
    *[("Windows characters", f"a{character}b", False) for character in '<>:"|?*'],
    ("leading space", "a b c", True),
    ("leading space", " a", False),
    ("trailing space", "a  b", True),
    ("trailing space", "a ", False),
    ("trailing dot", "a.mov", True),
    ("trailing dot", "a.", False),
    ("device name", "CONSOLE", True),
    ("device name", "COM10", True),
    ("device name", "COM0", True),
    ("device name", "icon.txt", True),
    ("device name", "CON", False),
    ("device name", "con", False),
    ("device name", "Prn.txt", False),
    ("device name", "aux", False),
    ("device name", "NUL.tar.gz", False),
    ("device name", "COM1", False),
    ("device name", "com9.log", False),
    ("device name", "LPT1", False),
    ("device name", "lpt9", False),
]


@pytest.mark.parametrize(("rule", "name", "safe"), _NAMES)
def test_safe_component(rule: str, name: str, safe: bool) -> None:
    assert handover_fs.safe_component(name) is safe, (rule, name)


def test_rename_noreplace_moves_to_a_free_name_and_never_replaces(tmp_path: Path) -> None:
    source = tmp_path / "held" / "data"
    source.mkdir(parents=True)
    (source / "clip.mov").write_bytes(b"clip")
    inode = source.stat().st_ino
    for kind in ("empty-directory", "full-directory", "file"):
        taken = tmp_path / f"taken-{kind}"
        if kind == "file":
            taken.write_bytes(b"theirs")
        else:
            taken.mkdir()
            if kind == "full-directory":
                (taken / "theirs.txt").write_bytes(b"theirs")
        before = sorted(os.listdir(taken)) if taken.is_dir() else taken.read_bytes()
        refused: OSError | None = None
        try:
            handover_fs.rename_noreplace(source, taken)
        except OSError as exc:
            refused = exc
        # The source is intact first: a rename that replaced would have moved it.
        assert source.is_dir(), kind
        assert source.stat().st_ino == inode, kind
        assert (source / "clip.mov").read_bytes() == b"clip", kind
        assert refused is not None, kind
        assert refused.errno == errno.EEXIST, kind
        after = sorted(os.listdir(taken)) if taken.is_dir() else taken.read_bytes()
        assert after == before, kind
    free = tmp_path / "team" / "delivery"
    free.parent.mkdir()
    handover_fs.rename_noreplace(source, free)
    assert not source.exists()
    assert free.stat().st_ino == inode
    assert (free / "clip.mov").read_bytes() == b"clip"
    with pytest.raises(FileNotFoundError) as missing:
        handover_fs.rename_noreplace(source, tmp_path / "team" / "again")
    assert missing.value.errno == errno.ENOENT
    assert not (tmp_path / "team" / "again").exists()


def test_rename_noreplace_without_the_call_is_enosys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class NoRenameat2:
        pass

    source = tmp_path / "data"
    source.mkdir()
    monkeypatch.setattr(handover_fs, "_libc", lambda: NoRenameat2())
    with pytest.raises(OSError, match="renameat2 is not available") as refused:
        handover_fs.rename_noreplace(source, tmp_path / "moved")
    assert refused.value.errno == errno.ENOSYS
    assert source.is_dir()
    assert not (tmp_path / "moved").exists()


def test_share_identity_reads_the_statfs_type_and_device(tmp_path: Path) -> None:
    identity = handover_fs.share_identity(tmp_path)
    expected = subprocess.run(
        ["stat", "-f", "-c", "%t", str(tmp_path)], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert identity.magic == int(expected, 16)
    assert identity.device == os.stat(tmp_path).st_dev
    assert identity.server_inodes is False
    with pytest.raises(FileNotFoundError):
        handover_fs.share_identity(tmp_path / "absent")


def test_the_local_kind_is_tested_here_with_nothing_replaced(tmp_path: Path) -> None:
    """On xfs or ext4 the hand-over tests use the real ``share_identity``."""
    magic = handover_fs.share_identity(tmp_path).magic
    if magic not in handover_fs.LOCAL_MAGICS:
        pytest.skip(
            f"tmp_path is on a file system of type {magic:#x}, neither xfs nor ext4: "
            "the hand-over tests replace share_identity on this host"
        )
    assert magic in handover_fs.LOCAL_MAGICS
    assert magic not in handover_fs.CIFS_MAGICS


def test_storage_kind(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRA_SHARE_KIND", raising=False)
    assert handover_fs.storage_kind() == "cifs"
    for value in ("cifs", "local"):
        monkeypatch.setenv("SUTRA_SHARE_KIND", value)
        assert handover_fs.storage_kind() == value
    for value in ("smb", "", "CIFS", " local"):
        monkeypatch.setenv("SUTRA_SHARE_KIND", value)
        with pytest.raises(ValueError, match="SUTRA_SHARE_KIND must be 'cifs' or 'local'"):
            handover_fs.storage_kind()


def test_server_inodes_come_from_the_longest_mount_point(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    share = tmp_path / "mnt" / "team share"
    inner = share / "inner"
    inner.mkdir(parents=True)
    escaped = str(share).replace(" ", "\\040")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        "24 1 8:2 / / rw,relatime shared:1 - ext4 /dev/sda2 rw,errors=remount-ro\n"
        f"90 24 0:55 / {escaped} rw,relatime shared:60 - cifs //server/share "
        "rw,vers=3.1.1,cache=strict,serverino,rsize=4194304\n"
        f"91 90 0:56 / {escaped}/inner rw,relatime shared:61 - cifs //server/other "
        "rw,vers=3.1.1,noserverino\n"
    )
    monkeypatch.setattr(handover_fs, "_MOUNTINFO", str(mountinfo))
    assert handover_fs.share_identity(share).server_inodes is True
    assert handover_fs.share_identity(share / "inner").server_inodes is False
    assert handover_fs.share_identity(tmp_path).server_inodes is False
    # A name that only begins like the mount point is not under it.
    sibling = tmp_path / "mnt" / "team share2"
    sibling.mkdir()
    assert handover_fs.share_identity(sibling).server_inodes is False


def test_the_super_options_run_to_the_end_of_the_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR1 T4: a raw space in the super options does not end them."""
    with_inodes, without = tmp_path / "with", tmp_path / "without"
    with_inodes.mkdir()
    without.mkdir()
    first, second = (str(path).replace(" ", "\\040") for path in (with_inodes, without))
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        "24 1 8:2 / / rw,relatime shared:1 - ext4 /dev/sda2 rw,errors=remount-ro\n"
        f"90 24 0:55 / {first} rw,relatime shared:60 - cifs //server/share "
        "rw,vers=3.1.1,username=team user,cache=strict,serverino,rsize=4194304\n"
        f"91 24 0:56 / {second} rw,relatime shared:61 - cifs //server/other "
        "rw,vers=3.1.1,username=team user,cache=strict,noserverino\n"
    )
    monkeypatch.setattr(handover_fs, "_MOUNTINFO", str(mountinfo))
    assert handover_fs.share_identity(with_inodes).server_inodes is True, "a space before serverino"
    assert handover_fs.share_identity(without).server_inodes is False
