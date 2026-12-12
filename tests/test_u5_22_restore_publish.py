"""Find restore publication through the real routes, worker and memory backend."""

from __future__ import annotations

import errno
import hashlib
import os
import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select

from sutradhara import share_restore as share
from sutradhara.backend.memory import MemoryBackend
from sutradhara.backend.port import BackendUnavailableError
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.handover_fs import rename_noreplace
from sutradhara.jobs.models import Job, JobStatus
from sutradhara.jobs.worker import JobWorker
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from tests.api import test_u2r_restore as find

archive = find.setup
Archive = tuple[TestClient, Engine, bytes, MemoryBackend, Path]
DATA = b"original bytes from tape"
FIRST = "A/one.mov"
SECOND = "AB/two.mov"
EARLIER = " The files before it were restored."
MISMATCH = (
    "{file} did not match its archived copy and was not put on the share. "
    "The archived copy is unaffected."
)
UNCONFIRMED = "The share did not confirm the save of {file}. Check the file at {location}."


def _admit(client: TestClient, selections: list[dict[str, Any]]) -> str:
    """Admit what Find hands out: each choice carries Find's catalogue identity (and a file its token)."""
    page = find._page_of(client)
    current = [
        next(find._hit_file(hit) for hit in page["items"] if hit["item_id"] == selection["item_id"])
        if selection["kind"] == "file"
        else find._scope_choice(page, selection["intake_id"], selection.get("path"))
        for selection in selections
    ]
    response = client.post("/api/ui/backup-restores", json={"selections": current})
    assert response.status_code == 201, response.text
    return str(response.json()["request_id"])


def _check_restore(
    archive: Archive,
    request_id: str,
    *,
    flags: list[bool],
    outputs: dict[str, list[str]],
    error: str | None,
) -> None:
    """Compare the durable pair, both Find views and every file on the share."""
    client, engine, _, _, root = archive
    outcomes = JobWorker(engine).drain()
    detail = client.get("/api/ui/backup-restores/" + request_id).raise_for_status().json()
    recent = client.get("/api/ui/backup-restores").raise_for_status().json()
    with session_scope(engine) as session:
        record = session.get(ShareRestoreRequest, request_id)
        assert record is not None
        job = session.get(Job, record.job_id)
        assert job is not None
        pair = job.status, record.state
        errors = job.last_error, record.error
        published = list(
            session.scalars(
                select(ShareRestoreItem.published)
                .where(ShareRestoreItem.request_id == request_id)
                .order_by(ShareRestoreItem.ordinal)
            )
        )
    base = Path(os.environ["SUTRA_SHARE_ROOT"])
    folders = {f["intake_id"]: f["relative"] for f in detail["output_folders"]}
    files = {str(p.relative_to(base)): p.read_bytes() for p in base.rglob("*") if p.is_file()}
    counts = detail["files_done"], detail["bytes_done"]
    print(pair, counts, published, files, detail["error"])
    assert recent["requests"] == [detail]
    assert detail["request_id"] == request_id
    assert len(detail["output_folders"]) == len(folders)
    assert folders.keys() == outputs.keys()
    for folder in folders.values():
        assert (base / folder).parent == root
        assert (base / folder).is_dir()
    assert list(share.staging_root().iterdir()) == []
    assert pair == (
        (JobStatus.SUCCEEDED, "done") if error is None else (JobStatus.FAILED, "failed")
    )
    assert detail["state"] == pair[1]
    assert published == flags
    assert counts == (sum(flags), sum(flags) * len(DATA))
    assert (detail["files_total"], detail["bytes_total"]) == (len(flags), len(flags) * len(DATA))
    assert files == {
        f"{folders[intake]}/{path}": DATA for intake, paths in outputs.items() for path in paths
    }
    # Resolve the expected location from the named delivery's actual binding.
    expected = error.format_map(folders) if error is not None else None
    assert detail["error"] == expected
    assert errors == (expected, expected)
    assert len(outcomes) == 1
    assert outcomes[0].job_id == detail["job_id"]
    assert outcomes[0].result.ok is (error is None)
    if error is not None:
        assert outcomes[0].result.detail == expected


@pytest.mark.parametrize(
    "case", ["clean", "flip", "truncate", "dirsync", "second", "name241", "name242"]
)
def test_publish(archive: Archive, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    client, engine, digest, backend, root = archive
    path = FIRST
    if case.startswith("name"):
        name = "x" * (int(case[4:]) - 4) + ".mov"
        control = root / name
        control.write_bytes(b"ok")
        assert control.read_bytes() == b"ok"
        control.unlink()
        path = "A/" + name
        with session_scope(engine) as session:
            item = session.get(IngestItem, 1)
            assert item is not None
            item.as_received_path = item.virtual_path = path

    request_id = _admit(
        client,
        [{"kind": "delivery", "intake_id": "delivery"}]
        if case == "second"
        else [{"kind": "file", "item_id": 1}],
    )
    stream = backend.open_materialized_range_chunks
    copy = share._copy_staged
    sync = os.fsync
    opens = 0
    copies = 0
    injections: list[str] = []

    @contextmanager
    def transport(*args: Any, **kwargs: Any) -> Iterator[Iterator[bytes]]:
        nonlocal opens
        opens += 1
        print("stream open", opens)
        if case == "second" and opens == 2:
            injections.append(case)
            print("injected", injections)
            raise BackendUnavailableError("simulated offline backend")
        with stream(*args, **kwargs) as chunks:
            yield chunks

    def inject(staged: Path, output: BinaryIO, *args: Any, **kwargs: Any) -> None:
        nonlocal copies
        data = staged.read_bytes()
        assert hashlib.sha256(data).digest() == digest
        copies += 1
        if case in {"flip", "truncate"}:
            injections.append(case)
            staged.write_bytes(bytes([data[0] ^ 1]) + data[1:] if case == "flip" else data[:3])
        print("verified before copy", copies, "injected", injections)
        copy(staged, output, *args, **kwargs)

    def fail_dirsync(fd: int) -> None:
        if case == "dirsync" and not injections and os.path.isdir(fd):
            directory = Path(os.readlink(f"/proc/self/fd/{fd}"))
            if directory.is_relative_to(root) and (directory / "one.mov").is_file():
                injections.append(case)
                print("injected", injections)
                raise OSError(errno.EIO, "simulated destination directory sync failure")
        sync(fd)

    monkeypatch.setattr(backend, "open_materialized_range_chunks", transport)
    monkeypatch.setattr(share, "_copy_staged", inject)
    monkeypatch.setattr(os, "fsync", fail_dirsync)

    error = None
    if case in {"flip", "truncate"}:
        error = MISMATCH.format(file=path)
    elif case == "dirsync":
        error = UNCONFIRMED.format(file=path, location="{delivery}/" + path)
    elif case == "second":
        error = (
            "The archive could not read AB/two.mov from tape. The files before it were restored. "
            "Try again later; if it keeps happening, tell the archive administrator."
        )
    refused = case in {"flip", "truncate"}
    _check_restore(
        archive,
        request_id,
        flags=[True, False, False] if case == "second" else [not refused],
        outputs={"delivery": [] if refused else [path]},
        error=error,
    )
    assert opens == (2 if case == "second" else 1)
    assert copies == 1
    assert injections == ([case] if case in {"flip", "truncate", "dirsync", "second"} else [])


def _restore_explicit(
    archive: Archive, destination: Path, *, before_publish: Callable[[], None] | None = None
) -> None:
    """Use the CLI form of the publisher, with its own staging directory."""
    _, engine, digest, _, _ = archive
    with session_scope(engine) as session:
        share.restore_to_share(
            session,
            asset_hash=digest,
            artifactclass="s-masters",
            destination=destination,
            before_publish=before_publish,
            backends=share.restore_backends(session, "s-masters"),
        )


def _change_copy(monkeypatch: pytest.MonkeyPatch, number: int) -> None:
    copy = share._copy_staged
    calls = 0

    def change(staged: Path, output: BinaryIO, digest: bytes, size: int) -> None:
        nonlocal calls
        calls += 1
        if calls == number:
            assert staged.read_bytes() == DATA
            staged.write_bytes(b"X" + DATA[1:])
        copy(staged, output, digest, size)

    monkeypatch.setattr(share, "_copy_staged", change)


def test_d1_cli_text(archive: Archive, monkeypatch: pytest.MonkeyPatch) -> None:
    final = archive[-1] / "explicit.mov"
    _change_copy(monkeypatch, 1)
    with pytest.raises(share.StagedCopyMismatch) as caught:
        _restore_explicit(archive, final)
    assert str(caught.value) == MISMATCH.format(file=final.name)
    assert list(final.parent.iterdir()) == []
    assert list(share.staging_root().iterdir()) == []


def _fail_temporary_unlink(monkeypatch: pytest.MonkeyPatch, code: int) -> list[Path]:
    unlink = Path.unlink
    attempts: list[Path] = []

    def fail(path: Path, missing_ok: bool = False) -> None:
        if path.match(".restore-*.tmp"):
            attempts.append(path)
            raise OSError(code, "temporary unlink failed")
        unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", fail)
    return attempts


@pytest.mark.parametrize("fault", ["source-close", "output-close", "temporary-unlink"])
def test_d1_mismatch_survives_cleanup(
    archive: Archive, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    client, engine, _, _, root = archive
    final = root / "explicit.mov"
    copy = share._copy_staged
    closes: list[str] = []
    leftovers = (
        _fail_temporary_unlink(monkeypatch, errno.EIO) if fault == "temporary-unlink" else []
    )

    def fail_close(stream: BinaryIO) -> None:
        close = stream.close

        def fail() -> None:
            close()
            closes.append(fault)
            raise OSError(errno.EIO, fault)

        monkeypatch.setattr(stream, "close", fail)

    def inject(staged: Path, output: BinaryIO, digest: bytes, size: int) -> None:
        assert staged.read_bytes() == DATA
        staged.write_bytes(b"X" + DATA[1:])
        if fault == "output-close":
            fail_close(output)
        with monkeypatch.context() as local:
            if fault == "source-close":
                source = staged.open("rb")
                fail_close(source)
                local.setattr(Path, "open", lambda path, mode: source)
            copy(staged, output, digest, size)

    monkeypatch.setattr(share, "_copy_staged", inject)
    with pytest.raises(share.StagedCopyMismatch) as caught:
        _restore_explicit(archive, final)
    assert str(caught.value) == MISMATCH.format(file=final.name)
    assert not final.exists()
    assert len(closes) + len(leftovers) == 1

    request_id = _admit(client, [{"kind": "delivery", "intake_id": "delivery"}])
    JobWorker(engine).drain()
    with session_scope(engine) as session:
        record = session.get(ShareRestoreRequest, request_id)
        assert record is not None
        assert (record.state, record.error) == ("failed", MISMATCH.format(file=FIRST))
        assert (record.files_done, record.bytes_done) == (0, 0)
        assert list(
            session.scalars(
                select(ShareRestoreItem.published).where(ShareRestoreItem.request_id == request_id)
            )
        ) == [False, False, False]
    assert len(closes) + len(leftovers) == 2
    assert {p for p in root.rglob("*") if p.is_file()} == set(leftovers)
    assert list(share.staging_root().iterdir()) == []


def test_d1_destination_write_survives_unlink_enospc(
    archive: Archive, monkeypatch: pytest.MonkeyPatch
) -> None:
    final = archive[-1] / "explicit.mov"
    copy = share._copy_staged
    failure = OSError(errno.EIO, "destination write failed")
    leftovers = _fail_temporary_unlink(monkeypatch, errno.ENOSPC)

    def inject(staged: Path, output: BinaryIO, digest: bytes, size: int) -> None:
        monkeypatch.setattr(output, "write", Mock(side_effect=failure))
        copy(staged, output, digest, size)

    monkeypatch.setattr(share, "_copy_staged", inject)
    with pytest.raises(share.ShareRestoreError) as caught:
        _restore_explicit(archive, final)
    assert str(caught.value) == share.DESTINATION_FAILED
    assert caught.value.__cause__ is failure
    assert len(leftovers) == 1
    assert list(final.parent.iterdir()) == leftovers
    assert not final.exists()


def test_d1_later_item(archive: Archive, monkeypatch: pytest.MonkeyPatch) -> None:
    request_id = _admit(archive[0], [{"kind": "delivery", "intake_id": "delivery"}])
    _change_copy(monkeypatch, 2)
    _check_restore(
        archive,
        request_id,
        flags=[True, False, False],
        outputs={"delivery": [FIRST]},
        error=MISMATCH.format(file=SECOND) + EARLIER,
    )


def test_d1_size_only(tmp_path: Path) -> None:
    staged = tmp_path / "verified"
    staged.write_bytes(DATA)
    with (tmp_path / "out").open("wb") as output, pytest.raises(share.StagedCopyMismatch):
        share._copy_staged(staged, output, hashlib.sha256(DATA).digest(), len(DATA) + 1)


@pytest.mark.parametrize("limit", [pytest.param(5, id="short"), pytest.param(0, id="zero")])
def test_d1_write_progress(archive: Archive, monkeypatch: pytest.MonkeyPatch, limit: int) -> None:
    copy = share._copy_staged
    attempts: list[bytes] = []
    final = archive[-1] / "explicit.mov"

    def limited(staged: Path, output: BinaryIO, digest: bytes, size: int) -> None:
        def write(data: bytes) -> int:
            attempts.append(bytes(data))
            # Refuse a retry after no progress without hanging a broken publisher.
            if not limit and len(attempts) > 1:
                pytest.fail("retried a zero-progress write")
            return output.write(data[:limit])

        copy(staged, Mock(write=write), digest, size)

    monkeypatch.setattr(share, "_copy_staged", limited)
    if limit:
        _restore_explicit(archive, final)
        assert attempts == [DATA[start:] for start in range(0, len(DATA), limit)]
        assert final.read_bytes() == DATA
    else:
        with pytest.raises(share.ShareRestoreError) as caught:
            _restore_explicit(archive, final)
        assert str(caught.value) == share.DESTINATION_FAILED
        assert attempts == [DATA]
        assert list(final.parent.iterdir()) == []
    assert list(share.staging_root().iterdir()) == []


def _directory_fault(monkeypatch: pytest.MonkeyPatch, number: int, fault: str) -> list[str]:
    """Fail only the directory operation following the selected real rename."""
    open_fd, sync, close = os.open, os.fsync, os.close
    renamed: list[Path] = []
    injected: list[str] = []
    directory: int | None = None

    def publish(source: Path, destination: Path) -> None:
        rename_noreplace(source, destination)
        renamed.append(destination)

    def open_directory(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        nonlocal directory
        if len(renamed) == number and path == renamed[-1].parent and flags & os.O_DIRECTORY:
            if fault == "open":
                injected.append("open")
                raise OSError(errno.EIO, "directory open failed")
            directory = open_fd(path, flags, *args, **kwargs)
            return directory
        return open_fd(path, flags, *args, **kwargs)

    def sync_directory(fd: int) -> None:
        if fd == directory and "sync" in fault:
            injected.append("sync")
            raise OSError(errno.EIO, "directory sync failed")
        sync(fd)

    def close_directory(fd: int) -> None:
        nonlocal directory
        close(fd)
        if fd == directory:
            directory = None
            if "close" in fault:
                injected.append("close")
                raise OSError(errno.EIO, "directory close failed")

    monkeypatch.setattr(share, "rename_noreplace", publish)
    monkeypatch.setattr(os, "open", open_directory)
    monkeypatch.setattr(os, "fsync", sync_directory)
    monkeypatch.setattr(os, "close", close_directory)
    return injected


@pytest.mark.parametrize("fault", ["sync", "open", "sync-close"])
def test_d2_cli_text_and_result(
    archive: Archive, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    final = archive[-1] / "explicit.mov"
    injected = _directory_fault(monkeypatch, 1, fault)
    with pytest.raises(share.ShareSaveUnconfirmed) as caught:
        _restore_explicit(archive, final)
    assert injected == fault.split("-")
    assert str(caught.value) == UNCONFIRMED.format(file=final.name, location=str(final))
    assert caught.value.result.output_path == final
    assert caught.value.result.asset_hash == archive[2]
    assert caught.value.result.size_bytes == len(DATA)
    assert isinstance(caught.value.__cause__, OSError)
    assert caught.value.__cause__.strerror == f"directory {injected[0]} failed"
    assert list(final.parent.iterdir()) == [final]
    assert final.read_bytes() == DATA
    assert list(share.staging_root().iterdir()) == []


def test_d2_later_item(archive: Archive, monkeypatch: pytest.MonkeyPatch) -> None:
    request_id = _admit(archive[0], [{"kind": "delivery", "intake_id": "delivery"}])
    injected = _directory_fault(monkeypatch, 2, "sync")
    _check_restore(
        archive,
        request_id,
        flags=[True, True, False],
        outputs={"delivery": [FIRST, SECOND]},
        error=UNCONFIRMED.format(file=SECOND, location="{delivery}/" + SECOND) + EARLIER,
    )
    assert injected == ["sync"]


@pytest.mark.parametrize("number", [2, 3])
def test_d2_matching_delivery(
    archive: Archive, monkeypatch: pytest.MonkeyPatch, number: int
) -> None:
    client, engine, _, _, _ = archive
    # In ordinal order, the three files now belong to delivery, other, delivery.
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id="other",
                label="Other shoot",
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
            )
        )
        session.flush()
        item = session.get(IngestItem, 2)
        assert item is not None
        item.intake_id = "other"
    request_id = _admit(
        client, [{"kind": "delivery", "intake_id": key} for key in ("delivery", "other")]
    )
    fault = "sync" if number == 2 else "open"
    injected = _directory_fault(monkeypatch, number, fault)
    third = "A/100%_!.mov"
    path, folder = (SECOND, "{other}") if number == 2 else (third, "{delivery}")
    _check_restore(
        archive,
        request_id,
        flags=[True, True, number == 3],
        outputs={"delivery": [FIRST] if number == 2 else [FIRST, third], "other": [SECOND]},
        error=UNCONFIRMED.format(file=path, location=folder + "/" + path) + EARLIER,
    )
    assert injected == [fault]


@pytest.mark.parametrize("refusal", ["path", "binding"])
def test_d3_unsafe_path(archive: Archive, refusal: str) -> None:
    client, engine, _, _, _ = archive
    request_id = _admit(client, [{"kind": "delivery", "intake_id": "delivery"}])
    with session_scope(engine) as session:
        item = session.scalar(
            select(ShareRestoreItem).where(
                ShareRestoreItem.request_id == request_id, ShareRestoreItem.ordinal == 1
            )
        )
        assert item is not None
        item.path = "../private/unsafe.mov"
        if refusal == "binding":
            # Make the folder itself fail before the destination is built.
            item.intake_id = item.label = "../invalid"
    _check_restore(
        archive,
        request_id,
        flags=[True, False, False],
        outputs={"delivery": [FIRST]},
        error="Restore stopped at <path>. The files before it were restored. " + share.STOPPED,
    )


def test_d3_later_cleanup(archive: Archive, monkeypatch: pytest.MonkeyPatch) -> None:
    request_id = _admit(archive[0], [{"kind": "delivery", "intake_id": "delivery"}])
    injected = _directory_fault(monkeypatch, 2, "close")
    _check_restore(
        archive,
        request_id,
        flags=[True, True, False],
        outputs={"delivery": [FIRST, SECOND]},
        error=share.STOPPED,
    )
    assert injected == ["close"]


@pytest.mark.parametrize(
    ("case", "leaf"),
    [
        ("case", ".RESTORE-ABCDEFGH.TMP"),
        ("unicode", ".RE\u017fTORE-\uff21BCDEFGH.TMP"),
        ("exhausted", ".restore-abcdefgh.tmp"),
        ("occupied", "explicit.mov"),
    ],
    ids=["case", "unicode", "exhausted", "occupied"],
)
def test_d4_temporary_never_final(
    archive: Archive, monkeypatch: pytest.MonkeyPatch, case: str, leaf: str
) -> None:
    final = archive[-1] / leaf
    first = final.with_name(".restore-abcdefgh.tmp")
    second = final.with_name(".restore-0123456789abcdef.tmp")
    if case == "occupied":
        first.write_bytes(b"other writer")
        original = first.stat()

    tokens = ["abcdefgh"] * 3 if case == "exhausted" else ["abcdefgh", "0123456789abcdef"]
    draw = Mock(side_effect=tokens)
    opened: list[Path] = []
    open_fd = os.open

    def observe(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        if Path(path).parent == final.parent:
            opened.append(Path(path))
        return open_fd(path, flags, *args, **kwargs)

    def watch_publication() -> None:
        monkeypatch.setattr(secrets, "token_hex", draw)
        monkeypatch.setattr(os, "open", observe)

    if case == "exhausted":
        with pytest.raises(share.ShareRestoreError) as caught:
            _restore_explicit(archive, final, before_publish=watch_publication)
        assert str(caught.value) == share.DESTINATION_FAILED
        assert opened == []
        assert list(final.parent.iterdir()) == []
    else:
        _restore_explicit(archive, final, before_publish=watch_publication)
        assert opened == ([first, second] if case == "occupied" else [second])
        assert final.read_bytes() == DATA
        if case == "occupied":
            assert first.stat() == original
            assert first.read_bytes() == b"other writer"
            assert set(final.parent.iterdir()) == {first, final}
        else:
            assert list(final.parent.iterdir()) == [final]
    assert draw.call_count == len(tokens)
    assert all(call.args == (8,) for call in draw.call_args_list)
    assert list(share.staging_root().iterdir()) == []
