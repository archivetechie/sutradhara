"""Front-door receive BagIt filesystem contract tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import shutil
import tarfile
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, func, select

from sutradhara.catalog.models import IngestItem
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import IntakeStatus
from sutradhara.cli.main import cli
from sutradhara.intake import register_landing_root
from sutradhara_receive import (
    BAG_PROFILE,
    CANONICALIZATION_VERSION,
    PACKAGE_INDEX_NAME,
    PACKAGE_PROFILE_HASH,
    PACKAGE_PROFILE_VERSION,
    RECEIVE_PACKAGE,
    RECEIVE_VERSION,
    VERIFY_SIDECAR_NAME,
    AtomicWriteObserver,
    CollisionError,
    DestinationVerificationError,
    ReceiveError,
    SourceMutationError,
    bag_info_metadata,
    read_bag_info,
    read_manifest_sha256,
    read_package_index,
    receive_source,
    safe_payload_path,
    sweep_orphans,
    validate_bag,
    verify_destination,
    verify_pending,
    wait_for_server_confirmation,
    write_bagit_files,
)
from sutradhara_receive import core as receive_core
from sutradhara_receive.cli import main as receive_cli_main
from tests.policy_helpers import seed_policy_rows


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    seed_policy_rows(eng, "default", "pre-archive-backup")
    yield eng
    eng.dispose()


def _c1_scandir_fault(monkeypatch, target, operation, fault, enabled=lambda: True):
    """Fail the real traversal at one directory operation without patching a hash helper."""
    real_scandir = os.scandir

    class Entry:
        def __init__(self, entry):
            self.entry = entry

        def __getattr__(self, name):
            return getattr(self.entry, name)

        def is_dir(self, *args, **kwargs):
            if operation == "entry-type" and enabled() and Path(self.entry.path) == target:
                raise fault
            return self.entry.is_dir(*args, **kwargs)

    class Scan:
        def __init__(self, path, iterator):
            self.path = Path(path)
            self.iterator = iterator

        def __enter__(self):
            self.iterator.__enter__()
            return self

        def __exit__(self, *args):
            return self.iterator.__exit__(*args)

        def __iter__(self):
            return self

        def __next__(self):
            if operation == "advance" and enabled() and self.path == target:
                raise fault
            return Entry(next(self.iterator))

    def scandir(path):
        if operation == "open" and enabled() and Path(path) == target:
            raise fault
        return Scan(path, real_scandir(path))

    monkeypatch.setattr(os, "scandir", scandir)


def _c1_nested_bag(tmp_path, name="source"):
    """Build a real healthy bag with a nested payload and a top-level control file."""
    source = tmp_path / name
    (source / "nested").mkdir(parents=True)
    (source / "top.mov").write_bytes(b"top")
    (source / "nested" / "clip.mov").write_bytes(b"nested")
    return receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="ada",
        artifactclass="pre-archive-backup",
    )


@pytest.mark.parametrize(
    "case",
    [
        "open",
        "advance",
        "entry-type",
        "native-aux",
        "native-stat",
        "open-eacces",
        "advance-eacces",
        "entry-type-eacces",
        "native-aux-eacces",
        "native-stat-missing",
    ],
)
def test_c1_validation_enumeration(engine, tmp_path, monkeypatch, case):
    """Validation sees share faults even with native receipts, while fallback stays compatible."""
    import errno

    from sutradhara.intake import register_intake
    from sutradhara_receive.transient import ShareTransientError

    bag = _c1_nested_bag(tmp_path)
    native = receive_core._native
    armed = [not case.startswith("native-")]
    if case.startswith("native-"):
        assert native is not None, "native proof requires supervisor execution if unavailable"

        class Native:
            def __getattr__(self, name):
                return getattr(native, name)

            def hash_payload_tree_json(self, *args, **kwargs):
                result = native.hash_payload_tree_json(*args, **kwargs)
                armed[0] = True
                return result

        monkeypatch.setattr(receive_core, "_native", Native())
    else:
        monkeypatch.setattr(receive_core, "_native", None)
    fault = OSError(errno.EACCES if case.endswith("eacces") else errno.EIO, "c1 enumeration")
    target = bag.intake_dir / "data" / "nested"
    if case.startswith("native-stat"):
        lstat = Path.lstat
        if case.endswith("missing"):
            fault = FileNotFoundError(errno.ENOENT, "c1 identity unavailable")

        def failed_stat(path, *args, **kwargs):
            if armed[0] and path == target / "clip.mov":
                raise fault
            return lstat(path, *args, **kwargs)

        monkeypatch.setattr(Path, "lstat", failed_stat)
    else:
        operation = "open" if case.startswith("native-") else case.removesuffix("-eacces")
        _c1_scandir_fault(monkeypatch, target, operation, fault, enabled=lambda: armed[0])
    if case in {"open", "advance", "entry-type", "native-aux", "native-stat"}:
        with pytest.raises(ShareTransientError) as caught, session_scope(engine) as session:
            register_intake(session, bag.intake_dir, cloud_backend_name="none")
        assert caught.value.__cause__ is fault
        return
    if case == "advance-eacces":
        with pytest.raises(PermissionError) as caught, session_scope(engine) as session:
            register_intake(session, bag.intake_dir, cloud_backend_name="none")
        assert caught.value is fault
        return
    with session_scope(engine) as session:
        outcome = register_intake(session, bag.intake_dir, cloud_backend_name="none")
    validation = receive_core.validate_bag(bag.intake_dir)
    if case.startswith("native-"):
        if case == "native-aux-eacces":
            assert outcome.status == "quarantined"
            assert outcome.reason == "bag-invalid"
        else:
            assert outcome.status == "registered"
        assert {record.relpath for record in validation.actual_records} == {
            "top.mov",
            "nested/clip.mov",
        }
        nested = next(
            record for record in validation.actual_records if record.relpath == "nested/clip.mov"
        )
        assert nested.source_path == target / "clip.mov"
        if case.endswith("missing"):
            assert nested.st_dev is None
            assert nested.st_ino is None
    else:
        assert outcome.status == "quarantined"
        assert {record.relpath for record in validation.actual_records} == {"top.mov"}
        assert validation.missing == ["nested/clip.mov"]
    if case in {"open-eacces", "native-aux-eacces"}:
        assert "cannot list data/nested: c1 enumeration" in validation.errors
        assert validation.valid is False


def test_c1f1_validation_walk_is_not_bounded_by_recursion(tmp_path):
    """A payload nested deeper than the recursion limit validates as it does under the default."""
    import sys

    def stack_depth():
        frame = sys._getframe()
        depth = 0
        while frame is not None:
            depth += 1
            frame = frame.f_back
        return depth

    current = stack_depth()
    lowered_limit = current + 100
    nesting = lowered_limit + 50
    assert lowered_limit < nesting
    assert current + nesting < 1000
    source = tmp_path / "source"
    deepest = source.joinpath(*(["d"] * nesting))
    deepest.mkdir(parents=True)
    (source / "top.mov").write_bytes(b"top")
    (deepest / "clip.mov").write_bytes(b"deep")
    bag = receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="ada",
        artifactclass="pre-archive-backup",
    )
    default_limit = sys.getrecursionlimit()
    sys.setrecursionlimit(lowered_limit)
    try:
        lowered = validate_bag(bag.intake_dir)
    finally:
        sys.setrecursionlimit(default_limit)
    default = validate_bag(bag.intake_dir)

    deep_relpath = "/".join(["d"] * nesting + ["clip.mov"])
    assert default.valid is True
    assert sorted(record.relpath for record in default.actual_records) == sorted(
        [deep_relpath, "top.mov"]
    )
    assert lowered.valid == default.valid
    assert [record.relpath for record in lowered.actual_records] == [
        record.relpath for record in default.actual_records
    ]


@pytest.mark.parametrize(
    "consumer", ["public-hash", "legacy-register", "verify-destination", "verify-pending"]
)
def test_c1_shared_hash_consumers_unchanged(engine, tmp_path, monkeypatch, consumer):
    """The validation-only classifier cannot change legacy inventory or verification batches."""
    import errno

    from sutradhara.intake import register_intake
    from tests.test_intake import _write_intake

    first = _c1_nested_bag(tmp_path)
    second = _c1_nested_bag(tmp_path, "second") if consumer == "verify-pending" else None
    target_root = first.intake_dir / "data"
    if consumer == "legacy-register":
        clip = _write_intake(
            tmp_path / "legacy",
            "legacy",
            source_kind="card",
            files={"top.mov": b"top", "nested/clip.mov": b"nested"},
            manifest=False,
        )
        target_root = clip.parent
    monkeypatch.setattr(receive_core, "_native", None)
    _c1_scandir_fault(
        monkeypatch, target_root / "nested", "open", OSError(errno.EIO, "legacy scan fault")
    )
    if consumer == "public-hash":
        assert [record.relpath for record in receive_core.hash_payload_tree(target_root)] == [
            "top.mov"
        ]
    elif consumer == "legacy-register":
        with session_scope(engine) as session:
            outcome = register_intake(
                session,
                target_root.parent,
                artifactclass="pre-archive-backup",
                cloud_backend_name="none",
            )
        assert outcome.status == "registered"
        assert outcome.item_count == 1
    elif consumer == "verify-destination":
        result = receive_core.verify_destination(first.intake_dir)
        assert result.verified is False
        assert result.stage == "failed"
    else:
        for bag in (first, second):
            (bag.intake_dir / VERIFY_SIDECAR_NAME).unlink(missing_ok=True)
        result = receive_core.verify_pending([tmp_path / "landing"])
        assert set(result.checked) == {first.intake_dir, second.intake_dir}
        assert result.failed == (first.intake_dir,)
        assert json.loads((second.intake_dir / VERIFY_SIDECAR_NAME).read_text())["stage"] == "full"


def test_bagit_writer_round_trips_to_shared_reader_and_payload_oxum(tmp_path: Path) -> None:
    bag = tmp_path / "bag"
    data = bag / "data"
    data.mkdir(parents=True)
    payload = b"hello"
    (data / "clip%.mov").write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()

    result = write_bagit_files(
        bag,
        entries={"clip%.mov": digest},
        metadata=bag_info_metadata(
            intake_id="bag-001",
            source_kind="card",
            operator="op",
            source_ref="A001",
            artifactclass="camera-original",
            label="shoot",
            started_at=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=len(payload),
            skipped_count=0,
        ),
    )

    assert (bag / "bagit.txt").read_text(encoding="utf-8") == (
        "BagIt-Version: 1.0\nTag-File-Character-Encoding: UTF-8\n"
    )
    assert result.manifest_path.read_text(encoding="utf-8") == (f"{digest}  data/clip%25.mov\n")
    assert read_manifest_sha256(result.manifest_path) == {"clip%.mov": digest}
    bag_info = read_bag_info(result.bag_info_path)
    assert bag_info["Payload-Oxum"] == f"{len(payload)}.1"
    validation = validate_bag(bag)
    assert validation.complete is True
    assert validation.valid is True


def test_validate_bag_reports_payload_hash_progress(tmp_path: Path) -> None:
    bag = tmp_path / "bag"
    data = bag / "data"
    data.mkdir(parents=True)
    payload = b"hello progress"
    (data / "clip.mov").write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    write_bagit_files(
        bag,
        entries={"clip.mov": digest},
        metadata=bag_info_metadata(
            intake_id="bag-progress",
            source_kind="card",
            operator="op",
            source_ref="A001",
            artifactclass="camera-original",
            label="shoot",
            started_at=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=len(payload),
            skipped_count=0,
        ),
    )
    events: list[tuple[int, int]] = []

    validation = validate_bag(bag, progress=lambda done, total: events.append((done, total)))

    assert validation.valid is True
    assert events[0] == (0, len(payload))
    assert events[-1] == (len(payload), len(payload))


def test_bagit_writer_uses_native_atomic_observer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert receive_core._native is not None
    bag = tmp_path / "bag"
    data = bag / "data"
    data.mkdir(parents=True)
    payload = b"hello"
    (data / "clip.mov").write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    observer = _RecordingObserver()

    def fail_python_atomic_writer(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("pure Python atomic writer should not be called")

    monkeypatch.setattr(receive_core, "_atomic_write_text", fail_python_atomic_writer)

    result = write_bagit_files(
        bag,
        entries={"clip.mov": digest},
        metadata=bag_info_metadata(
            intake_id="bag-001",
            source_kind="card",
            operator="op",
            source_ref="A001",
            artifactclass="camera-original",
            label="shoot",
            started_at=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=len(payload),
            skipped_count=0,
        ),
        observer=observer,
    )

    assert result.manifest_path == bag / "manifest-sha256.txt"
    assert observer.destinations == [
        bag / "bagit.txt",
        bag / "bag-info.txt",
        bag / "manifest-sha256.txt",
        bag / "tagmanifest-sha256.txt",
    ]
    assert validate_bag(bag).valid is True


def test_receive_source_uses_native_write_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert receive_core._native is not None
    assert hasattr(receive_core._native, "receive_source_json")
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    def fail_python_copy_path(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("pure Python receive copy path should not be called")

    monkeypatch.setattr(receive_core, "_copy_or_verify_entries", fail_python_copy_path)

    result = receive_source(source, landing=landing, source_kind="card", operator="op")

    assert (result.intake_dir / "data" / "clip.mov").read_bytes() == b"video"
    assert validate_bag(result.intake_dir).valid is True


def test_legacy_receive_core_import_aliases_extracted_package() -> None:
    import sutradhara.receive.core as legacy_core
    import sutradhara_receive.core as extracted_core

    assert legacy_core is extracted_core
    assert extracted_core._native is not None


def test_receive_output_passes_reference_bagit_validator_when_installed(tmp_path: Path) -> None:
    bagit = pytest.importorskip("bagit")
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    result = receive_source(source, landing=landing, source_kind="card", operator="op")

    bagit.Bag(str(result.intake_dir)).validate()


def test_validate_bag_rejects_payload_manifest_path_outside_data(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    result.manifest_path.write_text(
        result.manifest_path.read_text(encoding="utf-8").replace(
            "data/clip.mov",
            "clip.mov",
        ),
        encoding="utf-8",
    )

    validation = validate_bag(result.intake_dir)

    assert validation.complete is False
    assert any("must start with data/" in item for item in validation.errors)


def test_receive_writes_slim_sentinel_last_and_bag_tags(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    observer = _RecordingObserver()

    result = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="Camera Op",
        source_ref="A001",
        artifactclass="camera-original",
        atomic_observer=observer,
    )

    sentinel = json.loads(result.sentinel_path.read_text(encoding="utf-8"))
    assert sentinel == {
        "bag_profile": BAG_PROFILE,
        "created_at": sentinel["created_at"],
        "intake_id": result.intake_id,
        "status": "complete",
    }
    assert "manifest_sha256" not in sentinel
    assert not (result.intake_dir / ".receiving.json").exists()
    assert observer.intake_checked is True
    assert observer.destinations[-1].name == "intake.json"
    bag_info = read_bag_info(result.bag_info_path)
    assert bag_info["Bag-Software-Agent"] == f"sutradhara-receive/{RECEIVE_VERSION}"
    assert bag_info["Receive-Package"] == RECEIVE_PACKAGE
    assert bag_info["Canonicalization-Version"] == CANONICALIZATION_VERSION
    assert bag_info["Payload-Oxum"] == f"{len(b'video')}.1"
    assert read_manifest_sha256(result.manifest_path) == {
        "clip.mov": hashlib.sha256(b"video").hexdigest()
    }


def test_blocking_receive_verifies_before_sentinel_publication(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    class BlockingObserver(AtomicWriteObserver):
        saw_intake = False

        def before_rename(self, _temp_path: Path, final_path: Path) -> None:
            if final_path.name != "intake.json":
                return
            sidecar = json.loads((final_path.parent / VERIFY_SIDECAR_NAME).read_text())
            assert sidecar["stage"] == "full"
            assert (final_path.parent / ".receiving.json").exists()
            assert " release " not in (final_path.parent / "receive.log").read_text()
            self.saw_intake = True

    observer = BlockingObserver()

    result = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        verify="blocking",
        atomic_observer=observer,
    )

    assert observer.saw_intake is True
    assert result.sentinel_path.exists()
    assert not (result.intake_dir / ".receiving.json").exists()


@pytest.mark.parametrize(
    ("crash_name", "published_before_crash"),
    [
        ("bagit.txt", ()),
        ("bag-info.txt", ("bagit.txt",)),
        ("manifest-sha256.txt", ("bagit.txt", "bag-info.txt")),
        ("tagmanifest-sha256.txt", ("bagit.txt", "bag-info.txt", "manifest-sha256.txt")),
        (
            "intake.json",
            ("bagit.txt", "bag-info.txt", "manifest-sha256.txt", "tagmanifest-sha256.txt"),
        ),
    ],
)
def test_receive_finalization_kill_windows_do_not_publish_next_step(
    tmp_path: Path,
    crash_name: str,
    published_before_crash: tuple[str, ...],
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    class CrashBeforeStep(AtomicWriteObserver):
        def before_rename(self, _temp_path: Path, final_path: Path) -> None:
            if final_path.name == crash_name:
                raise ReceiveError(f"simulated crash before {crash_name}")

    with pytest.raises(ReceiveError, match=f"simulated crash before {re.escape(crash_name)}"):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            atomic_observer=CrashBeforeStep(),
        )

    failed = next(path for path in landing.iterdir() if path.is_dir())
    assert (failed / ".receiving.json").exists()
    assert not (failed / "intake.json").exists()
    assert not (failed / VERIFY_SIDECAR_NAME).exists()
    for name in published_before_crash:
        assert (failed / name).exists()
    assert not (failed / crash_name).exists()
    if (failed / "receive.log").exists():
        assert " release " not in (failed / "receive.log").read_text()


def test_receive_rejects_nfc_and_case_collisions_before_payload_copy(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    for names in (("Café.mov", "Cafe\u0301.mov"), ("A.mov", "a.mov")):
        source = tmp_path / f"source-{len(names[0])}-{names[0][0]}"
        source.mkdir()
        for name in names:
            (source / name).write_bytes(name.encode())

        with pytest.raises(CollisionError):
            receive_source(source, landing=landing, source_kind="card", operator="op")

    assert not list(landing.glob("*/data"))
    assert not list(landing.glob("*/intake.json"))


def test_receive_escapes_invalid_source_bytes(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    raw_path = os.fsencode(source) + b"/bad_\xff.bin"
    fd = os.open(raw_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        os.write(fd, b"legacy")
    finally:
        os.close(fd)

    with pytest.raises(ReceiveError) as caught:
        receive_source(source, landing=landing, source_kind="drive", operator="op")
    assert str(caught.value) == (
        r'cannot receive "bad_\xff.bin": the name "bad_\xff.bin" is not valid UTF-8'
    )
    assert not landing.exists()
    assert Path(os.fsdecode(raw_path)).read_bytes() == b"legacy"


def test_blocking_receive_detects_corrupt_landed_destination_before_return(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    def corrupt_payload(_payload: Path, receipts: tuple[Any, ...]) -> None:
        receipts[0].destination_path.write_bytes(b"corrupt")

    with pytest.raises(DestinationVerificationError):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            verify="blocking",
            after_copy_hook=corrupt_payload,
        )

    failed = next(landing.iterdir())
    assert not (failed / "intake.json").exists()
    assert (failed / ".receiving.json").exists()
    sidecar = json.loads((failed / VERIFY_SIDECAR_NAME).read_text(encoding="utf-8"))
    assert sidecar["stage"] == "failed"
    log = (failed / "receive.log").read_text(encoding="utf-8")
    assert re.search(r' verify \{"stage2_wall_ns":\d+\}', log)
    assert " release " not in log


def test_staged_receive_returns_at_transfer_and_verify_destination_writes_sidecar(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    result = receive_source(source, landing=landing, source_kind="card", operator="op")

    transfer = json.loads((result.intake_dir / VERIFY_SIDECAR_NAME).read_text(encoding="utf-8"))
    assert transfer["stage"] == "transfer"
    assert transfer["mismatches"] == []
    full = verify_destination(result.intake_dir)
    assert full.verified is True
    sidecar = json.loads((result.intake_dir / VERIFY_SIDECAR_NAME).read_text(encoding="utf-8"))
    assert sidecar["stage"] == "full"
    assert sidecar["mismatches"] == []
    log = (result.intake_dir / "receive.log").read_text(encoding="utf-8")
    assert re.search(r' copy \{"relpath":"clip\.mov","bytes":5,"copy_wall_ns":\d+\}', log)
    assert re.search(r' release \{"release_offset_ns":\d+\}', log)
    assert re.search(r' verify \{"stage2_wall_ns":\d+\}', log)


def test_receive_detects_source_mutation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    original = receive_core._stat_snapshot
    calls = 0

    def changed_once(path: Path) -> Any:
        nonlocal calls
        snapshot = original(path)
        if path.name == "clip.mov":
            calls += 1
            if calls == 2:
                return replace(snapshot, mtime_ns=snapshot.mtime_ns + 1)
        return snapshot

    monkeypatch.setattr(receive_core, "_stat_snapshot", changed_once)

    with pytest.raises(SourceMutationError):
        receive_source(source, landing=landing, source_kind="card", operator="op")

    failed = next(landing.iterdir())
    assert not (failed / "intake.json").exists()


def test_native_pipelined_receive_matches_python_serial_on_corpus(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source"
    nested = source / "DCIM" / "A001"
    nested.mkdir(parents=True)
    payload = bytes(index % 251 for index in range(2 * 1024 * 1024 + 17))
    (nested / "clip.mov").write_bytes(payload)
    (source / "Cafe\u0301.txt").write_text("cafe\n", encoding="utf-8")
    (source / "notes" / "scene.txt").parent.mkdir()
    (source / "notes" / "scene.txt").write_text("wide shot\n", encoding="utf-8")

    native = receive_source(
        source,
        landing=tmp_path / "native-landing",
        source_kind="card",
        operator="op",
        now=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
    )
    native_manifest = read_manifest_sha256(native.manifest_path)
    native_payloads = {
        relpath: (native.intake_dir / "data" / relpath).read_bytes() for relpath in native_manifest
    }

    monkeypatch.setattr(receive_core, "_native", None)
    serial = receive_core.receive_source(
        source,
        landing=tmp_path / "serial-landing",
        source_kind="card",
        operator="op",
        now=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
    )

    assert receive_core.read_manifest_sha256(serial.manifest_path) == native_manifest
    assert receive_core.validate_bag(serial.intake_dir).valid is True
    assert validate_bag(native.intake_dir).valid is True
    for relpath, contents in native_payloads.items():
        assert (serial.intake_dir / "data" / relpath).read_bytes() == contents


def test_receive_records_skipped_symlink_and_fifo(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    (source / "link.mov").symlink_to(source / "clip.mov")
    os.mkfifo(source / "pipe")

    result = receive_source(source, landing=landing, source_kind="card", operator="op")

    bag_info = read_bag_info(result.bag_info_path)
    log = (result.intake_dir / "receive.log").read_text(encoding="utf-8")
    assert bag_info["Skipped-Count"] == "2"
    assert "link.mov: symlink" in log
    assert "pipe: fifo" in log


def test_receive_wraps_package_dir_as_single_tar_with_inner_index(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    bundle = source / "A001.fcpbundle"
    nested = bundle / "Event"
    nested.mkdir(parents=True)
    (nested / "clip.mov").write_bytes(b"video")
    (nested / "._clip.mov").write_bytes(b"appledouble")
    try:
        (bundle / "clip-link.mov").symlink_to("Event/clip.mov")
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    result = receive_source(source, landing=landing, source_kind="card", operator="op")

    data_root = result.intake_dir / "data"
    package_tar = data_root / "A001.fcpbundle.tar"
    assert package_tar.is_file()
    assert not (data_root / "A001.fcpbundle").exists()
    assert read_manifest_sha256(result.manifest_path) == {
        "A001.fcpbundle.tar": hashlib.sha256(package_tar.read_bytes()).hexdigest()
    }
    bag_info = read_bag_info(result.bag_info_path)
    assert bag_info["Package-Profile-Version"] == PACKAGE_PROFILE_VERSION
    assert bag_info["Package-Profile-Hash"] == PACKAGE_PROFILE_HASH

    package_index = read_package_index(result.intake_dir / PACKAGE_INDEX_NAME)
    package = package_index["packages"][0]
    assert package["logical_member_path"] == "A001.fcpbundle"
    assert package["stored_member_path"] == "A001.fcpbundle.tar"
    assert package["profile"] == PACKAGE_PROFILE_VERSION
    assert package["sha256"] == hashlib.sha256(package_tar.read_bytes()).hexdigest()

    by_member = {member["member"]: member for member in package["members"]}
    assert by_member["A001.fcpbundle/Event/clip.mov"]["type"] == "file"
    assert by_member["A001.fcpbundle/Event/._clip.mov"]["type"] == "file"
    assert by_member["A001.fcpbundle/clip-link.mov"]["type"] == "symlink"
    assert by_member["A001.fcpbundle/clip-link.mov"]["linkname"] == "Event/clip.mov"
    assert by_member["A001.fcpbundle/clip-link.mov"]["data_offset"] is None
    clip = by_member["A001.fcpbundle/Event/clip.mov"]
    with package_tar.open("rb") as handle:
        handle.seek(clip["data_offset"])
        extracted = handle.read(clip["length"])
    assert extracted == b"video"
    assert hashlib.sha256(extracted).hexdigest() == clip["sha256"]

    with tarfile.open(package_tar, mode="r:") as tar:
        assert tar.getmember("A001.fcpbundle").isdir()
        assert tar.getmember("A001.fcpbundle/clip-link.mov").issym()
        extracted_member = tar.extractfile("A001.fcpbundle/Event/clip.mov")
        assert extracted_member is not None
        assert extracted_member.read() == b"video"

    validation = validate_bag(result.intake_dir)
    assert validation.valid is True
    assert validation.actual_records[0].relpath == "A001.fcpbundle.tar"
    assert validation.actual_records[0].as_received_relpath == "A001.fcpbundle"


def test_package_tar_profile_is_stable_across_receive_runs(tmp_path: Path) -> None:
    source = tmp_path / "source"
    bundle = source / "A001.fcpbundle"
    (bundle / "Event").mkdir(parents=True)
    (bundle / "Event" / "clip.mov").write_bytes(b"video")
    (bundle / "Event" / "notes.txt").write_bytes(b"notes")

    first = receive_source(
        source, landing=tmp_path / "landing-a", source_kind="card", operator="op"
    )
    second = receive_source(
        source, landing=tmp_path / "landing-b", source_kind="card", operator="op"
    )

    first_tar = first.intake_dir / "data" / "A001.fcpbundle.tar"
    second_tar = second.intake_dir / "data" / "A001.fcpbundle.tar"
    assert first_tar.read_bytes() == second_tar.read_bytes()
    assert read_manifest_sha256(first.manifest_path) == read_manifest_sha256(second.manifest_path)


# A fixed package fixture must hash to this exact value. If a tarfile/Python change
# alters the bytes, this fails on purpose: the package tar's sha256 is the asset's
# durable identity, so a format change must be a conscious `package-tar-v2` bump and
# re-pin, never a silent re-identification of every package across an upgrade.
PACKAGE_TAR_GOLDEN_SHA256 = "621c2c7fc235a8243034b209d9f46bfcd3a2a505a853d6d643746ef80a20b0cc"


def _write_golden_package(source: Path) -> None:
    bundle = source / "GOLDEN.fcpbundle"
    (bundle / "Render").mkdir(parents=True)
    (bundle / "Render" / "clip01.mov").write_bytes(b"clip-one")
    (bundle / "Render" / "clip02.mov").write_bytes(b"clip-two")
    (bundle / "._meta").write_bytes(b"appledouble")
    (bundle / "library.plist").write_bytes(b"plist")


def test_package_tar_matches_pinned_golden_vector(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _write_golden_package(source)

    result = receive_source(source, landing=tmp_path / "landing", source_kind="card", operator="op")

    package_tar = result.intake_dir / "data" / "GOLDEN.fcpbundle.tar"
    actual = hashlib.sha256(package_tar.read_bytes()).hexdigest()
    assert actual == PACKAGE_TAR_GOLDEN_SHA256, (
        "package-tar-v1 bytes changed: if intentional, bump the profile version and "
        f"re-pin this golden; otherwise a tarfile/Python change is silently "
        f"re-identifying every package (got {actual})"
    )


def test_package_bag_passes_reference_bagit_validator(tmp_path: Path) -> None:
    bagit = pytest.importorskip("bagit")
    source = tmp_path / "source"
    _write_golden_package(source)

    result = receive_source(source, landing=tmp_path / "landing", source_kind="card", operator="op")

    # RFC 8493 conformance with a package `.tar` payload + the package-index tag file.
    bagit.Bag(str(result.intake_dir)).validate()


def test_receive_rejects_package_stored_member_collision(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    bundle = source / "A001.fcpbundle"
    bundle.mkdir(parents=True)
    (bundle / "clip.mov").write_bytes(b"video")
    (source / "A001.fcpbundle.tar").write_bytes(b"existing tar")

    with pytest.raises(CollisionError, match="A001\\.fcpbundle\\.tar"):
        receive_source(source, landing=landing, source_kind="card", operator="op")


def test_resume_removes_stale_package_index_when_package_disappears(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    bundle = source / "A001.fcpbundle"
    bundle.mkdir(parents=True)
    (bundle / "clip.mov").write_bytes(b"video")

    class FailOnManifest(AtomicWriteObserver):
        def before_rename(self, temp_path: Path, final_path: Path) -> None:
            if final_path.name == "manifest-sha256.txt":
                raise ReceiveError("simulated crash after package index")

    with pytest.raises(ReceiveError, match="simulated crash"):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            atomic_observer=FailOnManifest(),
        )

    intake_id = next(path.name for path in landing.iterdir() if path.is_dir())
    failed = landing / intake_id
    assert (failed / PACKAGE_INDEX_NAME).exists()
    shutil.rmtree(bundle)
    (source / "notes.txt").write_bytes(b"notes")

    resumed = receive_source(
        None,
        landing=landing,
        source_kind="card",
        operator="ignored",
        resume=intake_id,
    )

    assert not (resumed.intake_dir / PACKAGE_INDEX_NAME).exists()
    assert read_manifest_sha256(resumed.manifest_path) == {
        "notes.txt": hashlib.sha256(b"notes").hexdigest()
    }
    assert validate_bag(resumed.intake_dir).valid is True


def test_payload_path_and_source_relationship_guards(tmp_path: Path) -> None:
    with pytest.raises(ReceiveError):
        safe_payload_path(tmp_path / "data", "../escape.mov")
    with pytest.raises(ReceiveError):
        safe_payload_path(tmp_path / "data", "/absolute.mov")

    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    with pytest.raises(ReceiveError):
        receive_source(source, landing=source / "landing", source_kind="card", operator="op")

    existing = tmp_path / "landing" / "done"
    data = existing / "data"
    data.mkdir(parents=True)
    (existing / "intake.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ReceiveError):
        receive_source(data, landing=tmp_path / "landing", source_kind="card", operator="op")


def test_explicit_resume_rehashes_present_files_and_bare_rerun_mints_new_id(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "a.mov").write_bytes(b"a")
    (source / "b.mov").write_bytes(b"b")

    def crash_after_copy(_payload: Path, _receipts: tuple[Any, ...]) -> None:
        raise ReceiveError("simulated crash")

    with pytest.raises(ReceiveError):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            after_copy_hook=crash_after_copy,
        )

    failed_id = next(path.name for path in landing.iterdir() if path.is_dir())
    failed_data = landing / failed_id / "data"
    (failed_data / "a.mov").write_bytes(b"bad")

    rerun = receive_source(source, landing=landing, source_kind="card", operator="op")
    assert rerun.intake_id != failed_id

    resumed = receive_source(
        None,
        landing=landing,
        source_kind="card",
        operator="ignored",
        resume=failed_id,
    )
    assert resumed.intake_id == failed_id
    assert (failed_data / "a.mov").read_bytes() == b"a"
    assert not (landing / failed_id / ".receiving.json").exists()
    assert (landing / failed_id / "intake.json").exists()


def test_resume_prunes_stale_data_files(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "keep.mov").write_bytes(b"keep")
    (source / "drop.mov").write_bytes(b"drop")

    def crash_after_copy(_payload: Path, _receipts: tuple[Any, ...]) -> None:
        raise ReceiveError("simulated crash")

    with pytest.raises(ReceiveError):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            after_copy_hook=crash_after_copy,
        )

    intake_id = next(path.name for path in landing.iterdir() if path.is_dir())
    (source / "drop.mov").unlink()

    result = receive_source(
        None,
        landing=landing,
        source_kind="card",
        operator="ignored",
        resume=intake_id,
    )

    assert not (result.intake_dir / "data" / "drop.mov").exists()
    assert validate_bag(result.intake_dir).valid is True


def test_resume_rejects_existing_special_destination(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    def crash_after_copy(_payload: Path, _receipts: tuple[Any, ...]) -> None:
        raise ReceiveError("simulated crash")

    with pytest.raises(ReceiveError):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            after_copy_hook=crash_after_copy,
        )

    intake_id = next(path.name for path in landing.iterdir() if path.is_dir())
    destination = landing / intake_id / "data" / "clip.mov"
    destination.unlink()
    os.mkfifo(destination)

    with pytest.raises(ReceiveError, match="unsupported fifo"):
        receive_source(
            None,
            landing=landing,
            source_kind="card",
            operator="ignored",
            resume=intake_id,
        )

    assert not (landing / intake_id / "intake.json").exists()


def test_sweep_orphans_removes_only_stale_receiving_dirs(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    stale = landing / "stale"
    fresh = landing / "fresh"
    complete = landing / "complete"
    for path in (stale, fresh, complete):
        path.mkdir(parents=True)
        (path / ".receiving.json").write_text("{}", encoding="utf-8")
    (complete / "intake.json").write_text("{}", encoding="utf-8")
    old = dt.datetime.now().timestamp() - 48 * 3600
    os.utime(stale / ".receiving.json", (old, old))

    result = sweep_orphans(landing, older_than=dt.timedelta(hours=24))

    assert result.removed == (stale,)
    assert not stale.exists()
    assert fresh.exists()
    assert complete.exists()


def test_sweep_orphans_uses_native_core(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert receive_core._native is not None
    landing = tmp_path / "landing"
    stale = landing / "stale"
    fresh = landing / "fresh"
    complete = landing / "complete"
    for path in (stale, fresh, complete):
        path.mkdir(parents=True)
        (path / ".receiving.json").write_text("{}", encoding="utf-8")
    (complete / "intake.json").write_text("{}", encoding="utf-8")
    now = dt.datetime(2026, 6, 18, 12, tzinfo=dt.UTC)
    old = (now - dt.timedelta(hours=48)).timestamp()
    os.utime(stale / ".receiving.json", (old, old))

    def fail_python_rmtree(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("pure Python sweep should not delete paths")

    monkeypatch.setattr(receive_core.shutil, "rmtree", fail_python_rmtree)

    result = sweep_orphans(
        landing,
        older_than=dt.timedelta(hours=24),
        now=now,
    )

    assert result.removed == (stale,)
    assert not stale.exists()
    assert fresh.exists()
    assert complete.exists()


def test_verify_pending_rechecks_absent_transfer_and_failed_sidecars(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    clean_source = tmp_path / "clean-source"
    bad_source = tmp_path / "bad-source"
    clean_source.mkdir()
    bad_source.mkdir()
    (clean_source / "clip.mov").write_bytes(b"video")
    (bad_source / "clip.mov").write_bytes(b"video")
    clean = receive_source(clean_source, landing=landing, source_kind="card", operator="op")
    bad = receive_source(bad_source, landing=landing, source_kind="card", operator="op")
    (clean.intake_dir / VERIFY_SIDECAR_NAME).unlink()
    (bad.intake_dir / "data" / "clip.mov").write_bytes(b"corrupt")
    failed_first = verify_destination(bad.intake_dir)
    assert failed_first.verified is False

    result = verify_pending([landing])

    assert set(result.checked) == {clean.intake_dir, bad.intake_dir}
    assert result.failed == (bad.intake_dir,)
    assert json.loads((clean.intake_dir / VERIFY_SIDECAR_NAME).read_text())["stage"] == "full"
    assert json.loads((bad.intake_dir / VERIFY_SIDECAR_NAME).read_text())["stage"] == "failed"


def test_verify_pending_skips_symlink_children_and_keeps_sweeping_after_bag_errors(
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    clean_source = tmp_path / "clean-source"
    bad_source = tmp_path / "bad-source"
    outside_source = tmp_path / "outside-source"
    for source in (clean_source, bad_source, outside_source):
        source.mkdir()
        (source / "clip.mov").write_bytes(b"video")
    clean = receive_source(clean_source, landing=landing, source_kind="card", operator="op")
    bad = receive_source(bad_source, landing=landing, source_kind="card", operator="op")
    outside = receive_source(
        outside_source,
        landing=tmp_path / "outside-landing",
        source_kind="card",
        operator="op",
    )
    try:
        (landing / "linked-outside").symlink_to(outside.intake_dir, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")
    (clean.intake_dir / VERIFY_SIDECAR_NAME).unlink()
    (bad.intake_dir / VERIFY_SIDECAR_NAME).unlink()
    bad.manifest_path.write_text("not a checksum manifest\n", encoding="utf-8")

    result = verify_pending([landing])

    assert set(result.checked) == {clean.intake_dir, bad.intake_dir}
    assert result.failed == (bad.intake_dir,)
    assert json.loads((clean.intake_dir / VERIFY_SIDECAR_NAME).read_text())["stage"] == "full"
    assert landing / "linked-outside" not in result.checked
    assert outside.intake_dir not in result.checked


def test_python_verify_pending_mirror_fails_bad_bag_without_aborting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(receive_core, "_native", None)
    landing = tmp_path / "landing"
    clean_source = tmp_path / "clean-source"
    bad_source = tmp_path / "bad-source"
    for source in (clean_source, bad_source):
        source.mkdir()
        (source / "clip.mov").write_bytes(b"video")
    clean = receive_core.receive_source(
        clean_source,
        landing=landing,
        source_kind="card",
        operator="op",
    )
    bad = receive_core.receive_source(
        bad_source,
        landing=landing,
        source_kind="card",
        operator="op",
    )
    (clean.intake_dir / VERIFY_SIDECAR_NAME).unlink()
    (bad.intake_dir / VERIFY_SIDECAR_NAME).unlink()
    bad.manifest_path.write_text("not a checksum manifest\n", encoding="utf-8")

    result = receive_core.verify_pending([landing])

    assert set(result.checked) == {clean.intake_dir, bad.intake_dir}
    assert result.failed == (bad.intake_dir,)


def test_confirmation_is_fail_safe_for_verified_quarantine_and_timeout(tmp_path: Path) -> None:
    verified = tmp_path / "verified"
    quarantined = tmp_path / "quarantined"
    discrepancy = tmp_path / "discrepancy"
    invalid_verified = tmp_path / "invalid-verified"
    timeout = tmp_path / "timeout"
    for path in (verified, quarantined, discrepancy, invalid_verified, timeout):
        path.mkdir()
    (verified / "intake.verified.json").write_text('{"ok": true}', encoding="utf-8")
    (quarantined / "intake.quarantined.json").write_text(
        '{"details": {"missing": ["clip.mov"]}}',
        encoding="utf-8",
    )
    (quarantined / "intake.verified.json").write_text('{"stale": true}', encoding="utf-8")
    (discrepancy / "intake.discrepancy.json").write_text(
        '{"status": "registered"}',
        encoding="utf-8",
    )
    (discrepancy / "intake.verified.json").write_text('{"stale": true}', encoding="utf-8")
    (invalid_verified / "intake.verified.json").write_text("not json", encoding="utf-8")

    assert wait_for_server_confirmation(verified, timeout_seconds=0).release_ok is True
    quarantine = wait_for_server_confirmation(quarantined, timeout_seconds=0)
    assert quarantine.release_ok is False
    assert quarantine.status == "quarantined"
    assert quarantine.detail == {"details": {"missing": ["clip.mov"]}}
    discrepancy_result = wait_for_server_confirmation(discrepancy, timeout_seconds=0)
    assert discrepancy_result.release_ok is False
    assert discrepancy_result.status == "discrepancy"
    assert discrepancy_result.detail == {"status": "registered"}
    bad_verified = wait_for_server_confirmation(invalid_verified, timeout_seconds=0)
    assert bad_verified.release_ok is False
    assert bad_verified.status == "pending"
    deadline = wait_for_server_confirmation(timeout, timeout_seconds=0)
    assert deadline.release_ok is False
    assert deadline.status == "timeout"


def test_receive_then_intake_register_accepts_nfd_source_name(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "Cafe\u0301.mov").write_bytes(b"video")

    result = receive_source(source, landing=landing, source_kind="card", operator="Op/../Name")

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing, cache_root=tmp_path / "cache")

    assert outcomes[0].status == IntakeStatus.REGISTERED.value
    assert re.fullmatch(r"\d{8}-\d{4}-op-name-[bcdfghjkmnpqrstvwxz]{4}", result.intake_id)
    assert not (result.intake_dir / "intake.quarantined.json").exists()
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        assert item.as_received_path == "Café.mov"


def test_intake_quarantines_if_tagmanifest_catches_manifest_tamper(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    result.manifest_path.write_text(
        result.manifest_path.read_text(encoding="utf-8").replace(
            hashlib.sha256(b"video").hexdigest(),
            "0" * 64,
        ),
        encoding="utf-8",
    )

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing)

    assert outcomes[0].status == IntakeStatus.QUARANTINED.value
    assert outcomes[0].reason == "bag-invalid"
    assert outcomes[0].details["tag_mismatched"][0]["path"] == "manifest-sha256.txt"


def test_intake_quarantines_unsupported_receive_package_version(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    metadata = read_bag_info(result.bag_info_path)
    metadata["Receive-Package"] = "sutradhara-receive/999.0.0"
    write_bagit_files(
        result.intake_dir,
        entries=read_manifest_sha256(result.manifest_path),
        metadata=metadata,
    )

    validation = validate_bag(result.intake_dir)
    assert validation.complete is True
    assert validation.valid is False
    assert validation.details()["errors"] == [
        f"Receive-Package mismatch: expected {RECEIVE_PACKAGE}, actual 'sutradhara-receive/999.0.0'"
    ]

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing)

    assert outcomes[0].status == IntakeStatus.QUARANTINED.value
    assert outcomes[0].reason == "bag-invalid"
    assert outcomes[0].details["errors"] == validation.details()["errors"]


def test_missing_receive_package_label_is_rejected(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    metadata = read_bag_info(result.bag_info_path)
    assert metadata.pop("Receive-Package") == RECEIVE_PACKAGE
    write_bagit_files(
        result.intake_dir,
        entries=read_manifest_sha256(result.manifest_path),
        metadata=metadata,
    )

    validation = validate_bag(result.intake_dir)

    assert validation.complete is True
    assert validation.valid is False
    assert validation.details()["errors"] == [
        f"Receive-Package mismatch: expected {RECEIVE_PACKAGE}, actual None"
    ]


def test_validate_bag_rejects_unsafe_tagmanifest_path(tmp_path: Path) -> None:
    bag = tmp_path / "bag"
    data = bag / "data"
    data.mkdir(parents=True)
    (data / "clip.mov").write_bytes(b"video")
    digest = hashlib.sha256(b"video").hexdigest()
    write_bagit_files(
        bag,
        entries={"clip.mov": digest},
        metadata=bag_info_metadata(
            intake_id="bad-tag-path",
            source_kind="card",
            operator="op",
            source_ref=None,
            artifactclass="camera-original",
            label=None,
            started_at=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=len(b"video"),
            skipped_count=0,
        ),
    )
    (bag / "tagmanifest-sha256.txt").write_text(f"{'0' * 64}  .\n", encoding="utf-8")

    validation = validate_bag(bag)

    assert validation.complete is True
    assert validation.valid is False
    assert validation.tag_mismatched == [
        {"path": "bagit.txt", "expected": "listed", "actual": None},
        {"path": "bag-info.txt", "expected": "listed", "actual": None},
        {"path": "manifest-sha256.txt", "expected": "listed", "actual": None},
        {"path": ".", "expected": "0" * 64, "actual": "unsafe path"},
    ]


def test_intake_quarantines_bag_payload_symlink_without_following(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    outside = tmp_path / "outside.txt"
    source.mkdir()
    outside.write_text("outside", encoding="utf-8")
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    try:
        (result.intake_dir / "data" / "link.txt").symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing)

    assert outcomes[0].status == IntakeStatus.QUARANTINED.value
    assert outcomes[0].reason == "bag-incomplete"
    assert any("unsupported symlink" in item for item in outcomes[0].details["errors"])
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 0


def test_intake_distinguishes_incomplete_missing_extra_and_invalid_payload(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    missing = _received_fixture(tmp_path, landing, "missing")
    (missing / "data" / "clip.mov").unlink()
    extra = _received_fixture(tmp_path, landing, "extra")
    (extra / "data" / "extra.mov").write_bytes(b"extra")
    invalid = _received_fixture(tmp_path, landing, "invalid")
    (invalid / "data" / "clip.mov").write_bytes(b"corrupt")

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing)

    by_id = {row.intake_id: row for row in outcomes}
    assert by_id[missing.name].reason == "bag-incomplete"
    assert by_id[missing.name].details["missing"] == ["clip.mov"]
    assert by_id[extra.name].reason == "bag-incomplete"
    assert by_id[extra.name].details["extra"] == ["extra.mov"]
    assert by_id[invalid.name].reason == "bag-invalid"
    assert by_id[invalid.name].details["mismatched"][0]["path"] == "clip.mov"
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 0


def test_cli_receive_fake_source_and_confirm_timeout(tmp_path: Path) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    result = CliRunner().invoke(
        cli,
        [
            "receive",
            "--fake-source",
            str(source),
            "--landing",
            str(landing),
            "--source-kind",
            "card",
            "--operator",
            "Op",
            "--confirm-timeout",
            "0",
            "--json",
        ],
    )

    assert result.exit_code == 3
    payload = json.loads(result.stdout)
    assert "CARD SAFE TO REMOVE — deep verify continuing" in result.stderr
    assert payload["bag_profile"] == BAG_PROFILE
    assert payload["file_count"] == 1
    assert payload["confirmation"]["status"] == "timeout"
    assert payload["confirmation"]["release_ok"] is False


def test_standalone_receive_cli_fake_source_json(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    exit_code = receive_cli_main(
        [
            "--fake-source",
            str(source),
            "--landing",
            str(landing),
            "--source-kind",
            "card",
            "--operator",
            "Op",
            "--json",
        ]
    )

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 0
    assert captured.err == "CARD SAFE TO REMOVE — deep verify continuing\n"
    assert payload["bag_profile"] == BAG_PROFILE
    assert payload["file_count"] == 1
    assert payload["total_bytes"] == len(b"video")
    assert validate_bag(Path(payload["intake_dir"])).valid is True


def test_standalone_receive_cli_confirm_timeout_exits_3(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    exit_code = receive_cli_main(
        [
            "--fake-source",
            str(source),
            "--landing",
            str(landing),
            "--source-kind",
            "card",
            "--operator",
            "Op",
            "--confirm-timeout",
            "0",
            "--json",
        ]
    )

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 3
    assert captured.err == "CARD SAFE TO REMOVE — deep verify continuing\n"
    assert payload["confirmation"]["status"] == "timeout"
    assert payload["confirmation"]["release_ok"] is False


def test_standalone_receive_cli_rejects_source_and_fake_source(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    fake = tmp_path / "fake"
    landing = tmp_path / "landing"
    source.mkdir()
    fake.mkdir()

    exit_code = receive_cli_main(
        [
            str(source),
            "--fake-source",
            str(fake),
            "--landing",
            str(landing),
            "--source-kind",
            "card",
            "--operator",
            "Op",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert captured.out == ""
    assert "pass either SOURCE or --fake-source" in captured.err


def test_standalone_receive_cli_sweep_json(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    landing = tmp_path / "landing"
    stale = landing / "stale"
    fresh = landing / "fresh"
    complete = landing / "complete"
    for path in (stale, fresh, complete):
        path.mkdir(parents=True)
        (path / ".receiving.json").write_text("{}", encoding="utf-8")
    (complete / "intake.json").write_text("{}", encoding="utf-8")
    old = dt.datetime.now().timestamp() - 48 * 3600
    os.utime(stale / ".receiving.json", (old, old))

    exit_code = receive_cli_main(
        [
            "sweep",
            "--landing",
            str(landing),
            "--older-than-hours",
            "24",
            "--json",
        ]
    )

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 0
    assert captured.err == ""
    assert payload == {"removed": [str(stale)]}
    assert not stale.exists()
    assert fresh.exists()
    assert complete.exists()


def test_standalone_receive_cli_verify_pending_exit_4(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(source, landing=landing, source_kind="card", operator="op")
    (result.intake_dir / "data" / "clip.mov").write_bytes(b"corrupt")

    exit_code = receive_cli_main(["verify-pending", "--landing", str(landing), "--json"])

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 4
    assert payload == {"checked": [str(result.intake_dir)], "failed": [str(result.intake_dir)]}
    assert f"destination verification failed: {result.intake_dir}" in captured.err


@pytest.mark.parametrize("source_kind", ["card", "drive", "upload"])
def test_receive_source_kind_is_carried_to_bag_info(source_kind: str, tmp_path: Path) -> None:
    source = tmp_path / source_kind
    landing = tmp_path / "landing"
    source.mkdir()
    (source / "file.bin").write_bytes(source_kind.encode())

    result = receive_source(source, landing=landing, source_kind=source_kind, operator="op")

    assert read_bag_info(result.bag_info_path)["Source-Kind"] == source_kind


def test_manifest_mismatch_uses_bagit_missing_extra_labels() -> None:
    digest = hashlib.sha256(b"video").hexdigest()

    assert receive_core.manifest_mismatch({"Café.mov": digest}, {"Cafe\u0301.mov": digest}) == {}
    assert receive_core.manifest_mismatch({"extra.mov": digest}, {})["extra"] == ["extra.mov"]
    assert receive_core.manifest_mismatch({}, {"missing.mov": digest})["missing"] == ["missing.mov"]


def _received_fixture(tmp_path: Path, landing: Path, name: str) -> Path:
    source = tmp_path / f"source-{name}"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    result = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        now=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
    )
    fixed = landing / name
    result.intake_dir.rename(fixed)
    bag_info = read_bag_info(fixed / "bag-info.txt")
    bag_info["Intake-Id"] = name
    write_bagit_files(
        fixed,
        entries=read_manifest_sha256(fixed / "manifest-sha256.txt"),
        metadata=bag_info,
    )
    (fixed / "intake.json").write_text(
        json.dumps(
            {
                "bag_profile": BAG_PROFILE,
                "created_at": "2026-06-18T00:00:00+00:00",
                "intake_id": name,
                "status": "complete",
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return fixed


class _RecordingObserver(AtomicWriteObserver):
    def __init__(self) -> None:
        self.destinations: list[Path] = []
        self.intake_checked = False

    def before_rename(self, temp_path: Path, final_path: Path) -> None:
        assert temp_path.exists()
        assert not final_path.exists()
        if final_path.name == "intake.json":
            assert (final_path.parent / "tagmanifest-sha256.txt").exists()
            self.intake_checked = True
        self.destinations.append(final_path)
