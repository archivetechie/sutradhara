"""Receive validation must retain listing denials through the watcher's deciding transaction."""

from __future__ import annotations

import errno
import json
import os
import stat
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import Engine, func, select

from sutradhara import intake, intake_watch
from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc.store import GrpcIntake
from sutradhara.jobs.models import Job
from sutradhara_receive import core
from tests.policy_helpers import seed_policy_rows
from tests.test_receive_anchor import _policy
from tests.test_receive_readback_origin import delivery as delivery


def _deny_entry(patch: pytest.MonkeyPatch, target: Path, hits: Counter[str]) -> None:
    """Replace only the target entry during inspection, outside both snapshots."""
    scandir = os.scandir

    class Entry:
        path = str(target)

        def is_dir(self, *, follow_symlinks: bool = True) -> bool:
            assert follow_symlinks is False
            hits["entry"] += 1
            raise PermissionError(errno.EACCES, "u57 entry")

    @contextmanager
    def scan_root(path: Path) -> Iterator[Iterator[object]]:
        with scandir(path) as entries:
            yield (Entry() if Path(entry.path) == target else entry for entry in entries)

    def scan(path: Any) -> Any:
        return scan_root(path) if path == target.parent else scandir(path)

    patch.setattr(os, "scandir", scan)


def _observe_denials(
    patch: pytest.MonkeyPatch, folder: Path, denials: list[PermissionError]
) -> None:
    scandir = os.scandir
    lstat = Path.lstat

    def scan(path: Any) -> Any:
        try:
            return scandir(path)
        except PermissionError as exc:
            if path == folder:
                denials.append(exc)
            raise

    def lookup(path: Path) -> os.stat_result:
        try:
            return lstat(path)
        except PermissionError as exc:
            if path == folder / "clip.mov":
                denials.append(exc)
            raise

    patch.setattr(os, "scandir", scan)
    patch.setattr(Path, "lstat", lookup)


@pytest.mark.parametrize("case", ["clean", "f1", "f3"])
def test_validation_race(
    delivery: Callable[[], SimpleNamespace], monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    bag = delivery()
    intent = select(IdempotencyRecord.status).where(
        IdempotencyRecord.endpoint == DEVICE_RECEIVE_ENDPOINT,
        IdempotencyRecord.intake_id == bag.intake_id,
    )
    with session_scope(bag.engine) as session:
        anchor = session.get(GrpcIntake, bag.intake_id)
        assert anchor is not None
        assert anchor.state == "committed"
        assert anchor.committed_file_count == anchor.readback_file_count == 2
        assert session.scalars(intent).one() == "started"

    manifest = core.read_manifest_sha256(bag.root / "manifest-sha256.txt")
    assert set(manifest) == set(bag.files) == {"nested/clip.mov", "space name.mov"}
    data = bag.root / "data"
    extra = data / "imported/extra.mov"
    nested = data / "nested"
    hits: Counter[str] = Counter()
    denials: list[PermissionError] = []
    validations: list[core.BagValidationResult] = []
    inspect = intake_watch._inspect_once

    if case == "f1":
        extra.parent.mkdir()
        extra.write_bytes(b"added after commit")

        def inspect_with_denial(*args: Any, **kwargs: Any) -> intake.IntakeAttempt:
            with monkeypatch.context() as patch:
                _deny_entry(patch, extra.parent, hits)
                return inspect(*args, **kwargs)

        monkeypatch.setattr(intake_watch, "_inspect_once", inspect_with_denial)

    if case == "f3":
        mode = stat.S_IMODE(nested.stat().st_mode)
        native = vars(core)["_native"]
        assert native is not None
        hash_tree = native.hash_payload_tree_json
        change_policy: Callable[[SimpleNamespace, None], None] = _policy

        def inspect_then_release(*args: Any, **kwargs: Any) -> intake.IntakeAttempt:
            attempt = inspect(*args, **kwargs)
            assert attempt.report.status == "ready"
            assert attempt._validated.fixity_origin == "receive_readback"
            change_policy(bag, None)
            hits["policy"] += 1
            return attempt

        def hash_then_deny(*args: Any, **kwargs: Any) -> str:
            result: str = hash_tree(*args, **kwargs)
            records = json.loads(result)
            assert len(records) == 2
            assert {r["relpath"]: r["sha256_hex"] for r in records} == manifest
            assert all(r["size_bytes"] == len(bag.files[r["relpath"]]) for r in records)
            hits["native"] += 1
            nested.chmod(0)
            return result

        def observe_validation(*args: Any, **kwargs: Any) -> core.BagValidationResult:
            with monkeypatch.context() as patch:
                _observe_denials(patch, nested, denials)
                result = core.validate_bag(*args, **kwargs)
            validations.append(result)
            return result

        monkeypatch.setattr(intake_watch, "_inspect_once", inspect_then_release)
        monkeypatch.setattr(native, "hash_payload_tree_json", hash_then_deny)
        monkeypatch.setattr(intake, "validate_bag", observe_validation)

    try:
        events = intake_watch.process_landing_once(
            bag.landing,
            engine=bag.engine,
            settle_seconds=0,
            stable_polls=1,
            validation_attempts=1,
            cache_root=bag.cache,
            use_lock=False,
        )
    finally:
        if case == "f3":
            nested.chmod(mode)

    assert len(events) == 1
    event = events[0]
    markers = {
        name: json.loads(path.read_text())
        for name in ("verified", "quarantined", "discrepancy")
        if (path := bag.root / f"intake.{name}.json").exists()
    }
    with session_scope(bag.engine) as session:
        row = session.get(Intake, bag.intake_id)
        status = row.status if row else None
        origin = row.fixity_origin if row else None
        terminal = session.scalars(intent).one()
        items = [
            (i.as_received_path, i.logical_asset_hash.hex())
            for i in session.scalars(select(IngestItem))
        ]
        jobs = session.scalar(select(func.count()).select_from(Job))
    print(
        case,
        dict(hits),
        [str(exc) for exc in denials],
        event.payload(),
        markers,
        dict(
            status=status,
            origin=origin,
            intent=terminal,
            items=items,
            jobs=jobs,
            extra_present=extra.exists(),
            manifest=manifest,
        ),
    )

    if case == "clean":
        assert event.event == "intake-registered"
        assert status == event.status == "registered"
        assert origin == "receive_readback"
        assert terminal == "committed"
        assert len(items) == 2
        assert dict(items) == manifest
        assert set(markers) == {"verified"}
        assert markers["verified"]["status"] == "registered"
        assert markers["verified"]["intake_id"] == bag.intake_id
        return

    assert event.event == "intake-quarantined"
    assert event.status == status == terminal == "quarantined"
    assert event.reason == "bag-invalid"
    assert items == []
    assert jobs == 0
    assert set(markers) == {"quarantined"}
    marker = markers["quarantined"]
    assert marker["intake_id"] == event.intake_id == bag.intake_id
    assert marker["status"] == event.status
    assert marker["reason"] == event.reason
    assert marker["details"] == event.details
    if case == "f1":
        assert hits == {"entry": 2}
        assert extra.read_bytes() == b"added after commit"
        errors = ["cannot list data/imported: u57 entry"]
    else:
        assert hits == {"policy": 1, "native": 1}
        scan, lookup = denials
        assert scan.errno == lookup.errno == errno.EACCES
        assert Path(scan.filename) == nested
        assert Path(lookup.filename) == nested / "clip.mov"
        errors = [
            f"cannot list data/nested/clip.mov: {lookup.strerror}",
            f"cannot list data/nested: {scan.strerror}",
        ]
        (validation,) = validations
        assert validation.errors == errors
        assert len(validation.actual_records) == 2
        assert {r.relpath: r.sha256_hex for r in validation.actual_records} == manifest
        denied = next(r for r in validation.actual_records if r.relpath == "nested/clip.mov")
        assert denied.source_path == denied.destination_path == nested / "clip.mov"
        assert denied.size_bytes == len(bag.files[denied.relpath])
        assert denied.st_dev is None
        assert denied.st_ino is None
    assert event.details == {"errors": errors}


@pytest.fixture
def watch_engine(tmp_path: Path) -> Iterator[Engine]:
    engine = make_engine(f"sqlite:///{tmp_path / 'watch.db'}")
    try:
        create_all(engine)
        seed_policy_rows(engine, "default")
        yield engine
    finally:
        engine.dispose()


@pytest.mark.parametrize("missing_sibling", [False, True], ids=["file-denied", "sibling-missing"])
def test_manifest_file_type_denial(
    tmp_path: Path, watch_engine: Engine, monkeypatch: pytest.MonkeyPatch, missing_sibling: bool
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"clip")
    (source / "sibling.mov").write_bytes(b"sibling")
    landing = tmp_path / "landing"
    bag = core.receive_source(source, landing=landing, source_kind="card", operator="op")
    assert core.validate_bag(bag.intake_dir).valid
    data = bag.intake_dir / "data"
    if missing_sibling:
        (data / "sibling.mov").unlink()
    hits: Counter[str] = Counter()

    def validate_with_denial(*args: Any, **kwargs: Any) -> core.BagValidationResult:
        with monkeypatch.context() as patch:
            _deny_entry(patch, data / "clip.mov", hits)
            return core.validate_bag(*args, **kwargs)

    monkeypatch.setattr(intake, "validate_bag", validate_with_denial)
    (event,) = intake_watch.process_landing_once(
        landing,
        engine=watch_engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )
    with session_scope(watch_engine) as session:
        row = session.get(Intake, bag.intake_id)
        status = row.status if row else None
        items = session.scalar(select(func.count()).select_from(IngestItem))
        jobs = session.scalar(select(func.count()).select_from(Job))
    marker = bag.intake_dir / "intake.quarantined.json"
    quarantine = json.loads(marker.read_text()) if marker.exists() else None
    print(dict(hits), event.payload(), quarantine, status, items, jobs)
    assert hits == {"entry": 1}
    assert (data / "clip.mov").read_bytes() == b"clip"
    assert items == jobs == 0
    assert not (bag.intake_dir / "intake.verified.json").exists()
    assert event.details is not None
    assert "cannot list data/clip.mov: u57 entry" in event.details["errors"]
    if missing_sibling:
        assert event.reason == "bag-incomplete"
        assert "sibling.mov" in event.details["missing"]
        assert status is None
        assert quarantine is None
    else:
        assert event.reason == "bag-invalid"
        assert event.event == "intake-quarantined"
        assert event.status == status == "quarantined"
        assert event.details.get("missing", []) == []
        assert quarantine is not None
        assert quarantine["details"] == event.details
