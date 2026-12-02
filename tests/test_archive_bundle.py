"""Tests for archive bundle catalog helpers."""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine, event, inspect, select
from sqlalchemy.orm import Session

from sutradhara.archive_bundle import (
    UnknownBundlePool,
    add_bundle_member,
    enqueue_artifact,
    get_or_create_open_bundle,
    record_asset_locator,
    record_blob_root,
    record_exclusion,
)
from sutradhara.catalog.copies import add_bundle_copy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetLocator,
    Backend,
    BlobRoot,
    BundleMember,
    ExclusionRecord,
    LogicalAsset,
    Pool,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier, CopySource
from sutradhara.sealing.port import Representation


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _hash(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def test_bundle_helpers_record_members_locators_roots_and_exclusions(
    engine: Engine,
) -> None:
    asset_hash = _hash(b"member")
    file_hash = _hash(b"file")

    with session_scope(engine) as s:
        policy = ArtifactClassPolicyRecord(
            artifactclass="o-archive",
            ruleset="rem-object.o.v1",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=3600,
            restore_preference=["archive-pool"],
        )
        backend = Backend(
            name="rem",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        s.add(backend)
        s.flush()
        s.add(
            Pool(
                id="archive-pool",
                backend_id=backend.id,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        s.add(ArtifactClassPool(artifactclass="o-archive", pool_id="archive-pool", active=True))
        s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=6))
        s.add(policy)
        s.flush()

        bundle, created = get_or_create_open_bundle(
            s,
            artifactclass="o-archive",
            policy=policy,
            bundle_id="bundle-test",
        )
        same_bundle, second_created = get_or_create_open_bundle(
            s,
            artifactclass="o-archive",
            policy=policy,
        )
        member, member_created = add_bundle_member(
            s,
            bundle=bundle,
            artifactclass="o-archive",
            logical_asset_hash=asset_hash,
            member_path="member.bin",
            size_bytes=6,
            file_sha256=file_hash,
        )
        copy, copy_created = add_bundle_copy(
            s,
            bundle_id=bundle.id,
            backend_id=backend.id,
            pool_id="archive-pool",
            native_locator={"pool_id": "archive-pool", "object_id": "bundle-test"},
            integrity_hash=_hash(b"stored-bundle"),
            source=CopySource.INGEST,
            storage_metadata={"representation": Representation.REM_OBJECT_V1.value},
        )
        locator = record_asset_locator(
            s,
            logical_asset_hash=asset_hash,
            pool_id="archive-pool",
            native_locator={
                "pool_id": "archive-pool",
                "object_id": "bundle-test",
                "member_path": "member.bin",
            },
            representation=Representation.REM_OBJECT_V1.value,
            copy_id=copy.id,
            bundle_id=bundle.id,
        )
        root = record_blob_root(
            s,
            bundle_id=bundle.id,
            copy_id=copy.id,
            pool_id="archive-pool",
            root_path="member.bin",
            native_locator={"tree": "sha256-tree-v1"},
        )
        exclusion = record_exclusion(
            s,
            artifactclass="o-archive",
            reason="unsupported-entry",
            path="skip.tmp",
            detail={"kind": "socket"},
        )

        assert created is True
        assert second_created is False
        assert same_bundle.id == "bundle-test"
        assert member_created is True
        assert copy_created is True
        assert member.bundle_id == "bundle-test"
        assert bundle.total_bytes == 6
        assert locator.bundle_id == "bundle-test"
        assert root.root_path == "member.bin"
        assert exclusion.reason == "unsupported-entry"

        assert len(list(s.scalars(select(BundleMember)))) == 1
        assert len(list(s.scalars(select(AssetLocator)))) == 1
        assert len(list(s.scalars(select(BlobRoot)))) == 1
        assert len(list(s.scalars(select(ExclusionRecord)))) == 1


def test_record_asset_locator_rejects_unknown_pool(engine: Engine) -> None:
    asset_hash = _hash(b"member")
    with session_scope(engine) as s:
        s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=6))
        s.flush()
        with pytest.raises(UnknownBundlePool, match="no Pool"):
            record_asset_locator(
                s,
                logical_asset_hash=asset_hash,
                pool_id="missing",
                native_locator={},
                representation=Representation.RAW_BYTES.value,
                copy_id=0,
                bundle_id="bundle-missing",
            )


def test_enqueue_artifact_escapes_default_member_path_from_raw_filename(
    engine: Engine,
    tmp_path: Path,
) -> None:
    raw_name = b"legacy-\xff\\name.bin"
    raw_path = os.fsencode(tmp_path) + b"/" + raw_name
    fd = os.open(raw_path, os.O_CREAT | os.O_WRONLY, 0o644)
    try:
        os.write(fd, b"payload")
    finally:
        os.close(fd)
    source = Path(os.fsdecode(raw_path))
    asset_hash = _hash(b"payload")

    with session_scope(engine) as s:
        policy = ArtifactClassPolicyRecord(
            artifactclass="o-archive",
            ruleset="rem-object.o.v1",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=3600,
            restore_preference=[],
        )
        backend = Backend(
            name="rem",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        s.add(backend)
        s.flush()
        s.add(
            Pool(
                id="archive-pool",
                backend_id=backend.id,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        s.add(ArtifactClassPool(artifactclass="o-archive", pool_id="archive-pool", active=True))
        s.add_all([policy, LogicalAsset(content_sha256=asset_hash, size_bytes=7)])
        s.flush()

        _, member, _ = enqueue_artifact(
            s,
            artifactclass="o-archive",
            policy=policy,
            logical_asset_hash=asset_hash,
            source_path=source,
            bundle_id="bundle-escape",
        )

        assert member.member_path == r"legacy-\xff\\name.bin"


def _add_enqueue_policy(session: Session) -> ArtifactClassPolicyRecord:
    """Set up an archive class whose accumulator stays open throughout these tests."""
    policy = ArtifactClassPolicyRecord(
        artifactclass="o-archive",
        ruleset="rem-object.o.v1",
        expect="messy",
        target_bytes=10**9,
        max_age_seconds=3600,
        restore_preference=[],
    )
    backend = Backend(
        name="rem",
        kind=BackendKind.REM_TAPE,
        tier=BackendTier.SELF_DESCRIBING,
    )
    session.add(backend)
    session.flush()
    session.add(
        Pool(
            id="archive-pool",
            backend_id=backend.id,
            representation=Representation.REM_OBJECT_V1.value,
        )
    )
    session.add(ArtifactClassPool(artifactclass="o-archive", pool_id="archive-pool", active=True))
    session.add(policy)
    session.flush()
    return policy


def test_open_bundle_lookup_leaves_its_collections_unloaded(engine: Engine, tmp_path: Path) -> None:
    """The production lookup defers collections and still reads members on access."""
    with session_scope(engine) as s:
        policy = _add_enqueue_policy(s)
        for i in range(5):
            data = f"member-{i}".encode()
            source = tmp_path / f"member-{i}.bin"
            source.write_bytes(data)
            asset_hash = _hash(data)
            s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=len(data)))
            s.flush()
            enqueue_artifact(
                s,
                artifactclass="o-archive",
                policy=policy,
                logical_asset_hash=asset_hash,
                source_path=source,
            )

    with session_scope(engine) as s:
        policy = s.get(ArtifactClassPolicyRecord, "o-archive")
        assert policy is not None
        bundle, created = get_or_create_open_bundle(s, artifactclass="o-archive", policy=policy)

        assert created is False
        assert {"members", "locators", "copies", "review_decisions"} <= inspect(bundle).unloaded
        assert len(bundle.members) == 5


def test_append_cost_does_not_grow_with_the_open_batch(engine: Engine, tmp_path: Path) -> None:
    """Appends avoid selectin member loads as the open accumulator grows."""
    statements: list[str] = []
    statements_by_append: dict[int, list[str]] = {}

    def record_statement(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        statements.append(statement)

    with session_scope(engine) as s:
        policy = _add_enqueue_policy(s)
        for i in range(121):
            data = f"member-{i}".encode()
            source = tmp_path / f"member-{i}.bin"
            source.write_bytes(data)
            asset_hash = _hash(data)
            s.add(LogicalAsset(content_sha256=asset_hash, size_bytes=len(data)))
            s.flush()
            sampled = i + 1 in (21, 121)
            if sampled:
                statements.clear()
                event.listen(engine, "before_cursor_execute", record_statement)
            try:
                enqueue_artifact(
                    s,
                    artifactclass="o-archive",
                    policy=policy,
                    logical_asset_hash=asset_hash,
                    source_path=source,
                )
            finally:
                if sampled:
                    event.remove(engine, "before_cursor_execute", record_statement)
            if sampled:
                statements_by_append[i + 1] = list(statements)

        bundle, _ = get_or_create_open_bundle(s, artifactclass="o-archive", policy=policy)
        assert bundle.member_count == 121

    counts = {append: len(sql) for append, sql in statements_by_append.items()}
    assert counts[21] == counts[121]
    member_loads = [
        statement
        for statement in statements_by_append[121]
        if re.search(r"FROM bundle_member\b.*bundle_member\.bundle_id IN", statement, re.S)
    ]
    assert not member_loads, f"{counts=}, selectin member loads: {len(member_loads)}"


@pytest.mark.parametrize("paired", [False, True])
def test_sw_s1_member_count_closes_and_selects_batches(engine, tmp_path, monkeypatch, paired):
    """T5: count closes paired accumulators and makes all batches due at all three readers."""
    from sutradhara import archive_bundle, archive_sweeper
    from sutradhara.catalog.models import ArtifactClassPolicyRecord
    from tests.test_archive_flush_map import _enqueue, _install_class

    monkeypatch.setattr(archive_bundle, "BUNDLE_MEMBER_LIMIT", 3, raising=False)
    monkeypatch.setattr(archive_sweeper, "BUNDLE_MEMBER_LIMIT", 3, raising=False)
    with session_scope(engine) as session:
        _install_class(
            session, "counted", pools=(("count-pool", Representation.REM_OBJECT_V1.value),)
        )
        policy = session.get(ArtifactClassPolicyRecord, "counted")
        if paired:
            policy.handover_team_root = str(tmp_path / "handover")
            policy.handover_name_rule = "label-or-id"
        policy.max_age_seconds = 86400
        session.flush()
        batches = []
        for index in range(4):
            source = tmp_path / f"member-{index}"
            source.write_bytes(bytes([index]))
            batches.append(
                _enqueue(session, artifactclass="counted", source=source, member_path=source.name)
            )
        first = batches[0]
        assert all(batch.id == first.id for batch in batches[:3])
        assert first.total_bytes < first.target_bytes
        if paired:
            assert first.member_count == 3, "paired batch must close at the count"
            assert first.archive_id is not None, "count must mark the paired accumulator"
            assert batches[3].id != first.id
            source = tmp_path / "fifth"
            source.write_bytes(b"fifth")
            fifth = _enqueue(
                session, artifactclass="counted", source=source, member_path=source.name
            )
            assert fifth.id == batches[3].id
            assert fifth.member_count == 2
        else:
            assert first.member_count == 4
            assert batches[3].id == first.id
            assert first.archive_id is None
        now = first.opened_at
        session.flush()
        assert archive_bundle.bundle_due(first, now=now), "bundle_due must include count"
        assert first.id in {b.id for b in archive_sweeper.due_bundles(session, now=now)}, (
            "due_bundles must include count"
        )
        assert first.id in archive_sweeper.due_selection(session, None, now=now), (
            "due_selection must include count"
        )
        if paired:
            source = tmp_path / "new-sixth"
            source.write_bytes(b"sixth")
            digest = _hash(source.read_bytes())
            session.add(LogicalAsset(content_sha256=digest, size_bytes=source.stat().st_size))
            session.flush()
            with pytest.raises(archive_bundle.BundleStateError, match="already marked"):
                archive_bundle._append(
                    session,
                    bundle=first,
                    artifactclass="counted",
                    logical_asset_hash=digest,
                    member_path=source.name,
                    source_path=str(source),
                    size_bytes=source.stat().st_size,
                    file_sha256=digest,
                    source=source,
                    metadata={},
                )
