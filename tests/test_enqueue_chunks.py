"""Held enqueue chunk boundaries, durable prefixes and fresh catalogue proofs."""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from collections import Counter

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue as enqueue
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    Bundle,
    BundleMember,
    IngestItem,
    Intake,
    LogicalAsset,
)
from sutradhara.occurrence import occurrence_coverage_holds
from tests.test_archive_enqueue import (
    _C2_TAG_FILES,
    _c2_cli_catalog,
    _c2_register_bag,
    _install_class,
)


def _bounds(monkeypatch, *, members=3, seconds=10000):
    monkeypatch.setattr(enqueue, "_CHUNK_MEMBERS", members, raising=False)
    monkeypatch.setattr(enqueue, "_CHUNK_SECONDS", seconds, raising=False)


def _catalog(root, monkeypatch, *, count=10, target=1 << 30):
    root.mkdir(exist_ok=True)
    engine = _c2_cli_catalog(root, monkeypatch, target=target)
    _c2_register_bag(
        engine, root / "delivery", {f"{i:05d}.bin": f"{i:032d}".encode() for i in range(count)}
    )
    return engine


def _originals(engine, identifier="delivery"):
    with Session(engine) as session:
        return {
            row.id: row.as_received_path
            for row in session.scalars(select(IngestItem).where(IngestItem.intake_id == identifier))
        }


def _members(engine, identifier="delivery"):
    originals = _originals(engine, identifier)
    with Session(engine) as session:
        return [
            (
                row.id,
                row.bundle_id,
                row.member_path,
                (row.source_metadata or {}).get("ingest_item_id"),
            )
            for row in session.scalars(
                select(BundleMember)
                .join(Bundle)
                .where(Bundle.status != "void", BundleMember.artifactclass == "photos")
            )
            if (row.source_metadata or {}).get("ingest_item_id") in originals
        ]


def _complete(engine, count=10):
    rows = _members(engine)
    assert len(rows) == count
    assert Counter(row[3] for row in rows) == Counter(_originals(engine).keys())
    with Session(engine) as session:
        groups = []
        for bundle in session.scalars(select(Bundle)):
            members = list(
                session.scalars(select(BundleMember).where(BundleMember.bundle_id == bundle.id))
            )
            assert bundle.member_count == len(members)
            assert bundle.total_bytes == sum(row.size_bytes for row in members)
            groups.append(
                (sorted(row.member_path for row in members), bundle.archive_id is not None)
            )
        return sorted(groups)


def _tags(engine, root):
    expected = {
        f"delivery/{name}": hashlib.sha256((root / "delivery" / name).read_bytes()).digest()
        for name in _C2_TAG_FILES
    }
    holders = {row[1] for row in _members(engine)}
    with Session(engine) as session:
        for bundle_id in holders:
            if session.get(Bundle, bundle_id).status != "open":
                continue
            members = dict(
                session.execute(
                    select(BundleMember.member_path, BundleMember.file_sha256).where(
                        BundleMember.bundle_id == bundle_id
                    )
                ).all()
            )
            assert expected.items() <= members.items(), "every visible holder must have all tags"


def _hook(session, monkeypatch, callback):
    real_commit = session.commit
    calls = []

    def commit():
        real_commit()
        calls.append(len(calls) + 1)
        callback(calls[-1])

    monkeypatch.setattr(session, "commit", commit)
    return calls


@pytest.mark.parametrize(("timed", "expected"), [(False, 4), (True, 10)])
def test_t1_writers_get_in(tmp_path, monkeypatch, timed, expected):
    _bounds(monkeypatch, members=10000 if timed else 3, seconds=0 if timed else 10000)
    engine = _catalog(tmp_path, monkeypatch)
    try:
        with sqlite3.connect(engine.url.database) as writer:
            writer.execute("CREATE TABLE chunk_writer (chunk INTEGER PRIMARY KEY)")

        def write(chunk):
            with sqlite3.connect(engine.url.database, timeout=1) as writer:
                writer.execute("INSERT INTO chunk_writer VALUES (?)", (chunk,))

        with Session(engine) as session:
            calls = _hook(session, monkeypatch, write)
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert len(calls) == expected, "commit count must reflect bounded chunks"
        _complete(engine)
    finally:
        engine.dispose()


@pytest.mark.parametrize("crash_after", [1, 2])
def test_t2_crash_reentry(tmp_path, monkeypatch, crash_after):
    _bounds(monkeypatch)
    root = tmp_path / "crashed"
    engine = _catalog(root, monkeypatch, target=64)
    fired = []
    try:

        def crash(chunk):
            if chunk == crash_after:
                fired.append(chunk)
                assert len(_members(engine)) < 10, "outstanding work must remain at the crash"
                raise RuntimeError("crash after durable chunk")

        with Session(engine) as session:
            _hook(session, monkeypatch, crash)
            caught = None
            try:
                enqueue.enqueue_held_deliveries(session)
            except RuntimeError as exc:
                caught = exc
            assert fired, "outstanding work must reach the requested crash hook"
            assert str(caught) == "crash after durable chunk"
        prefix = _members(engine)
        with Session(engine) as session:
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert set(prefix) <= set(_members(engine))
        actual = _complete(engine)
        assert len(actual) >= 2
        _tags(engine, root)
        reference = _catalog(tmp_path / "reference", monkeypatch, target=64)
        try:
            with Session(reference) as session:
                assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
            assert actual == _complete(reference)
        finally:
            reference.dispose()
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("change", "check"),
    [
        ("retention_state", "(a)"),
        ("handover_team_root", "(a)"),
        ("manifest_path", "(a)"),
        ("manifest_digest", "(a)"),
        ("policy", "(b)"),
        ("logical_asset_hash", "(c)"),
        ("source_path", "(c)"),
        ("add_original", "(c)"),
    ],
)
def test_t4_recheck(tmp_path, monkeypatch, caplog, change, check):
    _bounds(monkeypatch)
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    engine = _catalog(tmp_path, monkeypatch)
    _c2_register_bag(engine, tmp_path / "z-next", {"next.bin": b"next"})
    restore = []
    try:

        def change_row(chunk):
            if chunk != 1:
                return
            with Session(engine) as writer:
                if change in {
                    "retention_state",
                    "handover_team_root",
                    "manifest_path",
                    "manifest_digest",
                }:
                    row = writer.get(Intake, "delivery")
                    old = getattr(row, change)
                    restore.append((Intake, "delivery", change, old))
                    setattr(
                        row,
                        change,
                        "released" if change == "retention_state" else str(old) + "-changed",
                    )
                elif change == "policy":
                    row = writer.get(ArtifactClassPolicyRecord, "photos")
                    restore.append(
                        (
                            ArtifactClassPolicyRecord,
                            "photos",
                            "max_age_seconds",
                            row.max_age_seconds,
                        )
                    )
                    row.max_age_seconds += 1
                else:
                    row = writer.scalar(
                        select(IngestItem)
                        .where(IngestItem.intake_id == "delivery")
                        .order_by(IngestItem.as_received_path.desc())
                    )
                    if change == "logical_asset_hash":
                        digest = hashlib.sha256(b"changed digest").digest()
                        writer.add(LogicalAsset(content_sha256=digest, size_bytes=32))
                        writer.flush()
                        restore.append((IngestItem, row.id, change, row.logical_asset_hash))
                        row.logical_asset_hash = digest
                    elif change == "source_path":
                        restore.append(
                            (IngestItem, row.id, "item_metadata", dict(row.item_metadata))
                        )
                        row.item_metadata = dict(row.item_metadata, source_path="changed-source")
                    else:
                        added = IngestItem(
                            intake_id="delivery",
                            artifactclass="photos",
                            logical_asset_hash=row.logical_asset_hash,
                            size_bytes=row.size_bytes,
                            as_received_path="added.bin",
                            virtual_path="added.bin",
                            item_metadata=dict(row.item_metadata),
                        )
                        writer.add(added)
                        writer.flush()
                        restore.append((IngestItem, added.id, None, None))
                writer.commit()

        with Session(engine) as session:
            _hook(session, monkeypatch, change_row)
            visited = enqueue.enqueue_held_deliveries(session)
        assert "delivery" not in visited, "changed delivery must not be visited"
        assert visited == ["z-next"]
        assert len(_members(engine)) == 3
        assert len(_members(engine, "z-next")) == 1
        assert any("delivery" in r.message and check in r.message for r in caplog.records)
        with Session(engine) as writer:
            for model, key, field, value in restore:
                row = writer.get(model, key)
                if field is None:
                    writer.delete(row)
                else:
                    setattr(row, field, value)
            writer.commit()
        with Session(engine) as session:
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        _complete(engine)
    finally:
        engine.dispose()


def test_t5_later_refusal(tmp_path, monkeypatch):
    _bounds(monkeypatch)
    engine = _catalog(tmp_path, monkeypatch, count=8)
    try:
        with Session(engine) as seed:
            policy = _install_class(seed, "other", ruleset="", target_bytes=1 << 30)
            policy.handover_team_root = "/team"
            policy.handover_name_rule = "label-or-id"
            source = tmp_path / "planted.bin"
            source.write_bytes(b"planted")
            enqueue.stage_and_enqueue_artifact(
                seed,
                artifactclass="other",
                policy=policy,
                source_path=source,
                staging_root=tmp_path / "stage",
                member_path="delivery/data/00004.bin",
            )
            seed.commit()
        with (
            Session(engine) as session,
            pytest.raises(
                enqueue.ArchiveEnqueueError, match=r"delivery.*co-resident original name collision"
            ),
        ):
            enqueue.enqueue_held_deliveries(session)
        assert {row[2] for row in _members(engine)} == {
            f"delivery/data/{i:05d}.bin" for i in range(3)
        }, "committed prefix must survive a later refusal"
        with Session(engine) as session:
            intake = session.get(Intake, "delivery")
            assert (intake.status, intake.retention_state) == ("registered", "held")
            assert occurrence_coverage_holds(session, intake)
    finally:
        engine.dispose()


@pytest.mark.parametrize("mark_by_count", [False, True])
def test_t3_tags_at_every_commit(tmp_path, monkeypatch, mark_by_count):
    from sutradhara import archive_bundle

    _bounds(monkeypatch)
    if mark_by_count:
        monkeypatch.setattr(archive_bundle, "BUNDLE_MEMBER_LIMIT", 3)
    engine = _catalog(tmp_path, monkeypatch, target=(1 << 30) if mark_by_count else 64)
    marked = []
    try:

        def inspect(chunk):
            _tags(engine, tmp_path)
            with Session(engine) as reader:
                marked.append(any(b.archive_id is not None for b in reader.scalars(select(Bundle))))

        with Session(engine) as session:
            _hook(session, monkeypatch, inspect)
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        _tags(engine, tmp_path)
        assert marked
        assert all(marked)
        assert len(_complete(engine)) >= 2
    finally:
        engine.dispose()


@pytest.mark.parametrize("direct_intake", [False, True])
def test_t6_direct_callers(tmp_path, monkeypatch, direct_intake):
    from sutradhara import delivery_bag

    _bounds(monkeypatch, members=1, seconds=0)
    engine = _catalog(tmp_path, monkeypatch)
    tags = []
    real_tags = delivery_bag._append_delivery_tags

    def append(session, intake):
        tags.append(intake.intake_id)
        return real_tags(session, intake)

    monkeypatch.setattr(delivery_bag, "_append_delivery_tags", append)
    try:
        with Session(engine) as session:
            calls = _hook(session, monkeypatch, lambda _: None)
            if direct_intake:
                enqueue.enqueue_intake_batch(session, intake_id="delivery")
            else:
                items = list(
                    session.scalars(select(IngestItem).order_by(IngestItem.as_received_path))
                )
                enqueue.scan_enqueue_batch(
                    session,
                    artifactclass="photos",
                    policy=session.get(ArtifactClassPolicyRecord, "photos"),
                    scan_root=tmp_path / "delivery" / "data",
                    staging_root=tmp_path / "stage",
                    items=[
                        enqueue.EnqueueItem(
                            logical_asset_hash=row.logical_asset_hash,
                            source_path=tmp_path / "delivery" / "data" / row.as_received_path,
                            member_path=row.as_received_path,
                        )
                        for row in items
                    ],
                )
            assert calls == []
            assert tags == (["delivery"] if direct_intake else [])
    finally:
        engine.dispose()


@pytest.mark.parametrize("rollover", [False, True])
def test_t7_other_writer_fills_tail(tmp_path, monkeypatch, rollover):
    from sutradhara import archive_bundle

    _bounds(monkeypatch)
    if rollover:
        monkeypatch.setattr(archive_bundle, "BUNDLE_MEMBER_LIMIT", 9)
    engine = _catalog(tmp_path, monkeypatch)
    actual_stage = enqueue.stage_and_enqueue_artifact
    held_calls, writer_calls, written = [], [], []
    held_session = None

    def stage(session, **kwargs):
        (held_calls if session is held_session else writer_calls).append(kwargs["member_path"])
        return actual_stage(session, **kwargs)

    monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", stage)
    try:

        def fill(chunk):
            if chunk != 1:
                return
            before = _members(engine)
            with Session(engine) as writer:
                result = enqueue.enqueue_intake_batch(writer, intake_id="delivery")
                written.extend(member for batch in result for member in batch.enqueued)
                writer.commit()
            inserted = [row for row in _members(engine) if row not in before]
            assert len(inserted) == 7, "direct writer must insert the actual outstanding tail"
            assert {row[2] for row in inserted} == {member.member_path for member in written}
            if rollover:
                assert {row[1] for row in inserted} - {row[1] for row in before}

        with Session(engine) as session:
            held_session = session
            _hook(session, monkeypatch, fill)
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert len(held_calls) == 3
        assert len(writer_calls) == 7
        assert set(held_calls).isdisjoint(writer_calls)
        _complete(engine)
        _tags(engine, tmp_path)
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("at_call", "exception"),
    [
        (1, enqueue.ArchiveEnqueueError),
        (2, enqueue.ArchiveEnqueueError),
        (2, enqueue.MemberNamingError),
        (2, OSError),
    ],
)
def test_tag_failure_preserves_only_prior_chunks(tmp_path, monkeypatch, at_call, exception):
    from sutradhara import delivery_bag

    _bounds(monkeypatch)
    engine = _catalog(tmp_path, monkeypatch)
    real_tags = delivery_bag._append_delivery_tags
    calls = []

    def fail(session, intake):
        calls.append(intake.intake_id)
        if len(calls) == at_call:
            raise exception("tag failure")
        real_tags(session, intake)

    monkeypatch.setattr(delivery_bag, "_append_delivery_tags", fail)
    expected = OSError if exception is OSError else enqueue.ArchiveEnqueueError
    try:
        with Session(engine) as session, pytest.raises(expected, match="tag failure"):
            enqueue.enqueue_held_deliveries(session)
        assert len(_members(engine)) == 3 * (at_call - 1)
        _tags(engine, tmp_path)
        monkeypatch.setattr(delivery_bag, "_append_delivery_tags", real_tags)
        with Session(engine) as session:
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        _complete(engine)
    finally:
        engine.dispose()


def test_cross_class_count_and_fresh_later_class_occupants(tmp_path, monkeypatch):
    _bounds(monkeypatch)
    engine = _catalog(tmp_path, monkeypatch, count=8)
    try:
        with Session(engine) as seed:
            policy = _install_class(seed, "z-other", ruleset="", target_bytes=1 << 30)
            policy.handover_team_root = "/team"
            policy.handover_name_rule = "label-or-id"
            for row in seed.scalars(
                select(IngestItem).order_by(IngestItem.as_received_path).offset(2)
            ):
                row.artifactclass = "z-other"
            seed.commit()
        staged, scans, counts = [], [], []
        real_stage = enqueue.stage_and_enqueue_artifact
        real_scan = enqueue.run_rem_archive_scan
        held_session = None

        def stage(session, **kwargs):
            if session is held_session:
                staged.append((kwargs["artifactclass"], kwargs["member_path"]))
            return real_stage(session, **kwargs)

        def scan(**kwargs):
            scans.append(kwargs)
            return real_scan(**kwargs)

        def fill(chunk):
            counts.append(len(staged))
            if chunk == 1:
                with Session(engine) as writer:
                    result = enqueue.enqueue_intake_batch(writer, intake_id="delivery")
                    assert sum(len(batch.enqueued) for batch in result) == 5
                    writer.commit()

        monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", stage)
        monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
        with Session(engine) as session:
            held_session = session
            _hook(session, monkeypatch, fill)
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert counts == [3, 3]
        assert [artifactclass for artifactclass, _ in staged] == ["photos", "photos", "z-other"]
        assert len(scans) == 3  # held's two classes, direct writer's remaining class
        with Session(engine) as session:
            originals = {row.id for row in session.scalars(select(IngestItem))}
            ids = [
                (row.source_metadata or {}).get("ingest_item_id")
                for row in session.scalars(select(BundleMember))
            ]
            assert Counter(item_id for item_id in ids if item_id in originals) == Counter(originals)
        _tags(engine, tmp_path)
    finally:
        engine.dispose()


@pytest.mark.parametrize("table", ["policy_json", "pool", "class_pool", "new_policy"])
def test_configuration_snapshot_covers_all_tables(tmp_path, monkeypatch, caplog, table):
    from sutradhara.catalog.models import ArtifactClassPool, Pool

    _bounds(monkeypatch)
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    engine = _catalog(tmp_path, monkeypatch)
    try:

        def change(chunk):
            if chunk != 1:
                return
            with Session(engine) as writer:
                if table == "policy_json":
                    writer.get(ArtifactClassPolicyRecord, "photos").hdcache_config = {
                        "test": {"nested": [1]}
                    }
                elif table == "pool":
                    writer.get(Pool, "shared-pool").min_object_bytes = 123
                elif table == "class_pool":
                    writer.scalar(select(ArtifactClassPool)).active = False
                else:
                    _install_class(writer, "new", ruleset="")
                writer.commit()

        with Session(engine) as session:
            _hook(session, monkeypatch, change)
            assert enqueue.enqueue_held_deliveries(session) == []
            assert not session.connection().connection.driver_connection.in_transaction
            assert not any("sutradhara.held_enqueue" in key for key in session.info)
        assert len(_members(engine)) == 3
        assert "check=(b) configuration" in caplog.text
    finally:
        engine.dispose()
