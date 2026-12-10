"""Opt-in, reproducible held-route profile and lock-span file-open audit.

Run with SUTRA_ENQ_PROFILE=1 and pytest -q -s. Registration happens before
instrumentation. Exclusive buckets pause their parent while children run;
SQL buckets time cursor execution, leaving fetch/ORM costs in member work.
The scan is the fixture's _ScanBoundary, never a payload-reading substitute.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter, defaultdict
from contextlib import contextmanager
from functools import wraps
from pathlib import Path
from time import perf_counter

import pytest
from sqlalchemy import event, select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue as enqueue
from sutradhara import delivery_bag
from sutradhara.artifactclass_policy import staging_policy_from_json
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Bundle, BundleMember, IngestItem
from tests.test_archive_enqueue import _C2_TAG_FILES, _c2_cli_catalog, _c2_register_bag

pytestmark = pytest.mark.skipif(
    os.environ.get("SUTRA_ENQ_PROFILE") != "1", reason="set SUTRA_ENQ_PROFILE=1"
)


def _query_kind(statement):
    sql = " ".join(statement.lower().split())
    if (
        sql.startswith("select distinct artifactclass_policy.handover_team_root,")
        and "artifactclass_policy.handover_name_rule" in sql
        and "from bundle_member join bundle" in sql
        and "bundle.bundle_group =" in sql
        and "bundle.status =" in sql
    ):
        return "group_policy"
    if (
        sql.startswith("select bundle_member.")
        and "from bundle_member join bundle" in sql
        and "bundle.status !=" in sql
        and "bundle_member.artifactclass =" in sql
        and "bundle_member.member_path =" in sql
    ):
        return "occupant"
    return None


class _HoldProfile:
    """Instrument only the measured session, from its first UPDATE to commit return."""

    def __init__(self, root):
        self.root = root
        self.current = None
        self.records = []
        self.stack = []
        self.last = perf_counter()
        self.member_depth = 0
        self.query = None
        self.enabled = False
        self.scans = []

    def tick(self):
        now = perf_counter()
        if self.current is not None:
            self.current["seconds"][self.stack[-1] if self.stack else "unattributed"] += (
                now - self.last
            )
        self.last = now

    @contextmanager
    def phase(self, name):
        self.tick()
        self.stack.append(name)
        try:
            yield
        finally:
            self.tick()
            self.stack.pop()

    def wrap(self, fn, name):
        @wraps(fn)
        def timed(*args, **kwargs):
            started = perf_counter()
            locked = self.current is not None
            if name == "member_residual":
                self.member_depth += 1
            try:
                with self.phase(name):
                    return fn(*args, **kwargs)
            finally:
                if name == "member_residual":
                    self.member_depth -= 1
                if name == "scan":
                    self.scans.append({"locked": locked, "seconds": perf_counter() - started})

        return timed

    def audit(self, name, args):
        if not self.enabled or self.current is None or name != "open":
            return
        raw = args[0]
        if isinstance(raw, (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(raw)).absolute()
            relative = path.relative_to(self.root) if path.is_relative_to(self.root) else path
            kind = (
                "payload"
                if "data" in relative.parts
                else "BagIt tag file"
                if path.name in _C2_TAG_FILES
                else "other"
            )
            display = str(relative)
        else:
            kind, display = "other", f"fd:{raw}"
        self.current["opens"].append({"path": display, "kind": kind, "mode": args[1]})

    def before(self, _conn, _cursor, statement, parameters, _context, _many):
        if (
            statement.startswith("UPDATE intake SET intake_id=intake.intake_id")
            and self.current is None
        ):
            self.current = {
                "intake_id": parameters[0],
                "started": perf_counter(),
                "seconds": defaultdict(float),
                "queries": Counter(),
                "opens": [],
            }
            self.last = self.current["started"]
        self.query = _query_kind(statement) if self.member_depth else None
        if self.current is not None and self.query:
            self.tick()
            self.stack.append(self.query)
            self.current["queries"][self.query] += 1

    def after(self, *_args):
        if self.current is not None and self.query:
            self.tick()
            self.stack.pop()
        self.query = None

    def install(self, monkeypatch, engine, session):
        self.enabled = True
        sys.addaudithook(self.audit)
        event.listen(engine, "before_cursor_execute", self.before)
        event.listen(engine, "after_cursor_execute", self.after)
        for name, bucket in (
            ("run_rem_archive_scan", "scan"),
            ("_scan_rule_paths", "scan_rule_paths"),
            ("_missing_originals", "missing_originals"),
            ("_record_verdict_clusters", "verdict_clusters"),
            ("stage_and_enqueue_artifact", "member_residual"),
        ):
            monkeypatch.setattr(enqueue, name, self.wrap(getattr(enqueue, name), bucket))
        monkeypatch.setattr(
            delivery_bag,
            "_append_delivery_tags",
            self.wrap(delivery_bag._append_delivery_tags, "tags"),
        )
        actual_commit = session.commit

        def commit():
            with self.phase("commit"):
                actual_commit()
            if self.current is not None:
                self.tick()
                self.current["hold_seconds"] = perf_counter() - self.current.pop("started")
                self.records.append(self.current)
                self.current = None

        monkeypatch.setattr(session, "commit", commit)

    def uninstall(self, engine):
        self.enabled = False
        event.remove(engine, "before_cursor_execute", self.before)
        event.remove(engine, "after_cursor_execute", self.after)


def _snapshot(engine):
    """Normalize random bundle IDs by sorted membership, preserving rollover."""
    with Session(engine) as session:
        groups = []
        for bundle in session.scalars(select(Bundle)):
            names = sorted(
                session.scalars(
                    select(BundleMember.member_path).where(BundleMember.bundle_id == bundle.id)
                )
            )
            groups.append({"names": names, "marked": bundle.archive_id is not None})
        return sorted(groups, key=lambda group: group["names"])


def _profile(tmp_path, monkeypatch, *, count, sizes, label):
    tmp_path.mkdir()
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=1 << 30)
    identifiers = []
    for delivery, size in enumerate(sizes):
        identifier = f"delivery-{delivery}"
        identifiers.append(identifier)
        # Unique both within and between deliveries; no repeated asset lookup inflation.
        files = {
            f"{i:05d}.bin": f"{delivery}:{i:08d}".encode().ljust(size, b"x") for i in range(count)
        }
        _c2_register_bag(engine, tmp_path / identifier, files)
    with Session(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        staging = staging_policy_from_json(policy.staging_config)
        policy_record = {
            "appledouble": staging.appledouble.action,
            "compression": staging.compression.codec,
        }
        classes = {
            identifier: sorted(
                set(
                    session.scalars(
                        select(IngestItem.artifactclass).where(IngestItem.intake_id == identifier)
                    )
                )
            )
            for identifier in identifiers
        }
    profile = _HoldProfile(tmp_path)
    try:
        with monkeypatch.context() as patches, Session(engine) as session:
            profile.install(patches, engine, session)
            try:
                assert enqueue.enqueue_held_deliveries(session) == identifiers
            finally:
                profile.uninstall(engine)
        result = {
            "label": label,
            "files_per_delivery": count,
            "bytes_per_file": sizes,
            "distinct_digests_per_delivery": count,
            "scan_implementation": "tests.test_archive_enqueue._ScanBoundary",
            "policy": policy_record,
            "classes": classes,
            "holds": profile.records,
            "longest": max(record["hold_seconds"] for record in profile.records),
            "scans": profile.scans,
        }
        if count <= 3:
            result["snapshot"] = _snapshot(engine)
        print("ENQ_PROFILE " + json.dumps(result, sort_keys=True), flush=True)
        assert len(profile.records) == len(sizes)
        assert all(
            opened["kind"] != "payload" for record in profile.records for opened in record["opens"]
        )
        return result
    finally:
        engine.dispose()


def test_base_query_inputs(tmp_path, monkeypatch):
    """Record T3's base counts and normalized outcome without building D2/D3's test."""
    _profile(tmp_path / "small", monkeypatch, count=3, sizes=[1024], label="query-inputs")


def test_two_large_deliveries(tmp_path, monkeypatch):
    _profile(tmp_path / "large", monkeypatch, count=15_008, sizes=[1024, 1024], label="two-large")


def test_payload_size_pair(tmp_path, monkeypatch):
    results = [
        _profile(
            tmp_path / f"size-{size}", monkeypatch, count=2000, sizes=[size], label=f"size-{size}"
        )
        for size in (1024, 102400)
    ]
    holds = [result["longest"] for result in results]
    assert max(holds) - min(holds) <= max(1.0, min(holds) * 0.2), holds
