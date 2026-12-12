"""The prescribed refreshed re-gate window at 2,000 and 200,000 originals.

The seed is LEGACY_UNKNOWN: this measures the mandated selector call, not
N1's separately owned per-item KNOWN_DURABLE recheck or real daemon latency.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, event, update
from sqlalchemy.orm import Session

from sutradhara import handover_fs, retention
from sutradhara.backend.port import WitnessResult
from sutradhara.catalog.models import (
    ArtifactClassPool,
    AssetLocator,
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    VerifyReceipt,
)
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.catalog.types import (
    BackendKind,
    BackendTier,
    MediaKind,
    implementation_family_for_kind,
)
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers import profiles
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, FactSpec
from sutradhara.occurrence import obligated_member_name
from tests.bundle_group_helpers import bundle_kwargs
from tests.test_handover_gate import DAY, START
from tests.test_retention import _DeleteBackend


def _seed(path: Path, count: int) -> tuple[str, Path]:
    root = path / "landing" / "scale"
    (root / "data").mkdir(parents=True)
    manifest = root / "manifest-sha256.txt"
    digest = hashlib.sha256()
    with manifest.open("wb") as output:
        for i in range(count):
            suffix = "mov" if i % 3 == 0 else "txt"
            line = f"{(i + 1).to_bytes(32).hex()}  data/{i}.{suffix}\n".encode()
            output.write(line)
            digest.update(line)
    (root / "intake.json").write_text(json.dumps({"intake_id": "scale"}))
    url = f"sqlite:///{path / 'scale.db'}"
    engine = make_engine(url)
    create_all(engine)
    # Reproduce the adverse index order of the migration-built catalogue,
    # regardless of create_all's process-dependent index creation order.
    with engine.begin() as conn:
        for table, index_name in (
            (BundleMember.__table__, "ix_bundle_member_artifactclass"),
            (AssetLocator.__table__, "ix_asset_locator_pool_id"),
        ):
            index = next(index for index in table.indexes if index.name == index_name)
            index.drop(conn)
            index.create(conn)
            indexes = conn.exec_driver_sql(f"PRAGMA index_list('{table.name}')").all()
            assert indexes[0][1] == index_name, indexes
    now = dt.datetime.now(dt.UTC)
    per_bundle = count // 100
    with engine.begin() as conn:
        conn.execute(
            Backend.__table__.insert(),
            [
                {
                    "id": 1,
                    "name": "scale",
                    "kind": BackendKind.MEMORY,
                    "implementation_family": implementation_family_for_kind(BackendKind.MEMORY),
                    "tier": BackendTier.SELF_DESCRIBING,
                    "config": {},
                }
            ],
        )
        conn.execute(
            Pool.__table__.insert(),
            [
                {
                    "id": "tape",
                    "backend_id": 1,
                    "representation": "raw-bytes",
                    "offsite_gate": False,
                }
            ],
        )
        conn.execute(
            ArtifactClassPool.__table__.insert(),
            [
                {
                    "artifactclass": "original",
                    "pool_id": "tape",
                    "active": True,
                }
            ],
        )
        conn.execute(
            Intake.__table__.insert(),
            [
                {
                    "intake_id": "scale",
                    "operator": "test",
                    "source_kind": "card",
                    "artifactclass": "original",
                    "status": "registered",
                    "retention_state": "released",
                    "handover_team_root": "/team",
                    "skipped_count": 0,
                    "requested_profile": None,
                    "released_at": now - dt.timedelta(days=31),
                    "manifest_path": str(manifest),
                    "manifest_digest": digest.hexdigest(),
                }
            ],
        )
        conn.execute(
            Bundle.__table__.insert(),
            [
                {
                    "id": f"b{j}",
                    **bundle_kwargs(seed=f"b{j}"),
                    "status": "sealed",
                    "member_count": per_bundle,
                }
                for j in range(100)
            ],
        )
        conn.execute(
            Copy.__table__.insert(),
            [
                {
                    "id": j + 1,
                    "bundle_id": f"b{j}",
                    "backend_id": 1,
                    "pool_id": "tape",
                    "native_locator": {"copy_id": j + 1},
                    "native_locator_key": f"b{j}",
                    "integrity_hash": (j + 1).to_bytes(32),
                    "health": "ok",
                    "source": "ingest",
                    "last_measured_digest": (j + 1).to_bytes(32),
                    "last_measured_at": now,
                }
                for j in range(100)
            ],
        )
        conn.execute(
            VerifyReceipt.__table__.insert(),
            [
                {
                    "copy_id": j + 1,
                    "backend_id": 1,
                    "expected_digest": (j + 1).to_bytes(32),
                    "measured_digest": (j + 1).to_bytes(32),
                    "backend_ok": True,
                    "source": "fanout",
                    "execution_id": f"b{j}",
                    "producer_process": "test",
                    "at": now,
                }
                for j in range(100)
            ],
        )
        for offset in range(0, count, 2000):
            assets, items, members, locators, conditions = [], [], [], [], []
            for i in range(offset, min(offset + 2000, count)):
                asset_hash = (i + 1).to_bytes(32)
                suffix = "mov" if i % 3 == 0 else "txt"
                received = f"{i}.{suffix}"
                stored = f"stored/{received}" if i % 2 == 0 else received
                metadata = {"stored_member_path": stored} if i % 2 == 0 else {}
                member_name = obligated_member_name("scale", stored)
                bundle_no = i // per_bundle
                size = 1000 + i
                assets.append({"content_sha256": asset_hash, "size_bytes": size})
                items.append(
                    {
                        "id": i + 1,
                        "intake_id": "scale",
                        "logical_asset_hash": asset_hash,
                        "as_received_path": received,
                        "virtual_path": received,
                        "size_bytes": size,
                        "artifactclass": "original",
                        "metadata": metadata,
                        "disposition": "legacy_unknown",
                    }
                )
                members.append(
                    {
                        "bundle_id": f"b{bundle_no}",
                        "logical_asset_hash": asset_hash,
                        "artifactclass": "original",
                        "member_path": member_name,
                        "size_bytes": size,
                        "file_sha256": asset_hash,
                    }
                )
                locators.append(
                    {
                        "logical_asset_hash": asset_hash,
                        "pool_id": "tape",
                        "copy_id": bundle_no + 1,
                        "bundle_id": f"b{bundle_no}",
                        "member_path": member_name,
                        "native_locator": {},
                        "representation": "raw-bytes",
                    }
                )
                if i % 3 == 0:
                    conditions.append(
                        {
                            "domain": "derivation",
                            "target_key": make_target_key(i + 1, "transcode"),
                            "condition": "satisfied",
                            "observed_state": "present",
                        }
                    )
            conn.execute(LogicalAsset.__table__.insert(), assets)
            conn.execute(IngestItem.__table__.insert(), items)
            conn.execute(BundleMember.__table__.insert(), members)
            conn.execute(AssetLocator.__table__.insert(), locators)
            conn.execute(ReconciliationCondition.__table__.insert(), conditions)
    with Session(engine) as session:
        row = retention._require_intake(session, "scale")
        row.release_policy_fingerprint = retention._intake_policy_fingerprint(session, row)
        session.commit()
    engine.dispose()
    return url, root


@dataclass
class _Statement:
    statement: str
    parameters: Any
    cursor_seconds: float = 0.0


@contextmanager
def _capture_statements(engine: Engine) -> Iterator[list[_Statement]]:
    """Capture bound SQL and cursor execution time, excluding later plan reads."""
    statements: list[_Statement] = []
    started = 0.0

    def before(_conn: Any, _cursor: Any, statement: str, parameters: Any, *_args: Any) -> None:
        nonlocal started
        statements.append(_Statement(statement, parameters))
        started = time.perf_counter()

    def after(*_args: Any) -> None:
        statements[-1].cursor_seconds = time.perf_counter() - started

    event.listen(engine, "before_cursor_execute", before)
    event.listen(engine, "after_cursor_execute", after)
    try:
        yield statements
    finally:
        event.remove(engine, "before_cursor_execute", before)
        event.remove(engine, "after_cursor_execute", after)


def _is_read(statement: _Statement) -> bool:
    return statement.statement.lstrip().upper().startswith(("SELECT", "WITH"))


def _plan(session: Session, statement: _Statement) -> list[tuple[Any, ...]]:
    return [
        tuple(row)
        for row in session.connection().exec_driver_sql(
            "EXPLAIN QUERY PLAN " + statement.statement, statement.parameters
        )
    ]


def _measure(
    url: str,
    root: Path,
    count: int,
    profile: str | None,
    calls: list[int],
    capsys: pytest.CaptureFixture[str],
) -> list[int]:
    # The seed engine was disposed; each case starts with a new engine/session.
    engine = make_engine(url)
    with engine.begin() as conn:
        conn.execute(update(Intake).values(requested_profile=profile))
    counts = []
    try:
        with Session(engine) as session:
            for temperature in ("cold", "warm"):
                session.rollback()
                calls.clear()
                row = retention._require_intake(session, "scale")
                witnesses = retention._collect_witness_answers(session, row)
                t0 = min(w.observed_at for w in witnesses.values())
                with _capture_statements(engine) as statements:
                    gate_start = time.perf_counter()
                    retention._begin_immediate(session)
                    row = retention._require_intake(session, "scale")
                    holds = retention._purge_holds(
                        session, row, witnesses, grace_days=0, now=retention._utcnow()
                    )
                    gate_end = time.perf_counter()
                    retention._validate_staging_root(root, row)
                    t1 = retention._utcnow()
                    validation_end = time.perf_counter()
                    stale = retention._witness_answers_stale(witnesses)
                metrics = {
                    "files": count,
                    "profile": profile,
                    "pass": temperature,
                    "window_seconds": (t1 - t0).total_seconds(),
                    "regate_seconds": gate_end - gate_start,
                    "validation_seconds": validation_end - gate_end,
                    "statements": len(statements),
                    "witness_calls": len(calls),
                    "stale": stale,
                    "holds": holds,
                    "host_load": os.getloadavg(),
                }
                with capsys.disabled():
                    print("K5_MEASUREMENT " + json.dumps(metrics), flush=True)
                    if metrics["window_seconds"] > 5:
                        slowest = max(
                            filter(_is_read, statements), key=lambda sql: sql.cursor_seconds
                        )
                        # Both listeners are detached, and the timed window is
                        # finished before inspecting the slowest statement.
                        print(
                            "K5_SLOWEST "
                            + json.dumps(
                                {
                                    "cursor_seconds": slowest.cursor_seconds,
                                    "statement": slowest.statement,
                                    "parameters": repr(slowest.parameters),
                                    "plan": _plan(session, slowest),
                                }
                            ),
                            flush=True,
                        )
                # The time limit is the brief's stop, never an optimisation retry.
                assert metrics["window_seconds"] <= 5, metrics
                assert holds == [], metrics
                assert len(calls) == 100, metrics
                assert calls == list(range(1, 101)), metrics
                assert stale is False, metrics
                counts.append(len(statements))
    finally:
        engine.dispose()
    return counts


@pytest.fixture
def scale_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []

    class Witness(_DeleteBackend):
        def witness_copy(self, locator: dict[str, Any], *, expected_hash: bytes) -> WitnessResult:
            calls.append(locator["copy_id"])
            return WitnessResult(True)

    monkeypatch.setattr(retention.factory, "backend_declares_retention_witness", lambda row: True)
    monkeypatch.setattr(retention.factory, "backend_from_row", lambda row: Witness())
    monkeypatch.setitem(
        profiles.PROFILES,
        ("original", "scale-preview"),
        (DerivationEntry("transcode", MediaKind.VIDEO, (FactSpec("preview-v1", "index"),), None),),
    )
    monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(tmp_path))
    return calls


def test_regate_within_witness_age(
    tmp_path: Path, scale_environment: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    sizes = (2000, 200000) if os.environ.get("SUTRA_C3A_SCALE") == "1" else (200, 2000)
    seeds = [_seed(tmp_path / str(arm), size) for arm, size in enumerate(sizes)]
    counts: list[list[list[int]]] = [[], []]
    for profile in (None, "scale-preview"):
        for arm, ((url, root), size) in enumerate(zip(seeds, sizes, strict=True)):
            counts[arm].append(_measure(url, root, size, profile, scale_environment, capsys))
        # Case (i) is compared across the two sizes before case (ii) is
        # measured: at 200,000 files case (ii) may stop on the time limit.
        assert counts[0][-1] == counts[1][-1], (profile, sizes, counts)
    assert counts[0] == counts[1]


@pytest.mark.parametrize("profile", [None, "scale-preview"])
def test_regate_plans_use_selective_indexes(
    tmp_path: Path, scale_environment: list[int], profile: str | None
) -> None:
    """T17: adverse index order must not turn re-gates into archive-wide scans."""
    url, _root = _seed(tmp_path, 2000)
    engine = make_engine(url)
    try:
        with engine.begin() as conn:
            conn.execute(update(Intake).values(requested_profile=profile))
        with Session(engine) as session:
            row = retention._require_intake(session, "scale")
            witnesses = retention._collect_witness_answers(session, row)
            with _capture_statements(engine) as statements:
                row = retention._require_intake(session, "scale")
                retention._begin_immediate(session)
                row = retention._require_intake(session, "scale")
                holds = retention._purge_holds(
                    session, row, witnesses, grace_days=0, now=retention._utcnow()
                )
            assert holds == []
            assert scale_environment == list(range(1, 101))
            reads = list(filter(_is_read, statements))
            assert reads
            assert any(sql.statement.lstrip().upper().startswith("WITH") for sql in reads)
            forbidden_plans = []
            for sql in reads:
                forbidden = ["ix_bundle_member_artifactclass", "ix_asset_locator_pool_id"]
                if sql.statement.lstrip().upper().startswith("WITH"):
                    forbidden.extend(("ix_copy_backend_id", "ix_copy_pool_id"))
                plan = _plan(session, sql)
                if any(index in str(row) for row in plan for index in forbidden):
                    forbidden_plans.append((sql.statement, plan))
            assert not forbidden_plans, ("nonselective re-gate plans", profile, forbidden_plans)
    finally:
        engine.dispose()


def test_handover_lock_at_scale(
    tmp_path: Path,
    scale_environment: list[int],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """H19: the SQL statement count under the renaming lock stays constant as files grow."""
    sizes = (2000, 200000) if os.environ.get("SUTRA_C3A_SCALE") == "1" else (200, 2000)
    sentinel = tmp_path / "sentinel"
    sentinel.write_bytes(b"share")
    monkeypatch.setenv("SUTRA_SHARE_KIND", "local")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(sentinel)]))
    if handover_fs.share_identity(tmp_path).magic not in handover_fs.LOCAL_MAGICS:
        real_identity = handover_fs.share_identity
        print("tmp_path is neither xfs nor ext4: share_identity reports ext4 for this test")
        monkeypatch.setattr(
            handover_fs,
            "share_identity",
            lambda path: handover_fs.ShareIdentity(0xEF53, real_identity(path).device, False),
        )
    under_lock_counts: list[int] = []
    rows_under_lock: list[list[str]] = []
    for arm, size in enumerate(sizes):
        url, root = _seed(tmp_path / f"handover-{arm}", size)
        data = root / "data"
        (data / "stored").mkdir()
        for i in range(size):
            folder = data / "stored" if i % 2 == 0 else data
            suffix = "mov" if i % 3 == 0 else "txt"
            with (folder / f"{i}.{suffix}").open("wb") as file:
                file.truncate(1000 + i)
        team = tmp_path / f"team-{arm}"
        team.mkdir()
        engine = make_engine(url)
        with engine.begin() as conn:
            conn.execute(
                update(Intake).values(handover_team_root=str(team), receive_started_at=START)
            )
        begins: list[tuple[int, float]] = []
        commits: list[tuple[int, float]] = []
        commit_ends: list[float] = []
        ages: list[float] = []
        preparations: list[float] = []
        rows_sql: list[str] = []
        real_begin = retention._begin_immediate
        real_stale = retention._witness_answers_stale
        real_prepare = retention._prepare_receipt
        real_rows = retention._receipt_rows
        scale_environment.clear()
        try:
            with monkeypatch.context() as patch, _capture_statements(engine) as statements:

                def begin(
                    session: Session,
                    begins: list[tuple[int, float]] = begins,
                    statements: list[_Statement] = statements,
                    real_begin: Any = real_begin,
                ) -> None:
                    real_begin(session)
                    begins.append((len(statements), time.perf_counter()))

                def committed(
                    _conn: Any,
                    commits: list[tuple[int, float]] = commits,
                    statements: list[_Statement] = statements,
                ) -> None:
                    commits.append((len(statements), time.perf_counter()))

                def commit_returned(_session: Any, commit_ends: list[float] = commit_ends) -> None:
                    commit_ends.append(time.perf_counter())

                def stale(
                    answers: Any,
                    ages: list[float] = ages,
                    real_stale: Any = real_stale,
                    *,
                    now: dt.datetime | None = None,
                ) -> bool:
                    oldest = min(answer.observed_at for answer in answers.values())
                    ages.append(((now or retention._utcnow()) - oldest).total_seconds())
                    return bool(real_stale(answers, now=now))

                def prepare(
                    *args: Any,
                    preparations: list[float] = preparations,
                    real_prepare: Any = real_prepare,
                    **kwargs: Any,
                ) -> Any:
                    started = time.perf_counter()
                    prepared = real_prepare(*args, **kwargs)
                    preparations.append(time.perf_counter() - started)
                    return prepared

                def rows(
                    session: Session,
                    intake: Intake,
                    rows_sql: list[str] = rows_sql,
                    statements: list[_Statement] = statements,
                    real_rows: Any = real_rows,
                ) -> Any:
                    found = real_rows(session, intake)
                    rows_sql.append(statements[-1].statement)
                    return found

                patch.setattr(retention, "_begin_immediate", begin)
                patch.setattr(retention, "_witness_answers_stale", stale)
                patch.setattr(retention, "_prepare_receipt", prepare)
                patch.setattr(retention, "_receipt_rows", rows)
                event.listen(engine, "commit", committed)
                try:
                    with Session(engine) as session:
                        # The engine's hook runs before the driver's commit and gives the
                        # statement index; this one runs when that commit has returned.
                        event.listen(session, "after_commit", commit_returned)
                        result = retention.handover_staging(session, "scale", actor="test")
                finally:
                    event.remove(engine, "commit", committed)
        finally:
            engine.dispose()
        assert result.handed_over, result
        receipt = json.loads((root / "handed-over.json").read_text())
        assert len(receipt["files"]) == size
        assert (team / DAY / "scale").is_dir()
        # The loop pass that renames is the last lock taken; its commit is the next one.
        lock_index, lock_started = begins[-1]
        commit_index, _ = next(mark for mark in commits if mark[1] > lock_started)
        lock_ended = next(moment for moment in commit_ends if moment > lock_started)
        under_lock = [sql.statement for sql in statements[lock_index:commit_index]]
        metrics = {
            "files": size,
            "lock_seconds": lock_ended - lock_started,
            "oldest_witness_to_age_check_seconds": ages[-1],
            "receipt_preparation_seconds": preparations[-1],
            "loop_passes": len(begins) - 1,
            "statements_under_lock": len(under_lock),
            "witness_calls": len(scale_environment),
            "host_load": os.getloadavg(),
        }
        with capsys.disabled():
            print("H19_MEASUREMENT " + json.dumps(metrics), flush=True)
        assert rows_sql, metrics
        assert all("as_received_path" in sql for sql in rows_sql), metrics
        under_lock_counts.append(len(under_lock))
        rows_under_lock.append([sql for sql in under_lock if sql in rows_sql])
    assert under_lock_counts[0] == under_lock_counts[1], (sizes, under_lock_counts)
    assert rows_under_lock == [[], []], "the receipt's rows statement ran under the renaming lock"
