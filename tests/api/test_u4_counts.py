"""Whole-catalogue console counts stay independent of pagination and identity.

Exercise the public Library/Jobs responses against grouped tape copies and a
mixed job table, including filtered and empty results. SQL/ORM observations
also guard the jobs aggregation's single grouped query and bounded row loading.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event
from sqlalchemy.orm import Session

from sutradhara.api import routes_jobs
from sutradhara.catalog.models import OffsiteConfirmation
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import BackendKind, CopyHealth
from sutradhara.jobs.models import Job, JobStatus, ReconciliationCondition
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_jobs_readmodel import _add_job
from tests.api.test_library_readmodel import _add_backend_pool, _add_copy


@pytest.mark.parametrize("role", ["admin", "viewer"])
def test_tape_counts_cover_all_groups_and_match_full_payload(api_engine: Engine, role: str) -> None:
    """Count groups, including null pools and repeated media, rather than copies."""
    now = dt.datetime(2026, 12, 10, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        rem, rem_pool = _add_backend_pool(session, "rem", BackendKind.REM_TAPE, "z-pool")
        d2, d2_pool = _add_backend_pool(session, "d2", BackendKind.D2_TAPE, "a-pool")
        groups = [
            (rem, rem_pool, 1, [CopyHealth.OK, CopyHealth.SUSPECT], False),
            (rem, rem_pool, 2, [CopyHealth.OK], False),
            (rem, rem_pool, 3, [CopyHealth.CORRUPT], True),
            (rem, rem_pool, 1, [CopyHealth.MISSING], True),
            (d2, d2_pool, 5, [CopyHealth.OK], False),
            (d2, d2_pool, 6, [CopyHealth.MISSING], False),
        ]
        for group_index, (backend, pool, media, healths, null_pool) in enumerate(groups):
            uuid_key = "tape_uuid" if backend is rem else "volume_uuid"
            for copy_index, health in enumerate(healths):
                copy = _add_copy(
                    session,
                    backend,
                    pool,
                    f"group-{group_index}-copy-{copy_index}",
                    locator={
                        uuid_key: f"{media:032x}",
                        "tape_file_number": group_index * 10 + copy_index + 1,
                    },
                    health=health,
                )
                if null_pool:
                    copy.pool_id = None
        for media_id, revoked in [
            (f"tape:{1:032x}", False),
            (f"tape:{3:032x}", False),
            (f"d2tape:{5:032x}", True),
        ]:
            session.add(
                OffsiteConfirmation(
                    media_id=media_id,
                    confirmed_by="test-operator",
                    confirmed_at=now,
                    revoked_at=now if revoked else None,
                    revoked_by="test-operator" if revoked else None,
                )
            )
    app = make_api_app(api_engine)
    app.state.remanence_tape_catalog = []
    client = TestClient(app)

    limited = client.get("/api/ui/library/tapes?limit=2", headers=auth_headers(role))
    full = client.get("/api/ui/library/tapes?limit=200", headers=auth_headers(role))

    assert limited.status_code == full.status_code == 200
    body, full_body = limited.json(), full.json()
    assert body["total"] == full_body["total"] == 6
    assert body["truncated"] is True
    assert full_body["truncated"] is False
    assert len(body["tapes"]) == 2
    assert len(full_body["tapes"]) == 6
    expected = {
        "by_pool": [
            {"pool_id": "a-pool", "count": 2},
            {"pool_id": "z-pool", "count": 2},
            {"pool_id": None, "count": 2},
        ],
        "by_health": {"ok": 2, "suspect": 1, "corrupt": 1, "missing": 2},
        "offsite": 3,
    }
    assert body["counts"] == full_body["counts"] == expected
    tapes = full_body["tapes"]
    pool_counts = Counter(tape["pool_id"] for tape in tapes)
    payload_counts = {
        "by_pool": [
            {"pool_id": pool, "count": pool_counts[pool]}
            for pool in sorted(pool_counts, key=lambda pool: (pool is None, pool or ""))
        ],
        "by_health": dict(Counter(tape["health_rollup"] for tape in tapes)),
        "offsite": sum(tape["offsite_confirmed"] for tape in tapes),
    }
    assert body["counts"] == payload_counts


def test_empty_tape_counts(api_engine: Engine) -> None:
    app = make_api_app(api_engine)
    app.state.remanence_tape_catalog = []
    response = TestClient(app).get("/api/ui/library/tapes", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert response.json()["counts"] == {"by_pool": [], "by_health": {}, "offsite": 0}


ALL_COUNTS = {"pending": 4, "running": 2, "failed": 1, "succeeded": 2, "cancelled": 1}
VERIFY_COUNTS = {"pending": 3, "running": 2, "failed": 1}


@pytest.mark.parametrize(
    ("filters", "expected_total", "nonzero_counts"),
    [
        ({}, 10, ALL_COUNTS),
        ({"kind": "verify"}, 6, VERIFY_COUNTS),
        ({"kind": "restore"}, 4, {"pending": 1, "succeeded": 2, "cancelled": 1}),
        ({"state": "pending"}, 4, ALL_COUNTS),
        ({"state": "failed"}, 1, ALL_COUNTS),
        ({"kind": "verify", "state": "pending"}, 3, VERIFY_COUNTS),
        ({"kind": "verify", "state": "succeeded"}, 0, VERIFY_COUNTS),
        ({"kind": "unknown"}, 0, {}),
    ],
)
def test_job_status_counts_cover_filtered_table_without_loading_rows(
    api_engine: Engine, filters: dict[str, str], expected_total: int, nonzero_counts: dict[str, int]
) -> None:
    """One grouped scalar query counts the entire kind, preserving zero status keys."""
    with session_scope(api_engine) as session:
        for kind, status, count in [
            ("verify", JobStatus.PENDING, 3),
            ("verify", JobStatus.RUNNING, 2),
            ("verify", JobStatus.FAILED, 1),
            ("restore", JobStatus.PENDING, 1),
            ("restore", JobStatus.SUCCEEDED, 2),
            ("restore", JobStatus.CANCELLED, 1),
        ]:
            for _ in range(count):
                _add_job(session, kind=kind, status=status)
    client = TestClient(make_api_app(api_engine))
    statements: list[str] = []
    loaded_ids: list[int] = []

    def executed(conn, cursor, statement, params, context, many):
        statements.append(" ".join(statement.split()))

    def loaded(job, context):
        loaded_ids.append(job.id)

    event.listen(api_engine, "before_cursor_execute", executed)
    event.listen(Job, "load", loaded)
    try:
        response = client.get(
            "/api/ui/jobs", params={**filters, "limit": "2"}, headers=auth_headers("viewer")
        )
    finally:
        event.remove(api_engine, "before_cursor_execute", executed)
        event.remove(Job, "load", loaded)

    assert response.status_code == 200
    body = response.json()
    expected = {status.value: nonzero_counts.get(status.value, 0) for status in JobStatus}
    assert body["status_counts"] == expected
    assert set(body["status_counts"]) == {status.value for status in JobStatus}
    assert sum(body["status_counts"].values()) == sum(nonzero_counts.values())
    assert body["total"] == expected_total
    assert len(body["jobs"]) == min(2, body["total"])
    assert body["truncated"] is (body["total"] > 2)
    assert len(loaded_ids) == len(body["jobs"])
    grouped = [statement for statement in statements if "GROUP BY job.status" in statement]
    assert len(grouped) == 1, statements
    assert grouped[0].startswith("SELECT job.status, count(*)"), grouped
    assert "LIMIT" not in grouped[0]


def test_empty_job_status_counts(api_engine: Engine) -> None:
    response = TestClient(make_api_app(api_engine)).get(
        "/api/ui/jobs", headers=auth_headers("viewer")
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 0
    assert body["status_counts"] == {status.value: 0 for status in JobStatus}
    assert body["blocked_status_counts"] == {status.value: 0 for status in JobStatus}


def test_job_counts_share_page_snapshot_during_concurrent_insert(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writer between the page and count reads cannot change that answer's snapshot."""
    with api_engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA journal_mode").scalar_one() == "wal"
    with session_scope(api_engine) as session:
        _add_job(session, kind="verify", status=JobStatus.PENDING)
    client = TestClient(make_api_app(api_engine))
    original_counts = routes_jobs._job_status_counts
    committed_ids: list[int] = []

    def counts_after_commit(
        session: Session, *, kind_filter: str | None
    ) -> tuple[dict[str, int], dict[str, int]]:
        with session_scope(api_engine) as writer:
            # Both sessions hold connections at once; this must be another SQLite reader/writer.
            assert (
                writer.connection().connection.driver_connection
                is not session.connection().connection.driver_connection
            )
            job = _add_job(writer, kind="verify", status=JobStatus.RUNNING)
            job.recon_domain = "d"
            job.recon_target_key = "x"
            writer.add(
                ReconciliationCondition(
                    domain="d", target_key="x", observed_state="missing", condition="blocked"
                )
            )
        committed_ids.append(job.id)
        return original_counts(session, kind_filter=kind_filter)

    with monkeypatch.context() as patch:
        patch.setattr(routes_jobs, "_job_status_counts", counts_after_commit)
        response = client.get("/api/ui/jobs?kind=verify&limit=200", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert len(committed_ids) == 1
    body = response.json()
    assert body["truncated"] is False
    assert sum(body["status_counts"].values()) == body["total"]
    assert body["total"] == len(body["jobs"]) == 1
    assert body["status_counts"]["running"] == sum(
        row["status"] == "running" for row in body["jobs"]
    )
    assert [row["status"] for row in body["jobs"]] == ["pending"]

    # The committed write is visible after the first answer's snapshot ends.
    following = client.get("/api/ui/jobs?kind=verify&limit=200", headers=auth_headers("viewer"))
    assert following.status_code == 200
    next_body = following.json()
    assert next_body["total"] == len(next_body["jobs"]) == 2
    assert sum(next_body["status_counts"].values()) == 2
    assert next_body["status_counts"]["running"] == 1
    assert committed_ids[0] in {row["id"] for row in next_body["jobs"]}
    assert body["blocked_status_counts"]["running"] == 0
    assert next_body["blocked_status_counts"]["running"] == 1
