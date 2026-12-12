"""HTTP coverage for Jobs selector unions and kind-wide status and blocked counts."""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from sutradhara.catalog.session import session_scope
from sutradhara.jobs.models import JobStatus, ReconciliationCondition
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_jobs_readmodel import _add_job

K_COUNTS = {"queued": 1, "pending": 1, "running": 1, "succeeded": 2, "failed": 1, "cancelled": 1}
K_BLOCKED = {"queued": 0, "pending": 0, "running": 0, "succeeded": 1, "failed": 1, "cancelled": 0}


@pytest.fixture
def jobs(api_engine: Engine) -> tuple[TestClient, dict[str, int]]:
    base = dt.datetime(2026, 12, 12, tzinfo=dt.UTC)
    ids = {}
    with session_scope(api_engine) as session:
        # Insert C before B so B wins the tie on id.
        for label, kind, status, minute, domain, key in [
            ("A", "K", JobStatus.RUNNING, 7, None, None),
            ("C", "K", JobStatus.SUCCEEDED, 6, "d", "x"),
            ("B", "K", JobStatus.FAILED, 6, "d", "x"),
            ("D", "K", JobStatus.SUCCEEDED, 4, "other", "x"),
            ("E", "K", JobStatus.PENDING, 3, "d", "y"),
            ("F", "K", JobStatus.CANCELLED, 2, "d", ""),
            ("G", "K", JobStatus.QUEUED, 1, "d", None),
            ("H", "other", JobStatus.RUNNING, 8, "d", "x"),
        ]:
            job = _add_job(
                session, kind=kind, status=status, created_at=base + dt.timedelta(minutes=minute)
            )
            job.recon_domain = domain
            job.recon_target_key = key
            ids[label] = job.id
        for key, condition in [
            ("x", "blocked"),
            ("y", "backoff"),
            ("", "blocked"),
            ("orphan", "blocked"),
        ]:
            session.add(
                ReconciliationCondition(
                    domain="d", target_key=key, observed_state="missing", condition=condition
                )
            )
    return TestClient(make_api_app(api_engine)), ids


def _get(client: TestClient, *states: str, kind: str | None = "K", limit: str = "10"):
    params = [("state", value) for value in states]
    if kind is not None:
        params.append(("kind", kind))
    params.append(("limit", limit))
    return client.get("/api/ui/jobs", params=params, headers=auth_headers("viewer"))


def _assert_page(
    body: dict[str, Any],
    ids: list[int],
    total: int,
    truncated: bool,
    counts: dict[str, int] = K_COUNTS,
    blocked: dict[str, int] = K_BLOCKED,
) -> None:
    assert body["total"] == total
    assert [row["id"] for row in body["jobs"]] == ids
    assert body["truncated"] is truncated
    assert body["status_counts"] == counts
    assert body["blocked_status_counts"] == blocked


def test_state_union_before_limit(jobs: tuple[TestClient, dict[str, int]]) -> None:
    client, ids = jobs
    response = _get(client, "failed", "running", limit="1")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 2
    _assert_page(body, [ids["A"]], 2, True)
    for states in [("running", "failed"), ("failed", "running", "failed")]:
        _assert_page(_get(client, *states).json(), [ids["A"], ids["B"]], 2, False)


def test_blocked_jobs_and_overlapping_states(jobs: tuple[TestClient, dict[str, int]]) -> None:
    client, ids = jobs
    response = _get(client, "blocked")
    assert response.status_code == 200
    _assert_page(response.json(), [ids["B"], ids["C"]], 2, False)
    mixed = _get(client, "blocked", "failed", "running", limit="2")
    _assert_page(mixed.json(), [ids["A"], ids["B"]], 3, True)
    all_kinds = _get(client, "blocked", kind=None)
    _assert_page(
        all_kinds.json(),
        [ids["H"], ids["B"], ids["C"]],
        3,
        False,
        counts={**K_COUNTS, "running": 2},
        blocked={**K_BLOCKED, "running": 1},
    )
    _assert_page(_get(client).json(), [ids[label] for label in "ABCDEFG"], 7, False)


def test_counts_ignore_state_even_on_empty_page(jobs: tuple[TestClient, dict[str, int]]) -> None:
    client, ids = jobs
    body = _get(client, "running").json()
    assert body["status_counts"]["succeeded"] == 2
    _assert_page(body, [ids["A"]], 1, False)
    other = _get(client, "failed", kind="other")
    running_only = {
        "queued": 0,
        "pending": 0,
        "running": 1,
        "succeeded": 0,
        "failed": 0,
        "cancelled": 0,
    }
    _assert_page(other.json(), [], 0, False, counts=running_only, blocked=running_only)


def test_state_validation_after_access_control(jobs: tuple[TestClient, dict[str, int]]) -> None:
    client, ids = jobs
    for states, message in [
        (("invalid", "running"), "unknown job state 'invalid'"),
        (("running", "invalid"), "unknown job state 'invalid'"),
        (("invalid",), "unknown job state 'invalid'"),
        ((" Failed ", "bad"), "unknown job state 'Failed'"),
        (("",), "unknown job state ''"),
        (("  ",), "unknown job state ''"),
        (("failed,running",), "unknown job state 'failed,running'"),
    ]:
        response = _get(client, *states)
        assert response.status_code == 400
        assert response.json() == {"detail": {"error": "bad_request", "detail": message}}
    _assert_page(_get(client, " running ", kind=" K ", limit=" ").json(), [ids["A"]], 1, False)
    _assert_page(_get(client, "blocked", "blocked").json(), [ids["B"], ids["C"]], 2, False)
    for limit, message in [("0", "limit must be at least 1"), ("bad", "limit must be an integer")]:
        response = _get(client, "running", limit=limit)
        assert response.status_code == 400
        assert response.json() == {"detail": {"error": "bad_request", "detail": message}}
    denied = client.get("/api/ui/jobs?state=invalid", headers=auth_headers("restore-p2"))
    assert denied.status_code == 403
    assert denied.json() == {
        "detail": {"error": "forbidden", "detail": "operator has no sutradhara role"}
    }
