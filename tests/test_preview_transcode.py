"""Order N1: the transcode handler's preview mode and the uncounted share fault."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator

import pytest
from sqlalchemy import Engine
from sqlalchemy.orm import Session

from sutradhara.catalog.session import create_all, make_engine
from sutradhara.jobs.models import JobAttempt, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    DEFAULT_BACKOFF_GIVE_UP_ATTEMPTS,
    OBSERVED_MISSING,
    REASON_SHARE_TRANSIENT,
    record_condition,
    record_observation,
)


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _attempt(session: Session, number: int) -> JobAttempt:
    now = dt.datetime.now(dt.UTC)
    attempt = JobAttempt(
        job_kind="transcode",
        attempt_number=number,
        outcome=JobStatus.FAILED,
        started_at=now,
        finished_at=now,
    )
    session.add(attempt)
    session.flush()
    return attempt


def _aware(value: dt.datetime | None) -> dt.datetime:
    assert value is not None
    return value if value.tzinfo is not None else value.replace(tzinfo=dt.UTC)


# --- T17 ----------------------------------------------------------------------------------


def test_t17_share_transient_is_linked_and_not_counted(engine: Engine) -> None:
    assert REASON_SHARE_TRANSIENT == "share-transient"
    with Session(engine) as session:
        number = 0

        def backoff(
            row: ReconciliationCondition, reason: str, **kwargs: object
        ) -> tuple[ReconciliationCondition, JobAttempt]:
            nonlocal number
            number += 1
            attempt = _attempt(session, number)
            returned = record_condition(
                session,
                domain=row.domain,
                target_key=row.target_key,
                condition=CONDITION_BACKOFF,
                reason=reason,
                message=f"{reason} {number}",
                attempt=attempt,
                **kwargs,  # type: ignore[arg-type]
            )
            assert returned is row
            return row, attempt

        preview = record_observation(
            session,
            domain="derivation",
            target_key="derivation:1:transcode",
            desired=True,
            observed_state=OBSERVED_MISSING,
        )
        backoff(preview, "unclassified")
        assert preview.attempt_count == 1

        # More share faults than the give-up count, with auto_block both ways.
        for auto_block in (True, False):
            for _ in range(DEFAULT_BACKOFF_GIVE_UP_ATTEMPTS + 1):
                preview.next_eligible_at = None
                started = dt.datetime.now(dt.UTC)
                _, attempt = backoff(preview, REASON_SHARE_TRANSIENT, auto_block=auto_block)
                assert preview.attempt_count == 1, "a share fault is not counted"
                assert preview.condition == CONDITION_BACKOFF
                assert preview.reason == "share-transient"
                assert preview.message == f"share-transient {number}"
                assert preview.last_attempt_id == attempt.id
                assert preview.last_attempt_at == attempt.finished_at
                due = _aware(preview.next_eligible_at)
                # The first backoff step, 60 s with 20% jitter either way.
                assert dt.timedelta(seconds=47) < due - started < dt.timedelta(seconds=74)
        given = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
        backoff(preview, REASON_SHARE_TRANSIENT, next_eligible_at=given)
        assert _aware(preview.next_eligible_at) == given
        backoff(preview, REASON_SHARE_TRANSIENT, blocked_tool=("ffmpeg", "6.1.1"))
        assert (preview.blocked_tool_name, preview.blocked_tool_version) == ("ffmpeg", "6.1.1")
        backoff(preview, REASON_SHARE_TRANSIENT)
        assert (preview.blocked_tool_name, preview.blocked_tool_version) == (None, None)
        assert preview.attempt_count == 1

        # Every other reason counts as before, `superseded` included.
        backoff(preview, "superseded", auto_block=False)
        assert preview.attempt_count == 2
        assert preview.condition == CONDITION_BACKOFF

        # Another domain: three counted backoffs block, share faults between them change nothing.
        copy = record_observation(
            session,
            domain="bundle_copy",
            target_key="bundle:b1:pool:tape",
            desired=True,
            observed_state=OBSERVED_MISSING,
        )
        backoff(copy, "tape-busy")
        backoff(copy, REASON_SHARE_TRANSIENT)
        assert (copy.attempt_count, copy.condition) == (1, CONDITION_BACKOFF)
        backoff(copy, "tape-busy")
        backoff(copy, REASON_SHARE_TRANSIENT)
        assert (copy.attempt_count, copy.condition) == (2, CONDITION_BACKOFF)
        backoff(copy, "tape-busy")
        assert (copy.attempt_count, copy.condition) == (3, CONDITION_BLOCKED)
        assert copy.reason == "tape-busy"
        assert copy.next_eligible_at is None

        # A share fault on a row that is already blocked links the attempt and nothing else.
        record_condition(
            session,
            domain=copy.domain,
            target_key=copy.target_key,
            condition=CONDITION_BLOCKED,
            reason="stderr-pattern:capability",
            message="parked",
            blocked_tool=("ffmpeg", "6.1.1"),
        )
        parked = (
            copy.condition,
            copy.reason,
            copy.message,
            copy.attempt_count,
            copy.next_eligible_at,
            copy.blocked_tool_name,
            copy.blocked_tool_version,
        )
        for auto_block in (False, True):
            _, attempt = backoff(copy, REASON_SHARE_TRANSIENT, auto_block=auto_block)
            assert copy.condition == CONDITION_BLOCKED, "a share fault does not reopen a parked row"
            assert (
                copy.condition,
                copy.reason,
                copy.message,
                copy.attempt_count,
                copy.next_eligible_at,
                copy.blocked_tool_name,
                copy.blocked_tool_version,
            ) == parked
            assert copy.last_attempt_id == attempt.id
