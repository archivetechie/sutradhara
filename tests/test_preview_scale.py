"""Order N1, T20: the release check at size with the real preview entry.

The seed and the measured steps are the hand-over gate's own. Two shapes are
measured: a delivery of small files (no preview is wanted, so nothing of the
entry is read) and a delivery of videos whose previews are all made.
`SUTRA_N1_SCALE=1` moves the larger size from 20,000 to 200,000 files.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest
from sqlalchemy import update
from sqlalchemy.orm import Session

from sutradhara import retention
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import make_engine
from sutradhara.jobs.reconcilers import profiles
from tests.test_handover_gate_scale import (
    _capture_statements,
    _measure,
    _seed,
    scale_environment,  # noqa: F401 -- the gate's witness and landing-root fixture
)

N1_SCALE_KEY = ("original", "n1-scale")
LARGE = 200_000


def _sizes() -> tuple[int, int]:
    return (2000, LARGE) if os.environ.get("SUTRA_N1_SCALE") == "1" else (2000, 20000)


@pytest.fixture
def real_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        profiles.PROFILES, N1_SCALE_KEY, profiles.PROFILES[("pre-archive-backup", "seg-preview")]
    )
    assert all(entry.params.get("mode") == "preview" for entry in profiles.PROFILES[N1_SCALE_KEY])


def _measure_without_time_limit(
    url: str,
    root: Path,
    count: int,
    profile: str | None,
    calls: list[int],
    capsys: pytest.CaptureFixture[str],
) -> list[int]:
    """`_measure`'s steps and assertions, except the two that enforce the 5 s witness age."""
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
                    "time_limit_asserted": False,
                }
                with capsys.disabled():
                    print("K5_MEASUREMENT " + json.dumps(metrics), flush=True)
                assert holds == [], metrics
                assert len(calls) == 100, metrics
                assert calls == list(range(1, 101)), metrics
                counts.append(len(statements))
    finally:
        engine.dispose()
    return counts


def test_t20_small_files_cost_nothing_of_the_preview_entry(
    tmp_path: Path,
    scale_environment: list[int],  # noqa: F811
    real_entry: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """First arm: every file is under the size floor, so the 5 s limit is asserted at each size."""
    counts = []
    for arm, size in enumerate(_sizes()):
        url, root = _seed(tmp_path / str(arm), size)
        _measure(url, root, size, None, scale_environment, capsys)
        counts.append(_measure(url, root, size, "n1-scale", scale_environment, capsys))
    assert counts[0] == counts[1], counts


def test_t20_videos_with_every_preview_made(
    tmp_path: Path,
    scale_environment: list[int],  # noqa: F811
    real_entry: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Second arm: every file is 2,000,000 bytes; one in three is a video with a satisfied preview.

    At 200,000 files the figure is printed and the 5 s limit is not asserted (R6).
    """
    counts = []
    for arm, size in enumerate(_sizes()):
        url, root = _seed(tmp_path / str(arm), size)
        engine = make_engine(url)
        with engine.begin() as conn:
            conn.execute(update(IngestItem).values(size_bytes=2_000_000))
        engine.dispose()
        measure = _measure_without_time_limit if size >= LARGE else _measure
        counts.append(measure(url, root, size, "n1-scale", scale_environment, capsys))
    assert counts[0] == counts[1], counts
