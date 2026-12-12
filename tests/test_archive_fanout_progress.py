"""Observe copy progress at the flush's real build and media boundaries."""

import pytest

from sutradhara import job_progress as progress
from sutradhara.archive_fanout import LocalArchiveBuilder, flush_bundle
from sutradhara.catalog.models import Bundle, Pool
from sutradhara.catalog.session import create_all, make_engine, session_scope
from tests.test_bundle_sweeper import _backends, _rba_seed, _RbaBackend
from tests.test_job_progress import _Library


@pytest.fixture
def engine(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    db = make_engine("sqlite:///:memory:")
    create_all(db)
    yield db
    db.dispose()


def _sample(bundle_id):
    root = progress.find_live_work_dir(bundle_id)
    assert root is not None
    return progress.sample_write_progress(root, None)


def test_resume_clears_readback_before_fresh_build(engine, tmp_path):
    bundle_id = _rba_seed(engine, tmp_path)
    reads, builds = [], []

    class Interrupted(BaseException):
        pass

    class Backend(_RbaBackend):
        def write_object_to_pool(self, source, pool, **kwargs):
            record = super().write_object_to_pool(source, pool, **kwargs)
            if pool == "p-a":
                raise Interrupted
            return record

        def verify(self, locator, **kwargs):
            reads.append((locator["pool_id"], _sample(bundle_id)))
            return super().verify(locator, **kwargs)

    class Builder(LocalArchiveBuilder):
        def build(self, **kwargs):
            builds.append(_sample(bundle_id))
            return super().build(**kwargs)

    backend = Backend()
    with pytest.raises(Interrupted), session_scope(engine) as session:
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends(session, backend),
            builder=LocalArchiveBuilder(),
        )
    with session_scope(engine) as session:
        session.get(Bundle, bundle_id).claimed_by = None
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends(session, backend),
            builder=Builder(),
        )
    assert backend.writes == ["p-a", "p-b"]
    assert [pool for pool, _ in reads] == ["p-a", "p-b"]
    resumed = reads[0][1]
    assert resumed.readback_started_at
    assert builds == [None]
    assert (resumed.copy_index, resumed.copy_count, resumed.written_bytes) == (1, 2, None)


def test_flush_numbers_by_frozen_basis_with_fenced_first_pool(engine, tmp_path):
    bundle_id = _rba_seed(engine, tmp_path, pools=("a", "b"))
    observed = []

    class Backend(_RbaBackend):
        def write_object_to_pool(self, source, pool, **kwargs):
            progress.record_write_open(_Library(), b"session")
            observed.append(_sample(bundle_id))
            return super().write_object_to_pool(source, pool, **kwargs)

    backend = Backend()
    with session_scope(engine) as session:
        session.get(Pool, "a").accepts_writes = False
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends={session.get(Pool, "b").backend_id: backend},
            builder=LocalArchiveBuilder(),
        )
    assert backend.writes == ["b"]
    assert [(sample.copy_index, sample.copy_count) for sample in observed] == [(2, 2)]


def test_progress_basis_failure_does_not_change_flush(engine, tmp_path, monkeypatch):
    bundle_id = _rba_seed(engine, tmp_path)
    backend = _RbaBackend()

    def unavailable(_basis):
        raise ValueError("unreadable progress order")

    monkeypatch.setattr(progress, "basis_pool_ids", unavailable)
    with session_scope(engine) as session:
        result = flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends(session, backend),
            builder=LocalArchiveBuilder(),
        )
    assert backend.writes == ["p-a", "p-b"]
    assert len(result.copy_ids) == 2
