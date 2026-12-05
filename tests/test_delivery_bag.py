"""Each obligated delivery on tape is a whole BagIt bag (order BAG-ON-TAPE)."""

from __future__ import annotations

import datetime as dt
import errno
import fcntl
import hashlib
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from click.testing import CliRunner
from sqlalchemy import select

from sutradhara import archive_fanout, delivery_bag
from sutradhara import intake_adopt as adopt
from sutradhara.archive_bundle import BundleStateError, _append, enqueue_artifact
from sutradhara.archive_fanout import RemArchiveBuilder
from sutradhara.archive_restore import (
    RemArchiveExtractor,
    resolve_member_asset_hash,
    restore_asset,
)
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Backend,
    Bundle,
    BundleMember,
    Intake,
    Pool,
)
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import CopyHealth
from sutradhara.cli.main import cli
from sutradhara.grpc.assembly import assemble_committed_bag
from sutradhara.intake import register_intake
from sutradhara.rem_archive_cli import resolve_rem_bin
from sutradhara_receive import (
    PACKAGE_INDEX_NAME,
    bag_info_metadata,
    read_bag_info,
    receive_source,
    validate_bag,
)
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import (
    post,
    queue_result,
    receive_body,
)
from tests.api.test_incoming_routes import site as site
from tests.test_archive_enqueue import _c2_cli_catalog, _c2_register_bag, _install_class
from tests.test_archive_flush_map import _WriteBackend
from tests.test_archive_window import _FixNight
from tests.test_grpc_assembly import _entry, _facts, _row
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

_ZONE_SETTING = "SUTRA_WINDOW_TIMEZONE"
_STARTED_UTC = dt.datetime(2026, 12, 1, 20, 0, tzinfo=dt.UTC)
_SITE_LABELS = ("Bagging-Date", "Bagging-Timezone", "Receive-Started")


def _assembled_labels(tmp_path, created_at: dt.datetime) -> dict[str, str]:
    """Commit one gRPC delivery as ``tests/test_grpc_assembly.py`` does; return its bag-info."""
    intake_dir = tmp_path / "landing" / "intake-1"
    (intake_dir / "data").mkdir(parents=True)
    payload = b"video"
    (intake_dir / "data" / "clip.mov").write_bytes(payload)
    row = _row(tmp_path, intake_dir)
    row.created_at = created_at
    assemble_committed_bag(
        intake_dir,
        row=row,
        files=[_entry("clip.mov", hashlib.sha256(payload).hexdigest(), len(payload))],
        receive_facts=_facts(skipped_count=0, package_profile_version=""),
        package_indexes=[],
    )
    assert validate_bag(intake_dir).valid
    return read_bag_info(intake_dir / "bag-info.txt")


def _base_labels() -> dict[str, str]:
    """The labels the base writes for ``_assembled_labels``' delivery (UTC ``Bagging-Date``)."""
    return bag_info_metadata(
        intake_id="intake-1",
        source_kind="card",
        operator="ada",
        source_ref="card-a",
        artifactclass="video-master",
        label="Card A",
        started_at=_STARTED_UTC,
        file_count=1,
        total_bytes=len(b"video"),
        skipped_count=0,
        zone=dt.UTC,
    )


def test_t1_grpc_bag_info_carries_the_receive_start_in_site_time(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(_ZONE_SETTING, raising=False)
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert labels["Receive-Started"] == "2026-12-02T01:30:00+05:30"
    assert labels["Bagging-Date"] == "2026-12-02"
    assert labels["Bagging-Timezone"] == "Asia/Kolkata"
    base = _base_labels()
    assert base["Bagging-Date"] == "2026-12-01"
    # Every other label, and no further label, is as at the base.
    assert {key: value for key, value in labels.items() if key not in _SITE_LABELS} == {
        key: value for key, value in base.items() if key not in _SITE_LABELS
    }


def test_t1_grpc_bag_info_follows_the_zone_setting(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(_ZONE_SETTING, "UTC")
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert labels["Bagging-Date"] == "2026-12-01"
    assert labels["Bagging-Timezone"] == "UTC"
    assert labels["Receive-Started"] == "2026-12-01T20:00:00+00:00"


def test_t1_invalid_zone_keeps_the_utc_date_and_says_so(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(_ZONE_SETTING, "Nowhere/Zone")
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert labels["Bagging-Date"] == "2026-12-01"
    assert labels["Bagging-Timezone"] == "+00:00"
    assert labels["Receive-Started"] == "2026-12-01T20:00:00+00:00"
    assert labels == _base_labels()


@pytest.mark.parametrize("aware", [True, False], ids=["aware", "zone-less"])
def test_t1_grpc_sentinel_carries_the_streams_start(tmp_path, monkeypatch, aware) -> None:
    """The final sentinel records the row's first start, normalizing a zone-less row to UTC."""
    monkeypatch.delenv(_ZONE_SETTING, raising=False)
    created_at = _STARTED_UTC if aware else _STARTED_UTC.replace(tzinfo=None)
    _assembled_labels(tmp_path, created_at)
    sentinel = json.loads((tmp_path / "landing" / "intake-1" / "intake.json").read_text())
    assert sentinel["created_at"] == "2026-12-01T20:00:00+00:00"


def test_t1_zone_less_start_is_utc(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(_ZONE_SETTING, raising=False)
    aware = _assembled_labels(tmp_path / "aware", _STARTED_UTC)
    zone_less = _assembled_labels(tmp_path / "zone-less", _STARTED_UTC.replace(tzinfo=None))

    assert zone_less == aware
    assert zone_less["Receive-Started"] == "2026-12-02T01:30:00+05:30"


@pytest.mark.parametrize(
    ("zone", "id_start", "expected"),
    [
        (None, "20261202-0130-", ("2026-12-02", "Asia/Kolkata", "2026-12-02T01:30:00+05:30")),
        ("UTC", "20261201-2000-", ("2026-12-01", "UTC", "2026-12-01T20:00:00+00:00")),
    ],
)
def test_t1_adopt_writes_the_same_labels_from_its_now(
    client, site, monkeypatch, zone, id_start, expected
):
    if zone is None:
        monkeypatch.delenv(_ZONE_SETTING, raising=False)
    else:
        monkeypatch.setenv(_ZONE_SETTING, zone)
    body = receive_body(client, site)

    class Pinned(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return _STARTED_UTC

    # Adoption reads its clock through its module's ``dt``, as ``tests/test_intake_adopt.py`` pins it.
    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, timedelta=dt.timedelta, datetime=Pinned)
    )
    response = post(client, body)
    assert response.status_code == 202, response.text
    intake_id = queue_result(response)["intake_id"]
    # The id names the site's day and time of the same instant.
    assert intake_id.startswith(id_start)
    package = site.landing / intake_id
    assert validate_bag(package).valid
    labels = read_bag_info(package / "bag-info.txt")
    assert (
        labels["Bagging-Date"],
        labels.get("Bagging-Timezone"),
        labels.get("Receive-Started"),
    ) == expected


def test_t1_adopt_under_an_invalid_zone_is_refused_before_any_write(client, site, monkeypatch):
    """The id is minted first, in the site's zone: a bad setting refuses, so no label is written."""
    body = receive_body(client, site)
    # Set after the folder is read: the incoming routes refuse an invalid zone themselves (CONSOLE-U1-S).
    monkeypatch.setenv(_ZONE_SETTING, "Nowhere/Zone")
    before = sorted(path.name for path in site.landing.iterdir())
    response = post(client, body)
    assert response.status_code == 202, response.text
    assert (queue_result(response)["state"], queue_result(response)["code"]) == (
        "failed",
        "configuration",
    )
    assert sorted(path.name for path in site.landing.iterdir()) == before


# --- G2: the tag set in every batch (R3-R6) ---------------------------------------

_TAG_SET = ("bag-info.txt", "bagit.txt", "manifest-sha256.txt", "tagmanifest-sha256.txt")
_SPANNING_FILES = {
    "a.bin": b"a" * 120,
    "b.bin": b"b" * 120,  # crosses the 200-byte target: the accumulator rolls
    "c.bin": b"c" * 20,  # opens the next accumulator
    "z-alone.bin": b"z" * 250,  # at least the target: a bundle of its own
}


def _tag_members(session, intake_id: str) -> dict[str, dict[str, BundleMember]]:
    """Bundle id -> tag file name -> member, for one delivery's tag members."""
    rows: dict[str, dict[str, BundleMember]] = {}
    for member in session.scalars(select(BundleMember)):
        tag = (member.source_metadata or {}).get("delivery_tag")
        if tag is not None and tag["intake_id"] == intake_id:
            assert tag["file"] not in rows.get(member.bundle_id, {})
            rows.setdefault(member.bundle_id, {})[tag["file"]] = member
    return rows


def _delivery_members(session, intake_id: str) -> list[str]:
    prefix = f"{intake_id}/"
    return sorted(
        name
        for name in session.scalars(select(BundleMember.member_path))
        if name[: len(prefix)] == prefix
    )


def _enqueue_held(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", str(tmp_path / "run" / "enqueue-held.lock"))
    return CliRunner().invoke(cli, ["archive", "enqueue-held"])


def _enqueue_intake(intake_id: str):
    return CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", intake_id])


def _assert_tag_set(session, held: Path, intake_id: str, rows, names) -> None:
    """One bundle's tag members: exact names, the held files' bytes, the marker and no lineage."""
    assert set(rows) == set(names)
    for name, member in rows.items():
        data = (held / name).read_bytes()
        assert member.member_path == f"{intake_id}/{name}"
        assert Path(member.source_path) == held / name
        assert member.file_sha256 == member.logical_asset_hash == hashlib.sha256(data).digest()
        assert member.size_bytes == len(data)
        assert member.source_metadata == {"delivery_tag": {"intake_id": intake_id, "file": name}}
        assert member.transforms == []


def test_t2_every_batch_of_a_delivery_holds_its_tag_set(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    held = tmp_path / "whole"
    _c2_register_bag(eng, held, _SPANNING_FILES)
    result = _enqueue_held(tmp_path, monkeypatch)
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert result.output.splitlines() == ["whole"]
    with session_scope(eng) as session:
        bundles = {bundle.id: bundle for bundle in session.scalars(select(Bundle))}
        originals = {
            name: bundle_id
            for name, bundle_id in session.execute(
                select(BundleMember.member_path, BundleMember.bundle_id)
            )
            if "/data/" in name
        }
        assert set(originals) == {f"whole/data/{name}" for name in _SPANNING_FILES}
        rolled = bundles[originals["whole/data/a.bin"]]
        tail = bundles[originals["whole/data/c.bin"]]
        alone = bundles[originals["whole/data/z-alone.bin"]]
        assert originals["whole/data/b.bin"] == rolled.id
        assert len({rolled.id, tail.id, alone.id}) == len(bundles) == 3
        assert {bundle.status for bundle in bundles.values()} == {"open"}
        # Marked at its target by an original; opened marked; and a tag append never marks.
        assert rolled.archive_id == f"archive-{rolled.id}"
        assert alone.archive_id == f"archive-{alone.id}"
        assert tail.archive_id is None
        tags = _tag_members(session, "whole")
        assert set(tags) == set(bundles)
        for bundle_id, rows in tags.items():
            _assert_tag_set(session, held, "whole", rows, _TAG_SET)
            assert {member.artifactclass for member in rows.values()} == {"photos"}
            assert bundles[bundle_id].member_count == len(
                [name for name, holder in originals.items() if holder == bundle_id]
            ) + len(_TAG_SET)
        tag_bytes = sum((held / name).stat().st_size for name in _TAG_SET)
        assert tail.total_bytes == 20 + tag_bytes
        before = _delivery_members(session, "whole")
        assert len(before) == len(_SPANNING_FILES) + 3 * len(_TAG_SET)

    # A package delivery's tag set is five files: package-index.json is listed in its tagmanifest.
    source = tmp_path / "package-source"
    (source / "A001.fcpbundle" / "Event").mkdir(parents=True)
    (source / "A001.fcpbundle" / "Event" / "clip.mov").write_bytes(b"clip")
    received = receive_source(
        source,
        landing=tmp_path / "packages",
        source_kind="card",
        operator="C2",
        artifactclass="photos",
    )
    with session_scope(eng) as session:
        outcome = register_intake(session, received.intake_dir, cloud_backend_name="none")
        assert outcome.status == "registered", outcome
        package_id = outcome.intake_id
        session.get(Intake, package_id).handover_team_root = "/team"
    result = _enqueue_held(tmp_path, monkeypatch)
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert result.output.splitlines() == [package_id]
    with session_scope(eng) as session:
        (rows,) = _tag_members(session, package_id).values()
        _assert_tag_set(
            session, Path(received.intake_dir), package_id, rows, (*_TAG_SET, PACKAGE_INDEX_NAME)
        )

    # A direct enqueue of the same delivery adds nothing; a second held pass selects nothing.
    again = _enqueue_intake("whole")
    assert again.exit_code == 0, again.output or repr(again.exception)
    with session_scope(eng) as session:
        assert _delivery_members(session, "whole") == before
        assert sum(len(rows) for rows in _tag_members(session, "whole").values()) == 12
    second = _enqueue_held(tmp_path, monkeypatch)
    assert second.exit_code == 0, second.output or repr(second.exception)
    assert second.output == ""
    eng.dispose()


def test_t2b_only_the_funnel_writes_the_delivery_tag_marker(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    for identifier, size in (("one", 250), ("two", 260)):
        _c2_register_bag(eng, tmp_path / identifier, {"alone.bin": identifier.encode() * size})
    _c2_register_bag(eng, tmp_path / "small", {"small.bin": b"small"})
    for identifier in ("one", "two", "small"):
        result = _enqueue_intake(identifier)
        assert result.exit_code == 0, result.output or repr(result.exception)
    marker = {"delivery_tag": {"intake_id": "one", "file": "bag-info.txt"}}
    source = tmp_path / "one" / "bag-info.txt"
    digest = hashlib.sha256(source.read_bytes()).digest()
    size = source.stat().st_size

    def append(session, bundle, **changes):
        arguments = dict(
            bundle=bundle,
            artifactclass="photos",
            logical_asset_hash=digest,
            member_path="one/bag-info.txt",
            source_path=str(source),
            size_bytes=size,
            file_sha256=digest,
            source=source,
            metadata={},
        )
        return _append(session, **{**arguments, **changes})

    def bundle_of(session, name):
        return session.get(
            Bundle,
            session.scalar(select(BundleMember.bundle_id).where(BundleMember.member_path == name)),
        )

    with session_scope(eng) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        count = len(list(session.scalars(select(BundleMember))))
        # The public entry refuses the reserved key, and adds nothing.
        with pytest.raises(BundleStateError, match="reserved"):
            enqueue_artifact(
                session,
                artifactclass="photos",
                policy=policy,
                logical_asset_hash=digest,
                source_path=source,
                member_path="plain.txt",
                source_metadata=marker,
            )
        assert len(list(session.scalars(select(BundleMember)))) == count

        # The funnel refuses the key without its own argument, in an open unmarked bundle
        # that accepts the same member without the key.
        unmarked = bundle_of(session, "small/data/small.bin")
        assert (unmarked.status, unmarked.archive_id) == ("open", None)
        with pytest.raises(BundleStateError, match="reserved"):
            append(session, unmarked, member_path="plain.txt", metadata=dict(marker))
        _, plain, created = append(session, unmarked, member_path="plain.txt")
        assert created
        assert plain.source_metadata is None

        # A marked open bundle holding an original of the delivery accepts its tag member.
        marked = bundle_of(session, "one/data/alone.bin")
        assert (marked.status, marked.archive_id) == ("open", f"archive-{marked.id}")
        session.delete(
            session.scalars(
                select(BundleMember).where(
                    BundleMember.bundle_id == marked.id,
                    BundleMember.member_path == "one/bag-info.txt",
                )
            ).one()
        )
        marked.member_count -= 1
        marked.total_bytes -= size
        session.flush()
        with pytest.raises(BundleStateError, match="already marked"):
            append(session, marked)
        _, member, created = append(session, marked, delivery_tag=("one", "bag-info.txt"))
        assert created
        assert (member.bundle_id, member.member_path) == (marked.id, "one/bag-info.txt")
        assert member.source_metadata == marker

        # A marked open bundle holding another delivery's original, and none of this one's, refuses it.
        other = bundle_of(session, "two/data/alone.bin")
        assert (other.status, other.archive_id) == ("open", f"archive-{other.id}")
        with pytest.raises(BundleStateError, match="holds no original of delivery 'one'"):
            append(session, other, delivery_tag=("one", "bag-info.txt"))
        # The name is the delivery's own, one component, never under data/.
        for name, tag in (
            ("two/bag-info.txt", ("one", "bag-info.txt")),
            ("one/data", ("one", "data")),
            ("one/sub/bag-info.txt", ("one", "sub/bag-info.txt")),
        ):
            with pytest.raises(BundleStateError, match="is not named"):
                append(session, marked, member_path=name, delivery_tag=tag)
        assert _tag_members(session, "one").keys() == {marked.id}
    eng.dispose()


def test_t2c_a_pool_outside_the_rem_object_family_refuses_the_delivery(
    tmp_path, monkeypatch
) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    with session_scope(eng) as session:
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="shelf-pool", backend_id=backend_id, representation="d2tar-raw"))
        session.add(ArtifactClassPool(artifactclass="photos", pool_id="shelf-pool", active=True))
    _c2_register_bag(eng, tmp_path / "two-pools", {"one.bin": b"one"})
    result = _enqueue_intake("two-pools")
    assert result.exit_code == 1
    assert result.output == (
        "Error: bag-tag-config: class photos targets pool shelf-pool (d2tar-raw); "
        "tag files go only to REM-OBJECT pools\n"
    )
    with session_scope(eng) as session:
        assert _delivery_members(session, "two-pools") == []
        assert list(session.scalars(select(Bundle))) == []
    eng.dispose()


@pytest.mark.parametrize("fault", ["bag-info", "manifest", "listed-absent", "link"])
def test_t3_a_changed_tag_file_holds_the_whole_delivery(tmp_path, monkeypatch, fault) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    held = tmp_path / "changed"
    _c2_register_bag(eng, held, {"one.bin": b"one"})
    if fault == "bag-info":
        with (held / "bag-info.txt").open("a") as stream:
            stream.write("Label: changed after registration\n")
        refusal = (
            "bag-tag-hold: changed: bag-info.txt: differs from its digest in tagmanifest-sha256.txt"
        )
    elif fault == "manifest":
        with (held / "manifest-sha256.txt").open("a") as stream:
            stream.write(f"{'0' * 64}  data/added.bin\n")
        refusal = "bag-tag-hold: changed: manifest-sha256.txt: differs from the registered manifest digest"
    elif fault == "listed-absent":
        with (held / "tagmanifest-sha256.txt").open("a") as stream:
            stream.write(f"{'0' * 64}  package-index.json\n")
        refusal = f"bag-tag-hold: changed: package-index.json: is absent from {held}"
    else:
        (held / "bagit.txt").rename(held / "bagit.real")
        (held / "bagit.txt").symlink_to(held / "bagit.real")
        refusal = "bag-tag-hold: changed: bagit.txt: is a link, not a regular file"
    result = _enqueue_intake("changed")
    assert result.exit_code == 1
    assert result.output == f"Error: {refusal}\n"
    with session_scope(eng) as session:
        assert _delivery_members(session, "changed") == []
    # The held pass refuses it with the same text, which is what the window lists.
    held_pass = _enqueue_held(tmp_path, monkeypatch)
    assert held_pass.exit_code == 1
    assert f"'changed': {refusal}" in held_pass.output
    with session_scope(eng) as session:
        assert _delivery_members(session, "changed") == []
        assert session.get(Intake, "changed").retention_state == "held"
    eng.dispose()


def test_t3_files_outside_the_tag_set_change_nothing(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    held = tmp_path / "beside"
    _c2_register_bag(eng, held, {"one.bin": b"one"})
    (held / "intake.json").write_text('{"rewritten": true}\n')
    (held / "handed-over.json").write_text("{}\n")
    (held / "notes.txt").write_text("not listed\n")
    result = _enqueue_intake("beside")
    assert result.exit_code == 0, result.output or repr(result.exception)
    with session_scope(eng) as session:
        assert _delivery_members(session, "beside") == sorted(
            ["beside/data/one.bin", *(f"beside/{name}" for name in _TAG_SET)]
        )
    eng.dispose()


@pytest.mark.parametrize(
    "name", ["intake.json", "handed-over.json", ".receiving.json", "verify.json"]
)
def test_t3_a_never_tag_name_in_the_tagmanifest_is_refused(tmp_path, monkeypatch, name) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    held = tmp_path / "listed"
    _c2_register_bag(eng, held, {"one.bin": b"one"})
    (held / name).write_text("{}\n")
    digest = hashlib.sha256((held / name).read_bytes()).hexdigest()
    with (held / "tagmanifest-sha256.txt").open("a") as stream:
        stream.write(f"{digest}  {name}\n")
    result = _enqueue_intake("listed")
    assert result.exit_code == 1
    assert result.output.startswith(f"Error: bag-tag-hold: listed: {name}: ")
    with session_scope(eng) as session:
        assert _delivery_members(session, "listed") == []
    eng.dispose()


def test_t4_the_window_writes_the_tag_members_and_restore_returns_them(
    tmp_path, monkeypatch
) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    held = tmp_path / "whole"
    _c2_register_bag(eng, held, _SPANNING_FILES)
    rem_bin = resolve_rem_bin()
    night = _FixNight(eng, tmp_path, monkeypatch, real_enqueue=True)
    night.builder = lambda: RemArchiveBuilder(rem_bin=rem_bin)
    validated: list[set[str]] = []
    real_validate = archive_fanout.validate_built_members

    def validate(target, artifact, members):
        real_validate(target, artifact, members)
        validated.append({member.member_path for member in members})

    monkeypatch.setattr(archive_fanout, "validate_built_members", validate)
    result = night.run(seconds=600)
    assert result.line["enqueue_errors"] == []
    with session_scope(eng) as session:
        bundles = {bundle.id: bundle.status for bundle in session.scalars(select(Bundle))}
        assert len(bundles) == 3
        assert set(bundles.values()) == {"sealed"}
        assert sorted(result.line["flushed"]) == sorted(bundles)
        tags = _tag_members(session, "whole")
        assert set(tags) == set(bundles)
        # Every build was checked member by member against the catalogue, tag members included.
        assert len(validated) == 3
        for members in validated:
            assert {f"whole/{name}" for name in _TAG_SET} <= members
        assert set().union(*validated) == set(_delivery_members(session, "whole"))
        backend_id = session.scalar(select(Backend.id))
        for name in _TAG_SET:
            digest = resolve_member_asset_hash(
                session, artifactclass="photos", member_name=f"whole/{name}"
            )
            destination = tmp_path / f"restored-{name}"
            restore_asset(
                session,
                asset_hash=digest,
                artifactclass="photos",
                destination=destination,
                backends={backend_id: night.backend},
                extractor=RemArchiveExtractor(rem_bin),
            )
            assert destination.read_bytes() == (held / name).read_bytes()
    eng.dispose()


# --- G3: the catch-up, one complete tag set per delivery and pool (R7) -------------


def _catalogue_dump(engine) -> str:
    with sqlite3.connect(engine.url.database) as connection:
        return "\n".join(connection.iterdump())


def _catch_up(tmp_path, monkeypatch, *arguments):
    monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", str(tmp_path / "run" / "enqueue-held.lock"))
    return CliRunner().invoke(cli, ["archive", "bag-catch-up", *arguments])


def test_t5_the_catch_up_covers_every_delivery_in_every_pool(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    with session_scope(eng) as session:
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="second-pool", backend_id=backend_id, representation="rem-object-v1"))
        session.add(ArtifactClassPool(artifactclass="photos", pool_id="second-pool", active=True))
    rem_bin = resolve_rem_bin()
    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.backend_from_row", lambda row: backend)

    def flush(bundle_id: str) -> None:
        result = CliRunner().invoke(
            cli, ["archive", "bundle", "flush", bundle_id, "--rem-bin", rem_bin]
        )
        assert result.exit_code == 0, result.output or repr(result.exception)

    # The base's behaviour: originals enqueued with no tag member, then written to both pools;
    # one more delivery is enqueued and not written yet.
    with monkeypatch.context() as base:
        base.setattr(delivery_bag, "_append_delivery_tags", lambda session, intake: None)
        for identifier in ("alpha", "beta", "broken"):
            _c2_register_bag(eng, tmp_path / identifier, {"one.bin": identifier.encode()})
            assert _enqueue_intake(identifier).exit_code == 0
        with session_scope(eng) as session:
            (written_id,) = session.scalars(select(Bundle.id))
            group = session.get(Bundle, written_id).bundle_group
        flush(written_id)
        _c2_register_bag(eng, tmp_path / "unwritten", {"one.bin": b"unwritten"})
        assert _enqueue_intake("unwritten").exit_code == 0
    with session_scope(eng) as session:
        assert {copy.pool_id for copy in session.get(Bundle, written_id).copies} == {
            "second-pool",
            "shared-pool",
        }
        assert all("/data/" in name for name in session.scalars(select(BundleMember.member_path)))
    (tmp_path / "broken" / "bagit.txt").rename(tmp_path / "broken" / "bagit.aside")

    def uncovered(identifier: str) -> list[str]:
        return [
            f"{identifier} pool {pool}: uncovered: tag set joins the batch of group {group}"
            for pool in ("second-pool", "shared-pool")
        ]

    def pending(identifier: str, bundle_id: str) -> list[str]:
        return [
            f"{identifier} pool {pool}: pending: {bundle_id}"
            for pool in ("second-pool", "shared-pool")
        ]

    def bundle_ids() -> set[str]:
        with session_scope(eng) as session:
            return set(session.scalars(select(Bundle.id)))

    # The dry run lists each uncovered delivery and pool, writes nothing, and exits as --apply would.
    left = f"broken: left: bag-tag-hold: broken: bagit.txt: is absent from {tmp_path / 'broken'}"
    planned = [*uncovered("alpha"), *uncovered("beta"), left]
    before, bundles_before = _catalogue_dump(eng), bundle_ids()
    plan = _catch_up(tmp_path, monkeypatch)
    assert plan.output.splitlines() == planned
    assert plan.exit_code == 1
    assert _catalogue_dump(eng) == before

    # --apply mints one batch for the group, holding each planned delivery's set; the broken one is left.
    applied = _catch_up(tmp_path, monkeypatch, "--apply")
    assert applied.exit_code == 1
    (first_batch,) = bundle_ids() - bundles_before
    assert applied.output.splitlines() == [
        *planned,
        f"batch {first_batch}: group {group}: 2 deliveries",
    ]
    with session_scope(eng) as session:
        batch = session.get(Bundle, first_batch)
        assert (batch.status, batch.archive_id, batch.bundle_group) == (
            "open",
            f"archive-{first_batch}",
            group,
        )
        assert batch.member_count == 8
        for identifier in ("alpha", "beta"):
            assert _tag_members(session, identifier).keys() == {first_batch}
            _assert_tag_set(
                session,
                tmp_path / identifier,
                identifier,
                _tag_members(session, identifier)[first_batch],
                _TAG_SET,
            )
        assert _tag_members(session, "broken") == {}
        assert _tag_members(session, "unwritten") == {}

    # With its held folder whole again the left delivery is planned; what was done is pending.
    (tmp_path / "broken" / "bagit.aside").rename(tmp_path / "broken" / "bagit.txt")
    bundles_before = bundle_ids()
    completed = _catch_up(tmp_path, monkeypatch, "--apply")
    assert completed.exit_code == 0
    (second_batch,) = bundle_ids() - bundles_before
    done = [*pending("alpha", first_batch), *pending("beta", first_batch)]
    assert completed.output.splitlines() == [
        *done,
        *uncovered("broken"),
        f"batch {second_batch}: group {group}: 1 deliveries",
    ]

    # A rerun plans nothing, in either mode.
    done += pending("broken", second_batch)
    before, bundles_before = _catalogue_dump(eng), bundle_ids()
    for arguments in ((), ("--apply",)):
        rerun = _catch_up(tmp_path, monkeypatch, *arguments)
        assert rerun.exit_code == 0
        assert rerun.output.splitlines() == done
        assert _catalogue_dump(eng) == before
    assert bundle_ids() == bundles_before

    # A quarantined (held) tag batch covers nothing: its deliveries are planned again.
    with session_scope(eng) as session:
        session.get(Bundle, first_batch).status = "held"
    quarantined = _catch_up(tmp_path, monkeypatch)
    assert quarantined.exit_code == 0
    assert quarantined.output.splitlines() == [
        *uncovered("alpha"),
        *uncovered("beta"),
        *pending("broken", second_batch),
    ]
    with session_scope(eng) as session:
        session.get(Bundle, first_batch).status = "open"

    # Another pass holds the enqueue lock: skipped, exit 0, nothing written.
    before = _catalogue_dump(eng)
    with (tmp_path / "run" / "enqueue-held.lock").open("a+") as holder:
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        skipped = _catch_up(tmp_path, monkeypatch, "--apply")
    assert skipped.exit_code == 0
    assert skipped.output == "skipped: a window or an enqueue pass holds the lock\n"
    assert _catalogue_dump(eng) == before

    # Once the batches are written to both pools the command reports nothing: every pool is covered.
    flush(first_batch)
    flush(second_batch)
    covered = _catch_up(tmp_path, monkeypatch)
    assert (covered.exit_code, covered.output) == (0, "")
    eng.dispose()


# --- FR1: the gate's fixes ---------------------------------------------------------


def _refuse_open(monkeypatch, path: Path, code: int) -> None:
    """Make ``os.open`` of one path fail with ``code``; a chmod does not refuse a root-run suite."""
    real_open = os.open

    def faulty(target, *arguments, **options):
        if isinstance(target, (str, os.PathLike)) and os.fspath(target) == str(path):
            raise OSError(code, os.strerror(code), str(path))
        return real_open(target, *arguments, **options)

    monkeypatch.setattr(os, "open", faulty)


def _refuse_read(monkeypatch, path: Path, code: int) -> None:
    """Make the first ``os.read`` of one path's descriptor fail with ``code``."""
    real_open, real_read = os.open, os.read
    opened: set[int] = set()

    def recording(target, *arguments, **options):
        descriptor = real_open(target, *arguments, **options)
        if isinstance(target, (str, os.PathLike)) and os.fspath(target) == str(path):
            opened.add(descriptor)
        return descriptor

    def faulty(descriptor, size):
        if descriptor in opened:
            opened.discard(descriptor)
            raise OSError(code, os.strerror(code))
        return real_read(descriptor, size)

    monkeypatch.setattr(os, "open", recording)
    monkeypatch.setattr(os, "read", faulty)


def _whole_delivery(identifier: str) -> list[str]:
    """The members of a one-original delivery enqueued whole."""
    return sorted([f"{identifier}/data/one.bin", *(f"{identifier}/{name}" for name in _TAG_SET)])


def _two_fresh_deliveries(tmp_path, monkeypatch):
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    for identifier in ("a-first", "z-next"):
        _c2_register_bag(eng, tmp_path / identifier, {"one.bin": identifier.encode()})
    return eng


def test_t6_an_unreadable_tag_file_holds_one_delivery_and_the_pass_goes_on(
    tmp_path, monkeypatch
) -> None:
    eng = _two_fresh_deliveries(tmp_path, monkeypatch)
    _refuse_open(monkeypatch, tmp_path / "a-first" / "bag-info.txt", errno.EACCES)
    result = _enqueue_held(tmp_path, monkeypatch)
    assert result.exit_code == 1
    with session_scope(eng) as session:
        assert _delivery_members(session, "z-next") == _whole_delivery("z-next")
        assert _delivery_members(session, "a-first") == []
        assert session.get(Intake, "a-first").retention_state == "held"
    assert result.output == (
        "Error: refused held deliveries:\n"
        "'a-first': bag-tag-hold: a-first: bag-info.txt: cannot be read: EACCES\n"
    )
    eng.dispose()


def test_t6_a_transient_share_fault_still_ends_the_pass(tmp_path, monkeypatch) -> None:
    eng = _two_fresh_deliveries(tmp_path, monkeypatch)
    _refuse_open(monkeypatch, tmp_path / "a-first" / "bag-info.txt", errno.ESTALE)
    result = _enqueue_held(tmp_path, monkeypatch)
    assert result.exit_code == 1
    assert type(result.exception) is OSError
    assert result.exception.errno == errno.ESTALE
    assert "bag-tag-hold" not in result.output
    with session_scope(eng) as session:
        assert _delivery_members(session, "a-first") == []
        assert _delivery_members(session, "z-next") == []
    eng.dispose()


def test_t6_a_read_fault_holds_the_delivery(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _c2_register_bag(eng, tmp_path / "unread", {"one.bin": b"one"})
    _refuse_read(monkeypatch, tmp_path / "unread" / "bagit.txt", errno.EACCES)
    result = _enqueue_intake("unread")
    assert result.exit_code == 1
    assert result.output == "Error: bag-tag-hold: unread: bagit.txt: cannot be read: EACCES\n"
    with session_scope(eng) as session:
        assert _delivery_members(session, "unread") == []
    eng.dispose()


def _flush(bundle_id: str) -> None:
    result = CliRunner().invoke(
        cli, ["archive", "bundle", "flush", bundle_id, "--rem-bin", resolve_rem_bin()]
    )
    assert result.exit_code == 0, result.output or repr(result.exception)


def _written_at_the_base(tmp_path, monkeypatch, identifiers) -> tuple:
    """T5's kind of catalogue: originals enqueued with no tag member, written to two pools.

    Returns the engine, the written bundle's id and its bundle group.
    """
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    with session_scope(eng) as session:
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="second-pool", backend_id=backend_id, representation="rem-object-v1"))
        session.add(ArtifactClassPool(artifactclass="photos", pool_id="second-pool", active=True))
    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.backend_from_row", lambda row: backend)
    with monkeypatch.context() as base:
        base.setattr(delivery_bag, "_append_delivery_tags", lambda session, intake: None)
        for identifier in identifiers:
            _c2_register_bag(eng, tmp_path / identifier, {"one.bin": identifier.encode()})
            assert _enqueue_intake(identifier).exit_code == 0
    with session_scope(eng) as session:
        (written_id,) = session.scalars(select(Bundle.id))
        group = session.get(Bundle, written_id).bundle_group
    _flush(written_id)
    return eng, written_id, group


def _uncovered(identifier: str, group: str, pools=("second-pool", "shared-pool")) -> list[str]:
    return [
        f"{identifier} pool {pool}: uncovered: tag set joins the batch of group {group}"
        for pool in pools
    ]


def test_t6_the_catch_up_leaves_a_delivery_whose_tag_file_cannot_be_read(
    tmp_path, monkeypatch
) -> None:
    eng, _, group = _written_at_the_base(tmp_path, monkeypatch, ("alpha", "faulty"))
    _refuse_open(monkeypatch, tmp_path / "faulty" / "bag-info.txt", errno.EACCES)
    plan = _catch_up(tmp_path, monkeypatch)
    assert plan.output.splitlines() == [
        *_uncovered("alpha", group),
        "faulty: left: bag-tag-hold: faulty: bag-info.txt: cannot be read: EACCES",
    ]
    assert plan.exit_code == 1
    eng.dispose()


def test_t7_a_funnel_refusal_is_the_delivery_s_hold(tmp_path, monkeypatch) -> None:
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _c2_register_bag(eng, tmp_path / "moved", {"one.bin": b"one"})
    with monkeypatch.context() as base:
        base.setattr(delivery_bag, "_append_delivery_tags", lambda session, intake: None)
        assert _enqueue_intake("moved").exit_code == 0
    with session_scope(eng) as session:
        (bundle_id,) = session.scalars(select(Bundle.id))
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="second-pool", backend_id=backend_id, representation="rem-object-v1"))
        session.add(ArtifactClassPool(artifactclass="photos", pool_id="second-pool", active=True))
    # The older open bundle is of the old group: the funnel refuses the first tag member.
    result = _enqueue_intake("moved")
    assert result.exit_code == 1
    assert result.output == (
        "Error: bag-tag-hold: moved: bag-info.txt: "
        f"bundle {bundle_id!r} no longer matches the class placement\n"
    )
    with session_scope(eng) as session:
        assert _tag_members(session, "moved") == {}
        assert _delivery_members(session, "moved") == ["moved/data/one.bin"]
    eng.dispose()


def test_t7_a_refused_delivery_does_not_end_the_held_pass(tmp_path, monkeypatch) -> None:
    eng = _two_fresh_deliveries(tmp_path, monkeypatch)
    real_append = delivery_bag._append

    def refusing(session, **arguments):
        tag = arguments.get("delivery_tag")
        if tag is not None and tag[0] == "a-first":
            raise BundleStateError(f"bundle {arguments['bundle'].id!r} is not open")
        return real_append(session, **arguments)

    with monkeypatch.context() as fault:
        fault.setattr(delivery_bag, "_append", refusing)
        result = _enqueue_held(tmp_path, monkeypatch)
    assert result.exit_code == 1
    with session_scope(eng) as session:
        assert _delivery_members(session, "z-next") == _whole_delivery("z-next")
        assert _delivery_members(session, "a-first") == []
        assert list(session.scalars(select(Bundle.id))) == [
            session.scalar(select(BundleMember.bundle_id).limit(1))
        ]
    assert result.output.startswith(
        "Error: refused held deliveries:\n'a-first': bag-tag-hold: a-first: bag-info.txt: bundle "
    )
    assert result.output.endswith(" is not open\n")

    # The delivery is tried again next cycle, and enqueued whole.
    second = _enqueue_held(tmp_path, monkeypatch)
    assert second.exit_code == 0, second.output or repr(second.exception)
    assert second.output.splitlines() == ["a-first"]
    with session_scope(eng) as session:
        assert _delivery_members(session, "a-first") == _whole_delivery("a-first")
        assert _delivery_members(session, "z-next") == _whole_delivery("z-next")
    eng.dispose()


def _bundle_ids(engine) -> set[str]:
    with session_scope(engine) as session:
        return set(session.scalars(select(Bundle.id)))


def _pending(identifier: str, bundle_id: str, pools=("second-pool", "shared-pool")) -> list[str]:
    return [f"{identifier} pool {pool}: pending: {bundle_id}" for pool in pools]


def test_t8_only_a_sealed_batch_with_a_healthy_copy_covers_a_pool(tmp_path, monkeypatch) -> None:
    eng, _, group = _written_at_the_base(tmp_path, monkeypatch, ("alpha",))
    before = _bundle_ids(eng)
    assert _catch_up(tmp_path, monkeypatch, "--apply").exit_code == 0
    (batch,) = _bundle_ids(eng) - before
    _flush(batch)
    with session_scope(eng) as session:
        written = session.get(Bundle, batch)
        assert written.status == "sealed"
        assert {(copy.pool_id, copy.health, copy.deleted_at) for copy in written.copies} == {
            ("second-pool", CopyHealth.OK, None),
            ("shared-pool", CopyHealth.OK, None),
        }
    covered = _catch_up(tmp_path, monkeypatch)
    assert (covered.exit_code, covered.output) == (0, "")

    def plan_with(change, restore) -> list[str]:
        with session_scope(eng) as session:
            change(session.get(Bundle, batch))
        result = _catch_up(tmp_path, monkeypatch)
        assert result.exit_code == 0, result.output or repr(result.exception)
        with session_scope(eng) as session:
            restore(session.get(Bundle, batch))
        return result.output.splitlines()

    def set_health(pool: str, health: CopyHealth):
        def change(bundle: Bundle) -> None:
            (copy,) = [copy for copy in bundle.copies if copy.pool_id == pool]
            copy.health = health

        return change

    def set_status(status: str):
        def change(bundle: Bundle) -> None:
            bundle.status = status

        return change

    # A copy whose read-back failed covers nothing: that pool is planned, the other stays covered.
    assert plan_with(
        set_health("second-pool", CopyHealth.SUSPECT), set_health("second-pool", CopyHealth.OK)
    ) == _uncovered("alpha", group, pools=("second-pool",))
    # An aborted tag batch is no holder: planned again, not pending.
    assert plan_with(set_status("aborted"), set_status("sealed")) == _uncovered("alpha", group)
    # A sealed tag batch with no undeleted copy is not on its way to tape: planned, not pending.
    with session_scope(eng) as session:
        for copy in session.get(Bundle, batch).copies:
            copy.deleted_at = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
    before = _bundle_ids(eng)
    replanned = _catch_up(tmp_path, monkeypatch, "--apply")
    assert replanned.exit_code == 0
    (second_batch,) = _bundle_ids(eng) - before
    assert replanned.output.splitlines() == [
        *_uncovered("alpha", group),
        f"batch {second_batch}: group {group}: 1 deliveries",
    ]
    # The new open batch lists both pools: pending, beside the sealed one that covers nothing.
    rerun = _catch_up(tmp_path, monkeypatch)
    assert (rerun.exit_code, rerun.output.splitlines()) == (0, _pending("alpha", second_batch))
    eng.dispose()


def _two_groups_written_at_the_base(tmp_path, monkeypatch) -> tuple:
    """Two obligated classes with different pool sets, one delivery each, written with no tag member.

    Returns the engine, each delivery's bundle group and each delivery's pools.
    """
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    with session_scope(eng) as session:
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="second-pool", backend_id=backend_id, representation="rem-object-v1"))
        films = _install_class(session, "films", ruleset="", target_bytes=10000)
        films.handover_team_root = "/team"
        films.handover_name_rule = "label-or-id"
        session.add(ArtifactClassPool(artifactclass="films", pool_id="second-pool", active=True))
    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.backend_from_row", lambda row: backend)
    pools = {"alpha": ("shared-pool",), "gamma": ("second-pool", "shared-pool")}
    with monkeypatch.context() as base:
        base.setattr(delivery_bag, "_append_delivery_tags", lambda session, intake: None)
        for identifier, artifactclass in (("alpha", "photos"), ("gamma", "films")):
            _c2_register_bag(
                eng,
                tmp_path / identifier,
                {"one.bin": identifier.encode()},
                artifactclass=artifactclass,
            )
            assert _enqueue_intake(identifier).exit_code == 0
    with session_scope(eng) as session:
        groups = {
            name.partition("/")[0]: group
            for name, group in session.execute(
                select(BundleMember.member_path, Bundle.bundle_group).join(
                    Bundle, Bundle.id == BundleMember.bundle_id
                )
            )
        }
    assert len(set(groups.values())) == len(groups) == 2
    for bundle_id in sorted(_bundle_ids(eng)):
        _flush(bundle_id)
    return eng, groups, pools


def _fail_first_tag_append(monkeypatch, intake_id: str, error: Exception) -> list[str]:
    """Make the funnel raise ``error`` once, at the first tag member of one delivery."""
    real_append = delivery_bag._append
    raised: list[str] = []

    def failing_once(session, **arguments):
        tag = arguments.get("delivery_tag")
        if tag is not None and tag[0] == intake_id and not raised:
            raised.append(tag[1])
            raise error
        return real_append(session, **arguments)

    monkeypatch.setattr(delivery_bag, "_append", failing_once)
    return raised


@pytest.mark.parametrize("refused", [1, 0])
def test_t9_a_group_whose_fill_fails_is_rolled_back_and_the_run_goes_on(
    tmp_path, monkeypatch, refused
) -> None:
    eng, groups, pools = _two_groups_written_at_the_base(tmp_path, monkeypatch)
    # Batches are minted in group order; the fill of one group is refused once.
    by_group = sorted(groups, key=groups.__getitem__)
    faulty, sound = by_group[refused], by_group[1 - refused]
    planned = [
        line
        for identifier in ("alpha", "gamma")
        for line in _uncovered(identifier, groups[identifier], pools=pools[identifier])
    ]
    before = _bundle_ids(eng)
    with monkeypatch.context() as fault:
        refusals = _fail_first_tag_append(
            fault, faulty, BundleStateError("the bundle was claimed by a flush")
        )
        applied = _catch_up(tmp_path, monkeypatch, "--apply")
    minted = _bundle_ids(eng) - before
    assert len(minted) == 1, applied.output or repr(applied.exception)
    (first_batch,) = minted
    outcome = {
        faulty: (
            f"{faulty}: left: bag-tag-hold: {faulty}: bag-info.txt: "
            "the bundle was claimed by a flush"
        ),
        sound: f"batch {first_batch}: group {groups[sound]}: 1 deliveries",
    }
    assert applied.output.splitlines() == [*planned, *(outcome[name] for name in by_group)]
    assert applied.exit_code == 1
    assert applied.exception is None or isinstance(applied.exception, SystemExit)
    assert refusals == ["bag-info.txt"]
    with session_scope(eng) as session:
        assert _tag_members(session, sound).keys() == {first_batch}
        assert _tag_members(session, faulty) == {}

    # A rerun plans only the group that was rolled back.
    before = _bundle_ids(eng)
    rerun = _catch_up(tmp_path, monkeypatch, "--apply")
    assert rerun.exit_code == 0, rerun.output or repr(rerun.exception)
    (second_batch,) = _bundle_ids(eng) - before
    lines = {
        faulty: _uncovered(faulty, groups[faulty], pools=pools[faulty]),
        sound: _pending(sound, first_batch, pools=pools[sound]),
    }
    assert rerun.output.splitlines() == [
        *lines["alpha"],
        *lines["gamma"],
        f"batch {second_batch}: group {groups[faulty]}: 1 deliveries",
    ]
    with session_scope(eng) as session:
        assert _tag_members(session, faulty).keys() == {second_batch}
    eng.dispose()


def test_t9_a_placement_changed_after_the_plan_mints_no_batch(tmp_path, monkeypatch) -> None:
    identifiers = ("alpha", "beta")
    eng, _, group = _written_at_the_base(tmp_path, monkeypatch, identifiers)
    real_refresh = delivery_bag._refresh_delivery
    refreshed: list[str] = []

    def changing(session, identifier):
        refreshed.append(identifier)
        # The plan took the writer once per delivery; this is --apply taking it again.
        if len(refreshed) == len(identifiers) + 1:
            backend_id = session.scalar(select(Backend.id))
            session.add(
                Pool(id="third-pool", backend_id=backend_id, representation="rem-object-v1")
            )
            session.add(
                ArtifactClassPool(artifactclass="photos", pool_id="third-pool", active=True)
            )
            session.flush()
        return real_refresh(session, identifier)

    monkeypatch.setattr(delivery_bag, "_refresh_delivery", changing)
    before = _bundle_ids(eng)
    applied = _catch_up(tmp_path, monkeypatch, "--apply")
    assert _bundle_ids(eng) == before
    assert applied.output.splitlines() == [
        *_uncovered("alpha", group),
        *_uncovered("beta", group),
        "alpha: left: placement-changed",
        "beta: left: placement-changed",
    ]
    assert applied.exit_code == 1
    assert len(refreshed) == 2 * len(identifiers)
    with session_scope(eng) as session:
        assert _tag_members(session, "alpha") == _tag_members(session, "beta") == {}
    eng.dispose()


def test_t9_an_error_that_ends_the_run_still_prints_what_was_committed(
    tmp_path, monkeypatch
) -> None:
    eng, groups, pools = _two_groups_written_at_the_base(tmp_path, monkeypatch)
    first, second = sorted(groups, key=groups.__getitem__)
    before = _bundle_ids(eng)
    _fail_first_tag_append(monkeypatch, second, RuntimeError("the catalogue went away"))
    applied = _catch_up(tmp_path, monkeypatch, "--apply")
    assert type(applied.exception) is RuntimeError
    assert applied.exit_code == 1
    (first_batch,) = _bundle_ids(eng) - before
    assert applied.output.splitlines() == [
        *_uncovered("alpha", groups["alpha"], pools=pools["alpha"]),
        *_uncovered("gamma", groups["gamma"], pools=pools["gamma"]),
        f"batch {first_batch}: group {groups[first]}: 1 deliveries",
    ]
    with session_scope(eng) as session:
        assert _tag_members(session, first).keys() == {first_batch}
        assert _tag_members(session, second) == {}
    eng.dispose()


def test_t9_a_pool_outside_the_family_after_the_plan_mints_no_batch(tmp_path, monkeypatch) -> None:
    eng, _, group = _written_at_the_base(tmp_path, monkeypatch, ("alpha",))
    real_require = delivery_bag._require_rem_object_pools
    refusal = (
        "bag-tag-config: class photos targets pool shared-pool (d2tar-raw); "
        "tag files go only to REM-OBJECT pools"
    )
    checked: list[str] = []

    def refusing(session, artifactclass):
        checked.append(artifactclass)
        # The plan checked the class once for each of its two pools; this is --apply's check.
        if len(checked) == 3:
            raise delivery_bag.ArchiveEnqueueError(refusal)
        return real_require(session, artifactclass)

    monkeypatch.setattr(delivery_bag, "_require_rem_object_pools", refusing)
    before = _bundle_ids(eng)
    applied = _catch_up(tmp_path, monkeypatch, "--apply")
    assert _bundle_ids(eng) == before
    assert applied.output.splitlines() == [*_uncovered("alpha", group), f"alpha: left: {refusal}"]
    assert applied.exit_code == 1
    assert checked == ["photos"] * 3
    eng.dispose()
