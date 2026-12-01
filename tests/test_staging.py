"""Tests for archive staging transforms."""

from __future__ import annotations

import os
import struct
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine, select

from sutradhara.artifactclass_policy import (
    AppleDoubleStagingPolicy,
    StagingPolicy,
)
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Backend,
    BundleMember,
    Pool,
    StagingTransform,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier
from sutradhara.staging import StagingHeld, stage_and_enqueue_artifact


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _add_placement(s, artifactclass: str) -> None:
    backend = Backend(
        name=f"rem-{artifactclass}",
        kind=BackendKind.REM_TAPE,
        tier=BackendTier.SELF_DESCRIBING,
    )
    s.add(backend)
    s.flush()
    pool_id = f"pool-{artifactclass}"
    if s.get(Pool, pool_id) is None:
        s.add(Pool(id=pool_id, backend_id=backend.id, representation="rem-object-v1"))
    s.add(ArtifactClassPool(artifactclass=artifactclass, pool_id=pool_id, active=True))
    s.flush()


def test_c2_registered_no_transform_reads(engine, tmp_path, monkeypatch):
    """Registered originals take no payload reads; generic/transform callers still measure."""
    import hashlib

    from click.testing import CliRunner

    from sutradhara.artifactclass_policy import CompressionStagingPolicy
    from sutradhara.catalog.models import IngestItem, Intake, LogicalAsset
    from sutradhara.catalog.types import IntakeSourceKind, IntakeStatus
    from sutradhara.cli.main import cli
    from sutradhara.staging import StagingError, stage_artifact

    root = tmp_path / "registered"
    data = root / "data"
    data.mkdir(parents=True)
    source = data / "member.bin"
    payload = b"registered payload" * 10
    source.write_bytes(payload)
    digest = hashlib.sha256(payload).digest()
    import datetime as dt

    from sutradhara_receive import bag_info_metadata, write_bagit_files

    # Real tag files over the payload: the enqueue archives them beside the original.
    write_bagit_files(
        root,
        entries={"member.bin": digest.hex()},
        metadata=bag_info_metadata(
            intake_id="registered",
            source_kind="card",
            operator="C2",
            source_ref=None,
            artifactclass="photo",
            label="registered",
            started_at=dt.datetime(2026, 11, 24, tzinfo=dt.UTC),
            file_count=1,
            total_bytes=len(payload),
            skipped_count=0,
        ),
    )
    manifest_digest = hashlib.sha256((root / "manifest-sha256.txt").read_bytes()).hexdigest()
    with session_scope(engine) as session:
        policy = ArtifactClassPolicyRecord(
            artifactclass="photo",
            ruleset="",
            expect="messy",
            target_bytes=10000,
            max_age_seconds=60,
            restore_preference=["pool-photo"],
            handover_team_root="/team",
            handover_name_rule="label-or-id",
        )
        session.add(policy)
        _add_placement(session, "photo")
        session.add(LogicalAsset(content_sha256=digest, size_bytes=len(payload)))
        session.add(
            Intake(
                intake_id="registered",
                operator="C2",
                source_kind=IntakeSourceKind.CARD,
                artifactclass="photo",
                status=IntakeStatus.REGISTERED,
                manifest_path=str(root / "manifest-sha256.txt"),
                manifest_digest=manifest_digest,
                handover_team_root="/team",
            )
        )
        session.flush()
        session.add(
            IngestItem(
                intake_id="registered",
                artifactclass="photo",
                logical_asset_hash=digest,
                as_received_path="member.bin",
                virtual_path="member.bin",
                size_bytes=len(payload),
                item_metadata={
                    "source_path": str(source),
                    "payload_root": str(data),
                    "stored_member_path": "member.bin",
                },
            )
        )
    monkeypatch.setattr("sutradhara.cli.archive.make_engine", lambda: engine)
    monkeypatch.setattr(
        "sutradhara.archive_enqueue.run_rem_archive_scan",
        lambda **kwargs: {"clusters": [], "exclusions": []},
    )
    original_open = Path.open
    reads = {"opens": 0, "bytes": 0}

    class Counted:
        def __init__(self, handle):
            self.handle = handle

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return self.handle.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self.handle, name)

        def read(self, *args):
            value = self.handle.read(*args)
            reads["bytes"] += len(value)
            return value

    def counted_open(path, mode="r", *args, **kwargs):
        handle = original_open(path, mode, *args, **kwargs)
        if path == source and "r" in mode:
            reads["opens"] += 1
            return Counted(handle)
        return handle

    monkeypatch.setattr(Path, "open", counted_open)
    result = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "registered"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert reads == {"opens": 0, "bytes": 0}
    with session_scope(engine) as session:
        member = session.scalar(select(BundleMember))
        assert member.file_sha256 == digest
        assert member.size_bytes == len(payload)
        assert member.logical_asset_hash == digest

    generic = CliRunner().invoke(
        cli,
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            digest.hex(),
            str(source),
            "--scan-root",
            str(data),
        ],
    )
    assert generic.exit_code == 0, generic.output or repr(generic.exception)
    assert reads["opens"] > 0
    assert reads["bytes"] >= len(payload)
    wrong = CliRunner().invoke(
        cli,
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            (b"X" * 32).hex(),
            str(source),
            "--scan-root",
            str(data),
        ],
    )
    assert wrong.exit_code != 0
    assert "expected" in wrong.output

    for registered_hash, registered_size in (
        (digest, None),
        (None, 1),
        (b"short", 1),
        (digest, True),
        (digest, -1),
        (digest, 1.5),
    ):
        with pytest.raises(StagingError, match="complete valid pair"):
            stage_artifact(
                source_path=source,
                staging_root=tmp_path / "stage",
                policy=StagingPolicy(),
                registered_sha256=registered_hash,
                registered_size_bytes=registered_size,
            )
    # Size-based applicability uses the actual file. A stale registered size
    # cannot bypass a transform's required measured verification.
    with pytest.raises(StagingError, match="registered digest and size"):
        stage_artifact(
            source_path=source,
            staging_root=tmp_path / "drift-transform",
            policy=StagingPolicy(
                compression=CompressionStagingPolicy(codec="zstd", level=3, min_bytes=10)
            ),
            registered_sha256=digest,
            registered_size_bytes=1,
        )
    reads.update(opens=0, bytes=0)
    with session_scope(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photo")
        policy.staging_config = StagingPolicy(
            compression=CompressionStagingPolicy(codec="zstd", level=3)
        ).to_json()
        staged = stage_and_enqueue_artifact(
            session,
            artifactclass="photo",
            policy=policy,
            source_path=source,
            staging_root=tmp_path / "compressed",
            member_path="compressed.bin",
            registered_sha256=digest,
            registered_size_bytes=len(payload),
            source_metadata={
                "note": "kept",
                "stored_member_path": "forged",
                "logical_path": "forged",
                "transforms": [],
            },
        )
        assert staged.transforms
        member = session.scalar(
            select(BundleMember).where(BundleMember.member_path == staged.stored_member_path)
        )
        assert member.source_metadata["note"] == "kept"
        assert member.source_metadata["stored_member_path"] == "compressed.bin.zst"
        assert member.source_metadata["transforms"] == [
            {"kind": "zstd-file-v1", "id": session.scalar(select(StagingTransform.id))}
        ]
        assert member.source_metadata["logical_path"] == "compressed.bin"
    assert reads["opens"] > 0
    assert reads["bytes"] >= len(payload)


def test_appledouble_merge_records_transform_and_consumes_sidecar(
    engine: Engine,
    tmp_path: Path,
) -> None:
    _require_xattrs(tmp_path)
    source = tmp_path / "photo.tif"
    source.write_bytes(b"image-data")
    resource = b"resource-fork"
    finder_info = b"F" * 32
    tags = b"bplist-tag-data"
    source.with_name("._photo.tif").write_bytes(
        _appledouble(
            resource,
            finder_info,
            attrs={"com.apple.metadata:_kMDItemUserTags": tags},
        )
    )

    with session_scope(engine) as s:
        policy = ArtifactClassPolicyRecord(
            artifactclass="photo",
            ruleset="rem-object.photo.v1",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=60,
            restore_preference=[],
            staging_config=StagingPolicy(
                appledouble=AppleDoubleStagingPolicy(action="merge-to-xattrs")
            ).to_json(),
        )
        s.add(policy)
        s.flush()
        _add_placement(s, "photo")

        staged = stage_and_enqueue_artifact(
            s,
            artifactclass="photo",
            policy=policy,
            source_path=source,
            staging_root=tmp_path / "stage",
            bundle_id="bundle-photo",
        )

        members = list(s.scalars(select(BundleMember)))
        transforms = list(s.scalars(select(StagingTransform)))

    assert staged.staged_path.read_bytes() == b"image-data"
    assert not staged.staged_path.with_name("._photo.tif").exists()
    assert os.getxattr(staged.staged_path, "user.com.apple.ResourceFork") == resource
    assert os.getxattr(staged.staged_path, "user.com.apple.FinderInfo") == finder_info
    assert os.getxattr(staged.staged_path, "user.com.apple.metadata:_kMDItemUserTags") == tags
    assert [member.member_path for member in members] == ["photo.tif"]
    assert [transform.kind for transform in transforms] == ["appledouble-merge-v1"]
    assert transforms[0].reversible is False
    assert transforms[0].result["merged"] is True
    assert transforms[0].result["consumed_sidecar"] is True
    assert "user.com.apple.metadata:_kMDItemUserTags" in transforms[0].result["xattrs"]


def test_malformed_appledouble_holds_open_bundle(
    engine: Engine,
    tmp_path: Path,
) -> None:
    _require_xattrs(tmp_path)
    source = tmp_path / "photo.tif"
    source.write_bytes(b"image-data")
    source.with_name("._photo.tif").write_bytes(b"not-appledouble")

    with session_scope(engine) as s:
        policy = ArtifactClassPolicyRecord(
            artifactclass="photo",
            ruleset="rem-object.photo.v1",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=60,
            restore_preference=[],
            staging_config=StagingPolicy(
                appledouble=AppleDoubleStagingPolicy(action="merge-to-xattrs")
            ).to_json(),
        )
        s.add(policy)
        s.flush()
        _add_placement(s, "photo")

        with pytest.raises(StagingHeld):
            stage_and_enqueue_artifact(
                s,
                artifactclass="photo",
                policy=policy,
                source_path=source,
                staging_root=tmp_path / "stage",
                bundle_id="bundle-held",
            )


def test_appledouble_sidecar_source_holds_instead_of_enqueuing(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "photo.tif"
    source.write_bytes(b"image-data")
    sidecar = tmp_path / "._photo.tif"
    sidecar.write_bytes(b"metadata")

    with session_scope(engine) as s:
        policy = ArtifactClassPolicyRecord(
            artifactclass="photo",
            ruleset="rem-object.photo.v1",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=60,
            restore_preference=[],
            staging_config=StagingPolicy(
                appledouble=AppleDoubleStagingPolicy(action="merge-to-xattrs")
            ).to_json(),
        )
        s.add(policy)
        s.flush()
        _add_placement(s, "photo")

        with pytest.raises(StagingHeld) as raised:
            stage_and_enqueue_artifact(
                s,
                artifactclass="photo",
                policy=policy,
                source_path=sidecar,
                staging_root=tmp_path / "stage",
                bundle_id="bundle-photo",
            )
        members = list(s.scalars(select(BundleMember)))

    cluster = raised.value.summary["clusters"][0]
    assert cluster["reason"] == "appledouble-sidecar-consumed"
    assert members == []


def _require_xattrs(tmp_path: Path) -> None:
    probe = tmp_path / "probe"
    probe.write_bytes(b"")
    try:
        os.setxattr(probe, "user.sutradhara-test", b"ok")
    except OSError as exc:
        pytest.skip(f"filesystem does not support user xattrs: {exc}")


def _appledouble(
    resource: bytes,
    finder_info: bytes,
    *,
    attrs: dict[str, bytes] | None = None,
) -> bytes:
    assert len(finder_info) == 32
    header_len = 26 + 2 * 12
    resource_offset = header_len
    finder_offset = resource_offset + len(resource)
    finder_payload = finder_info + _appledouble_attr_blob(finder_offset + len(finder_info), attrs)
    header = struct.pack(">II16sH", 0x00051607, 0x00020000, b"\0" * 16, 2)
    entries = b"".join(
        [
            struct.pack(">III", 2, resource_offset, len(resource)),
            struct.pack(">III", 9, finder_offset, len(finder_payload)),
        ]
    )
    return header + entries + resource + finder_payload


def _appledouble_attr_blob(finder_info_end: int, attrs: dict[str, bytes] | None) -> bytes:
    if not attrs:
        return b""
    pad = b"\0\0"
    attr_start = finder_info_end + len(pad)
    header_size = 36
    entries = bytearray()
    data = bytearray()
    names_and_values = [(name.encode("utf-8") + b"\0", value) for name, value in attrs.items()]
    data_start = (
        attr_start + header_size + sum(_align4(11 + len(name)) for name, _value in names_and_values)
    )
    for name, value in names_and_values:
        value_offset = data_start + len(data)
        entries.extend(struct.pack(">IIHB", value_offset, len(value), 0, len(name)))
        entries.extend(name)
        entries.extend(b"\0" * (_align4(11 + len(name)) - 11 - len(name)))
        data.extend(value)
    header = struct.pack(
        ">IIIII3IHH",
        0x41545452,
        0,
        header_size + len(entries) + len(data),
        data_start,
        len(data),
        0,
        0,
        0,
        0,
        len(names_and_values),
    )
    return pad + header + bytes(entries) + bytes(data)


def _align4(value: int) -> int:
    return (value + 3) & ~3


@pytest.mark.parametrize("actual_size", [7, 20, 40])
def test_fr1_compression_uses_actual_size(tmp_path, monkeypatch, actual_size):
    """One applicability decision governs both the no-read path and compression."""
    import hashlib

    from sutradhara.artifactclass_policy import CompressionStagingPolicy
    from sutradhara.staging import StagingError, stage_artifact

    registered = b"R" * (40 if actual_size == 7 else 7)
    source = tmp_path / "original.bin"
    source.write_bytes(b"A" * actual_size)
    digest = hashlib.sha256(registered).digest()
    opened = []
    original_open = Path.open

    def counted(path, *args, **kwargs):
        if path == source:
            opened.append(path)
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", counted)
    kwargs = dict(
        source_path=source,
        staging_root=tmp_path / "stage",
        policy=StagingPolicy(
            compression=CompressionStagingPolicy(codec="zstd", level=3, min_bytes=20)
        ),
        registered_sha256=digest,
        registered_size_bytes=len(registered),
    )
    if actual_size >= 20:
        with pytest.raises(StagingError, match="registered digest and size"):
            stage_artifact(**kwargs)
        assert opened
    else:
        staged = stage_artifact(**kwargs)
        assert staged.transforms == ()
        assert opened == []
        assert staged.staged_path == source
        assert staged.logical_sha256 == staged.staged_sha256 == digest
        assert staged.logical_size_bytes == staged.staged_size_bytes == len(registered)
