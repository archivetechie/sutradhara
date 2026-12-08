"""Bind gRPC read-back evidence to the exact delivery registration encounters.

Only a complete agreement authorizes substituting receipt hashes in the existing
BagIt walk. EvidenceMiss requests that registration perform its ordinary full
read; database faults and transient share failures retain their usual handling.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy.orm import Session

from sutradhara import handover_fs
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.grpc.status import source_is_partial
from sutradhara_receive import (
    MANIFEST_NAME,
    BagValidationResult,
    ReceiveError,
    canonicalize_manifest_path,
    manifest_digest,
    read_manifest_sha256,
)
from sutradhara_receive.transient import ShareTransientError, is_transient_share_error

if TYPE_CHECKING:
    from sutradhara.grpc.store import GrpcIntake


class EvidenceMiss(Exception):
    """The first agreement member that requires ordinary registration validation."""

    def __init__(self, member: str) -> None:
        super().__init__(member)
        self.member = member


def read_ledger(intake_dir: Path) -> tuple[dict[str, dict[str, Any]], list[Any]]:
    """Return latest complete records and every complete line's server session.

    Keep the historical parser's conversions even on superseded records: a bad
    complete line must still fail its readers. A torn final line is ignored.
    The mappings retain decoded values so admission can validate bound types.
    """
    path = intake_dir / "receive-receipts.jsonl"
    latest: dict[str, dict[str, Any]] = {}
    sessions: list[Any] = []
    if not path.exists():
        return latest, sessions
    data = path.read_bytes()
    text = data[: data.rfind(b"\n") + 1].decode("utf-8")
    for line in text.splitlines():
        if not line:
            continue
        payload = json.loads(line)
        relpath = canonicalize_manifest_path(str(payload["relpath"]))
        str(payload["server_sha256"])
        int(payload["bytes"])
        readback = payload.get("readback_sha256")
        if readback is not None:
            str(readback)
        latest[relpath] = payload
        sessions.append(payload.get("server_session"))
    return latest, sessions


@contextmanager
def _member(name: str) -> Iterator[None]:
    """Classify only record/metadata operations, never the validation walk or SQL."""
    try:
        yield
    except (
        ValueError,
        KeyError,
        TypeError,
        UnicodeDecodeError,
        OverflowError,
        ReceiveError,
        OSError,
    ) as exc:
        if is_transient_share_error(exc):
            raise ShareTransientError(str(exc)) from exc
        if isinstance(exc, OSError) and name not in {"G5", "G6", "G9"}:
            raise
        raise EvidenceMiss(name) from exc


def _require(agrees: bool, member: str) -> None:
    if not agrees:
        raise EvidenceMiss(member)


def payload_hash(
    session: Session,
    root: Path,
    row: GrpcIntake | None,
    *,
    expected_relpaths: set[str],
) -> Callable[[Path, str, os.stat_result], str]:
    """Check G2-G7 and G12, then supply G8 to the strict payload walk."""
    with _member("G2"):
        if row is None:
            raise EvidenceMiss("G2")
        _require(
            row.state == "committed"
            and isinstance(row.commit_session, str)
            and bool(row.commit_session)
            and isinstance(row.manifest_digest, str)
            and bool(row.manifest_digest),
            "G2",
        )
        try:
            stored_root = (Path(row.landing_root) / row.intake_id).resolve()
        except (RuntimeError, OSError) as exc:
            if is_transient_share_error(exc):
                raise ShareTransientError(str(exc)) from exc
            raise EvidenceMiss("G2") from exc
        _require(stored_root == root, "G2")
    # SQL exceptions must propagate, even if an underlying driver uses one of
    # the record exception types handled by _member.
    _require(session.get(Intake, row.intake_id) is None, "G3")
    with _member("G4"):
        count = row.committed_file_count
        _require(
            type(count) is int
            and count >= 0
            and type(row.readback_file_count) is int
            and count == row.readback_file_count,
            "G4",
        )
    with _member("G5"):
        latest, sessions = read_ledger(root)
        _require(all(value == row.commit_session for value in sessions), "G5")
        for record in latest.values():
            _require(
                isinstance(record["server_sha256"], str)
                and record.get("readback_sha256") == record["server_sha256"]
                and type(record["ino"]) is int
                and record["ino"] >= 0
                and type(record["mtime_ns"]) is int,
                "G5",
            )
    with _member("G6"):
        manifest = read_manifest_sha256(root / MANIFEST_NAME)
        _require(
            manifest.keys() == latest.keys()
            and len(latest) == count
            and all(manifest[path] == record["server_sha256"] for path, record in latest.items()),
            "G6",
        )
    with _member("G7"):
        entries = []
        for relpath, record in latest.items():
            _require(type(record["bytes"]) is int and record["bytes"] >= 0, "G7")
            entries.append(
                {
                    "relpath": relpath,
                    "client_sha256": record["server_sha256"],
                    "bytes": record["bytes"],
                }
            )
        _require(manifest_digest(entries) == row.manifest_digest, "G7")
        expected_relpaths.update(latest)

    policy = session.get(ArtifactClassPolicyRecord, row.artifactclass)
    _require(
        source_is_partial(session, row.intake_id)
        or (policy is not None and policy.handover_team_root is not None),
        "G12",
    )

    def from_receipt(path: Path, relpath: str, named: os.stat_result) -> str:
        # No record-error catch belongs here: only EvidenceMiss may leave the
        # walk as a request to retry using the ordinary validator.
        record = latest.get(canonicalize_manifest_path(relpath))
        if record is None:
            raise EvidenceMiss("G8")
        _require(
            (record["ino"], record["bytes"], record["mtime_ns"])
            == (named.st_ino, named.st_size, named.st_mtime_ns),
            "G8",
        )
        return str(record["server_sha256"])

    return from_receipt


def after_walk(
    root: Path,
    sentinel: dict[str, Any],
    validation: BagValidationResult,
    *,
    expected_relpaths: set[str],
) -> None:
    """Require server inode numbers, valid BagIt checks and bound identity (G9-G11)."""
    # FileReceipt.relpath is the exact relpath supplied to from_receipt. Do not
    # canonicalize it here: that would erase a leading data/ alias.
    walked = [record.relpath for record in validation.actual_records]
    _require(len(walked) == len(expected_relpaths) and set(walked) == expected_relpaths, "D4")
    # Existing SUTRA_SHARE_KIND defaults to cifs; local uses its own inode numbers.
    with _member("G9"):
        _require(
            handover_fs.storage_kind() == "local" or handover_fs.share_identity(root).server_inodes,
            "G9",
        )
    _require(validation.valid, "G10")
    # The queried row's primary key is root.name (G2). This also protects direct
    # CLI/HTTP registration, which does not use the watcher's attempt check.
    _require(
        validation.metadata.get("Intake-Id") == root.name
        and sentinel.get("intake_id") == root.name,
        "G11",
    )
