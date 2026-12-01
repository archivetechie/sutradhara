"""Expose a finished share folder to the existing registration funnel.

Adoption hashes in place, creates only its five description files, then moves
source and wrapper with two no-replace renames. It never registers or copies
payloads. Uncertain rename outcomes and prior residue are inspection-only.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import stat
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from sutradhara import handover_fs
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.delivery_bag import _receive_start_labels
from sutradhara.grpc.servicer import _mint_intake_id
from sutradhara.grpc.store import GrpcIntake
from sutradhara_receive import (
    BAG_PROFILE,
    ReceiveError,
    bag_info_metadata,
    bag_info_text,
    bagit_manifest_text,
    canonicalize_filesystem_path,
    canonicalize_manifest_path,
    hash_payload_tree,
    read_bag_info,
    tagmanifest_text,
)
from sutradhara_receive.core import (
    BAGIT_TEXT,
    INTAKE_ID_ALPHABET,
    INTAKE_ID_SUFFIX_LENGTH,
    _is_package_boundary,
    format_intake_id,
)

# The refusal of a name another delivery already has: the reason, then the next action.
NAME_TAKEN_REFUSAL = (
    "Another delivery already has this name (capital letters are ignored).",
    "Choose another name.",
)


@dataclass(frozen=True)
class AdoptionResult:
    """An exposed delivery awaiting watcher registration, with durability warnings."""

    intake_id: str
    path: Path
    warning: str | None


class AdoptionRefused(ValueError):
    """Read-only admission refused; source and landing were not changed."""

    def __init__(
        self, message: str, *, code: str = "refused", problems: tuple[str, ...] = ()
    ) -> None:
        super().__init__(message)
        self.code = code
        self.problems = problems


class AdoptionFailed(RuntimeError):
    """Operational failure, with observed paths for the archive administrator."""


def effective_name(label: str | None, folder_name: str) -> str:
    """The name a delivery gets: the label without surrounding space, else the folder's own."""
    stripped = label.strip() if label is not None else ""
    return stripped if stripped else folder_name


def name_key(name: str) -> str:
    """What two names are compared by: canonical normalisation around full case folding."""
    return unicodedata.normalize("NFC", unicodedata.normalize("NFD", name).casefold())


def _lstat(path: Path) -> os.stat_result:
    return path.lstat()


def _device(path: Path) -> int:
    return _lstat(path).st_dev


def _identity(path: Path) -> tuple[int, int]:
    found = _lstat(path)
    if not stat.S_ISDIR(found.st_mode):
        raise ValueError(f"not a real directory: {str(path)!r}")
    return found.st_dev, found.st_ino


def _rename(source: Path, destination: Path) -> None:
    handover_fs.rename_noreplace(source, destination)


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _real_directory(path: Path, *, code: str = "configuration") -> Path:
    """Inspect every supplied component before normalizing dot-dot spelling."""
    raw = path.absolute()
    for parent in [*reversed(raw.parents), raw]:
        try:
            _identity(parent)
        except (OSError, ValueError) as exc:
            raise AdoptionRefused(f"invalid directory {str(parent)!r}: {exc}", code=code) from exc
    return Path(os.path.abspath(raw))


def _ancestors(path: Path) -> tuple[Path, ...]:
    return (path, *path.parents)


def _path_key(path: Path) -> tuple[str, ...]:
    return tuple(part.casefold() for part in path.parts)


def _contains(parent: Path, child: Path) -> bool:
    parent_key = _path_key(parent)
    child_key = _path_key(child)
    return child_key[: len(parent_key)] == parent_key


def _check_roots(source: Path, roots: tuple[Path, ...]) -> None:
    share, landing, *protected = roots
    if not _contains(share, source) or _path_key(source) == _path_key(share):
        raise AdoptionRefused(
            f"source must be strictly under share: {str(source)!r}", code="location"
        )
    if _identity(source) == _identity(share):
        raise AdoptionRefused("source aliases the share root", code="location")
    if _device(source) != _device(landing):
        raise AdoptionRefused("source and landing devices differ", code="location")
    source_ancestors = {_identity(p) for p in _ancestors(source)}
    if _identity(share) not in source_ancestors:
        raise AdoptionRefused(
            "source is not beneath the configured share directory", code="location"
        )
    overlap = _overlaps_protected(source, (landing, *protected))
    if overlap is not None:
        raise AdoptionRefused(
            f"source overlaps protected root {str(overlap)!r}", code="protected_area"
        )


def _overlaps_protected(source: Path, roots: tuple[Path, ...]) -> Path | None:
    """Return the first lexical or directory-identity overlap, without following links."""
    source_ancestors = {_identity(p) for p in _ancestors(source)}
    source_identity = _identity(source)
    for root in roots:
        if (
            _contains(root, source)
            or _contains(source, root)
            or _identity(root) in source_ancestors
            or source_identity in {_identity(p) for p in _ancestors(root)}
        ):
            return root
    return None


def _kind(found: os.stat_result) -> str:
    if stat.S_ISDIR(found.st_mode):
        return "directory"
    if stat.S_ISREG(found.st_mode):
        return "file"
    if stat.S_ISLNK(found.st_mode):
        return "symlink"
    return "special"


def _residue(landing: Path) -> None:
    """List every matching entry, without interpreting ownership or following links."""
    lines = []
    entries: list[os.DirEntry[str]] = []
    try:
        with os.scandir(landing) as scan:
            try:
                entries.extend(scan)
            except OSError as exc:
                lines.append(f"{str(landing)!r}: listing error: {exc}")
    except OSError as exc:
        lines.append(f"{str(landing)!r}: listing error: {exc}")
    for entry in sorted(entries, key=lambda entry: entry.name):
        if not entry.name.casefold().startswith(".adopt-"):
            continue
        path = landing / entry.name
        children = []
        real_data = False
        try:
            found = _lstat(path)
            lines.append(f"{str(path)!r}: type={_kind(found)} size={found.st_size}")
            if stat.S_ISDIR(found.st_mode):
                try:
                    with os.scandir(path) as scan:
                        children = sorted(scan, key=lambda child: child.name)
                except OSError as exc:
                    lines.append(f"  listing error: {exc}")
                for child in children:
                    try:
                        found = _lstat(path / child.name)
                        lines.append(f"  {child.name!r}: type={_kind(found)} size={found.st_size}")
                        if child.name == "data" and stat.S_ISDIR(found.st_mode):
                            real_data = True
                    except OSError as exc:
                        lines.append(f"  {child.name!r}: listing error: {exc}")
        except OSError as exc:
            lines.append(f"{str(path)!r}: listing error: {exc}")
        lines.append(f"  real data directory: {real_data}")
    if lines:
        raise AdoptionRefused(
            "\n".join([*lines, "send this listing to the archive administrator"]),
            code="adoption_residue",
        )


def _registered_form(label: str) -> str:
    """A receive's label as it will be registered: as the bag stores it and reads it back.

    The bag writers put one space for each line break of a value; the readers strip it.
    """
    return label.replace("\r", " ").replace("\n", " ").strip()


def _landing_label(child: Path) -> str | None:
    """The name a folder in the landing root holds: bag-info's, else its receive's label."""
    # The marker is read first. Every producer publishes bag-info before it removes the
    # marker, so a marker absent at this read means bag-info is already there for the next.
    try:
        receiving = json.loads((child / ".receiving.json").read_text(encoding="utf-8"))
    except (OSError, ReceiveError, ValueError, RecursionError):
        # RecursionError: a marker nested too deep to decode gives no label.
        receiving = None
    marked = receiving.get("label") if isinstance(receiving, dict) else None
    marked = _registered_form(marked) if isinstance(marked, str) else None
    try:
        label = read_bag_info(child / "bag-info.txt").get("Label")
    except (OSError, ReceiveError, ValueError):
        label = None
    return label or marked or None


def _held_name_keys(engine: Engine, landing_root: Path) -> set[str]:
    """Keys of every name a delivery holds, compared in Python and never in SQL.

    Holders: every catalogued delivery whatever its state; every desk receive that was
    not aborted; every folder directly in the landing root, a receive still copying
    included, except the leftover of an aborted desk receive.
    """
    with Session(engine) as session:
        labels = list(session.scalars(select(Intake.label)))
        desk = session.execute(
            select(GrpcIntake.intake_id, GrpcIntake.state, GrpcIntake.label)
        ).all()
    aborted = {identifier for identifier, state, _ in desk if state == "aborted"}
    names = [label for label in labels if label]
    # A desk row stores its label as it was sent; the name it holds is the registered form.
    held = (_registered_form(label) for _, state, label in desk if state != "aborted" and label)
    names.extend(name for name in held if name)
    try:
        with os.scandir(landing_root) as scan:
            children = list(scan)
    except OSError as exc:
        # The text `_residue` gives for the same failure, a moment earlier.
        raise AdoptionRefused(
            f"{str(landing_root)!r}: listing error: {exc}\nsend this listing to the archive administrator",
            code="adoption_residue",
        ) from exc
    for child in children:
        if child.name.startswith(".") or child.name in aborted:
            continue
        try:
            if not child.is_dir(follow_symlinks=False):
                continue
        except OSError:
            continue
        label = _landing_label(landing_root / child.name)
        if label:
            names.append(label)
    return {name_key(name) for name in names}


def _representable(value: str) -> bool:
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return not any(
        ord(char) < 32 or 127 <= ord(char) <= 159 or char in "\u2028\u2029" for char in value
    )


def _inventory(
    source: Path, payload_root: Path, *, open_probe: bool = True
) -> tuple[tuple[str, str, int, int], ...]:
    """Collect failures across readable branches, including directory-only names.

    `open_probe=False` leaves out the read-only open of each regular file and nothing
    else: the rows, their order and every other refusal are the same. Adoption never
    passes it; only a listing, which moves nothing, may.
    """
    rows: list[tuple[str, str, int, int]] = []
    errors: dict[str, set[str]] = {}
    keys: dict[str, list[str]] = {}
    pending = [source]
    source_device = _device(source)
    regular_count = 0

    def bad(path: str, reason: str) -> None:
        errors.setdefault(path, set()).add(reason)

    if _is_package_boundary(source.name):
        bad(".", "native package root")
    if not _representable(str(payload_root)):
        bad(".", "eventual payload-root is not UTF-8/control-safe")
    while pending:
        directory = pending.pop()
        relative_dir = directory.relative_to(source).as_posix()
        try:
            with os.scandir(directory) as scan:
                entries = []
                try:
                    for entry in scan:
                        entries.append(entry)
                except OSError as exc:
                    bad(relative_dir, f"traversal error: {exc}")
        except OSError as exc:
            bad(relative_dir, f"traversal error: {exc}")
            continue
        for entry in sorted(entries, key=lambda entry: entry.name):
            path = directory / entry.name
            relative = path.relative_to(source).as_posix()
            if directory == source and entry.name.casefold() == "data":
                bad(relative, "top-level data is reserved")
            if not _representable(relative):
                bad(relative, "line boundary, control or non-UTF-8 path")
            if not _representable(str(payload_root / relative)):
                bad(relative, "eventual physical/archive path is not UTF-8/control-safe")
            try:
                filesystem = canonicalize_filesystem_path(path, source)
                manifest = canonicalize_manifest_path(relative)
                keys.setdefault(filesystem, []).append(relative)
                if relative != filesystem or relative != manifest:
                    bad(relative, "canonical name changes")
            except (ReceiveError, ValueError, UnicodeError) as exc:
                bad(relative, f"name rejected by registration: {exc}")
            try:
                found = _lstat(path)
            except OSError as exc:
                bad(relative, f"stat error: {exc}")
                continue
            kind = _kind(found)
            rows.append((relative, kind, found.st_size, found.st_mtime_ns))
            if kind == "directory":
                if _is_package_boundary(relative):
                    bad(relative, "native package directory")
                if _device(path) != source_device:
                    bad(relative, "nested different-device directory")
                else:
                    pending.append(path)
            elif kind == "file":
                regular_count += 1
                if open_probe:
                    try:
                        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                        os.close(descriptor)
                    except OSError as exc:
                        bad(relative, f"read-only open denied: {exc}")
            else:
                bad(relative, f"unsupported {kind}")
    for paths in keys.values():
        if len(paths) > 1:
            for member in paths:
                bad(member, "canonical path collision")
    if not regular_count:
        bad(".", "source contains no regular file")
    if errors:
        names = sorted(errors)
        lines = [f"{name!r}: {'; '.join(sorted(errors[name]))}" for name in names[:50]]
        lines.append(f"{max(0, len(names) - 50)} additional offending paths")
        raise AdoptionRefused("\n".join(lines), code="folder_contents", problems=tuple(errors))
    return tuple(sorted(rows))


def _metadata(
    source: Path,
    label: str,
    identifier: str,
    operator: str,
    artifactclass: str,
    now: dt.datetime,
    count: int,
    size: int,
) -> dict[str, str]:
    # Adoption's start, in site time: Bagging-Date is the site date. The labels
    # join before the round-trip check below, so that guard covers them.
    started_at, site_labels = _receive_start_labels(now)
    metadata = bag_info_metadata(
        intake_id=identifier,
        source_kind="share",
        operator=operator,
        source_ref=str(source),
        artifactclass=artifactclass,
        label=label,
        started_at=started_at,
        file_count=count,
        total_bytes=size,
        skipped_count=0,
    )
    metadata.update(site_labels)
    if not operator:
        raise AdoptionRefused("operator must not be empty", code="configuration")
    for name in ("Operator", "Artifact-Class", "Label", "Source-Ref"):
        value = metadata[name]
        if value != value.strip() or len(value.splitlines()) != 1 or not _representable(value):
            raise AdoptionRefused(
                f"{name} cannot round-trip through bag-info normalization", code="metadata"
            )
    # No file write: compare the text builder to the reader's single-line
    # key/value normalization, after rejecting continuation/line boundaries.
    parsed = {}
    for line in bag_info_text(metadata).splitlines():
        key, separator, value = line.partition(":")
        if not separator:
            raise AdoptionRefused("bag-info normalization lost a label", code="metadata")
        parsed[key.strip()] = value.strip()
    if parsed != metadata:
        raise AdoptionRefused(
            "metadata cannot round-trip through bag-info normalization", code="metadata"
        )
    return metadata


@dataclass(frozen=True)
class FolderInspection:
    """Read-only inventory and revision used by the incoming-folder console."""

    revision: str
    size_bytes: int
    file_count: int
    last_changed_at: dt.datetime
    rows: tuple[tuple[str, str, int, int], ...]


def inventory_revision(rows: tuple[tuple[str, str, int, int], ...]) -> str:
    """Identify names, kinds, sizes and times; this is not a content hash."""
    encoded = json.dumps(
        [list(row) for row in rows], ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8", "surrogateescape")
    return hashlib.sha256(encoded).hexdigest()


def inspect_folder(
    folder: Path,
    *,
    landing_root: Path,
    share_root: Path,
    restored_root: Path,
    previews_root: Path,
    artifactclass: str,
    operator: str,
    label: str,
    engine: Engine,
    open_probe: bool = True,
) -> FolderInspection:
    """Run adoption's admission checks without minting, collisions, hashing or writes.

    `open_probe=False` is for a listing only: it leaves out the read-only open of each
    file (see `_inventory`), so a file that cannot be opened is found by the detail and
    by a Receive, not by the listing.
    """
    now = dt.datetime.now(dt.UTC)
    with Session(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, artifactclass)
        if policy is None or not policy.handover_team_root:
            raise AdoptionRefused(
                "artifactclass is absent or has no hand-over team root", code="configuration"
            )
        team_root = Path(policy.handover_team_root)
    roots = tuple(
        _real_directory(p)
        for p in (share_root, landing_root, team_root, restored_root, previews_root)
    )
    share_root, landing_root, team_root, restored_root, previews_root = roots
    _residue(landing_root)
    source = _real_directory(folder, code="not_a_folder")
    _check_roots(source, roots)
    identifier = format_intake_id(
        operator, now, dt.UTC, INTAKE_ID_ALPHABET[0] * INTAKE_ID_SUFFIX_LENGTH
    )
    if not handover_fs.safe_component(identifier):
        raise AdoptionRefused(
            "operator slug yields an unsafe intake id or exceeds 200 UTF-8 bytes",
            code="configuration",
        )
    _metadata(source, label, identifier, operator, artifactclass, now, 0, 0)
    payload_root = landing_root / identifier / "data"
    # The probing call keeps its two-argument form; the keyword goes only with a listing.
    rows = (
        _inventory(source, payload_root)
        if open_probe
        else _inventory(source, payload_root, open_probe=False)
    )
    latest = max(row[3] for row in rows)
    return FolderInspection(
        revision=inventory_revision(rows),
        size_bytes=sum(size for _, kind, size, _ in rows if kind == "file"),
        file_count=sum(kind == "file" for _, kind, _, _ in rows),
        last_changed_at=dt.datetime.fromtimestamp(latest // 1_000_000_000, dt.UTC)
        + dt.timedelta(microseconds=(latest % 1_000_000_000) // 1000),
        rows=rows,
    )


def _observe(paths: tuple[Path, ...]) -> str:
    lines = []
    for path in dict.fromkeys(paths):
        try:
            found = _lstat(path)
            state = f"type={_kind(found)} device={found.st_dev} inode={found.st_ino}"
        except FileNotFoundError:
            state = "absent"
        except OSError as exc:
            state = f"lstat error: {exc}"
        lines.append(f"{str(path)!r}: {state}")
    return "\n".join([*lines, "send this text to the archive administrator"])


def _adopt_intake(
    folder: Path,
    *,
    landing_root: Path,
    share_root: Path,
    restored_root: Path,
    previews_root: Path,
    artifactclass: str,
    operator: str,
    engine: Engine,
    label: str | None = None,
    expected_revision: str | None = None,
    progress: Callable[[int, int], None] | None = None,
) -> AdoptionResult:
    """Admit and expose an ordinary folder, using a caller-supplied read-only engine."""
    now = dt.datetime.now(dt.UTC)
    # End both policy and collision reads before any filesystem mutation.
    with Session(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, artifactclass)
        if policy is None or not policy.handover_team_root:
            raise AdoptionRefused(
                "artifactclass is absent or has no hand-over team root", code="configuration"
            )
        team_root = Path(policy.handover_team_root)
    roots = tuple(
        _real_directory(p)
        for p in (share_root, landing_root, team_root, restored_root, previews_root)
    )
    share_root, landing_root, team_root, restored_root, previews_root = roots
    _residue(landing_root)
    source = _real_directory(folder, code="not_a_folder")
    _check_roots(source, roots)
    try:
        identifier = _mint_intake_id(operator, now, landing_root, engine)
    except (OSError, RuntimeError, ValueError) as exc:
        raise AdoptionRefused(f"cannot mint intake id: {exc}", code="configuration") from exc
    if not handover_fs.safe_component(identifier):
        raise AdoptionRefused(
            "operator slug yields an unsafe intake id or exceeds 200 UTF-8 bytes",
            code="configuration",
        )
    final = landing_root / identifier
    wrapper = landing_root / f".adopt-{identifier}"
    try:
        _lstat(final)
    except FileNotFoundError:
        pass
    else:
        raise AdoptionRefused(
            f"intake id already exists on disk: {identifier!r}", code="id_collision"
        )
    with Session(engine) as session:
        for table in (Intake, GrpcIntake):
            if (
                session.scalar(select(table.intake_id).where(table.intake_id == identifier))
                is not None
            ):
                raise AdoptionRefused(
                    f"intake id already exists in {table.__tablename__}: {identifier!r}",
                    code="id_collision",
                )
    name = effective_name(label, source.name)
    if name_key(name) in _held_name_keys(engine, landing_root):
        raise AdoptionRefused(" ".join(NAME_TAKEN_REFUSAL), code="name_taken")
    metadata = _metadata(
        source,
        name,
        identifier,
        operator,
        artifactclass,
        now,
        0,
        0,
    )
    before = _inventory(source, final / "data")
    if expected_revision is not None and inventory_revision(before) != expected_revision:
        raise AdoptionRefused(
            "source inventory differs from the selected revision", code="folder_changed"
        )
    identity = _identity(source)
    locations = (source, wrapper, final, wrapper / "data", final / "data")
    try:
        receipts = hash_payload_tree(source, reject_native_packages=True, progress=progress)
        actual = [(r.relpath, r.size_bytes) for r in receipts]
        expected = [(name, size) for name, kind, size, _ in before if kind == "file"]
        if sorted(actual) != expected:
            raise ValueError("hash receipts do not match the complete source inventory")
    except Exception as exc:
        raise AdoptionFailed(f"{exc}\n{_observe(locations)}") from exc
    metadata["Payload-Oxum"] = f"{sum(r.size_bytes for r in receipts)}.{len(receipts)}"
    owned: list[Path] = []
    made_wrapper = False
    called_move = False
    exposed = False
    warnings: list[str] = []

    def sync(path: Path) -> None:
        try:
            _sync_directory(path)
        except OSError as exc:
            if exc.errno not in {errno.EINVAL, errno.ENOTSUP}:
                raise
            if not warnings:
                warnings.append(
                    "directory sync unsupported; pathname durability after power loss is not guaranteed"
                )

    def create(name: str, text: str) -> None:
        path = wrapper / name
        with path.open("xb") as stream:
            owned.append(path)
            stream.write(text.encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())

    try:
        wrapper.mkdir()
        made_wrapper = True
        sync(landing_root)
        create("bagit.txt", BAGIT_TEXT)
        create("bag-info.txt", bag_info_text(metadata))
        create(
            "manifest-sha256.txt", bagit_manifest_text({r.relpath: r.sha256_hex for r in receipts})
        )
        create(
            "tagmanifest-sha256.txt",
            tagmanifest_text(wrapper, ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"]),
        )
        create(
            "intake.json",
            json.dumps(
                {
                    "intake_id": identifier,
                    "status": "complete",
                    "bag_profile": BAG_PROFILE,
                    "created_at": now.isoformat(),
                },
                sort_keys=True,
            )
            + "\n",
        )
        sync(wrapper)
        if _inventory(source, final / "data") != before:
            raise ValueError("source inventory changed before move")
        for root in roots:
            _real_directory(root)
        _real_directory(source, code="not_a_folder")
        _check_roots(source, roots)
        if _identity(source) != identity:
            raise ValueError("source identity changed before move")
        identity = _identity(source)
        called_move = True
        _rename(source, wrapper / "data")
        if _identity(wrapper / "data") != identity:
            raise ValueError("source rename destination identity mismatch")
        sync(wrapper)
        if source.parent != wrapper:
            sync(source.parent)
        wrapper_identity = _identity(wrapper)
        _rename(wrapper, final)
        if _identity(final) != wrapper_identity:
            raise ValueError("exposure rename destination identity mismatch")
        exposed = True
        sync(landing_root)
    except Exception as exc:
        if exposed:
            warnings.append(f"exposed delivery directory sync failed: {exc}")
        else:
            cleanup_errors = []
            if not called_move and made_wrapper:
                for path in reversed(owned):
                    try:
                        path.unlink()
                    except OSError as cleanup:
                        cleanup_errors.append(str(cleanup))
                try:
                    wrapper.rmdir()
                except OSError as cleanup:
                    cleanup_errors.append(str(cleanup))
            extra = f"\ncleanup observations: {cleanup_errors}" if cleanup_errors else ""
            raise AdoptionFailed(f"{exc}{extra}\n{_observe(locations)}") from exc
    return AdoptionResult(identifier, final, "; ".join(warnings) or None)


def adopt_intake(
    folder: Path,
    *,
    landing_root: Path,
    share_root: Path,
    restored_root: Path,
    previews_root: Path,
    artifactclass: str,
    operator: str,
    engine: Engine,
    label: str | None = None,
    expected_revision: str | None = None,
    progress: Callable[[int, int], None] | None = None,
) -> AdoptionResult:
    """Expose a folder or report observed locations without attempting recovery."""
    try:
        return _adopt_intake(
            folder,
            landing_root=landing_root,
            share_root=share_root,
            restored_root=restored_root,
            previews_root=previews_root,
            artifactclass=artifactclass,
            operator=operator,
            engine=engine,
            label=label,
            expected_revision=expected_revision,
            progress=progress,
        )
    except (AdoptionRefused, AdoptionFailed):
        raise
    except Exception as exc:
        raise AdoptionFailed(
            f"{exc}\n{_observe((folder.absolute(), landing_root.absolute()))}"
        ) from exc
