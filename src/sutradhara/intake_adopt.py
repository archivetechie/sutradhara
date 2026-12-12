"""Expose a finished share folder to the existing registration funnel.

Adoption hashes in place, creates only its five description files, then moves
source and wrapper with two no-replace renames. It never registers or copies
payloads. Failed renames are observed before retrying. Owned empty wrappers are
journaled and removed; confirmed unexposed deliveries can be put back under their
wrapper lock. Other failures retain diagnostics for the archive administrator.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import logging
import math
import os
import stat
import time
import unicodedata
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from sutradhara import handover_fs
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.grpc.servicer import _mint_intake_id
from sutradhara.grpc.store import GrpcIntake
from sutradhara.jobs.worker_lock import (
    ProcessLockHeld,
    exclusive_process_lock,
    process_lockfile_for,
)
from sutradhara.share_probe import is_transient_share_error
from sutradhara.site_zone import site_zone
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
    _check_receivable_names,
    _is_package_boundary,
    _printable_name,
    format_intake_id,
)
from sutradhara_receive.member_name import escape_member_name

LOG = logging.getLogger(__name__)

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
    """Admission refused; the source was not moved (idle A wrappers may be swept)."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "refused",
        problems: tuple[str, ...] = (),
        problem_reasons: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.problems = problems
        self.problem_reasons = problem_reasons if problem_reasons is not None else {}


_PUBLIC_PROBLEM_CLAUSES = {
    "unsupported symlink": "it is a link or alias, which the archive does not receive",
    "unsupported special": "it is a special file, which the archive does not receive",
    "source contains no regular file": "the folder holds no files",
    "top-level data is reserved": "a top-level item may not be named data",
    "line boundary, control or non-UTF-8 path": "its name has a line break, a control character or a character the archive cannot store",
    "eventual payload-root is not UTF-8/control-safe": "the archive's receiving folder has a name the archive cannot store; ask the archive administrator",
    "canonical name changes": "its name would change when stored",
    "canonical path collision": "its name clashes with another item's once stored",
    "native package root": "its name marks it as an app or media library package, which the archive does not receive from a shared folder",
    "native package directory": "its name marks it as an app or media library package, which the archive does not receive from a shared folder",
    "nested different-device directory": "it is another drive or volume mounted inside the folder",
}


def _public_problem_clause(reason: str) -> str | None:
    """Map private inventory diagnostics to fixed public clauses, never exception text."""
    if reason.startswith(("traversal error: ", "stat error: ")):
        return "the archive could not read it"
    if reason.startswith("read-only open denied: "):
        return "the archive could not open it for reading"
    if reason.startswith("name rejected by registration: "):
        return "the archive cannot receive its name"
    return _PUBLIC_PROBLEM_CLAUSES.get(reason)


class AdoptionFailed(RuntimeError):
    """Operational failure, with observed paths for the archive administrator."""


class _WrapperLocationError(AdoptionFailed):
    """A pre-recovery location claim that automatic put-back may make obsolete."""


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


def _residue_folder(path: Path) -> str:
    """Describe a hidden adoption using only a regular bag-info file."""
    info_path = path / "bag-info.txt"
    try:
        found = _lstat(info_path)
        if not stat.S_ISREG(found.st_mode):
            return "an unnamed folder (bag-info.txt: not a regular file)"
        info = read_bag_info(info_path)
        source = info.get("Source-Ref", "").strip()
        if not source:
            return "an unnamed folder (bag-info.txt: no Source-Ref)"
        start = info.get("Receive-Started", "").strip() or info.get("Bagging-Date", "").strip()
        started = f"started {start}" if start else "start unknown"
        return f"the folder adopted from {source} ({started})"
    except Exception as exc:
        return f"an unnamed folder (bag-info.txt: {exc})"


@dataclass
class _WrapperScan:
    """One landing enumeration shared by cleanup, refusal, and diagnostic formatting."""

    paths: list[Path]
    errors: list[str]
    running_intake_id: Callable[[], str | None] | None = None
    scan_start_id: str | None = None

    def examined_paths(self) -> Iterator[Path]:
        """Re-read the live ID immediately before each wrapper is examined."""
        for path in self.paths:
            if self.running_intake_id is not None:
                identifier = self.running_intake_id()
                if (identifier is not None and path.name == f".adopt-{identifier}") or (
                    self.scan_start_id is not None and path.name == f".adopt-{self.scan_start_id}"
                ):
                    continue
            yield path


def _scan_wrappers(
    landing: Path, running_intake_id: Callable[[], str | None] | None = None
) -> _WrapperScan:
    """Keep the scan-start and entry-time exact running-ID exemptions."""
    scan_start_id = running_intake_id() if running_intake_id is not None else None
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
    paths = []
    for entry in sorted(entries, key=lambda entry: entry.name):
        if not entry.name.casefold().startswith(".adopt-"):
            continue
        paths.append(landing / entry.name)
    return _WrapperScan(paths, lines, running_intake_id, scan_start_id)


def _residue_listing(
    landing: Path,
    *,
    running_intake_id: Callable[[], str | None] | None = None,
    scan: _WrapperScan | None = None,
) -> list[str]:
    """List hidden entries with the established administrator diagnostics."""
    if scan is None:
        scan = _scan_wrappers(landing, running_intake_id)
    lines = list(scan.errors)
    for path in scan.examined_paths():
        children: list[os.DirEntry[str]] = []
        real_data = False
        incomplete = False
        try:
            found = _lstat(path)
            lines.append(f"{str(path)!r}: type={_kind(found)} size={found.st_size}")
            if stat.S_ISDIR(found.st_mode):
                listing_error = None
                try:
                    with os.scandir(path) as child_scan:
                        children.extend(child_scan)
                except OSError as exc:
                    incomplete = True
                    listing_error = str(exc)
                for child in sorted(children, key=lambda child: child.name):
                    try:
                        found = _lstat(path / child.name)
                        lines.append(f"  {child.name!r}: type={_kind(found)} size={found.st_size}")
                        if child.name.casefold() == "data" and stat.S_ISDIR(found.st_mode):
                            real_data = True
                    except OSError as exc:
                        lines.append(f"  {child.name!r}: listing error: {exc}")
                        if child.name.casefold() == "data":
                            incomplete = True
                if listing_error is not None:
                    lines.append(f"  listing error: {listing_error}")
                folder = _residue_folder(path)
                if incomplete:
                    lines.append(
                        "  this hidden folder could not be fully listed, so whether it holds "
                        f"{folder} is not known"
                    )
                elif real_data:
                    lines.append(f"  {folder} is inside this hidden folder, at {path}/data")
                else:
                    lines.append(f"  {folder} is not inside it (no data folder)")
        except OSError as exc:
            lines.append(f"{str(path)!r}: listing error: {exc}")
        lines.append(f"  real data directory: {real_data}")
    return lines


_WRAPPER_FILES = frozenset(
    {"bagit.txt", "bag-info.txt", "manifest-sha256.txt", "tagmanifest-sha256.txt", "intake.json"}
)


def _wrapper_id(name: str) -> str | None:
    """Accept only the exact, safe one-component adoption-wrapper spelling."""
    if not name.startswith(".adopt-"):
        return None
    identifier = name.removeprefix(".adopt-")
    return identifier if handover_fs.safe_component(identifier) else None


def adoption_lock_directory(engine: Engine) -> Path:
    """Use one catalogue-adjacent lock directory for read-only and writable SQLite URLs.

    Other databases retain process_lockfile_for's configured state-directory default.
    Lock files persist; their path must continue to name the flocked inode.
    """
    url = engine.url
    if url.get_backend_name() == "sqlite":
        url = url.set(
            database=url.database.removeprefix("file:") if url.database else url.database,
            query={key: value for key, value in url.query.items() if key not in {"mode", "uri"}},
        )
    lockfile = process_lockfile_for(url.render_as_string(hide_password=False), namespace="adoption")
    return lockfile.with_name(lockfile.name.removesuffix(".lock") + "-locks")


@dataclass(frozen=True)
class WrapperClassification:
    """A removable metadata wrapper, a put-back candidate, or an unexplained entry."""

    state: str
    intake_id: str | None
    source_ref: str | None
    info: dict[str, str]


def classify_wrapper(wrapper: Path) -> WrapperClassification:
    """Classify by lstat, never treating a link as a directory or description file."""
    identifier = _wrapper_id(wrapper.name)
    info: dict[str, str] = {}
    state = "held"
    try:
        if not stat.S_ISDIR(_lstat(wrapper).st_mode):
            return WrapperClassification(state, identifier, None, info)
        info_path = wrapper / "bag-info.txt"
        try:
            if stat.S_ISREG(_lstat(info_path).st_mode):
                info = read_bag_info(info_path)
        except (OSError, ValueError, ReceiveError):
            pass
        if identifier is not None:
            with os.scandir(wrapper) as entries:
                modes = {entry.name: _lstat(wrapper / entry.name).st_mode for entry in entries}
            names = set(modes)
            metadata_regular = all(
                stat.S_ISREG(mode) for name, mode in modes.items() if name != "data"
            )
            if names <= _WRAPPER_FILES and metadata_regular:
                bagit_ok = "bagit.txt" not in names or (
                    wrapper / "bagit.txt"
                ).read_bytes() == BAGIT_TEXT.encode("utf-8")
                if bagit_ok and (
                    ("bag-info.txt" not in names and names <= {"bagit.txt"})
                    or (
                        info.get("Intake-Id") == identifier
                        and info.get("Source-Ref")
                        and stat.S_ISDIR(_lstat(Path(info["Source-Ref"])).st_mode)
                    )
                ):
                    state = "A"
            elif (
                names == _WRAPPER_FILES | {"data"}
                and metadata_regular
                and stat.S_ISDIR(modes["data"])
                and info.get("Intake-Id") == identifier
                and info.get("Source-Ref")
            ):
                absent = 0
                for path in (Path(info["Source-Ref"]), wrapper.parent / identifier):
                    try:
                        _lstat(path)
                    except FileNotFoundError:
                        absent += 1
                if absent == 2:
                    state = "B"
    except (OSError, ValueError, ReceiveError):
        pass
    return WrapperClassification(state, identifier, info.get("Source-Ref") or None, info)


def _remove_wrapper(
    wrapper: Path,
    *,
    expected_identity: tuple[int, int] | None = None,
    owned: dict[str, bytes] | None = None,
    partial: str | None = None,
) -> None:
    """Journal then unlink only the five regular metadata files, bag-info last.

    Failure cleanup supplies its written bytes and wrapper identity. A failed
    create may have written a prefix; foreign bytes or entries preserve all files.
    All child operations are relative to the no-follow directory descriptor.
    """
    descriptor = os.open(wrapper, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        opened = os.fstat(descriptor)
        identity = opened.st_dev, opened.st_ino
        if expected_identity is not None and identity != expected_identity:
            raise ValueError("wrapper identity changed before cleanup")
        names = sorted(os.listdir(descriptor), key=lambda name: (name == "bag-info.txt", name))
        if not set(names) <= _WRAPPER_FILES:
            raise ValueError("wrapper contains an entry not created by adoption")
        details = []
        observations = {}
        for name in names:
            found = os.lstat(name, dir_fd=descriptor)
            if not stat.S_ISREG(found.st_mode):
                raise ValueError(f"wrapper entry is not a regular file: {name!r}")
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=descriptor)
            with os.fdopen(fd, "rb") as stream:
                digest = hashlib.sha256()
                size = lines = 0
                text = bytearray()
                last = b""
                expected = owned.get(name) if owned is not None else None
                if owned is not None and expected is None:
                    raise ValueError(f"wrapper entry is not owned: {name!r}")
                while chunk := stream.read(65536):
                    if expected is not None and chunk != expected[size : size + len(chunk)]:
                        raise ValueError(f"wrapper entry has foreign bytes: {name!r}")
                    size += len(chunk)
                    digest.update(chunk)
                    lines += chunk.count(b"\n")
                    last = chunk[-1:]
                    if size <= 65536:
                        text.extend(chunk)
                if expected is not None and name != partial and size != len(expected):
                    raise ValueError(f"wrapper entry is incomplete: {name!r}")
                if last and last != b"\n":
                    lines += 1
                summary = f"{name!r}: size={size} sha256={digest.hexdigest()}"
                summary += (
                    f" text={bytes(text).decode('utf-8', 'backslashreplace')!r}"
                    if size <= 65536
                    else f" lines={lines}"
                )
                details.append(summary)
                observations[name] = found
        LOG.warning("adoption wrapper cleanup: %r; %s", str(wrapper), "; ".join(details))
        for name in names:
            found = os.lstat(name, dir_fd=descriptor)
            if not stat.S_ISREG(found.st_mode):
                raise ValueError(f"wrapper entry is not a regular file: {name!r}")
            previous = observations[name]
            if (found.st_dev, found.st_ino, found.st_size, found.st_mtime_ns) != (
                previous.st_dev,
                previous.st_ino,
                previous.st_size,
                previous.st_mtime_ns,
            ):
                raise ValueError(f"wrapper entry changed before unlink: {name!r}")
            os.unlink(name, dir_fd=descriptor)
        found = os.lstat(wrapper)
        if (found.st_dev, found.st_ino) != identity:
            raise ValueError("wrapper identity changed before rmdir")
        os.rmdir(wrapper)
    finally:
        os.close(descriptor)


def _residue(
    landing: Path,
    source: Path,
    *,
    running_intake_id: Callable[[], str | None] | None = None,
    sweep_engine: Engine | None = None,
) -> None:
    """Sweep idle A wrappers only at adoption start, and refuse only related deliveries."""
    scan = _scan_wrappers(landing, running_intake_id)
    refused = bool(scan.errors)
    remaining = []
    for wrapper in scan.examined_paths():
        classification = classify_wrapper(wrapper)
        if (
            sweep_engine is not None
            and classification.state == "A"
            and classification.intake_id is not None
        ):
            lock = adoption_lock_directory(sweep_engine) / f"{classification.intake_id}.lock"
            try:
                with exclusive_process_lock(lock, purpose="adoption"):
                    classification = classify_wrapper(wrapper)
                    if classification.state == "A":
                        _remove_wrapper(wrapper)
                        continue
            except ProcessLockHeld:
                pass
            except (OSError, ValueError) as exc:
                LOG.warning("adoption wrapper cleanup stopped: %r: %s", str(wrapper), exc)
                classification = WrapperClassification(
                    "held", classification.intake_id, classification.source_ref, classification.info
                )
        remaining.append(wrapper)
        if classification.state != "A" and (
            classification.source_ref is None
            or _contains(Path(classification.source_ref), source)
            or _contains(source, Path(classification.source_ref))
        ):
            refused = True
    if refused:
        lines = _residue_listing(landing, scan=_WrapperScan(remaining, scan.errors))
        raise AdoptionRefused(
            "\n".join([*lines, "send this listing to the archive administrator"]),
            code="adoption_residue",
        )


@dataclass(frozen=True)
class WrapperRecovery:
    """An idempotent administrator action with diagnostics for every refusal."""

    status: str
    line: str
    listing: list[str]
    code: str | None = None


def _recovery_refused(
    landing: Path, line: str, *, code: str = "adoption_residue"
) -> WrapperRecovery:
    """Return the established listing even when a recovery prerequisite fails."""
    try:
        listing = _residue_listing(landing)
    except (OSError, ValueError) as exc:
        listing = [f"{str(landing)!r}: listing error: {exc}"]
    return WrapperRecovery("refused", line, listing, code)


def _put_back_with_listing(landing: Path, line: str) -> WrapperRecovery:
    """Keep a completed move successful even when listing the residue raises."""
    try:
        listing = _residue_listing(landing)
    except Exception as exc:
        listing = [f"{str(landing)!r}: listing error: {exc}"]
    return WrapperRecovery("put-back", line, listing)


def _put_back_wrapper(
    name: str,
    *,
    landing_root: Path,
    share_root: Path,
    restored_root: Path,
    previews_root: Path,
    engine: Engine,
) -> WrapperRecovery:
    """Recover one wrapper while its caller holds its adoption lock.

    Protected roots are compared lexically, including those of unmounted classes.
    Only the existing parent and the payload are inspected; no parent is created.
    """
    wrapper = landing_root / name
    try:
        try:
            found = _lstat(wrapper)
        except FileNotFoundError:
            return WrapperRecovery("nothing", "No adoption wrapper remains", [])
        identity = found.st_dev, found.st_ino
        classification = classify_wrapper(wrapper)
        if classification.state == "A":
            _remove_wrapper(wrapper, expected_identity=identity)
            return WrapperRecovery("removed", "Empty adoption wrapper removed", [])
        if classification.state != "B" or classification.source_ref is None:
            return _recovery_refused(landing_root, "Send this listing to the archive administrator")
        raw = classification.source_ref
        source = Path(raw)
        if (
            not source.is_absolute()
            or raw != os.path.normpath(raw)
            or raw.rsplit(os.sep, 1)[-1] in {".", ".."}
        ):
            raise ValueError("Source-Ref is not an absolute normalized delivery path")
        parent = source.parent
        if not stat.S_ISDIR(_lstat(parent).st_mode) or os.path.realpath(parent) != str(parent):
            raise ValueError("Source-Ref parent is not an existing real directory")
        if _device(parent) != _device(landing_root):
            raise ValueError("Source-Ref parent is not on the landing device")
        share = Path(os.path.normpath(share_root))
        if not _contains(share, source) or _path_key(share) == _path_key(source):
            raise ValueError("Source-Ref is not strictly under the share root")
        with Session(engine) as session:
            teams = session.scalars(select(ArtifactClassPolicyRecord.handover_team_root)).all()
        protected_paths = [landing_root, restored_root, previews_root]
        protected_paths.extend(Path(team) for team in teams if team)
        protected = tuple(Path(os.path.normpath(root)) for root in protected_paths)
        if any(_contains(root, source) or _contains(source, root) for root in protected):
            raise ValueError("Source-Ref overlaps a protected root")
        rows = _inventory(wrapper / "data", source, open_probe=False)
        size = sum(size for _, kind, size, _ in rows if kind == "file")
        count = sum(kind == "file" for _, kind, _, _ in rows)
        parts = classification.info.get("Payload-Oxum", "").split(".")
        if len(parts) != 2 or not all(part.isascii() and part.isdecimal() for part in parts):
            raise ValueError("Payload-Oxum is not a byte total and file count")
        oxum = [int(part) for part in parts]
        if oxum != [size, count]:
            raise ValueError("Payload-Oxum does not match the delivery's bytes and file count")
    except Exception as exc:
        return _recovery_refused(landing_root, f"Put-back refused: {exc}")

    try:
        handover_fs.rename_noreplace(wrapper / "data", source)
    except Exception as exc:
        presence: list[bool | None] = []
        for path in (source, wrapper / "data"):
            try:
                _lstat(path)
            except FileNotFoundError:
                presence.append(False)
            except Exception:
                presence.append(None)
            else:
                presence.append(True)
        if presence == [True, False]:
            return _put_back_with_listing(
                landing_root, f"Delivery put back at {source}. The move reported an error: {exc}"
            )
        if presence == [False, True]:
            return _recovery_refused(landing_root, f"Put-back refused: {exc}")
        return _recovery_refused(
            landing_root, f"Put back could not confirm where the delivery is: {exc}"
        )

    try:
        if not stat.S_ISDIR(_lstat(source).st_mode):
            raise ValueError("put-back destination is not a real directory")
        try:
            _lstat(wrapper / "data")
        except FileNotFoundError:
            pass
        else:
            raise ValueError("put-back payload is still present in the wrapper")
        _remove_wrapper(wrapper, expected_identity=identity)
    except Exception as exc:
        return _put_back_with_listing(
            landing_root,
            f"Delivery put back at {source}. The holding folder {name} could not be removed: {exc}",
        )
    return WrapperRecovery("put-back", f"Delivery put back at {source}", [])


def put_back_wrapper(
    name: str,
    *,
    landing_root: Path,
    share_root: Path,
    restored_root: Path,
    previews_root: Path,
    engine: Engine,
) -> WrapperRecovery:
    """Validate the name, acquire its persistent lock, then perform one recovery action."""
    identifier = _wrapper_id(name)
    if identifier is None:
        return _recovery_refused(landing_root, "Invalid adoption wrapper name")
    result: WrapperRecovery | None = None
    try:
        landing_root = _real_directory(landing_root)
        share_root = _real_directory(share_root)
        lock = adoption_lock_directory(engine) / f"{identifier}.lock"
        with exclusive_process_lock(lock, purpose="adoption"):
            result = _put_back_wrapper(
                name,
                landing_root=landing_root,
                share_root=share_root,
                restored_root=restored_root,
                previews_root=previews_root,
                engine=engine,
            )
        return result  # noqa: RET504 - preserve the answer if lock release raises
    except Exception as exc:
        if result is not None:
            return WrapperRecovery(
                result.status,
                f"{result.line}\nReleasing the put-back lock reported an error: {exc}",
                result.listing,
                result.code,
            )
        if isinstance(exc, ProcessLockHeld):
            return _recovery_refused(
                landing_root, "this receive is still running", code="adoption_running"
            )
        return _recovery_refused(landing_root, f"Put-back refused: {exc}")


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
    names: dict[str, tuple[tuple[bytes, ...], tuple[str, ...], bool]] = {}
    pending = [source]
    source_device = _device(source)
    regular_count = 0
    traversal_complete = True
    saw_non_directory = False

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
                    traversal_complete = False
                    bad(relative_dir, f"traversal error: {exc}")
        except OSError as exc:
            traversal_complete = False
            bad(relative_dir, f"traversal error: {exc}")
            continue
        for entry in sorted(entries, key=lambda entry: entry.name):
            path = directory / entry.name
            relative = path.relative_to(source).as_posix()
            components = tuple(os.fsencode(part) for part in path.relative_to(source).parts)
            display = tuple(escape_member_name(part) for part in components)
            # Include even stat-denied entries; their access error must survive too.
            names[relative] = (components, display, True)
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
                traversal_complete = False
                bad(relative, f"stat error: {exc}")
                continue
            kind = _kind(found)
            if kind != "directory":
                saw_non_directory = True
            names[relative] = (components, display, kind != "directory")
            rows.append((relative, kind, found.st_size, found.st_mtime_ns))
            if kind == "directory":
                if _is_package_boundary(relative):
                    bad(relative, "native package directory")
                if _device(path) != source_device:
                    traversal_complete = False
                    bad(relative, "nested different-device directory")
                else:
                    pending.append(path)
            elif kind == "file":
                regular_count += 1
                if open_probe:
                    try:
                        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                    except OSError as exc:
                        bad(relative, f"read-only open denied: {exc}")
                    else:
                        try:
                            os.close(descriptor)
                        except OSError as exc:
                            bad(relative, f"read-only close failed: {exc}")
            else:
                bad(relative, f"unsupported {kind}")
    for paths in keys.values():
        if len(set(paths)) > 1:
            for member in paths:
                bad(member, "canonical path collision")
        elif len(paths) > 1:
            bad(paths[0], "repeated raw relative path")
    if not regular_count:
        bad(".", "source contains no regular file")
    shared_lines: list[str] = []
    shared_paths: set[str] = set()
    name_reasons: dict[str, str] = {}
    ordered_names = sorted(names)
    try:
        _check_receivable_names(names[name] for name in ordered_names)
    except ReceiveError as exc:
        shared_lines = str(exc).split("\n")
        # The shared gate emits at most one line per entry, in batch order. Match
        # its known display prefix without decoding a diagnostic back into a path.
        # Match backwards: a later name containing quotes may start with an
        # earlier valid name's diagnostic prefix, but has its own refusal line.
        remaining = iter(reversed(shared_lines))
        line = next(remaining, None)
        for name in reversed(ordered_names):
            display_path = _printable_name("/".join(names[name][1]))
            prefix = f'cannot receive "{display_path}": '
            if line is not None and line.startswith(prefix):
                shared_paths.add(name)
                name_reasons[name] = line[len(prefix) :]
                line = next(remaining, None)
    if errors or shared_lines:
        other_names = sorted(errors)
        lines = shared_lines + [
            f"{name!r}: {'; '.join(sorted(errors[name]))}" for name in other_names[:50]
        ]
        lines.append(f"{max(0, len(other_names) - 50)} additional offending paths")
        problem_reasons: dict[str, str] = {}
        for name in sorted(set(errors) | shared_paths):
            clauses = [name_reasons[name]] if name in name_reasons else []
            for raw_reason in sorted(errors.get(name, ())):
                if raw_reason == "source contains no regular file" and (
                    not traversal_complete or saw_non_directory
                ):
                    continue
                clause = _public_problem_clause(raw_reason)
                if clause is not None and clause not in clauses:
                    clauses.append(clause)
            if clauses:
                problem_reasons[name] = "; ".join(clauses)
        raise AdoptionRefused(
            "\n".join(lines),
            code=(
                "empty"
                if errors == {".": {"source contains no regular file"}} and not shared_lines
                else "folder_contents"
            ),
            problems=tuple(sorted(set(errors) | shared_paths)),
            problem_reasons=problem_reasons,
        )
    return tuple(sorted(rows))


def _metadata(
    source: Path,
    label: str,
    identifier: str,
    operator: str,
    artifactclass: str,
    now: dt.datetime,
    zone: dt.tzinfo,
    count: int,
    size: int,
) -> dict[str, str]:
    # Adoption's start, in site time: Bagging-Date is the site date. The labels
    # join before the round-trip check below, so that guard covers them.
    metadata = bag_info_metadata(
        intake_id=identifier,
        source_kind="share",
        operator=operator,
        source_ref=str(source),
        artifactclass=artifactclass,
        label=label,
        started_at=now,
        file_count=count,
        total_bytes=size,
        skipped_count=0,
        zone=zone,
    )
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
    running_intake_id: Callable[[], str | None] | None = None,
) -> FolderInspection:
    """Run adoption's admission checks without minting, collisions, hashing or writes.

    `open_probe=False` is for a listing only: it leaves out the read-only open of each
    file (see `_inventory`), so a file that cannot be opened is found by the detail and
    by a Receive, not by the listing.
    `running_intake_id` is read before the scan and again for each hidden adoption
    entry; exact wrappers matching either ID are ignored, including one renamed
    away by a receive that finishes before its collected entry is examined.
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
    source = _real_directory(folder, code="not_a_folder")
    _residue(landing_root, source, running_intake_id=running_intake_id)
    _check_roots(source, roots)
    identifier = format_intake_id(
        operator, now, dt.UTC, INTAKE_ID_ALPHABET[0] * INTAKE_ID_SUFFIX_LENGTH
    )
    if not handover_fs.safe_component(identifier):
        raise AdoptionRefused(
            "operator slug yields an unsafe intake id or exceeds 200 UTF-8 bytes",
            code="configuration",
        )
    _metadata(source, label, identifier, operator, artifactclass, now, dt.UTC, 0, 0)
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


def _rename_settings() -> tuple[float, float, str]:
    """Read adoption's per-rename bound (600 s), interval (5 s), and share kind."""
    values = []
    for variable, default in (
        ("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "600"),
        ("SUTRA_ADOPT_RENAME_INTERVAL_SECONDS", "5"),
    ):
        raw = os.environ.get(variable, default)
        try:
            seconds = float(raw)
            if not math.isfinite(seconds) or seconds <= 0:
                raise ValueError("must be finite and greater than zero")
        except ValueError as exc:
            raise AdoptionRefused(
                f"invalid {variable}={raw!r}: {exc}", code="configuration"
            ) from exc
        values.append(seconds)
    bound, interval = values
    if interval > bound:
        raise AdoptionRefused(
            "SUTRA_ADOPT_RENAME_INTERVAL_SECONDS="
            f"{os.environ.get('SUTRA_ADOPT_RENAME_INTERVAL_SECONDS', '5')!r} exceeds "
            "SUTRA_ADOPT_RENAME_WAIT_SECONDS="
            f"{os.environ.get('SUTRA_ADOPT_RENAME_WAIT_SECONDS', '600')!r}",
            code="configuration",
        )
    try:
        kind = handover_fs.storage_kind()
    except ValueError as exc:
        raise AdoptionRefused(
            f"invalid SUTRA_SHARE_KIND={os.environ.get('SUTRA_SHARE_KIND')!r}: {exc}",
            code="configuration",
        ) from exc
    return bound, interval, kind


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
    notice: Callable[[str], None] | None = None,
    minted: Callable[[str, dt.datetime], None] | None = None,
) -> AdoptionResult:
    """Admit and expose an ordinary folder, using a caller-supplied read-only engine."""
    bound, interval, storage_kind = _rename_settings()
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
    source = _real_directory(folder, code="not_a_folder")
    _residue(landing_root, source, sweep_engine=engine)
    _check_roots(source, roots)
    try:
        zone = site_zone()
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
        zone,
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
    if minted is not None:
        minted(identifier, now)
    try:
        receipts = hash_payload_tree(source, reject_native_packages=True, progress=progress)
        actual = [(r.relpath, r.size_bytes) for r in receipts]
        expected = [(name, size) for name, kind, size, _ in before if kind == "file"]
        if sorted(actual) != expected:
            raise ValueError("hash receipts do not match the complete source inventory")
    except Exception as exc:
        raise AdoptionFailed(f"{exc}\n{_observe(locations)}") from exc
    metadata["Payload-Oxum"] = f"{sum(r.size_bytes for r in receipts)}.{len(receipts)}"
    wrapper_identity: tuple[int, int] | None = None
    made_wrapper = False
    called_move = False
    exposed = False
    warnings: list[str] = []
    created: dict[str, bytes] = {}
    partial_create: str | None = None
    source_stopped: str | None = None
    exposure_stopped: str | None = None
    restore_before_exposure = False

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
        """Check the wrapper identity before exclusively creating a description file."""
        nonlocal partial_create
        path = wrapper / name
        if _identity(wrapper) != wrapper_identity:
            raise ValueError(f"wrapper identity changed before create: {wrapper}")
        with path.open("xb") as stream:
            created[name] = text.encode("utf-8")
            partial_create = name
            stream.write(created[name])
            stream.flush()
            os.fsync(stream.fileno())
        partial_create = None

    def report(text: str) -> None:
        """Send progress to the CLI callback and the console's application log."""
        LOG.info(text)
        if notice is not None:
            try:
                notice(text)
            except Exception:
                LOG.warning("adoption notice delivery failed: %s", text, exc_info=True)

    def pre_move() -> None:
        """Repeat the admission-time filesystem checks immediately before moving."""
        initial_inventory_drift = False
        try:
            if _inventory(source, final / "data") != before:
                # Preserve the check's own error only for a first inventory drift
                # while the source is still at its admitted identity.
                initial_inventory_drift = not called_move and _identity(source) == identity
                raise ValueError("source inventory changed before move")
            for root in roots:
                _real_directory(root)
            _real_directory(source, code="not_a_folder")
            _check_roots(source, roots)
            first = _identity(source)
            if first != identity or _identity(source) != first:
                raise ValueError("source identity changed before move")
        except Exception as exc:
            if initial_inventory_drift:
                raise
            raise AdoptionFailed(f"adoption could not confirm where the folder is; {exc}") from exc

    def pre_exposure() -> None:
        """Keep the admitted payload and wrapper identities through exposure."""
        nonlocal restore_before_exposure
        restore_before_exposure = False
        try:
            if _identity(wrapper) != wrapper_identity or _identity(wrapper / "data") != identity:
                raise ValueError("wrapper or payload identity changed before exposure")
        except Exception as exc:
            raise AdoptionFailed(f"adoption could not confirm where the folder is; {exc}") from exc

    def rename_state(
        origin: Path, destination: Path, expected: tuple[int, int], *, source_move: bool
    ) -> str:
        """Classify fresh directory identities; the errno never establishes a move."""
        found: dict[Path, os.stat_result | None] = {}

        def look(path: Path) -> None:
            try:
                found[path] = _lstat(path)
            except FileNotFoundError:
                found[path] = None

        def matches(path: Path, recorded: tuple[int, int] | None) -> bool:
            entry = found.get(path)
            return (
                entry is not None
                and stat.S_ISDIR(entry.st_mode)
                and (entry.st_dev, entry.st_ino) == recorded
            )

        for path in dict.fromkeys((origin, destination, wrapper, final)):
            look(path)
        for parent in (wrapper, final):
            if found[parent] is not None:
                look(parent / "data")
        if storage_kind == "cifs":
            try:
                if not handover_fs.share_identity(landing_root).server_inodes:
                    return "unknown"
            except Exception:
                return "unknown"
        if (
            matches(origin, expected)
            and found[destination] is None
            and matches(wrapper, wrapper_identity)
            and (source_move or matches(wrapper / "data", identity))
        ):
            return "not moved"
        if (
            found[origin] is None
            and matches(destination, expected)
            and (
                matches(wrapper, wrapper_identity)
                if source_move
                else matches(final / "data", identity)
            )
        ):
            return "moved"
        return "unknown"

    def rename_step(
        origin: Path, destination: Path, expected: tuple[int, int], *, source_move: bool
    ) -> None:
        """Wait within one rename's bound and act only on a fresh observation."""
        step = "the source move" if source_move else "the exposure"
        folder = str(source) if source_move else f"{source}, now at {wrapper}/data"
        started: float | None = None
        first_failure = ""
        last_progress: float | None = None
        attempts = 0

        def can_wait() -> bool:
            return started is not None and time.monotonic() + interval <= started + bound

        def wait_interval() -> None:
            """Clamp the wait to its deadline, using representable sleep chunks."""
            if started is None:
                return
            until = min(started + bound, time.monotonic() + interval)
            while True:
                remaining = until - time.monotonic()
                if remaining <= 0:
                    return
                time.sleep(min(remaining, 60))

        def observe() -> str:
            while True:
                try:
                    return rename_state(origin, destination, expected, source_move=source_move)
                except Exception as exc:
                    if not is_transient_share_error(exc) or not can_wait():
                        return "unknown"
                    wait_interval()

        def stop(state: str, *, interrupted: bool = False) -> None:
            nonlocal source_stopped, exposure_stopped
            if source_move:
                source_stopped = state
            elif not interrupted:
                exposure_stopped = state
            if source_move and state == "not moved":
                message = f"the folder was not moved; it is still at {source}"
            elif (state == "not moved" and not source_move) or (
                state == "moved" and source_move and interrupted
            ):
                message = (
                    f"the folder is inside {wrapper}/data; its five description files are "
                    "complete; nothing was registered"
                )
                raise _WrapperLocationError(message)
            elif state == "moved" and interrupted:
                message = (
                    f"the delivery is in the receiving area at {final}; the watcher registers it"
                )
            else:
                message = "adoption could not confirm where the folder is"
            raise AdoptionFailed(message)

        try:
            while True:
                attempts += 1
                progress_text = None
                try:
                    _rename(origin, destination)
                except Exception as exc:
                    failed_at = time.monotonic()
                    failure = (
                        errno.errorcode.get(exc.errno, str(exc.errno))
                        if isinstance(exc, OSError) and exc.errno is not None
                        else type(exc).__name__
                    )
                    if started is None:
                        started, first_failure = failed_at, failure
                    if isinstance(exc, OSError) and exc.errno == errno.ENOENT:
                        outcome = "uncertain"
                    elif isinstance(exc, OSError) and (
                        exc.errno in (errno.EACCES, errno.EBUSY) or is_transient_share_error(exc)
                    ):
                        outcome = "retryable"
                    else:
                        outcome = "definite"
                    if outcome == "retryable" and (
                        last_progress is None or failed_at - last_progress >= 60
                    ):
                        reason = (
                            f"the server refused the rename ({failure})"
                            if isinstance(exc, OSError) and exc.errno in (errno.EACCES, errno.EBUSY)
                            else f"the share reported {failure}"
                        )
                        progress_text = (
                            f"{step}: {reason}; a program may have a file or window open inside "
                            f"{folder}; waiting up to {bound:g} s; Ctrl-C stops"
                        )
                        last_progress = failed_at
                else:
                    if _identity(destination) != expected:
                        description = "source" if source_move else "exposure"
                        raise ValueError(f"{description} rename destination identity mismatch")
                    if not source_move:
                        try:
                            if _identity(destination / "data") != identity:
                                raise ValueError("exposure rename payload identity mismatch")
                        except Exception as exc:
                            raise AdoptionFailed(
                                f"adoption could not confirm where the folder is; {exc}"
                            ) from exc
                    if started is not None:
                        report(
                            f"{step} succeeded after {attempts} attempts over "
                            f"{time.monotonic() - started:g} s; first failure {first_failure}"
                        )
                    return
                # Observe outside the rename handler: a lookup error must not inherit
                # the failed rename as its exception context for transient classification.
                if outcome in ("retryable", "uncertain"):
                    wait_interval()
                state = observe()
                if progress_text is not None:
                    report(progress_text)
                if state == "moved":
                    report(f"{step} was found complete after {failure}")
                    return
                if state != "not moved" or outcome != "retryable" or not can_wait():
                    if progress_text is not None and state == "not moved":
                        try:
                            state = rename_state(
                                origin, destination, expected, source_move=source_move
                            )
                        except Exception:
                            state = "unknown"
                    stop(state)
                if source_move:
                    pre_move()
                else:
                    pre_exposure()
                if not can_wait():
                    # The checks can consume the bound or change the names. Report
                    # the location only after observing those names again.
                    state = observe()
                    if state == "moved":
                        report(f"{step} was found complete after {failure}")
                        return
                    stop(state)
        except KeyboardInterrupt:
            # This single observation neither waits nor catches a second interrupt.
            try:
                state = rename_state(origin, destination, expected, source_move=source_move)
            except Exception:
                state = "unknown"
            stop(state, interrupted=True)

    with ExitStack() as locks:
        try:
            locks.enter_context(
                exclusive_process_lock(
                    adoption_lock_directory(engine) / f"{identifier}.lock", purpose="adoption"
                )
            )
        except ProcessLockHeld as exc:
            raise AdoptionRefused(
                f"intake id already running: {identifier!r}", code="id_collision"
            ) from exc
        try:
            wrapper.mkdir()
            made_wrapper = True
            found = _lstat(wrapper)
            wrapper_identity = (found.st_dev, found.st_ino)
            sync(landing_root)
            create("bagit.txt", BAGIT_TEXT)
            create("bag-info.txt", bag_info_text(metadata))
            create(
                "manifest-sha256.txt",
                bagit_manifest_text({r.relpath: r.sha256_hex for r in receipts}),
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
            pre_move()
            called_move = True
            rename_step(source, wrapper / "data", identity, source_move=True)
            restore_before_exposure = True
            sync(wrapper)
            if source.parent != wrapper:
                sync(source.parent)
            pre_exposure()
            if wrapper_identity is None:
                raise AdoptionFailed(
                    "adoption could not confirm where the folder is; wrapper identity not recorded"
                )
            rename_step(wrapper, final, wrapper_identity, source_move=False)
            exposed = True
            sync(landing_root)
        except Exception as exc:
            if exposed:
                warnings.append(f"exposed delivery directory sync failed: {exc}")
            else:
                lines = [str(exc)]
                if restore_before_exposure or exposure_stopped == "not moved":
                    recovery = _put_back_wrapper(
                        wrapper.name,
                        landing_root=landing_root,
                        share_root=share_root,
                        restored_root=restored_root,
                        previews_root=previews_root,
                        engine=engine,
                    )
                    if isinstance(exc, _WrapperLocationError) and not (
                        recovery.status == "refused"
                        and recovery.line.startswith("Put-back refused: ")
                    ):
                        lines.clear()
                    lines.append(f"{recovery.status}: {recovery.line}")
                if (
                    made_wrapper
                    and wrapper_identity is not None
                    and (not called_move or source_stopped == "not moved")
                ):
                    try:
                        _remove_wrapper(
                            wrapper,
                            expected_identity=wrapper_identity,
                            owned=created,
                            partial=partial_create,
                        )
                    except (OSError, ValueError) as error:
                        lines.append(f"cleanup stopped: {error}")
                if made_wrapper:
                    try:
                        _lstat(wrapper)
                    except FileNotFoundError:
                        pass
                    except OSError as error:
                        lines.append(
                            f"left in place: {str(wrapper)!r} could not be checked: {error}"
                        )
                    else:
                        lines.append(
                            f"left in place: {str(wrapper)!r} (recovery did not remove this wrapper)"
                        )
                lines.extend(_residue_listing(landing_root))
                lines.append(_observe(locations))
                raise AdoptionFailed("\n".join(lines)) from exc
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
    notice: Callable[[str], None] | None = None,
    minted: Callable[[str, dt.datetime], None] | None = None,
) -> AdoptionResult:
    """Expose a folder with bounded rename waits and conservative wrapper recovery."""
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
            notice=notice,
            minted=minted,
        )
    except (AdoptionRefused, AdoptionFailed):
        raise
    except Exception as exc:
        raise AdoptionFailed(
            f"{exc}\n{_observe((folder.absolute(), landing_root.absolute()))}"
        ) from exc
