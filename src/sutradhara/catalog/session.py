"""Engine and session factory for the catalog."""

from __future__ import annotations

import errno
import json
import logging
import os
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from importlib import import_module
from typing import Any, Literal
from urllib.parse import unquote, urlsplit

from sqlalchemy import Connection, Engine, create_engine, event
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from sutradhara.catalog.models import Base
from sutradhara.jobs import worker_lock

LOG = logging.getLogger(__name__)
_CATALOGUE_ATTR = "user.sutradhara.catalogue_id"
_Operation = Literal["request", "rotate", "reset"]
_OPERATION: ContextVar[_Operation | None] = ContextVar("catalogue_operation", default=None)

# Default DB URL: a SQLite file in the current working directory. Override
# with SUTRADHARA_DB_URL. SQLite is the initial default (docs/reference-config.md);
# Postgres lands when concurrency demands.
DEFAULT_DB_URL = "sqlite:///./sutradhara.db"


def database_url() -> str:
    return os.environ.get("SUTRADHARA_DB_URL", DEFAULT_DB_URL)


class InvalidCatalogueTarget(ValueError):
    """The configured catalogue cannot be used for offline maintenance."""


class NoCatalogueFile(ValueError):
    """SQLite opened a memory or temporary database."""


def _read_only(url: URL) -> bool:
    return url.query.get("mode") == "ro" or url.query.get("immutable") == "1"


@contextmanager
def catalogue_operation(operation: _Operation) -> Iterator[None]:
    """Scope connection hooks to the current request or maintenance operation."""
    token = _OPERATION.set(operation)
    try:
        yield
    finally:
        _OPERATION.reset(token)


def _main_path(rows: Any) -> str:
    for _, name, filename in rows:
        if name == "main" and filename:
            return str(filename)
    raise NoCatalogueFile("A memory or temporary database has no catalogue file.")


def _read_mark(path: str) -> bytes | None:
    try:
        return os.getxattr(path, _CATALOGUE_ATTR)
    except OSError as exc:
        if exc.errno == errno.ENODATA:
            return None
        raise


def _decode_mark(value: bytes) -> tuple[str, int]:
    if len(value) != 24:
        raise ValueError("invalid catalogue identity length")
    identity = uuid.UUID(bytes=value[:16])
    if identity.variant != uuid.RFC_4122 or identity.version != 4:
        raise ValueError("invalid catalogue identity UUID")
    return identity.hex, int.from_bytes(value[16:], "big")


def _checked_id(path: str) -> str:
    value = _read_mark(path)
    if value is None:
        raise ValueError("missing catalogue identity")
    identity, inode = _decode_mark(value)
    if inode != os.stat(path).st_ino:
        raise ValueError("catalogue identity belongs to another file")
    return identity


def rotate_find_catalogue(path: str, *, create_only: bool = False) -> tuple[str, str]:
    """Write and verify one file-bound UUID. Automatic mints never overwrite a winner."""
    previous = _read_mark(path)
    old = "absent"
    if previous is not None:
        try:
            old, _ = _decode_mark(previous)
        except ValueError:
            old = "invalid"
    identity = uuid.uuid4()
    value = identity.bytes + os.stat(path).st_ino.to_bytes(8, "big")
    try:
        os.setxattr(path, _CATALOGUE_ATTR, value, os.XATTR_CREATE if create_only else 0)
    except OSError as exc:
        if not create_only or exc.errno != errno.EEXIST:
            raise
        winner = _checked_id(path)
        return winner, winner
    if _checked_id(path) != identity.hex:
        raise ValueError("catalogue identity did not persist")
    if not create_only:
        LOG.warning("Catalogue identity rotated old=%s new=%s", old, identity.hex)
    return old, identity.hex


def install_find_catalogue_creation(engine: Engine) -> None:
    """Let SQLite create its own file lazily, before any schema or journal writes."""
    if engine.dialect.name != "sqlite" or _read_only(engine.url):
        return

    @event.listens_for(engine, "do_connect")
    def _create(dialect: Any, record: Any, args: list[Any], kwargs: dict[str, Any]) -> Any:
        filename = args[0]
        operation = _OPERATION.get()
        # Refuse a missing driver target before SQLite can create it.
        if operation == "rotate" and not os.path.isfile(filename):
            raise ValueError("An existing local SQLite catalogue file is required.")
        if operation is not None or engine.get_execution_options().get("find_catalogue_prepared"):
            return None
        if kwargs.get("uri") and filename.startswith("file:"):
            filename = unquote(urlsplit(filename).path)
        try:
            os.stat(filename)
        except FileNotFoundError:
            pass
        except OSError:
            return None
        else:
            return None

        connection = dialect.connect(*args, **kwargs)
        try:
            # Use SQLite's actual main file. Never open a second fd over its locks.
            rows = connection.execute("PRAGMA database_list").fetchall()
            path = _main_path(rows)
            if os.path.samefile(filename, path) and os.stat(path).st_size == 0:
                rotate_find_catalogue(path, create_only=True)
        except NoCatalogueFile:
            pass
        except (OSError, ValueError, sqlite3.Error):
            LOG.warning(
                "Could not mint the new Find catalogue identity. Check storage, permissions and user extended attributes."
            )
        return connection


def prepare_find_catalogue(engine: Engine) -> str:
    """Prepare a writable catalogue at startup only, returning a safe operator summary."""
    failure = "Find cannot search or start restores. Check storage, permissions and user extended attributes."
    if engine.dialect.name != "sqlite" or _read_only(engine.url):
        return f"Catalogue identity needs a writable SQLite file. {failure}"
    try:
        with engine.connect() as connection:
            path = _main_path(connection.exec_driver_sql("PRAGMA database_list"))
            value = _read_mark(path)
            if value is None:
                old, new = rotate_find_catalogue(path, create_only=True)
                action = "read" if old == new else "minted"
                return f"Catalogue identity {action} {new}"
            identity, inode = _decode_mark(value)
            if inode != os.stat(path).st_ino:
                old, new = rotate_find_catalogue(path)
                return f"Catalogue identity carried from another file, minted old={old} new={new}"
            return f"Catalogue identity read {identity}"
    except NoCatalogueFile:
        return f"Catalogue identity needs a writable SQLite file. {failure}"
    except (OSError, SQLAlchemyError):
        return f"Cannot read or store the catalogue identity. {failure}"
    except ValueError:
        return f"Invalid catalogue identity. {failure}"
    finally:
        # The HTTP and gRPC servers share this engine, including after pool disposal.
        # Startup ends automatic minting even if preparation failed.
        engine.update_execution_options(find_catalogue_prepared=True)


def find_catalogue_id(connection: Connection) -> str:
    """Read the identity on this snapshot's file without repairing it."""
    if connection.dialect.name != "sqlite" or _read_only(connection.engine.url):
        raise ValueError("Find requires a file-backed SQLite catalogue")
    return _checked_id(_main_path(connection.exec_driver_sql("PRAGMA database_list")))


def require_catalogue_stopped(url: str) -> str:
    """Validate a single local maintenance target and probe both holders before opening."""
    parsed = make_url(url)
    path = parsed.database
    if (
        parsed.drivername not in {"sqlite", "sqlite+pysqlite"}
        or parsed.host is not None
        or parsed.port is not None
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise InvalidCatalogueTarget("Use the sqlite or sqlite+pysqlite driver with a local file.")
    if not path or not os.path.isabs(path):
        raise InvalidCatalogueTarget(
            "Use an absolute SQLite file path. A memory or temporary database has no catalogue file."
        )
    if "?" in url or path != os.path.realpath(path):
        raise InvalidCatalogueTarget(
            "Use the canonical SQLite file path without symlinks, dot components or query options."
        )
    for namespace in ("worker", "retention-journal-export"):
        lockfile = worker_lock.process_lockfile_for(url, namespace=namespace)
        if worker_lock.held_process_lock_identity(lockfile) is not None:
            raise ValueError("stop catalogue services before maintenance")
    return path


def _check_main(rows: Any, expected: str | None) -> None:
    if _main_path(rows) != expected:
        raise InvalidCatalogueTarget(
            "SQLite opened a different file from the configured catalogue."
        )


def rotate_connected_catalogue(engine: Engine, *, reset: bool = False) -> tuple[str, str]:
    """Guard direct resets too, and check the target even on a pooled connection."""
    path = require_catalogue_stopped(str(engine.url))
    with catalogue_operation("reset" if reset else "rotate"), engine.connect() as connection:
        _check_main(connection.exec_driver_sql("PRAGMA database_list"), path)
        return rotate_find_catalogue(path)


def make_engine(
    url: str | None = None,
    *,
    echo: bool = False,
    busy_timeout: float = 30,
    pool_size: int | None = None,
) -> Engine:
    """Create a SQLAlchemy Engine with sensible SQLite defaults.

    For SQLite: enables WAL mode and foreign key enforcement (the latter
    is off by default in SQLite; the catalog model relies on it).
    """
    final_url = url or database_url()
    connect_args: dict[str, object] = {}
    if final_url.startswith("sqlite"):
        # Busy timeout: the live services (sutra-serve worker, intake-watch)
        # and in-process harness/job engines share one SQLite file; without a
        # timeout a concurrent writer surfaces as an immediate
        # "database is locked" OperationalError instead of a short wait.
        connect_args["timeout"] = busy_timeout
    pool_options = {} if pool_size is None else {"pool_size": pool_size}
    engine = create_engine(
        final_url, echo=echo, future=True, connect_args=connect_args, **pool_options
    )

    if final_url.startswith("sqlite"):
        install_find_catalogue_creation(engine)
        _install_sqlite_pragmas(engine, busy_timeout=busy_timeout)

        @event.listens_for(engine, "connect")
        def _register_casefold(dbapi_connection: Any, _conn_record: Any) -> None:
            dbapi_connection.create_function("casefold", 1, str.casefold, deterministic=True)

    return engine


def make_read_only_engine(url: str | None = None, *, echo: bool = False) -> Engine:
    """Create an engine whose database transactions cannot write.

    SQLite is opened through its ``mode=ro`` URI and deliberately receives no
    connection pragma hook, so inspection cannot create a WAL or alter the
    catalog's journal mode. Other SQL databases enforce read-only transactions
    when SQLAlchemy begins them.
    """

    final_url = url or database_url()
    parsed = make_url(final_url)
    if parsed.get_backend_name() == "sqlite":
        database = parsed.database
        if not database or database == ":memory:":
            raise ValueError("a read-only SQLite engine requires a file-backed database")
        uri_database = database if database.startswith("file:") else f"file:{database}"
        read_only_url = parsed.set(
            database=uri_database,
            query={**parsed.query, "mode": "ro", "uri": "true"},
        )
        return create_engine(read_only_url, echo=echo, future=True)

    engine = create_engine(parsed, echo=echo, future=True)

    @event.listens_for(engine, "begin")
    def _set_transaction_read_only(connection: Any) -> None:
        connection.exec_driver_sql("SET TRANSACTION READ ONLY")

    return engine


def _install_sqlite_pragmas(engine: Engine, *, busy_timeout: float = 30) -> None:
    @event.listens_for(engine, "connect")
    def _set_pragmas(dbapi_connection: Any, _conn_record: Any) -> None:
        if _OPERATION.get() == "rotate":
            # Offline rotation must not change journal mode or create sidecars.
            return
        if _OPERATION.get() == "reset":
            # On a new connection check before the first potentially writing pragma.
            _check_main(dbapi_connection.execute("PRAGMA database_list"), engine.url.database)
        cursor = dbapi_connection.cursor()
        cursor.execute(f"PRAGMA busy_timeout = {int(busy_timeout * 1000)}")
        cursor.execute("PRAGMA foreign_keys = ON")
        cursor.execute("PRAGMA journal_mode = WAL")
        # The catalog can be rebuilt, but retention decisions, enrollment
        # tokens, and idempotency records cannot. FULL keeps committed WAL
        # transactions durable across an operating-system or power failure.
        cursor.execute("PRAGMA synchronous = FULL")
        cursor.close()


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


def create_all(engine: Engine) -> None:
    """Create all tables. Convenience for tests and the day-1 CLI bootstrap.

    Production schema changes go through Alembic migrations; this helper
    exists so tests don't need to run Alembic on each fixture.
    """
    import_module("sutradhara.jobs.models")
    import_module("sutradhara.api.store")
    import_module("sutradhara.api.live_capabilities")
    import_module("sutradhara.grpc.store")
    import_module("sutradhara.hdcache.models")
    import_module("sutradhara.catalog.receive_queue")
    import_module("sutradhara.share_restore_models")
    Base.metadata.create_all(engine)


def reset_all(engine: Engine) -> None:
    """Drop and recreate all catalog tables for clean-slate local development."""
    import_module("sutradhara.jobs.models")
    import_module("sutradhara.api.store")
    import_module("sutradhara.api.live_capabilities")
    import_module("sutradhara.grpc.store")
    import_module("sutradhara.hdcache.models")
    import_module("sutradhara.catalog.receive_queue")
    import_module("sutradhara.share_restore_models")
    if engine.dialect.name == "sqlite":
        rotate_connected_catalogue(engine, reset=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)


@contextmanager
def session_scope(engine: Engine) -> Iterator[Session]:
    """Yield a session, committing on success and rolling back on exception."""
    factory = make_session_factory(engine)
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


# Deterministic stringification of a native_locator dict for the UNIQUE
# constraint on (backend_id, native_locator_key). Sorted keys, compact
# separators, default JSON encoding — must match exactly across writers.
def locator_key(native_locator: dict[str, Any]) -> str:
    return json.dumps(native_locator, sort_keys=True, separators=(",", ":"))
