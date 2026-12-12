"""`sutra admin` — dangerous local maintenance commands."""

from __future__ import annotations

import os
import shlex
from dataclasses import dataclass
from pathlib import Path

import click
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from sutradhara.catalog.session import (
    NoCatalogueFile,
    database_url,
    make_engine,
    reset_all,
    rotate_connected_catalogue,
)
from sutradhara.keys import KeyRegistry, mint_recovery_keypair
from sutradhara.sealing.rem_object import resolve_rem_bin


@dataclass(frozen=True)
class _Diagnostic:
    name: str
    ok: bool
    detail: str


@click.group("admin")
def admin_group() -> None:
    """Dangerous local catalog maintenance."""


@admin_group.group("keys")
def admin_keys() -> None:
    """Manage local recipient-key epochs and offline recovery keys."""


@admin_keys.command("mint-recovery")
@click.option(
    "--public-key",
    "public_key_path",
    type=click.Path(path_type=Path, dir_okay=False),
    required=True,
    help="Operator-selected output path for the non-secret REMR public key.",
)
@click.option(
    "--private-key",
    "private_key_path",
    type=click.Path(path_type=Path, dir_okay=False),
    required=True,
    help="Operator-selected escrow output path for the secret REMP private key.",
)
def admin_keys_mint_recovery(public_key_path: Path, private_key_path: Path) -> None:
    """Mint a recovery keypair offline; never place its private half in the registry."""

    try:
        epoch = mint_recovery_keypair(
            public_key_path=public_key_path,
            private_key_path=private_key_path,
        )
    except (OSError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"Minted recovery epoch {epoch.key_id}")
    click.echo(f"Public key: {public_key_path}")
    click.echo(f"Private key (escrow; do not import): {private_key_path}")
    click.echo(
        "Import on each serving host: "
        + shlex.join(
            [
                "sutra",
                "admin",
                "keys",
                "import-public",
                "--public-key",
                str(public_key_path),
            ]
        )
    )


@admin_keys.command("import-public")
@click.option(
    "--public-key",
    "public_key_path",
    type=click.Path(path_type=Path, exists=True, dir_okay=False, readable=True),
    required=True,
    help="Canonical recovery REMR public-key file to import.",
)
def admin_keys_import_public(public_key_path: Path) -> None:
    """Import a recovery public epoch into the serving-host registry."""

    try:
        epoch = KeyRegistry().import_public_epoch(public_key_path)
    except (KeyError, OSError, RuntimeError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"Imported active public-only recovery epoch {epoch.key_id}")


@admin_group.command("reset")
@click.option(
    "--i-mean-it",
    is_flag=True,
    default=False,
    help="Required confirmation: drops and recreates the catalog schema.",
)
@click.option(
    "--echo",
    is_flag=True,
    default=False,
    help="Echo SQL during DDL.",
)
def admin_reset(i_mean_it: bool, echo: bool) -> None:
    """Drop and recreate the configured catalog database schema."""
    if not i_mean_it:
        raise click.UsageError("admin reset requires --i-mean-it")

    url = database_url()
    try:
        click.echo(f"Resetting catalog schema at {url}")
        engine = make_engine(url, echo=echo)
        try:
            reset_all(engine)
        finally:
            engine.dispose()
    except NoCatalogueFile as exc:
        raise click.ClickException(str(exc)) from exc
    except (OSError, ValueError, SQLAlchemyError) as exc:
        raise click.ClickException(
            "Cannot reset the catalogue. Stop services and check storage and permissions."
        ) from exc
    click.echo("OK.")


@admin_group.command("rotate-catalogue-id")
@click.option("--i-mean-it", is_flag=True, help="Confirm rotation after stopping services.")
def admin_rotate_catalogue_id(i_mean_it: bool) -> None:
    """Replace the Find identity after placing a catalogue, with all services stopped."""
    if not i_mean_it:
        raise click.UsageError("admin rotate-catalogue-id requires --i-mean-it")
    url = database_url()
    try:
        parsed = make_url(url)
        if (
            parsed.get_backend_name() != "sqlite"
            or parsed.host is not None
            or parsed.username is not None
            or parsed.port is not None
            or (parsed.query and parsed.query != {"mode": "memory"})
            or (parsed.database or "").startswith(("file:", "//"))
        ):
            raise click.ClickException("An existing local SQLite catalogue file is required.")
        engine = make_engine(url)
        try:
            old, new = rotate_connected_catalogue(engine)
        finally:
            engine.dispose()
    except (OSError, ValueError, SQLAlchemyError) as exc:
        raise click.ClickException(
            "Cannot rotate the catalogue identity. Stop services and check storage, permissions and user extended attributes."
        ) from exc
    click.echo(f"Catalogue identity rotated old={old} new={new}")


@admin_group.command("doctor")
@click.option(
    "--strict",
    is_flag=True,
    default=False,
    help="Exit non-zero if any diagnostic reports WARN.",
)
def admin_doctor(strict: bool) -> None:
    """Report local operational readiness for optional Scenario O seams."""
    diagnostics = [_rem_diagnostic(), _key_registry_diagnostic()]
    for diagnostic in diagnostics:
        status = "OK" if diagnostic.ok else "WARN"
        click.echo(f"{diagnostic.name}: {status} - {diagnostic.detail}")

    if strict and any(not diagnostic.ok for diagnostic in diagnostics):
        raise click.ClickException("one or more diagnostics reported WARN")


def _rem_diagnostic() -> _Diagnostic:
    try:
        resolved = resolve_rem_bin()
    except FileNotFoundError as exc:
        return _Diagnostic(
            "rem",
            False,
            f"{exc} Set REM_BIN or install rem in the default location.",
        )

    path = Path(resolved)
    if path.exists() and os.access(path, os.X_OK):
        return _Diagnostic("rem", True, f"using {resolved}")
    return _Diagnostic(
        "rem",
        False,
        f"resolved to {resolved}, but it is not an executable file",
    )


def _key_registry_diagnostic() -> _Diagnostic:
    registry_dir = KeyRegistry().registry_dir
    if registry_dir.exists():
        if registry_dir.is_dir() and os.access(registry_dir, os.R_OK | os.W_OK | os.X_OK):
            return _Diagnostic("key-registry", True, f"{registry_dir} is accessible")
        return _Diagnostic(
            "key-registry",
            False,
            f"{registry_dir} exists but is not a readable/writable/searchable directory",
        )

    parent = registry_dir.parent
    if parent.exists() and os.access(parent, os.W_OK | os.X_OK):
        return _Diagnostic(
            "key-registry",
            True,
            f"{registry_dir} does not exist yet; parent {parent} can create it",
        )
    return _Diagnostic(
        "key-registry",
        False,
        f"{registry_dir} does not exist and parent {parent} is not writable; "
        "create it with service ownership or set SUTRADHARA_KEY_REGISTRY_DIR",
    )
