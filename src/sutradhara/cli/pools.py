"""Register storage pools with an explicit backend and byte representation."""

from __future__ import annotations

import click
from sqlalchemy import select

from sutradhara.catalog.models import Backend, Pool
from sutradhara.catalog.session import make_engine, session_scope
from sutradhara.sealing.port import Representation


@click.group("pools")
def pools_group() -> None:
    """Register storage pools."""


@pools_group.command("add")
@click.argument("pool_id")
@click.option("--backend", "backend_name", required=True)
@click.option(
    "--representation", type=click.Choice([r.value for r in Representation]), required=True
)
@click.option("--location", default="")
@click.option("--offsite-gate", is_flag=True, default=False)
@click.option("--tier", default="")
@click.option("--media-generation", default=None)
@click.option("--min-object-bytes", type=click.IntRange(min=0), default=None)
def pools_add(
    pool_id: str,
    backend_name: str,
    representation: str,
    location: str,
    offsite_gate: bool,
    tier: str,
    media_generation: str | None,
    min_object_bytes: int | None,
) -> None:
    """Create one pool; existing pool identities are never overwritten."""

    engine = make_engine()
    with session_scope(engine) as session:
        backend = session.scalar(select(Backend).where(Backend.name == backend_name))
        if backend is None:
            raise click.ClickException(f"no Backend named {backend_name!r}")
        if session.get(Pool, pool_id) is not None:
            raise click.ClickException(f"pool {pool_id!r} already exists")
        session.add(
            Pool(
                id=pool_id,
                backend_id=backend.id,
                representation=representation,
                location=location,
                offsite_gate=offsite_gate,
                tier=tier,
                media_generation=media_generation,
                min_object_bytes=min_object_bytes,
                accepts_writes=True,
                retired=False,
            )
        )
    click.echo(
        f"Registered pool '{pool_id}' (backend={backend_name}, representation={representation})."
    )
