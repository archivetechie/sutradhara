"""Seed applied policy rows for tests that exercise intake registration."""

from sqlalchemy import Engine

from sutradhara.catalog.models import ArtifactClassPolicyRecord
from sutradhara.catalog.session import session_scope


def seed_policy_rows(engine: Engine, *classes: str) -> None:
    """Merge the minimal receive-novelty policy for each fixture class."""
    with session_scope(engine) as session:
        for artifactclass in classes:
            session.merge(
                ArtifactClassPolicyRecord(
                    artifactclass=artifactclass,
                    ruleset="test.rules.v1",
                    expect="messy",
                    target_bytes=1024,
                    max_age_seconds=3600,
                    restore_preference=[],
                    min_copies=1,
                    min_impl_families=1,
                    staging_config={},
                    policy_sha256="a" * 64,
                )
            )
