# Documentation index

- [Architecture overview](architecture-overview.md) — system boundaries, durability,
  deletion-evidence gates, append digest validation and retry behavior, and
  operational data flow, including worker SQLite lock retries and deferred failure records.
- [Design decision register](design-decisions.md) — public rationale and consequences
  for the architecture's load-bearing choices.
- [Quickstart](guide-quickstart.md) — local setup and first catalog workflow.
- [Deployment guide](guide-deployment.md) — production services, Remanence,
  key bootstrap, and reverse-proxy trust boundary.
- [Data-model walkthrough](guide-data-model-walkthrough.md) — catalog concepts,
  relationships, and intake source/fixity provenance (ADOPT-1).
- [CLI reference](reference-cli.md) — operator commands, local receive and planner
  UTF-8/Windows admission, complete naming diagnostics, gRPC upload aborts, and
  adoption's stricter rules and capped HTTP presentation, including ADOPT-1 share
  adoption, its configuration, residue reporting and datamover operator sheet; retention,
  offsite confirmation, revocation, correction surfaces, and server SIGTERM/SIGINT
  cleanup with five-second gRPC grace, completed-stop output and status, and
  best-effort limits.
- [Configuration reference](reference-config.md) — environment and backend settings.
- [Remanence proto contract](../proto/README.md) — vendored RPC contract, including
  B9 closeout obligation surfaces; GetTape failures are reported per tape during
  restore read planning so other tapes can still be planned.
- [Database schema reference](reference-database-schema.md) — authoritative tables,
  constraints, evidence projections, retention receipts, and compatibility
  downgrade export policy, including ADOPT-1's share source and immutable
  registration origin, the `receive_readback` origin and its G12 hand-over rule,
  full-read fallback and terminal desk-receive anchor checks, conservative
  backfill, and guarded SQLite migration.
- [Retention evidence journal](reference-retention-journal.md) — locked chained
  export, append-only DR shipping, checking, corrections, and ops alarms.
- [Glossary](reference-glossary.md) — project terminology, including the canonical
  REM-OBJECT and REM-ENCRYPT representation identifiers.
- [Arrangement ARC guide](arrangement-arc-guide.md) — arrangement review workflow.
- [Examples](examples/README.md) — example configuration and agent bundles.
- [Security policy](../SECURITY.md) — supported versions and private reporting.
- [Contributing](../CONTRIBUTING.md) — development, quality gates, and review workflow.
- [Changelog](../CHANGELOG.md) — release-visible changes.

The deletion-evidence prompt-1 gate and prompt-2 journal implementations are
documented in the architecture, CLI, database-schema, configuration, and journal
references above. Their frozen design and implementation prompts remain in the
external system journal rather than being copied here.
