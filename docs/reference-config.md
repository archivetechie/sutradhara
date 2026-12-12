# Configuration reference

Every environment variable Sutradhara reads, with its exact default and
where in the source it is read. This page was built by grepping
`src/` and `packages/` for `os.environ` and reading each call site; the
file path in each table row is the place to check if you suspect drift.

There is no configuration file. Everything is environment variables plus
per-backend `config` JSON stored on the `backend` row (see
`sutra backends add --config`) and the per-artifactclass policy TOML
(see `sutra archive artifactclass apply`).

Types: "bool" variables accept `1`, `true`, `yes`, `on` and `0`, `false`,
`no`, `off` (case-insensitive); anything else raises. Numeric variables
raise on non-numeric values. An empty string is treated the same as unset
in the hdcache/placement helpers.

<!-- code-anchor: src/sutradhara/catalog/session.py src/sutradhara/rem_archive_cli.py src/sutradhara/keys/registry.py src/sutradhara/jobs/config.py src/sutradhara/jobs/worker_lock.py src/sutradhara/logs_store.py src/sutradhara/retention.py @ 747b3c2 -->
## Core

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_DB_URL` | `sqlite:///./sutradhara.db` | SQLAlchemy URL of the catalog database. The default is a SQLite file in the current working directory, so long-lived deployments should always set this. Alembic resolves the same variable (`alembic/env.py`). SQLite writer engines use WAL, foreign-key enforcement, a 30-second busy timeout, and `synchronous=FULL` because retention, enrollment, and idempotency records are not rebuildable from storage backends. The worker requires WAL and refuses startup if the engine reports another journal mode. (`catalog/session.py`) |
| `REM_BIN` | see below | Path to the Remanence `rem` CLI used for REM-OBJECT sealing, opening, and archive builds. Resolution order: an explicit `--rem-bin` flag, then `REM_BIN`, then `rem` on `PATH`, then `~/remanence/target/release/rem`. A missing binary raises `FileNotFoundError` with that list. (`rem_archive_cli.py:resolve_rem_bin`) |
| `SUTRA_BUNDLE_WORK_DIR` | unset or empty (the temporary directory) | Absolute existing directory, not itself a symbolic link, with no `..` component, in which flushes, repairs and REM batch restores' materialization make their work folders and a worker's start-up sweep looks for leftovers. When set, it must not be at or beneath `SUTRA_SHARE_ROOT`, `SUTRA_INCOMING_ROOT`, `SUTRADHARA_RETENTION_TOMBSTONE_ROOT`, `SUTRA_RECEIVE_LANDING_ROOT` or a `SUTRADHARA_RETENTION_LANDING_ROOTS` entry, nor at or beneath `/replica/landing`, where deliveries are moved or removed whole. Not checked: a landing or share given only on a command line (`--landing-root`, `--share-root`, `--landing`), a landing recorded on an older intake, a hand-over team root outside `SUTRA_SHARE_ROOT`, and, when `SUTRA_RECEIVE_LANDING_ROOT` is set empty with no retention landing or tombstone setting, the current directory retention then uses. A plaintext REM artifact with an object id, built there and written through the Remanence adapter, is handed to the daemon by path. The directory must be one of the daemon's `local_source_roots` or beneath one, spelled as there, on the same mount as the daemon's spool, with no link or mount crossing below the root. Worker and daemon must see the path alike and run as the same user; a worker with `PrivateTmp=true` needs a shared location outside its private temporary directory. An invalid setting fails the operation when it reaches the folder maker, before creating its work folder, naming the setting; the worker's start-up sweep reports it. A directory outside the daemon's roots is refused by the daemon at the first append. (`work_dirs.py`) |
| `SUTRADHARA_KEY_REGISTRY_DIR` | `/var/lib/replica/sutradhara-key-registry` | Root of the local REM-ENCRYPT X-Wing epoch registry. Create it with service-user ownership and mode `0700`; hot-domain raw 32-byte seed files and JSON state are `0600`, while non-secret REMR public files are `0644`. Recovery epochs are public-only imports: their private half must never be placed here. Retiring an epoch never deletes retained key material. (`keys/registry.py`) |
| `SUTRADHARA_CACHE_ROOT` | `/var/lib/replica/cache` | Derivation cache root where transcode/index outputs are written before archiving. `sutra reconcile --cache-root` overrides it for one run. (`jobs/config.py:derivation_cache_root`) |
| `SUTRADHARA_CAMERA_PROXY_RULES` | unset or empty (the `sony-sub` rule: `SUB/{stem}S##` beside `CLIP/{stem}`) | JSON array of camera proxy rules, each an object of five strings: `name` (lower-case letters, digits and hyphens, unique, at most 40 characters), `proxy_folder`, `proxy_name`, `original_folder` and `original_name` (single folder names, and name templates holding `{stem}` once; `#` stands for one digit, in a proxy name only). A received file a rule names as a camera's own proxy gets no preview when its original is beside it in the same delivery; the archive report counts such files by rule. `[]` disables the rules. Invalid JSON or an invalid rule is refused, naming the setting: the derivation pass fails on it, and the site kit's installation check refuses it. (`jobs/reconcilers/camera_proxy.py`) |
| `SUTRADHARA_STATE_DIR` | unset | Where the worker's single-instance lock file goes for non-file database URLs: `$SUTRADHARA_STATE_DIR/worker-locks`, else `$XDG_STATE_HOME/sutradhara/worker-locks`, else `~/.local/state/sutradhara/worker-locks`. SQLite file URLs ignore this and lock next to the database file (`<database>.worker.lock`). (`jobs/worker_lock.py`) |
| `SUTRADHARA_RETENTION_JOURNAL_DIR` | beside a file-backed SQLite catalog; otherwise under the state directory | Root for authoritative UTC-dated retention-journal JSONL segments. |
| `SUTRADHARA_RETENTION_JOURNAL_DR_BACKEND` | unset | Exact catalog backend name used for journal DR shipping; it must be an explicitly configured `ssh_disk` backend. Missing configuration alarms but never gates retention. |
| `SUTRADHARA_RETENTION_JOURNAL_DR_PREFIX` | `retention-journal` | Validated relative prefix below the selected `ssh_disk` root for dated segments and head anchors. |
| `SUTRADHARA_RETENTION_JOURNAL_STALE_SECONDS` | `7200` | Positive age threshold for the oldest unexported receipt before the non-gating staleness alarm opens. |
| `SUTRADHARA_LOG_STORE_URL` | `http://127.0.0.1:9428` | Base URL of the VictoriaLogs instance backing `/api/ui/logs` and the `log_pipeline` reconciler. (`logs_store.py`) |
| `SUTRADHARA_CLOUD_KEY_EPOCH` | unset | `backup-<32hex>` hot epoch used by the `cloud-blob` job when params do not carry one. When unset, the active backup epoch is created or reused. Sealing also requires an imported active recovery public epoch. (`jobs/handlers/cloud_blob.py`) |
| `SUTRADHARA_REM_STREAM_MOUNT_GRACE_SECONDS` | `600.0` | Seconds allowed for a synchronous Remanence tape session open (robot mount plus locate) before an AEAD `extract-stream` restore is aborted. Once the session opens, the separate fixed 120-second streaming inactivity timeout applies. (`archive_restore.py`) |
| `SUTRADHARA_OPERATOR_RESTORE_PRIORITY` | `0` | Job priority for operator restores (lower runs earlier). Must stay below the hdcache fill priority; the config constructor raises otherwise. (`hdcache/fill.py`) |
| `SUTRADHARA_MIGRATION_PRIORITY` | `100` | Job priority for migration work. Must stay above the hdcache fill priority. (`hdcache/fill.py`) |
| `SUTRADHARA_RETENTION_LANDING_ROOTS` | unset (falls back to `SUTRA_RECEIVE_LANDING_ROOT`, or `/replica/landing`) | `os.pathsep`-delimited list of additional absolute landing roots the staging-sweep purge path treats as valid, symlink-checked intake locations. (`retention.py`) |
| `SUTRADHARA_RETENTION_TOMBSTONE_ROOT` | unset (`<first landing root>/.retention-tombstones`) | Overrides where retention tombstone marker files are written and validated during a staging-sweep purge — see "Deletion evidence and the retention witness gate" in `architecture-overview.md`. (`retention.py`) |

The current registry accepts only REM-ENCRYPT X-Wing REMR/REMP material. An
older RAOR/RAOP registry cannot be relabelled: move it intact to a protected
backup and initialize new epochs, or perform a separately designed migration
when old encrypted objects must remain readable.

<!-- code-anchor: src/sutradhara/cli/api.py src/sutradhara/api/app.py src/sutradhara/api/sources.py @ 747b3c2 -->
## Operator API and servers

| Variable | Default | Purpose |
|---|---|---|
| `SUTRA_API_SOCKET` | `/run/sutradhara/api.sock` | Unix domain socket path the operator HTTP API listens on (`sutra serve` / `sutra serve-api`). The `--api-socket`/`--socket` flags override it. (`cli/api.py`, `cli/serve.py`) |
| `SUTRA_AGENT_BUNDLE_CONFIG` | unset | Path to the deployment JSON that `POST /api/enroll/bundle` embeds into `.sutra-enroll` enrollment bundles (enroll URL, CA PEM path, endpoint list, console URL — see `docs/examples/agent-bundle.dev.json`). When unset or missing, the endpoint returns `bundle_not_configured` and the server logs a warning at startup. (`api/app.py`) |
| `SUTRA_RECEIVE_SOURCE_ROOT` | `/replica/sources` | Root under which the API's server-side receive resolves operator-selected source ids. (`api/sources.py`) |
| `SUTRA_RECEIVE_LANDING_ROOT` | `/replica/landing` | Landing root the API's server-side receive writes bags into. (`api/sources.py`) |

### Incoming folders in the console

| Variable | Default | Purpose |
|---|---|---|
| `SUTRA_INCOMING_ROOT` | unset (required) | Absolute directory whose immediate children the console offers. Must be strictly beneath `SUTRA_SHARE_ROOT`. (`api/routes_incoming.py`) |
| `SUTRA_INCOMING_ARTIFACTCLASS` | unset (required) | Policy class used for every incoming-folder inspection and console Receive; its policy must specify an absolute hand-over team root. (`api/routes_incoming.py`) |
| `SUTRA_INCOMING_SETTLE_SECONDS` | `300` | Non-negative decimal integer: how long the server must have observed the same inventory before showing ready. `0` permits immediate readiness. (`api/routes_incoming.py`) |
| `SUTRA_INCOMING_WATCH_DEPTH` | `2` | Unsigned decimal integer (`[0-9]+`), 1–8; empty, signs and whitespace are refused. Levels sampled by the `sutra serve` watcher. Under `sutra serve`, the first successful publication of a folder's current inventory revision starts its settle period, and for a folder within the configured watch depth (default 2) that publication can come from the watcher, before anyone lists it. (`cli/serve.py`) |
| `SUTRA_INCOMING_WATCH_INTERVAL_SECONDS` | `60` | Unsigned decimal integer (`[0-9]+`), 1–3600; empty, signs and whitespace are refused. Rest between incoming watcher passes; controls the watcher's load on the share. (`cli/serve.py`) |
| `SUTRA_INCOMING_WATCH_PAUSE_SECONDS` | `1` | Unsigned decimal integer (`[0-9]+`), 0–60; empty, signs and whitespace are refused. Pause between incoming watcher levels and children; `0` disables pacing waits. (`cli/serve.py`) |
| `SUTRA_SHARE_ROOT` | unset (required) | Absolute share root for incoming-folder inspection and adoption. (`api/routes_incoming.py`, `cli/intake.py`) |
| `SUTRA_RESTORED_ROOT` | unset (required) | Absolute restored-files root, protected from adoption. (`api/routes_incoming.py`, `cli/intake.py`) |
| `SUTRA_ADOPT_RENAME_WAIT_SECONDS` | `600` | Finite positive decimal seconds to wait for each adoption rename, separately, in CLI adoption and console Receive. (`intake_adopt.py`) |
| `SUTRA_ADOPT_RENAME_INTERVAL_SECONDS` | `5` | Finite positive decimal seconds between rename observations; must not exceed the wait bound. Used by CLI adoption and console Receive. (`intake_adopt.py`) |

`sutra serve` reads the incoming-folder settings for the console on each request,
including all four required roots: `SUTRA_INCOMING_ROOT`, `SUTRA_SHARE_ROOT`,
`SUTRA_RECEIVE_LANDING_ROOT` and `SUTRA_RESTORED_ROOT`.
`SUTRA_ADOPT_RENAME_WAIT_SECONDS` and `SUTRA_ADOPT_RENAME_INTERVAL_SECONDS` are read
when an adoption starts. Console incoming routes require an explicit absolute
`SUTRA_RECEIVE_LANDING_ROOT`; the legacy Receive API's default above does not
apply. The previews root is `jobs.config.derivation_cache_root()`: the resolved
`SUTRADHARA_CACHE_ROOT`, or its default `/var/lib/replica/cache`. All roots must
be real directories. Landing, team, restored and previews areas are protected;
a protected directory inside incoming is allowed and hidden, but a protected
root cannot contain incoming. Invalid configuration refuses the whole request,
even when incoming is empty.

`GET /api/ui/intake-adoptions/current` checks only viewer permission and the
app's in-memory Receive slot; it does not require the incoming configuration.

### Console

| Variable | Default | Purpose |
|---|---|---|
| `SUTRA_CONSOLE_HOST_NAME` | machine's short host name | Machine label in `GET /api/ui/resources`'s `host` figures. Read on every request. (`api/host_figures.py`) |
| `SUTRA_WINDOW_OPENS` | unset | Opening time shown by the console, in 24-hour `HH:MM` using `SUTRA_WINDOW_TIMEZONE`. Set it to match the site's window timer. This setting does not schedule a run. An unset or invalid value hides the time and logs one warning per server process. (`site_settings.py`) |
| `SUTRA_WINDOW_LOG_PATH` | `/var/lib/sutradhara/window.jsonl` | Absolute path shared by the archive window, morning report and console. The console shows the last valid window record, or no record if the file is absent, empty or unreadable. (`cli/archive.py`, `site_settings.py`) |
| `SUTRA_TAPE_LOADER_LABEL` | `the administrator` | Name of the person or team to ask to load the next blank tape. The console trims surrounding whitespace and uses the default for an empty label. (`site_settings.py`) |
| `SUTRA_CONSOLE_NETWORK` | up interfaces backed by a device (`/sys/class/net/<iface>/device`), except `lo`, sorted and labelled by interface name; virtual interfaces (Docker's `docker0`, `veth*`, `br-*`, and typically software bridges, bond masters and VLAN interfaces: any interface without its own `device` entry) are left out: name them here to show them | `iface=Label;iface=Label`: network interfaces to show, preserving order and labels. Read on every request. Missing configured interfaces are omitted and logged once; a malformed entry gives an empty network list and logs once. Rates are bytes per second against the process's previous reading, or null on the first reading or after more than 600 seconds. `host` is null when Linux memory figures cannot be read. (`api/host_figures.py`) |

### Hand-over

| Variable | Default | Purpose |
|---|---|---|
| `SUTRA_WINDOW_TIMEZONE` | `Asia/Kolkata` | The site's IANA time zone. The archive window and its report read their clock in it; a delivery received on the server is dated in it (its intake id, and its bag's `Bagging-Date`, `Bagging-Timezone` and `Receive-Started`); and the hand-over names a delivery's date folder by the day its receive started in this zone. A receive run by hand on another computer uses that computer's zone and writes its UTC offset (for example `+05:30`) as `Bagging-Timezone`. (`site_zone.py`) |
| `SUTRA_HANDOVER_DATE_FORMAT` | `%Y-%b-%d` | Name of the date folder a backed-up delivery is moved into: `<team root>/<date folder>/<name>`. Only `%Y`, `%m`, `%d`, `%b`, `%%` and literal text are allowed; `%b` is the English three-letter month in every locale; the result must be a folder name the share stores as written. (`handover_fs.py`) |

A delivery received from below `SUTRA_INCOMING_ROOT` takes its date folder
from the nearest folder above it, below that root, whose name is a date in
this format; otherwise from the site's day of its receive's start, or from the
day its intake id names. `sutra retention handover run` and `sutra retention
handover date-folders` refuse an invalid zone, format or incoming root before
they write anything. The console's `GET /api/ui/incoming-folders` and
`GET /api/ui/incoming-folders/{folder_id}` answer 503 `incoming_not_configured`,
naming the setting, while `SUTRA_WINDOW_TIMEZONE` or `SUTRA_HANDOVER_DATE_FORMAT`
is invalid. `sutra retention handover date-folders` prints its plan;
with `--apply` it moves hand-overs that lie directly in the team root into
their date folders, keeping each folder's name.

A listing's `ready` applies to the viewer and the folder's own name. It does
not apply the share's naming rule. Receive inspects again with the operator
and chosen name and applies the naming rule to that chosen name. Readiness
tracks names, kinds, sizes and modification times, not file contents. A change
the console records restarts the settle period: a different inventory, a
disappearance, a refusal about the folder itself, or a Receive whose adoption
finds the folder changed since its inspection or fails for any reason. A result
is recorded only when it is newer than what the console already holds for that
folder, and an inspection already in progress when a change is recorded can
still publish a time read before it. An identical inventory keeps its age only
while no change has been recorded for the folder in between. A server restart
forgets it. Writers must leave the folder and its parent unchanged during adoption.

<!-- code-anchor: src/sutradhara/resource_control.py @ 747b3c2 -->
## Resource control

Sutradhara runs CPU-heavy subprocesses (`ffmpeg`, `rem`, `ffprobe`, the PFR
index worker) inside transient systemd scopes so the kernel enforces fair
CPU sharing. These variables control that wrapper.

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_RESOURCE_CONTROL` | `auto` | Set to `0`, `off`, `false`, `disabled`, or `degraded` to skip systemd scopes entirely and run subprocesses plainly (with best-effort `nice`/`ionice`). |
| `SUTRADHARA_RESOURCE_CONTROL_SYSTEMD` | `user` | Which systemd manager to use: `user` (or `systemd-user`) vs `system` (or `systemd-system`). Anything else raises. |
| `SUTRADHARA_RESOURCE_CONTROL_REQUIRE` | unset (off) | When truthy (`1`, `on`, `true`, `yes`, `require`, `required`), a failed capability probe raises `ResourceControlUnavailable` instead of degrading to plain execution. Degradation is otherwise logged once per process. |
| `SUTRADHARA_RESOURCE_CONTROL_PROBE_TIMEOUT` | `2.0` | Seconds allowed for the `systemd-run` capability probe, clamped to at least `0.1`. Non-numeric values silently fall back to `2.0`. |

<!-- code-anchor: src/sutradhara/hdcache/fill.py src/sutradhara/hdcache/manager.py src/sutradhara/hdcache/placement.py src/sutradhara/hdcache/repopulate.py src/sutradhara/hdcache/lifecycle.py src/sutradhara/hdcache/store.py src/sutradhara/artifactclass_policy.py @ 747b3c2 -->
## HD cache tier

The hdcache subsystem reads its knobs at call time through
`fill_config_from_env()`, `restore_config_from_env()`,
`placement_config_from_env()`, and `repop_config_from_env()`, so a restart
of the relevant process picks changes up.

### Fills and job scheduling

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_HDCACHE_LIVE_JOB_CAP` | `500` | Maximum live `hdcache_fill` jobs the reconciler keeps in flight. |
| `SUTRADHARA_HDCACHE_FILL_PRIORITY` | `50` | Priority of fill jobs. Must sit strictly between the operator-restore priority (default 0) and the migration priority (default 100); the config raises otherwise. |
| `SUTRADHARA_HDCACHE_REPOP_LIVE_JOB_CAP` | unset | Cap for repopulation fills after a disk death. When unset the effective cap is `min(live_job_cap, max(1, live_job_cap // 5))` — 100 with the defaults. |
| `SUTRADHARA_HDCACHE_REPOP_PRIORITY` | unset | Priority for repopulation jobs. Must sit strictly between fill and migration priority. When unset the effective value is their midpoint — 75 with the defaults. |
| `SUTRADHARA_HDCACHE_SCRATCH_ROOT` | two defaults, see note | Scratch directory for staging bytes. Note: the fill path defaults to `/var/lib/replica/hdcache-scratch` and the restore/serve path defaults to `/var/lib/replica/hdcache-restore-scratch`, but both read this one variable — setting it points fills and restores at the same directory. |
| `SUTRADHARA_HDCACHE_IDENTITY_PROBE_DEADLINE_SECONDS` | `2.0` | Deadline for the disk identity probe before a fill writes. Must be positive. |
| `SUTRADHARA_HDCACHE_DELETE_DEADLINE_SECONDS` | `70.0` | Deadline for entry deletion I/O during fills/walks. Must be positive. |

![Priority number line: operator restores at 0, cache fills at 50, repopulation at 75, migrations at 100; lower runs earlier and the strict ordering is enforced at config time](assets/hdcache-priorities.svg)

*Fig. 1 — How the four priority knobs relate: lower runs earlier, and the config refuses any setting that breaks the strict ordering.*

### Restore serving

These knobs bound the same verified cache-chunk producer used by both
restore delivery modes: server-local restore (`restore` jobs, which fall
back to tape on any cache failure) and agent-delivered restore over gRPC
(`OpenRestore`, which falls back only to a disk-backed archive candidate,
never tape — see "The restore path" in `architecture-overview.md`).

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_HDCACHE_STREAM_POOL_SIZE` | `24` | Parallel restore streams served from cache disks. |
| `SUTRADHARA_HDCACHE_AEAD_STREAM_CAP` | `4` | Concurrent AEAD (encrypted) cache serves; these stage through scratch, so they are capped separately. |
| `SUTRADHARA_HDCACHE_WAKE_AHEAD` | `true` | Wake spun-down disks ahead of their turn in the stream queue. |
| `SUTRADHARA_HDCACHE_WAKE_WINDOW_SIZE` | unset | How many queued items ahead to wake disks for. When unset: `stream_pool_size * 2` (48 with the defaults). |
| `SUTRADHARA_HDCACHE_READ_DEADLINE_SECONDS` | `70.0` | Per-read deadline before a cache stream is abandoned and the item falls back per its delivery mode (tape for server-local, a disk-backed archive candidate for agent delivery). |
| `SUTRADHARA_HDCACHE_LIVENESS_PROBE_DEADLINE_SECONDS` | `2.0` | Deadline for the disk liveness probe used by the serve-side circuit breaker. |
| `SUTRADHARA_HDCACHE_RESTORE_DESTINATIONS` | unset (`{}`) | JSON object mapping destination id to either a root path string or `{"root": ..., "label": ..., "writable": ...}`. Destination ids must not look like paths, and labels must not be raw paths; violations raise at parse time. This is what `/api/ui/restore-destinations` serves. |
| `SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES` | `{"p2": "can_restore_p2", "p3": "can_restore_p3"}` | JSON object mapping an artifactclass `privacy_level` to the API capability required to restore it. Fail-closed: an asset whose privacy level has no mapping is denied (`privacy_unmapped`). |
| `SUTRADHARA_RESTORE_RETRY_BASE_SECONDS` | `30` | Initial delay after a counted failure, or from the second consecutive interruption; subsequent delays double up to the maximum. |
| `SUTRADHARA_RESTORE_RETRY_MAX_SECONDS` | `1800` | Maximum retry delay in seconds. |
| `SUTRADHARA_RESTORE_RETRY_MAX_FAILURES` | `8` | Counted failures before an agent restore item is given up. |
| `SUTRADHARA_RESTORE_RETRY_MAX_INTERRUPTIONS` | `8` | Consecutive interrupted transfers before an agent restore item is given up. |
| `SUTRADHARA_RESTORE_RETRY_WAIT_SECONDS` | `30` | Delay for temporary admission refusals without a known lease expiry and for withdrawn items. |

A malformed or non-positive restore retry value stops the server and the API
from starting; the maximum delay must also be at least the base delay.

### Placement

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_HDCACHE_SPREAD_MIN_BYTES` | `1073741824` (1 GiB) | Anti-affinity size gate: files at or above this size are spread across distinct disks; smaller same-group files may co-locate. |
| `SUTRADHARA_HDCACHE_ENCLOSURE_SPREAD` | `false` | Prefer placing spread copies in different enclosures, not just different disks. |
| `SUTRADHARA_HDCACHE_RESERVE_FRACTION` | `0.02` | Fraction of each disk kept free. |
| `SUTRADHARA_HDCACHE_RESERVE_LARGEST_EXPECTED_FILE_BYTES` | `0` | Extra reserve sized to the largest file you expect to place. |
| `SUTRADHARA_HDCACHE_RESERVE_TMP_HEADROOM_BYTES` | `0` | Extra reserve for temp files during fills. |

### Repopulation (after disk death or retirement)

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_HDCACHE_REPOP_SCRATCH_ROOT` | `/var/lib/replica/hdcache-repopulate-scratch` | Scratch directory for tape-grouped repopulation extraction. |
| `SUTRADHARA_HDCACHE_REPOP_BATCH_SECONDS` | `1800` | Target wall-clock size of one tape-grouped repopulation batch. |
| `SUTRADHARA_HDCACHE_REPOP_TAPE_BYTES_PER_SECOND` | `314572800` (300 MiB/s) | Assumed tape read rate used to size batches and estimate drill ETAs. |
| `SUTRADHARA_HDCACHE_DRAIN_READ_DEADLINE_SECONDS` | `70.0` | Per-read deadline during retire-drain (verified local reads off a retiring disk). |

### Disk sentinels

Enrolled disks carry an HMAC-signed identity sentinel so the walker can
prove it is looking at the disk the catalog thinks it is.

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_HDCACHE_HMAC_SECRET` | unset | Inline sentinel secret (UTF-8). When unset, the secret is read from the key file `/var/lib/replica/hdcache-disk-hmac.key`; an empty key file raises. (`hdcache/lifecycle.py`, `hdcache/store.py`) |
| `SUTRADHARA_HDCACHE_HMAC_SECRET_HEX` | unset | Hex-encoded sentinel secret for the fill config path; same fallback to the key file when unset. (`hdcache/fill.py`) |

<!-- code-anchor: src/sutradhara/pfr.py @ 747b3c2 -->
## Partial file restore

| Variable | Default | Purpose |
|---|---|---|
| `SUTRADHARA_PFR_BLOB_CACHE_BYTES` | `21474836480` (20 GiB) | Size of the local LRU cache of fetched archive blobs that serves partial reads. Must be non-negative; `0` disables caching. |
| `SUTRADHARA_PFR_SCRATCH_ROOT` | `/var/lib/replica/pfr-scratch` | Scratch directory for PFR cuts and the blob cache. |

<!-- code-anchor: src/sutradhara/jobs/handlers/cloud_blob.py src/sutradhara/jobs/handlers/transcode.py @ 747b3c2 -->
## Test and harness knobs

Set only in tests and CI; never in production.

| Variable | Effect when `1` |
|---|---|
| `SUTRADHARA_FAKE_CLOUD_BLOB` | The `cloud-blob` handler writes a deterministic JSON stand-in instead of running `rem archive build`. |
| `SUTRADHARA_FAKE_TRANSCODE` | The `transcode` handler fabricates mezz/preview outputs instead of running ffmpeg. |

Additionally, `tests/test_s3_backend.py` runs its live-MinIO test only when
both `SUTRADHARA_MINIO_ENDPOINT` and `SUTRADHARA_MINIO_BUCKET` are set;
otherwise it skips.

<!-- code-anchor: src/sutradhara/backend/d2tape.py @ 747b3c2 -->
## d2tape backend

The `d2_tape` backend bridges the legacy d2 tape library through a Java
CLI. Each of these is read from the process environment first, then from
the device file `/var/lib/replica/d2tape/device.env` (a `KEY=value` file;
the path is configurable via the backend row's `device_env_path`).

| Variable | Default | Purpose |
|---|---|---|
| `D2TAPE_DEVICE` | none (required) | Tape device node. Missing device state raises `BackendUnavailableError`. |
| `D2TAPE_BARCODE` | none (required) | Barcode of the mounted volume. |
| `D2TAPE_VOLUME_BLOCKSIZE` | `256000` | Volume block size. |
| `D2TAPE_ARCHIVE_BLOCKSIZE` | `512` | Archive block size. |
| `D2TAPE_VOLUME_UUID` | unset | Explicit volume UUID; otherwise resolved from per-barcode state under `/var/lib/replica/d2tape/volumes`. |
| `D2TAPE_STINIT_SCRIPT` | unset | Optional stinit script passed to the CLI. |
| `D2TAPE_JAR` | newest `~/d2tape/d2tape-cli/target/d2tape-cli-*-jar-with-dependencies.jar` | Path to the d2tape CLI fat jar. Env-only (not read from `device.env`). |

<!-- code-anchor: src/sutradhara/jobs/worker_lock.py src/sutradhara/keys/registry.py @ 747b3c2 -->
## Standard variables Sutradhara also honors

| Variable | Used for |
|---|---|
| `XDG_STATE_HOME` | Worker lock directory when `SUTRADHARA_STATE_DIR` is unset. |
| `XDG_RUNTIME_DIR` | First candidate for the private `0700` temp directory where short-lived `0600` REMP private-key files are materialized (then `/run/user/<uid>`, `/dev/shm`, and the platform temp directory). |
| `USER` | Default operator attribution on receives, submissions, retention actions, tags, and virtual-arrangement edits. |
| `JAVA_HOME` | Inherited unconditionally by the d2tape CLI subprocess from Sutradhara's own environment, and overridden only when the backend row configures `java_home`. |
