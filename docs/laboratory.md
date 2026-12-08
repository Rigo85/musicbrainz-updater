# Guía de laboratorio y operación

Independent updater under construction. **No active replica is writable by this
release.** SQL targets must be disposable local `musicbrainz_updater_test_*`
databases. Hirmos runtime code and data are unchanged.

## Implemented

- Node 24 / TypeScript coordinator: durable pause (initially paused), daily
  node-cron scheduling, five-minute reconciliation, missed-day coalescing,
  idempotent requests, session exclusion and four attempts across restarts.
- `downloadPacket`: authenticated GET from the fixed MetaBrainz endpoint,
  explicit timeout, streaming size/disk checks, durable attempts and Retry-After,
  private temporary file, Python validation, atomic rename/fsync and SQL manifest.
  Failed downloads do not become valid packets; redirects are not followed and
  credentials/response bodies are not included in diagnostics.
- Detached OpenPGP signatures are required by every download/apply CLI flow.
  The pinned MusicBrainz primary fingerprint is verified offline with `gpgv`.
  Packet and signature transfers share one total timeout and durable attempt;
  invalid signatures block without retry. Signature bytes/hash/signer are stored
  with the manifest; cached packets are reverified, then the applicator verifies
  its frozen bytes again. The application receipt records the proof atomically.
- Offline BZip2/tar validation without extraction: exact member allowlist,
  compressed/expanded/member bounds, schema, packet sequence, DBMirror v2, SHA256.
  Required members include the sequence/version headers found in the real feed.
- Python applicator uses the pinned upstream `process_tar`, not `mbslave sync`.
  Checks local N−1 before application and N in `before_commit`; SQL receipt and
  batch progress commit with data/checkpoint. Writer session lock survives packet
  commits, conflicts with the Hirmos reader key, and remains held by a live child.
- Explicit table scope, excluded schemas/projections, staging/key/column checks,
  bounded staging input and rejection of mutations affecting other than one row.
  Cache is copied to a bounded private file before validation/application to avoid
  changes between those operations.
- Recovery from an incomplete batch or missed commit acknowledgement, without
  reapplying confirmed packets. The Python application stage returns `published:false`
  and keeps the profile unavailable until the separate validated publication step.

- `ReplicationCycle` joins download and application with a durable fixed target,
  scope, phase and retry budgets. It downloads the entire batch before entering
  maintenance, reconciles SQL receipts after lost replies and stops at
  `needs_verification` when explicitly requested, or verifies/publishes by default.
  A unique SQL gate prevents another unverified batch.
- Python child supervision has bounded output, sanitized diagnostics and
  termination escalation. There is no default whole-batch wall-clock deadline:
  a valid large batch must not lose work merely because ten minutes elapsed.
  Network transfers, SQL statements, cancellation grace and retry budgets remain
  bounded; callers can still supply an explicit child deadline when appropriate. SIGTERM/SIGINT rolls back unfinished
  work; Node waits for child close. The writer lock covers batch preparation as
  well as packet commits. A child surviving parent death excludes a new writer.

- Captures a validated reader profile before applying. Final verification checks
  the same baseline, exact packet receipts/checkpoint, three function definitions,
  four valid/ready/live indexes and the recorded/actual database collation version.
  It never refreshes expected hashes to accept a changed definition.
- Profile readiness, sequence, one durable UUID, verification receipt and cycle
  closure commit atomically. Lost acknowledgements replay without another UUID;
  a later batch can start only after publication. Verification has its own durable
  four-attempt budget for known recoverable SQL failures. Structural failures block.

- Daily discovery uses the fixed MetaBrainz `replication-info` endpoint. A durable
  check owns its fixed target, scope and four-attempt discovery budget. Completed
  no-op checks also have receipts; restarts do not repeat that day's discovery.
  `serve --replicate` runs the complete cycle at startup, the daily schedule and
  five-minute recovery ticks. All of this remains restricted to disposable labs.

- Storage guard checks explicit Linux mount identity, canonical existing paths,
  free-space reserves and a bounded WAL directory size. A Node-supervised watcher
  covers the cycle; the Python applicator also owns a monitor that cancels only
  its SQL connection, including when the Node parent is gone.
- Storage recovery is explicit and audited. A read-only plan precedes a paused
  recovery that validates checkpoint, receipts and reader structure. Attempts,
  target, generation and committed packets are preserved; recovery never publishes.

## Checks

```sh
npm ci --ignore-scripts
npm test
npm run test:python
npm run test:discovery
npm run test:storage
npm run test:bootstrap
npm run test:signatures
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:pg
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:download:pg
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:apply:pg
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:cycle:pg
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:publication:pg
MB_UPDATER_TEST_ADMIN_FILE=/private/test-admin.secret npm run test:daily:pg
npm run cli -- --help
```

Node dependencies are pinned in package-lock.json; Python dependencies in
python/requirements.lock. Python runtime belongs in ../.runtime/python and the
unmodified mbslave source in ../.runtime/mbslave. Upstream commit:
`be873443eb50ad07ce66089932f38a47fe5c7431`; applicator verifies replication.py hash
before importing it. Keep installation/cache under the work disk; no global
packages are required. Upstream is not vendored into this source tree.

Tests allow only the verified local PG16 lab at 127.0.0.1:55448/postgres. They create
random databases, and one temporary restricted writer role, then remove them.
They never reset an existing database. The connection file is private, not a
repository file. Network tests use a local HTTP server and a fake token.
Application tests use **the real pinned mbslave parser with synthetic packets**;
this does not establish compatibility with a full replica.

## Laboratory CLI

Install database/0001 through 0004 explicitly in a disposable lab containing
MusicBrainz data and a valid installed mb-sql-v1 reader profile. MB_UPDATER_DATABASE_URL_FILE must point to an owned
0600 regular file, not a symlink. No command installs migrations on startup.

Commands: `status`, `pause`, `resume`, `plan [idempotency-key]`, `lab-cycle`,
`recovery-plan <check-id>`, `recover-storage <check-id> <review-key>`,
`lab-publish <cycle-id>`, `run-once [key]`, `serve --plan-only`, `serve --replicate`.
`planned` means inspected, not applied. `profileReady` reports the stored flag;
`checkpointMatchesProfile` compares sequences; `readinessVerified:false` means
indexes/functions have not been checked. Without a manual key, plan shares the
current scheduled occurrence. An open run is recovered first. Pause stops the
next claim, not an already-running inspection. Resume cannot reset a blocked job.

`lab-cycle` requires migrations 0001–0004 and MB_UPDATER_LAB_CONFIG_FILE, an
owned private regular JSON file (not in the repository). Fields:

```json
{
  "key": "lab-example",
  "publish": true,
  "schema": 31,
  "target": 102,
  "scope": ["musicbrainz.artist", "musicbrainz.replication_control"],
  "python": "/work/updater/.runtime/python/bin/python",
  "upstream": "/work/updater/.runtime/mbslave/mbslave/replication.py",
  "cache": "/work/updater/packets",
  "tokenFile": "/private/replication-token.secret"
}
```

The token file contains only the token and has the same privacy requirements.
The example scope is a synthetic lab, **not a complete MusicBrainz mirror scope**.
Target and scope are immutable once the cycle exists. Repeat the same command to
reconcile/resume; it cannot bypass a blocked budget or begin another batch while
one awaits verification. `status` includes the durable cycle. With `publish:false`, it stops at `needs_verification` for review; this does not
mean ready. `lab-publish <cycle-id>` verifies and closes that same batch without
redownloading or reapplying. Without that opt-out, lab-cycle publishes by default.
A published occurrence can be replayed even after a later batch; it returns its
historical completion and does not rewind the current profile.

Existing cycles without a pre-application baseline cannot be published. Migration
0004 intentionally does not backfill one from the already changed replica. Begin
a fresh disposable lab for such legacy fixtures. Production migration is not
implemented or authorized by these commands.

A deliberate cancellation pauses the durable controller. An explicitly cancelled
transfer can be resumed only after `resume`; attempts are not reset. An orphaned
child remains protected by its own session lock. Node checks SQL receipts before
trusting a subprocess exit. A permanent application failure blocks the cycle;
recovery for non-storage failures remains pending. Final verification also
respects pause and exclusion; waiting for a lock does not spend its retry budget.
`serve --plan-only` keeps its original inspection-only behavior.

### Automatic laboratory cycle

Install migrations 0001–0005 explicitly. Use the same private configuration, but
omit `key` and `target`; `publish:false` is rejected. Scope is still explicit.
Optional `schedule` is `{ "hour": 4, "minute": 0, "timezone": "America/Lima" }`,
which is also the default. `serve --replicate` reconciles at startup and every five
minutes, but does not query the remote endpoint again after the current daily
check completed. Missed days coalesce into the latest scheduled occurrence.
`run-once [key]` requests an extra manual check; reuse the displayed key to replay
that request. An unfinished check always resumes before a newer occurrence.

Discovery fixes a target once, before downloading. The official response names
the last packet but does not identify a schema: schema validation remains in each
packet header. Discovery has a 20-second timeout, 16-KiB body bound, no redirects,
and four durable attempts only for recoverable transport/HTTP errors, honoring
Retry-After. Invalid JSON/schema, authorization and backwards targets block.
A catch-up exceeding 10,000 packets requires review rather than partial execution.
That laboratory guard is not a provider rate limit or a measured retention window.

A running check and its cycle share one PostgreSQL coordinator connection and
reentrant session lock. The Python writer uses its own connection. Completion is
reconciled from SQL after a lost acknowledgement. The daily receipt references the
published generation; no-op checks do not change it. `status` reports checks,
cycles and safe diagnostics, without configuration secrets or response bodies.
Blocked checks survive restarts and new days; `resume` does not clear them.
Storage recovery is described below; other blocked states cannot be reset by it.
There is no automatic deletion of evidence or reset of attempts.

### Storage guard and recovery (laboratory only)

The private configuration accepts `storage` with:

- `filesystems`: exactly three entries named `cache`, `database`, `wal`. Each has
  `path`, expected `mountPoint`, `fsType` and `minFreeBytes`. Identity is either
  `uuid` (preferred for deployment) or the explicit pair `device` (major:minor)
  and `source` used in earlier fixtures. Paths must be absolute, canonical existing directories. Cache
  must equal the configured download directory. A missing mount is never created.
- `walMaxBytes`: positive reviewed ceiling for regular files directly inside the
  WAL directory; `archive_status` is allowed. Symlinks and unexpected directories
  are rejected. Capacity checks also protect the underlying filesystem.
- `intervalMs`: 100–5,000 milliseconds. Monitoring fails closed if its heartbeat
  is absent for ten seconds. Packet and commit boundaries have synchronous checks.

This policy is optional only to retain existing synthetic lab fixtures. It is not
configured for any real host. Before production enablement, verify host paths
against the PostgreSQL container mounts, actual WAL/tablespace placement and
permissions, and choose thresholds from measurements. Expected mount identity is
operator-provided. UUID mode resolves `/dev/disk/by-uuid/<uuid>` to a block device
and compares it with the actual mount device; another filesystem is not adopted.
Use the UUID spelling reported by the host. Legacy explicit-device mode remains
strict and may require review after renumbering.

The watchdog is cooperative, not an OS disk quota. A transaction or another
service may consume space between probes, and a rollback does not reclaim WAL
already generated. Size thresholds require enough safety margin; these synthetic
checks do not establish a safe production capacity. No shared data, logs, WAL or
other service files are deleted to recover space.

`recovery-plan <check-id>` requires `pause`, a healthy storage policy and migration
0006. It obtains coordinator/writer locks, validates the reader structure and
committed receipt chain, and returns a plan without updating rows. This is for a
blocked daily/manual *check* from `run-once` or `serve --replicate`, not a standalone
legacy `lab-cycle` without a check.

After reviewing the plan, `recover-storage <check-id> <review-key>` performs the
same validation and atomically records an audit receipt with the state change.
The key is an idempotency/review reference, not a password or token. Same-key replay
returns the receipt, even after the resumed check completed. A different check or
policy/scope cannot reuse the key. The controller remains paused until `resume`.

Only storage failures can be recovered here. Interrupted downloads become pending
with their original attempt count; confirmed packets and all retry counters remain
unchanged. Partial batches resume from their last committed sequence. No
checkpoint is forced and no profile is marked ready. Changed scope/structure,
inconsistent receipts, exhausted budgets, unauthorized responses, schema changes
and other failures require their separate reviewed procedures. If audit insertion
fails, all recovery state changes roll back together.

### Standalone volume-aware launcher

`bootstrap/launcher.mjs` uses only Node built-ins. Copy it, its private bootstrap
configuration, and the reviewed PM2 declaration to a dedicated system-disk
location. Node itself and PM2 logs must also be outside the data volume. No npm
packages are needed for this launcher, and it imports no updater modules until
the volume has been verified. `bootstrap/ecosystem.example.cjs` is a template,
not an installed process or a deployment command.

Private JSON config fields: `mountPoint`, `uuid`, `fsType`, `codeRoot`,
`databaseFile`, `runtimeConfig`; optional `pollMs` (default 60,000), `graceMs`
(default 40,000) and `maxStarts` (default 4). Supply its path through
`MB_UPDATER_BOOTSTRAP_CONFIG`. Config must be owned, regular, non-symlink and0600.
Database/runtime configs must remain private and outside the data volume.

The launcher calls `/usr/bin/findmnt` with a five-second timeout and16-KiB output
bound, checks exact mountpoint/UUID/type, resolves the fixed `dist/src/cli.js`
inside `codeRoot`, then verifies the mount again. It launches only
`serve --replicate` with the current Node interpreter. Missing/wrong volumes wait
without creating directories, importing code or flooding logs. The default wait
is one minute and is interruptible; repeated identical states are not logged.

The worker owns a separate process group. Volume loss or operator stop signals
that group, waits the grace period, then escalates only that group if necessary.
A worker parent exiting with descendants still alive is cleaned up before another
start. The launcher has a finite per-process start budget; it does not reset SQL
budgets. SQL locks/receipts remain the authority after a launcher or host crash.
A bootstrap restart resets only its in-memory spawn budget. After a deliberate
worker stop, durable SQL pause still requires the explicit resume procedure.

PM2 template uses fork/one instance, a60-second shutdown allowance, and stops
restarting on exit0 or78 (configuration failure). It does not run `pm2 save`,
create system services, install log rotation or run another cron. Actual PM2 and
reboot behavior still need the authorized deployment rehearsal.

References for the template options:
https://pm2.keymetrics.io/docs/usage/application-declaration/
https://pm2.keymetrics.io/docs/usage/restart-strategies/

Apply batches cannot use Hirmos's application database. Do not remove the active
replica guard to try this unfinished service in production.

## Packet signatures

Install migration `0007-packet-signatures.sql` after the earlier migrations.
The CLI always enables signature verification; it has no unsigned setting.
Unsigned library fixtures exist only for disposable laboratory databases. Existing
unsigned manifests fail closed when read in signed mode; they are not upgraded
based on their SHA256. Never use the fixture path for a live replica.

The trust anchor and provenance are in `keys/README.md`. `/usr/bin/gpgv` is required;
no keyserver or user keyring is used at runtime. Signature bodies are limited to
64 KiB, cryptographic verification to 20 seconds. The verifier accepts exactly one
valid binary signature from the pinned primary fingerprint, using SHA-256 or
stronger. Expired/revoked/invalid statuses are rejected. Trust-key rotation or
updated revocation material must be reviewed and deployed explicitly; the offline
keyring cannot learn a future upstream revocation by itself.

Missing/invalid signatures, unexpected keys and local verifier failures block.
Only allowed transient HTTP/transport failures use the existing four-attempt
budget. A signature 404 is not absence of data and never permits application.
No new package is applied based on its local hash alone through the CLI.

## Reviewed mirror scope

Migration `0008-mirror-scope.sql` stores a reviewed scope policy. The runtime CLI
requires it; it cannot silently capture current definitions as a new baseline.
The applicator verifies the explicit table scope, exact trigger set/state and
function fingerprints before maintenance and again before each packet commit.
Fingerprints use `pg_catalog` search_path so import-owner/writer defaults cannot
change their representation. Unexpected changes block application.

Prepare a private reviewed manifest separately, then explicitly install it in
the disposable lab after migrations:

```sh
../.runtime/python/bin/python -B python/install_mirror_scope_cli.py \
  --database-file /private/lab-database.secret \
  --manifest-file /private/reviewed-scope.json --apply
```

Installation verifies original definitions and empty excluded tables, then
disables only the named triggers in one transaction with its audit record.
It never disables triggers globally, changes internal constraints, drops data or
replaces a previously installed policy with a different manifest.

The profile excludes `artist_release`, `artist_release_group`, their partitions
and pending-update tables, `release_first_release_date`,
`recording_first_release_date` and `area_containment`. These optional projections
were not initially populated and are not part of the reader contract.
`recording_first_release_date` is also marked replicable in upstream SQL; it is
explicitly excluded from packets as well as local maintenance, not treated as an
empty authoritative source. Using any excluded projection later requires a
complete rebuild and a reviewed profile change.

Policy `mb-mirror-scope-v2` also explicitly excludes the optional CD-stub tables
`release_raw`, `track_raw` and `cdtoc_raw`, whose separate dataset was not imported.
Core `release`, `track` and `recording` remain included. Missing-row failures on
included tables still block and roll back the packet; they are never ignored.
The installer rejects a different pre-existing policy instead of updating it
silently. Scope changes need a reviewed recovery procedure.

## Restricted writer

Provision a dedicated LOGIN with connection limit 3, without superuser,
CREATEDB, CREATEROLE, REPLICATION, BYPASSRLS, memberships or object ownership.
While the updater is paused, install grants as the owner:

```sh
../.runtime/python/bin/python -B python/grant_writer_cli.py \
  --database-file /private/lab-owner.secret --role example_updater_writer --apply
```

The command requires a reviewed scope policy, both exclusion locks and a
disposable PG16 database. It does not create roles or modify public/default ACLs.
Effective table and column privileges are checked; unexpected grants abort the
transaction. Excluded schemas need USAGE for DBMirror `regclass` staging, but
their tables receive no SELECT or mutation privileges.

Catalog tables allow row mutations, not TRUNCATE or DDL. Staging alone can be
truncated. Prior packet/recovery receipts and the scope policy cannot be changed
by the writer. The profile allows UPDATE only of readiness, sequence and generation;
its definition fingerprints remain owner-controlled.

A second signed real packet was applied with these permissions on the full-copy
lab. Child death before commit rolled back data/checkpoint; death after commit
retained its receipt and resumed publication without applying the packet twice.
The real reader rejected both intermediate states. Three writer connections and
cancellation of an owned test query were verified without administrative rights.
The injected failures are private rehearsal scripts, not runtime settings.

## Estado de los ensayos y límites

Se han aplicado y publicado varios paquetes firmados sobre una copia completa
PG16. También se probaron recuperación ante muerte del hijo, presupuesto completo
de conexiones, lectores concurrentes y operaciones de caché sobre el volumen real.
La evidencia operativa y las mediciones por host se conservan fuera del repositorio.

Quedan la configuración y activación productivas, el ensayo bajo PM2 y la
compatibilidad del consumidor con redirecciones de MBID. Los ejemplos de esta
guía siguen siendo de laboratorio. No certifican capacidad de producción ni
recuperación frente a todos los fallos de hardware.
