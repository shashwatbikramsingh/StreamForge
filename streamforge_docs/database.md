# Database Schema & Migration Management

**Target Engine:** PostgreSQL 16 (`postgres:16-alpine`)  
**Migration Tooling:** Alembic (`alembic/` + `python -m streamforge.storage.migrations`)  
**Bootstrap Reference:** [docker/init-db.sql](../docker/init-db.sql) & [docker/provision-roles.sql](../docker/provision-roles.sql)

---

## 1. Canonical Schema Overview

StreamForge persists streaming ride telemetry and durability metadata across four canonical tables in schema `public`:

| Table | Purpose | Primary Key | Key Constraints & Guarantees |
| --- | --- | --- | --- |
| `processed_events` | Immutable, idempotency-checked event log | `id` (`BIGINT GENERATED ALWAYS AS IDENTITY`) | `event_id` unique (`VARCHAR(128)`, length 5–128); dot-notation `event_type`; `produced_at >= occurred_at`; atomic nullable-all/non-null-all Kafka coordinates (`source_topic`, `source_partition`, `source_offset`) |
| `rides` | Current-state projection per ride lifecycle | `ride_id` (`VARCHAR(64)`, length 3–64) | Enforces monotonic `status_rank` (`1..4`) consistency against `status` (`ride.requested` .. `ride.cancelled`); positive fares (`NUMERIC(12,2)`); `currency = 'INR'`; `pickup_city <> dropoff_city` |
| `dead_letter_events` | Poison-pill / invalid / exhausted-retry quarantine | `id` (`BIGINT GENERATED ALWAYS AS IDENTITY`) | Validated `failure_category`; `failure_reason` length 1–2000; `payload` bounded to `524288` bytes (512 KiB); `attempt_count >= 1` |
| `pipeline_counters` | Durable operational metrics (`duplicates_ignored`, `transient_retries`) | `metric_key` (`TEXT`) | Non-negative `metric_value >= 0`; baseline seed via `ON CONFLICT DO NOTHING` |

### Canonical Indexes

- **`processed_events` (baseline + M6.2 forward index):**
  - `processed_events_pkey` (`id`)
  - `processed_events_event_id_key` (`event_id`, unique)
  - `idx_processed_events_ride_id` (`ride_id`)
  - `idx_processed_events_occurred_at` (`occurred_at`)
  - `idx_processed_events_type_time` (`event_type, occurred_at`)
  - `idx_processed_events_ingested_at` (`ingested_at`) — added in Alembic revision `0002_ingested_at_idx` to eliminate sequential scans on `AnalyticsService.get_metrics_overview(time_basis='ingested_at')`.
- **`rides`:** `rides_pkey` (`ride_id`), `idx_rides_status` (`status`), `idx_rides_requested_at` (`requested_at`), `idx_rides_pickup_dropoff` (`pickup_city, dropoff_city`).
- **`dead_letter_events`:** `dead_letter_events_pkey` (`id`), `idx_dlq_failed_at` (`failed_at`), `idx_dlq_failure_category` (`failure_category`), `idx_dlq_event_id` (`event_id`), `idx_dlq_ride_id` (`ride_id`), `idx_dlq_source_coordinates` (`source_topic, source_partition, source_offset`).
- **`pipeline_counters`:** `pipeline_counters_pkey` (`metric_key`).

---

## 2. Role Separation & Least Privilege

Runtime services never connect as PostgreSQL superuser `postgres`:

- **`streamforge_writer`** (used by Kafka consumer `PostgresRepository`): `SELECT, INSERT, UPDATE` on canonical tables and `USAGE, SELECT` on identity sequences (`NOSUPERUSER NOCREATEROLE NOCREATEDB`).
- **`streamforge_reader`** (used by FastAPI `AnalyticsService`): `SELECT`-only access (`NOSUPERUSER NOCREATEROLE NOCREATEDB`).
- **`streamforge_backup_reader`** & **`streamforge_backup`** (manual opt-in backup roles provisioned via [`docker/provision-backup-role.sql`](../docker/provision-backup-role.sql), never auto-provisioned by startup or CI):
  - `streamforge_backup_reader` (`NOLOGIN`): `USAGE` on schema `public`, `SELECT` on all tables and sequences in `public`, and `ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT`.
  - `streamforge_backup` (`LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`): `CONNECT` scoped to the target `streamforge` database only, granted `streamforge_backup_reader` with PostgreSQL 16 explicit membership options `WITH INHERIT TRUE, SET FALSE` (providing database-scoped read coverage without cluster-wide `pg_read_all_data` or `SET ROLE` escalation).
- **`postgres`** (superuser / schema owner): reserved strictly for initial bootstrap (`docker/init-db.sql`, `docker/provision-roles.sql`), opt-in backup role provisioning, Alembic schema migrations, and database administration. Routine automated backups (`scheduled-run`) strictly forbid `--allow-superuser`.

---

## 3. Alembic Schema Versioning & Operational Policy

Schema evolution is governed by **Alembic** (`alembic.ini`, `alembic/env.py`, `alembic/versions/`) and exposed via the explicit management CLI [`src/streamforge/storage/migrations.py`](../src/streamforge/storage/migrations.py).

### Core Safety Rules

1. **No implicit startup migrations:** Neither FastAPI (`streamforge.api`) nor the Kafka consumer (`streamforge.consumer`) applies DDL migrations on process startup. Schema changes are explicit operator/deployment steps.
2. **Programmatic DSN loading & explicit `public` schema:** `alembic/env.py` never stores credentials in `alembic.ini` (`get_settings().sqlalchemy_postgres_dsn`), pins `version_table_schema="public"`, and all DDL/DML migrations qualify objects explicitly with `public.` without `IF NOT EXISTS` on `0001_baseline` tables/indexes or `0002` `CREATE INDEX CONCURRENTLY`, so behavior is invariant to PostgreSQL `search_path` and name collisions (such as a materialized view index) fail visibly and roll back cleanly.
3. **Guarded baseline adoption (`0001_baseline`):**
   - For **fresh empty databases**, run `python -m streamforge.storage.migrations upgrade --target head` directly to create the canonical baseline (`0001_baseline`) and forward migrations (`0002_ingested_at_idx`).
   - For **pre-existing databases initialized by `docker/init-db.sql`** without `alembic_version`, `upgrade` refuses to execute `0001_baseline` DDL until the operator verifies full schema equivalence and adopts the baseline:
     1. `python -m streamforge.storage.migrations verify-baseline` — confirms all 4 tables, column types/lengths/precision/nullability/defaults/identity, PK/UNIQUE/CHECK/FK constraints, full canonical index definitions (and zero extra unexpected indexes), identity sequences, `streamforge_reader`/`streamforge_writer` non-superuser attributes, empty `pg_auth_members` role memberships, all 7 PostgreSQL table privileges (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`, `TRIGGER`), individual `USAGE`/`SELECT`/`UPDATE` sequence privileges, absence of unauthorized `WITH GRANT OPTION` across schemas/tables/sequences, and absence of unauthorized column-level ACLs (`pg_attribute.attacl` and `has_column_privilege`) match `docker/init-db.sql`.
     2. `python -m streamforge.storage.migrations adopt-baseline` — stamps `0001_baseline` (refuses to run on empty, drifted, extra-indexed, or already-versioned databases).
     3. `python -m streamforge.storage.migrations upgrade --target head` — applies forward migrations (`0002_ingested_at_idx`).
4. **Irreversible baseline:** `0001_baseline` is permanently irreversible across both `python -m streamforge.storage.migrations downgrade` and direct `alembic downgrade` execution (`alembic/env.py` aborts before step 1, and `0001_baseline.downgrade()` raises unconditionally).

### CLI Reference

```bash
# Inspect migration revision history defined in alembic/versions/
python -m streamforge.storage.migrations history

# Inspect active revision(s) in the target database
python -m streamforge.storage.migrations current

# Verify complete canonical baseline equivalence before stamping an init-db.sql database
python -m streamforge.storage.migrations verify-baseline

# Stamp an unstamped canonical database at 0001_baseline
python -m streamforge.storage.migrations adopt-baseline

# Apply pending migrations up to head
python -m streamforge.storage.migrations upgrade --target head

# Revert only forward non-baseline revisions cleanly (0001_baseline cannot be reverted)
python -m streamforge.storage.migrations downgrade --target 0001_baseline
```

### Zero-Downtime Index Note (`0002_ingested_at_idx`)

`0002_ingested_at_idx` executes inside Alembic's `op.get_context().autocommit_block()` so PostgreSQL runs:

```sql
CREATE INDEX CONCURRENTLY idx_processed_events_ingested_at
ON public.processed_events (ingested_at);
```

without acquiring write-blocking `SHARE` locks on live `public.processed_events` traffic, and without `IF NOT EXISTS` so any name collision after pre-flight validation fails loudly. Likewise, `downgrade()` executes `DROP INDEX CONCURRENTLY IF EXISTS public.idx_processed_events_ingested_at;` inside `autocommit_block()`.

> During both `upgrade()` and `downgrade()` in online mode **and** in emitted offline `--sql` scripts (via a standalone PostgreSQL `DO $sf_guard$` validation block executed before entering `autocommit_block()`), `0002_ingested_at_idx` verifies the complete definition of any existing `public.idx_processed_events_ingested_at` (`relkind='i'`, `processed_events`, `btree`, non-unique, non-primary, non-partial, non-expression, `indoptions=[0]`, `columns=['ingested_at']`, `opclasses=['timestamptz_ops']`, empty collations, canonical `pg_get_indexdef()`). Unrelated, partial, or altered objects abort immediately rather than being dropped. Online upgrades automatically drop and rebuild an invalid index matching that exact definition, while offline upgrade scripts fail safely with an explicit `DROP INDEX CONCURRENTLY` instruction.

---

## 4. Revision Log

| Revision | Down Revision | Summary |
| --- | --- | --- |
| `0001_baseline` | `None` | Exact canonical schema baseline (`processed_events`, `rides`, `dead_letter_events`, `pipeline_counters`, 16 baseline indexes, initial counters seed) matching `docker/init-db.sql` |
| `0002_ingested_at_idx` | `0001_baseline` | Adds `idx_processed_events_ingested_at` on `processed_events(ingested_at)` for `AnalyticsService` ingestion-time window queries |

---

## 5. Encrypted Logical Backups & Scheduling (`M6.3`)

StreamForge provides encrypted, authenticated PostgreSQL 16 logical backups via [`src/streamforge/storage/backups.py`](../src/streamforge/storage/backups.py) (wrapped by [`scripts/db_backup.py`](../scripts/db_backup.py)) and packaged in the hardened non-root `backup` Docker image stage (`UID 10001`, `postgresql-client-16` `16.16`, `cryptography`).

### 5.1 Logical Capture & Scope Boundaries

Each backup generation creates two artifacts streamed directly from subprocess `stdout` without ever writing unencrypted dump files to disk:

1. **Database Logical Archive (`<backup_id>.dump.enc`):** `pg_dump --format=custom --compress=<0..9> --no-password --verbose` against the target `streamforge` database, preserving schema DDL, data, ownership, and ACL metadata.
2. **Cluster Global Metadata (`<backup_id>.globals.sql.enc`):** `pg_dumpall --globals-only --no-role-passwords --no-password` capturing roles, memberships, and tablespaces without password hashes (`STREAMFORGE_BACKUP_MAINTENANCE_DB` defaults to `postgres` or the target database). Decrypted/streamed globals are verified structurally to confirm absence of `PASSWORD`, `SCRAM-SHA-256$`, `md5...`, and unauthorized psql meta-commands (while accepting PostgreSQL 16.10+ `\restrict`/`\unrestrict` tokens).
3. **Fail-Closed Privilege & Safety Pre-Flight:** Refuses execution if the backup role is a superuser (`require_non_superuser=True`), lacks database-scoped `SELECT`, if Row-Level Security (`relrowsecurity`) is enabled on `public` tables without bypass capability, or if ungranted PostgreSQL large objects exist. Credentials are delivered to `pg_dump`/`pg_dumpall` strictly via an ephemeral `0600` `PGPASSFILE` that is deleted immediately after streaming.

### 5.2 Encryption, Checksums & Authenticated Manifests (`backup_crypto.py`)

- **Container Format (`SFBKPENC` v1):** Bounded-memory streaming `AES-256-GCM` encryption (default chunk size `4 MiB`, configurable `1 KiB`–`64 MiB`). Every artifact uses a fresh 256-bit `file_salt` and per-artifact subkey derived via `HKDF-SHA256`, combined with a fresh 64-bit random `nonce_prefix` and monotonic 32-bit `chunk_index` bound into per-chunk `AAD` (`chunk_count <= 0xFFFFFFFF`).
- **Ciphertext & Plaintext Integrity:** Each encrypted artifact produces a `.sha256` sidecar checked against `manifest.json`, and `manifest.json` records `plaintext_size_bytes`, `plaintext_sha256`, `ciphertext_size_bytes`, `ciphertext_sha256`, `chunk_count`, and `encryption.key_id`, authenticated via an `HKDF-SHA256`-derived `HMAC-SHA256` signature (`schema_version = 1`).
- **Keyring Isolation & Rotation:** Keyrings are stored strictly outside the Git repository, `PGDATA`, and backup destination root (enforcing `0600`/`0400` on POSIX and rejecting symlinks pointing inside forbidden paths). Rotating keys adds a new key ID as `current_key_id` while retaining previous key IDs so historical generations remain verifiable and decryptable.

### 5.3 Storage Isolation, Advisory Locking, Retention & Verification

- **Filesystem Isolation:** `validate_backup_destination()` and `validate_status_file_path()` reject symlinks, Git repository paths, `streamforge_postgres_data`, and `PGDATA`. `backup_status.json` and operational logs must live outside the backup artifact directory so retention and verification treat backup directories strictly.
- **Cross-Platform Locking (`backup_retention.py`):** Non-blocking advisory locks on `<backup_dir>/.lock` (`fcntl.flock` on POSIX; `kernel32.LockFileEx` on Windows) serialize exclusive `backup` / `prune` / `scheduled-run` runs while allowing concurrent read-only `verify` (`LOCK_SH`) operations and failing closed if `.lock` is absent alongside existing generations or `.deleting/`/`.staging/` directories.
- **Retention & Safe Quarantine (`prune`):** Counts only generations that pass full `verify_generation_crypto()` authentication, unconditionally protects the newest valid generation (`retain_count >= 1`), preserves tampered/missing-key/incomplete directories for investigation, and moves expired verified generations to `.deleting/` for bottom-up removal with idempotent crash recovery. `--dry-run` performs zero filesystem mutations.
- **Independent Verification (`verify`):** Streaming-decrypts each target generation without writing plaintext to disk, verifies HMAC manifest, `.sha256` sidecars, AEAD chunk integrity, streams `database.dump.enc` directly into `pg_restore --list` checking canonical StreamForge tables (`processed_events`, `rides`, `dead_letter_events`, `pipeline_counters`) and identity sequences (`processed_events_id_seq`, `dead_letter_events_id_seq`), and structurally validates `globals.sql.enc`. Reports `cryptographically_verified`, `archive_readable`, `globals_structurally_valid`, and `restore_status: "restore_not_tested"` (`restore_tested: false`).

### 5.4 One-Shot Scheduling & Secret Isolation (`backup_scheduler.py`)

- **Windows Task Scheduler & Linux systemd:** Uses strictly one-shot scheduled runs (`scheduled_backup.ps1` via Task Scheduler XML with explicit `<UserId>`, `InteractiveToken`/`Password`/`S4U` logon modes, dynamic future UTC `<StartBoundary>`, `StartWhenAvailable=true`, `IgnoreNew`, explicit `<WorkingDirectory>` + absolute `-File`, `Enabled=false` by default; and Linux `deploy/systemd/streamforge-backup.service` (`Type=oneshot`) + `deploy/systemd/streamforge-backup.timer` (`UTC` `OnCalendar`, `Persistent=true`)).
- **Container Secret Isolation:** Non-secret host/DB settings reside in `backup.env`; the database password is passed solely via a separate read-only file mount (`-e STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password`, `-v ...:/run/secrets/backup_db_password:ro`) so container inspection (`docker inspect Config.Env`) exposes no credentials; keyring material is mounted `0400`/`0600` `:ro` on Linux systemd and streamed over `stdin` into ephemeral `0600` `/tmp/sf_keyring.json` on Windows Docker Desktop; containers execute with `--user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true`.

### 5.5 Operational CLI Reference (`python -m streamforge.storage.backups`)

| Subcommand | Purpose & Key Flags |
| --- | --- |
| `preflight` | Inspect PG 16 client versions, least-privilege role attributes, RLS, and large objects. |
| `backup` | Run staged encrypted `pg_dump` + `pg_dumpall` backup (`--compression`, `--retain-count`, `--prune-dry-run`). |
| `verify` | Read-only independent verification (`--backup-id <id>` or `--all`, `--output {json,text}`). |
| `prune` | Retention pruning (`--retain-count N`, optional `--dry-run`, `--output {json,text}`). |
| `scheduled-run` | 10-step one-shot backup -> independent verify -> conditional prune -> isolated `backup_status.json` (`--job-id`, `--trigger-source`, `--status-file`, `--log-file`, `--retain-count`, `--timeout-seconds`, `--min-free-bytes`, `--output {json,text}`; forbids `--allow-superuser`). |
| `render-schedule` | Render & validate Task Scheduler XML / systemd units without enabling (`--target {windows,systemd,all}`, `--out-dir`, `--cadence`, `--utc-hour`, `--utc-minute`, `--windows-user-id`, `--windows-logon-type`, `--start-boundary-utc`, `--working-dir`, `--env-file`, `--db-password-file`, `--enabled`). |

### 5.6 Proposed RPO/RTO Targets vs Verified Capabilities & Limitations

- **Proposed Targets (Pending M6.4 Measurement):** Daily scheduled backup cadence (`02:00:00 UTC`) corresponds to a **proposed RPO <= 24 hours** for full logical snapshots; restoration RTO is **unmeasured** until **M6.4** and depends on dataset size plus manual rebuild/role restoration time.
- **Explicit M6.3 Boundaries:**
  - M6.3 creates and cryptographically/structurally verifies backups; **`pg_restore --list` confirms archive readability and TOC presence only, NOT database restoreability** (`restore_tested` is always `false`).
  - Full database restore workflows and measured RTO belong to **M6.4**; WAL archiving and Point-in-Time Recovery (PITR) belong to **M6.5**.
  - Historical key IDs must be retained in the keyring to verify or restore historical backups; losing all copies of a key makes backups encrypted under that key permanently inaccessible.
  - Global object dumps intentionally omit role passwords (`--no-role-passwords`); operators must re-provision or restore role credentials out-of-band during cluster recovery.
  - On Linux hosts running container-based scheduled backups, invoking `/usr/bin/docker` requires access to `/var/run/docker.sock` (which is host root-equivalent even though the backup container itself runs as UID `10001`).
  - Scheduler templates are validated structurally (including `systemd-analyze verify` and PowerShell `Container`-mode execution), but host Task Scheduler and `systemd` timers remain **disabled/unregistered** until explicitly enabled by an operator.

Full operational guides live in [`docs/operations/backups/`](../docs/operations/backups/README.md) and the complete Day 15 record lives in [`DAY_15_M6_3.md`](../DAY_15_M6_3.md).

---

## 6. External References

- PostgreSQL 16 Documentation: https://www.postgresql.org/docs/16/
- Alembic Documentation: https://alembic.sqlalchemy.org/en/latest/
- Day 14 PostgreSQL Lifecycle Audit: [DAY_14_AUDIT.md](../DAY_14_AUDIT.md)
- Day 15 Backup Implementation Record: [DAY_15_M6_3.md](../DAY_15_M6_3.md)
- Backup Operator Runbooks: [docs/operations/backups/README.md](../docs/operations/backups/README.md)
