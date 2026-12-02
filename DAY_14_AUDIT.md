# StreamForge — Day 14 (M6.1): Database Architecture & Recovery Audit

**Status:** Read-Only Audit Complete (No source code, runtime config, volumes, or databases modified)  
**Baseline Commit:** `6846e3b2f63a8f106796e02648313620d002a3c9` (`6846e3b`, Day 13 M5 Released — 5/5 Hosted CI Green)  
**Database Engine Audited:** PostgreSQL `16.16` (`postgres:16-alpine`)  
**Current Live Data Footprint:** `95 MB` (`processed_events`: ~6,039 rows / `68 MB`; `rides`: ~50,029 rows / `15 MB`; `dead_letter_events`: ~177 rows / `3840 kB`; `pipeline_counters`: 3 rows / `64 kB`)

---

## 1. Current Architecture and Data Flow

```mermaid
flowchart LR
    PRODUCER["streamforge-producer\n(Python 3.13)"] -->|RideEvent JSON + headers| KAFKA["Kafka KRaft\nstreamforge.rides.v1"]
    KAFKA -->|Manual offset commit\npost-DB commit| CONSUMER["streamforge-consumer\nPostgresRepository\n(streamforge_writer)"]
    CONSUMER -->|Atomic TX:\nprocessed_events + rides\n+ compensating DLQ| PG[("PostgreSQL 16.16\nstreamforge_postgres_data")]
    API["streamforge-api\nPostgresRepository\n(streamforge_reader,\nread_only=True TX)"] -->|SELECT-only queries| PG
    INIT["docker/init-db.sql\n(Empty volume only)"] -.->|Initial bootstrap| PG
    ROLES["db-init-roles\ndocker/provision-roles.sql"] -->|Idempotent ACLs| PG
```

### Runtime Flow & Durability Guarantees
1. **Write Path (`consumer` -> `PostgresRepository`)**:
   - Connects as least-privilege role `streamforge_writer` using `psycopg_pool.ConnectionPool` (`min_size=2`, `max_size=10`, `dict_row`).
   - Single-event (`persist_event_and_projection`) and micro-batch (`persist_events_batch`) paths wrap ingestion in one PostgreSQL transaction (`synchronous_commit = on`).
   - Deduplication uses `INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING RETURNING ...` inside the transaction.
   - Monotonic ride projections enforce `status_rank` progression (`1..4`) and detect terminal state conflicts (`COMPLETED` vs `CANCELLED`). On batch terminal conflict, executes a compensating `DELETE FROM processed_events WHERE event_id = %s RETURNING event_id` and records `dead_letter_events` in the same outer transaction before committing Kafka offsets.
   - Transient DB failures (`40P01`, `40001`, `57P01-57P03`, `08001/08003/08004/08006`, `PoolTimeout`) are retried via `DatabaseRetryPolicy` (`RetryConfig(max_retries=3, initial_backoff=0.2, backoff_multiplier=2.0, max_backoff=2.0, jitter=True)`), while ambiguous errors (`40003`, `08007`) and permanent errors (`22*`, `23*`, `28*`, `42*`) fail fast without committing Kafka offsets.
2. **Read Path (`api` -> `AnalyticsService`)**:
   - Connects as `streamforge_reader` (`SELECT` only) and wraps queries in `PostgresRepository.read_only_connection()`, which sets `conn.read_only = True` on checkout and rolls back cleanly on exit.

---

## 2. Existing Implementation Inventory

| Area | Artifact / Implementation | Current State Observed |
| :--- | :--- | :--- |
| **Container & Storage (Dev)** | [docker-compose.yml](file:///e:/project/Streamforge/docker-compose.yml) | `postgres:16-alpine`, port `5432:5432` exposed, named volume `postgres_data` -> `/var/lib/postgresql/data`, healthcheck `pg_isready` (`5s` interval) |
| **Container & Storage (Prod)** | [docker-compose.prod.yml](file:///e:/project/Streamforge/docker-compose.prod.yml) | `ports: !reset []` (zero host ports), `streamforge_internal` (`internal: true`), `mem_limit: 1024m`, `cpus: 1.0`, explicit `${POSTGRES_*}` required vars |
| **Canonical DDL Bootstrap** | [docker/init-db.sql](file:///e:/project/Streamforge/docker/init-db.sql) | Mounted `:ro` to `/docker-entrypoint-initdb.d/init-db.sql`; runs **only on empty data directory**. Defines 4 tables (`processed_events`, `rides`, `dead_letter_events`, `pipeline_counters`), 16 indexes (PK/unique + query indexes), role grants, and `ALTER DEFAULT PRIVILEGES` |
| **Legacy DDL Reference** | `docker/init-db.sql.backup` | Outdated v0 schema (`UUID` IDs, `RIDE_REQUESTED`, `topic`/`partition_id`/`offset_value`), retained in `docker/` |
| **Role Provisioning** | [docker/provision-roles.sql](file:///e:/project/Streamforge/docker/provision-roles.sql), [roles.py](file:///e:/project/Streamforge/src/streamforge/storage/roles.py) | One-shot `db-init-roles` service provisions non-superuser `streamforge_writer` and `streamforge_reader` on fresh and existing volumes |
| **Pooling & Retry Layer** | [postgres_repository.py](file:///e:/project/Streamforge/src/streamforge/storage/postgres_repository.py), [retry.py](file:///e:/project/Streamforge/src/streamforge/storage/retry.py) | `psycopg_pool.ConnectionPool`, `read_only_connection()`, `ping()`, `get_pool_stats()`, `DatabaseRetryPolicy` |
| **Config & Validation** | [settings.py](file:///e:/project/Streamforge/src/streamforge/config/settings.py) | Supports `DATABASE_URL` + `_FILE` secrets; rejects `postgres` superuser and `<12`-char passwords in `production`; sets `postgres_sslmode="prefer"`, `postgres_statement_timeout_ms=10000` |
| **Runtime WAL / Archiving** | Live `postgres:16.16` | `wal_level = replica`, `archive_mode = off`, `archive_command = (disabled)`, `max_wal_senders = 10`, `wal_keep_size = 0`, `synchronous_commit = on`, current LSN `0/263A13F8` |
| **Existing DB Tests** | `tests/unit/storage/test_postgres_*.py`, `tests/integration/storage/test_postgres_live.py`, `tests/integration/pipeline/test_kafka_postgres_*.py`, `tests/integration/security/test_security_live_infra.py` | Strong coverage of idempotency, retry backoff, DLQ quarantine, read-only enforcement, least-privilege roles, and DB stop/start recovery |
| **CI DB Pipeline** | [.github/workflows/ci.yml](file:///e:/project/Streamforge/.github/workflows/ci.yml) | Runs `postgres` + `db-init-roles` + live integration suite on clean ephemeral volumes with JUnit `skipped == 0` enforcement |

---

## 3. Missing Database Reliability Features

1. **No Schema Migration Tooling (Zero Alembic)**:
   - [streamforge_docs/database.md](file:///e:/project/Streamforge/streamforge_docs/database.md) specifies *"Schema changes: Alembic migrations only"*, yet `alembic` and `sqlalchemy` are absent from [pyproject.toml](file:///e:/project/Streamforge/pyproject.toml) and `.venv`, and no `alembic.ini` or `alembic/` directory exists.
   - Schema changes added to `docker/init-db.sql` do not execute against existing non-empty `postgres_data` volumes.
2. **Documentation vs. Live Schema Drift**:
   - `streamforge_docs/database.md` lists `UUID` primary/event keys, `RIDE_REQUESTED` uppercase status, `fare_amount NOT NULL`, `64 KiB` DLQ limit, and `idx_processed_events_ingested_at` (also `idx_processed_events_occurred_at DESC`), whereas `docker/init-db.sql` uses `VARCHAR(128)`/`VARCHAR(64)`, `'ride.requested'`, `estimated_fare`/`final_fare`, `512 KiB` DLQ cap, and has **no index on `processed_events(ingested_at)`** despite `AnalyticsService.get_metrics_overview(time_basis='ingested_at')` querying `ingested_at`.
3. **No Logical Backup or Retention Tooling**:
   - Zero `pg_dump` / `pg_dumpall` scripts, zero scheduled backup execution, zero SHA-256 manifest verification, zero retention pruning, and zero off-host backup replication.
4. **No Restore Automation or Restore Verification Drills**:
   - Zero scripts to restore dumps into a clean/isolated target database and assert row counts, constraints, role ACLs, and read API functionality.
5. **WAL Archiving & PITR Disabled**:
   - Live `archive_mode` is `off` and `archive_command` is `(disabled)`. No `pg_basebackup` physical base backups or archived WAL segments exist, making point-in-time recovery (e.g., recovering before accidental `DROP`/`DELETE`) impossible today.
6. **Repository Config Gaps Observed**:
   - `Settings.postgres_statement_timeout_ms` (`10000`) and `Settings.postgres_sslmode` (`"prefer"`) exist in `Settings`, yet `PostgresRepository.__init__()` only passes `self._dsn` (built without `?sslmode=...` or `options='-c statement_timeout=...'`) to `ConnectionPool` unless supplied via `DATABASE_URL`.
   - `pipeline_counters` currently contains test artifact `ro_test_counter = 17` from integration tests (`test_analytics_api_foundation.py` / `test_api_security_hardening.py`).

---

## 4. Migration Strategy Recommendations (M6.2)

1. **Adopt Alembic with Explicit psycopg v3 URL**:
   - Add `alembic>=1.14,<2.0` (and `sqlalchemy>=2.0,<3.0` core dependency only for Alembic metadata/engine runtime) cleanly in [pyproject.toml](file:///e:/project/Streamforge/pyproject.toml), configured with `postgresql+psycopg://...` so it reuses existing `psycopg` 3.3.9 without extra DB drivers.
2. **Non-Destructive Baseline Adoption (`0001_baseline_canonical_schema`)**:
   - Create an initial Alembic baseline revision matching the exact canonical tables, constraints, and indexes already deployed by `docker/init-db.sql`.
   - Include a safe **baseline adoption helper/command**:
     - Inspect `pg_tables` (`processed_events`, `rides`, `dead_letter_events`, `pipeline_counters`) and `alembic_version`.
     - If the canonical tables **already exist** and `alembic_version` does not exist, execute `alembic stamp head` (recording the baseline without recreating or dropping existing tables!).
     - If the database is completely empty, execute `alembic upgrade head` directly.
3. **Additive Post-Baseline Migration Verification**:
   - Create a non-destructive additive revision (`0002_add_processed_events_ingested_at_index`) using `CREATE INDEX IF NOT EXISTS idx_processed_events_ingested_at ON processed_events (ingested_at)` to close the real query-index gap without mutating existing rows, and prove forward/backward (`upgrade head` / `downgrade -1`) behavior cleanly.
4. **Role Boundary Enforcement**:
   - Migrations execute strictly under the database owner/admin role (or dedicated migration runner), never `streamforge_reader` or `streamforge_writer`. `ALTER DEFAULT PRIVILEGES` provisioned in M4 already guarantees future migration-created tables grant `SELECT` to `streamforge_reader` and `SELECT, INSERT, UPDATE` to `streamforge_writer`.

---

## 5. Backup and Restoration Architecture (M6.3 & M6.4)

1. **Logical Backups (`pg_dump` Custom Format `-Fc`)**:
   - Cross-version portable compressed custom dumps (`pg_dump -Fc -Z 6 --no-owner --no-privileges` for `streamforge` data/schema + `pg_dumpall --globals-only` for role metadata verification), paired with atomic `.sha256` checksum files and JSON metadata manifests (timestamp, database size, LSN, row counts, SHA-256, tool version).
   - Output written to a dedicated backup volume/directory (e.g. `./backups/logical/` gitignored, or named volume in Compose), never inside `/var/lib/postgresql/data`.
2. **Retention & Off-Machine Protection**:
   - Configurable retention policy (e.g., retain last `N` daily backups / max age days) pruning only verified older generations when newer verified backups exist.
   - Off-machine sync hook / pluggable target directory or object-store export interface (supporting local staging mirror / S3-compatible sync when credentials are configured, explicitly verified offline/locally via filesystem mirror target).
3. **Automated Non-Destructive Restore Drill**:
   - Restore script creates/uses a **clean temporary verification database or isolated Postgres container** (NEVER dropping or overwriting the live `streamforge` production DB by default unless an explicit `--force-target` confirmation guard is intentionally invoked on an offline recovery drill!).
   - Verifies SHA-256 before `pg_restore`, restores schema + data, applies `provision-roles.sql`, and asserts:
     - Exact table existence + row count parity (`processed_events`, `rides`, `dead_letter_events`, `pipeline_counters`)
     - Constraint & index parity (`pg_indexes`)
     - Functional read verification via `AnalyticsService` / `PostgresRepository` queries.

---

## 6. WAL Archiving & PITR Architecture Recommendations (M6.5)

PostgreSQL 16.16 already runs `wal_level = replica`, which satisfies physical base backup (`pg_basebackup`) and continuous WAL archiving requirements (`https://www.postgresql.org/docs/16/backup.html`).

1. **Continuous Archiving Enablement**:
   - Mount dedicated WAL archive directory/volume (`/var/lib/postgresql/wal_archive`) into `postgres`.
   - Enable PostgreSQL server parameters:
     - `wal_level = replica`
     - `archive_mode = on`
     - `archive_command = 'test ! -f /var/lib/postgresql/wal_archive/%f && cp %p /var/lib/postgresql/wal_archive/%f'` (atomic check avoids overwriting an archived segment on retry)
     - `archive_timeout = 60s` (bounds maximum data-loss window for low-traffic periods!)
     - `max_wal_senders = 10` (already `10`)
   - Ensure WAL archive folder ownership (`postgres` UID `70` on Alpine / `999` on Debian) is initialized cleanly, and note changing `archive_mode` from `off` to `on` requires a controlled Postgres container restart.
2. **Physical Base Backups (`pg_basebackup`)**:
   - Take consistent filesystem-level base backups (`pg_basebackup -D ... -Ft -z -X fetch -c fast` or `-X none` with archived WALs) + metadata manifest recording `backup_label` / start & stop LSNs and timestamps.
3. **Isolated PITR Recovery Drill (`recovery.signal`)**:
   - Restore a base backup into an **isolated recovery container/PGDATA directory** (never touching the live primary volume).
   - Inject `recovery_target_time = '<pre-incident UTC timestamp>'` (or `recovery_target_lsn`), `recovery_target_action = 'promote'`, `restore_command = 'cp /var/lib/postgresql/wal_archive/%f %p'`, plus empty `recovery.signal`.
   - Verify via live drill: seed baseline rows -> base backup -> insert additional rows + force WAL switch (`pg_switch_wal()`) -> record timestamp `T_safe` -> inject simulated accidental `DELETE`/`DROP` -> run PITR to `T_safe` on isolated recovery container -> verify pre-incident data intact and post-incident accidental deletion absent!

---

## 7. Proposed RPO and RTO Targets *(Proposals Only Until Measured)*

> [!NOTE]
> The figures below are **engineering proposals** derived from StreamForge's current `95 MB` dataset size, local Compose I/O, and PostgreSQL WAL settings. Actual achieved **RPO** and **RTO** remain unmeasured until M6.3–M6.6 backup, restore, and PITR drills are executed and timed.

| Recovery Scenario | Proposed RPO Target | Proposed RTO Target | Mechanism |
| :--- | :--- | :--- | :--- |
| **Logical Nightly / Hourly Recovery** | `<= 24h` (daily) / `<= 1h` (hourly cron) | `< 5 min` (for `< 1 GB` DB) | Scheduled `pg_dump -Fc` + SHA-256 verification + `pg_restore` |
| **Point-in-Time Recovery (PITR via WAL)** | **`<= 60 seconds`** (`archive_timeout=60s`, plus Kafka replay from committed offsets) | `< 10 min` | `pg_basebackup` + continuous `wal_archive` + `recovery_target_time` |
| **Container / Transient DB Restart** | `0` (zero committed data loss) | `< 30 seconds` | Durable `postgres_data` volume + `DatabaseRetryPolicy` + Kafka at-least-once replay |

*(Important synergy: Because Kafka retains unconsumed/replayed events when `streamforge-consumer` halts cleanly on DB outage, any gap smaller than the PostgreSQL `RPO` during broker outage/DB loss can also be bounded further only up to Kafka retention once offsets are reset—though DB PITR restores state independently of Kafka retention.)*

---

## 8. Security Risks & Destructive-Operation Risks

| Risk | Severity | Detail & Mitigation Plan |
| :--- | :--- | :--- |
| **Public PostgreSQL port `5432` in Dev Compose** | Medium | `0.0.0.0:5432` bound in [docker-compose.yml](file:///e:/project/Streamforge/docker-compose.yml) (already `ports: !reset []` in [docker-compose.prod.yml](file:///e:/project/Streamforge/docker-compose.prod.yml)). Document/keep strictly non-prod; never reuse prod credentials locally. |
| **Default weak dev credentials** | Medium | `postgres:postgres` / `sf_writer_dev_password` active in dev Compose (already blocked by `Settings` fail-fast validator in `production`). Backups must enforce proper permissions (`0600`) and avoid embedding plaintext DSNs in scripts/logs. |
| **Unencrypted / unprotected backup files** | High | Dumps and `pg_basebackup` tarballs contain full database state. Store in gitignored/restricted paths, document encryption-at-rest (KMS/GPG/S3 SSE) for cloud off-machine replication, and verify `.gitleaks.toml` / `.gitignore` exclude backup dumps. |
| **Destructive restore / reset hazard** | Critical | Restore scripts must default to **clean target DB/volume** or require explicit interactive/flag guard against overwriting the active `streamforge` DB or running `docker compose down -v`. |
| **`archive_command` failure filling `pg_wal`** | High | If WAL archiving fails repeatedly in `archive_mode = on`, PostgreSQL retains WAL files until disk fills. Must monitor `pg_stat_archiver.failed_count` (and expose alert in Prometheus!). |
| **Missing DB statement timeout enforcement in `PostgresRepository`** | Low–Med | Pass `statement_timeout` & `sslmode` from `Settings` cleanly in M6 hardening without breaking tests. |

---

## 9. M6 Implementation Roadmap

1. **M6.2 — Schema Versioning & Alembic Migrations**:
   - Add `alembic` + `sqlalchemy`, create `alembic.ini` & `alembic/` baseline matching `docker/init-db.sql`, implement safe baseline adoption (`stamp` on existing DBs, `upgrade` on fresh DBs), add `idx_processed_events_ingested_at` incremental migration, align `streamforge_docs/database.md`, and verify forward/downgrade tests.
2. **M6.3 — Automated Logical Backups**:
   - Build hardened, parameterized backup script (`scripts/db_backup.py` / shell wrapper) producing `pg_dump -Fc` + SHA-256 + JSON manifest + retention cleanup + off-machine sync hook, plus Prometheus backup freshness/failure visibility.
3. **M6.4 — Automated Restore & Integrity Verification**:
   - Build non-destructive restore verifier (`scripts/db_restore_verify.py`) restoring into a clean temporary verification database/container, checking SHA-256, roles, row counts, constraints, and `AnalyticsService` queries, and measuring RTO.
4. **M6.5 — WAL Archiving & PITR Implementation & Drill**:
   - Enable `archive_mode = on`, `archive_command`, `archive_timeout = 60s`, and WAL archive volume in PostgreSQL Compose configuration; implement `pg_basebackup` + isolated `recovery.signal` PITR recovery script; execute and time a real pre-incident PITR drill (measuring actual RPO & RTO).
5. **M6.6 — Recovery Testing, Documentation & Release**:
   - Add unit & integration tests under CI (zero silent skips), publish `DAY_14.md` runbooks & measured RPO/RTO benchmarks, run full regression (`backend` + `frontend` + `docker` + `security`), and review before commit.

---

## 10. Test & Verification Matrix (Planned for M6.2–M6.6)

| Milestone | Verification Target | Concrete Acceptance Check |
| :--- | :--- | :--- |
| **M6.2** | Alembic baseline & incremental migration | Fresh DB: `alembic upgrade head` creates identical canonical schema; Existing live DB: safe baseline adoption stamps `head` with `0` data loss & `0` table recreation; upgrade/downgrade passes on `idx_processed_events_ingested_at`. |
| **M6.3** | Logical backup script | Produces valid `.dump`, `.sha256`, and `.manifest.json`; tampers test detects SHA-256 mismatch; retention prunes expired backups safely; zero secrets leaked in logs/files. |
| **M6.4** | Restore verification | Non-destructive restore into fresh temp DB passes `pg_restore`, role ACLs, exact row counts across all 4 tables, and `AnalyticsService` queries; RTO recorded. |
| **M6.5** | WAL archiving & PITR drill | `SHOW archive_mode == 'on'`, `pg_stat_archiver.archived_count > 0`, `pg_basebackup` succeeds, isolated PITR container recovers exact pre-incident state (`T_safe`) while excluding simulated `DELETE`/`DROP`; measured RPO & RTO documented. |
| **M6.6** | Full regression & CI parity | Zero skipped tests in unit, integration, Docker, frontend, and security suites; `pg_stat_activity` / M4 roles / M5 observability preserved intact. |
