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
- **`postgres`** (superuser / schema owner): reserved strictly for initial bootstrap (`docker/init-db.sql`, `docker/provision-roles.sql`), Alembic schema migrations, and database administration.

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

## 5. External References

- PostgreSQL 16 Documentation: https://www.postgresql.org/docs/16/
- Alembic Documentation: https://alembic.sqlalchemy.org/en/latest/
- Day 14 PostgreSQL Lifecycle Audit: [DAY_14_AUDIT.md](../DAY_14_AUDIT.md)
