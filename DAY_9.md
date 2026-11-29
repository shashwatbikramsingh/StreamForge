# StreamForge — Day 9: Production Reliability & Fault Tolerance
## Milestone 1, Milestone 2 & Milestone 3 Consolidated Engineering Report

---

## 1. Executive Summary

On **Day 9**, StreamForge transitioned from throughput performance optimization to **Production Reliability and Fault-Tolerance Engineering**. Distributed streaming architectures reading from a partition-ordered log (Apache Kafka) and persisting state into a relational store (PostgreSQL) inevitably confront process terminations, database connectivity drops, and split-brain dual-write scenarios.

Throughout Day 9 Milestones 1, 2, and 3, StreamForge engineered, validated, and verified:
1. **Database Failure Recovery (Milestone 1)**: Bounded retries with exponential backoff and randomized full jitter at the repository persistence boundary, guarded by deterministic transient error classification and transactional atomicity.
2. **Consumer Crash & Restart Recovery (Milestone 2)**: An empirical, process-level fault-injection harness that hard-kills consumer workers (**Win32 `TerminateProcess` / `Popen.kill()`**) across all three fundamental execution boundaries:
   - **Scenario A (Pre-Commit Crash)**: Mid-transaction termination $\implies$ 100% database rollback, stationary Kafka offsets, and complete replay recovery.
   - **Scenario B (Post-DB-Commit Crash)**: Post-persistence / pre-offset-commit termination $\implies$ database durability, at-least-once Kafka replay, idempotent deduplication via `ON CONFLICT (event_id) DO NOTHING`, durable `duplicates_ignored` accounting, and zero duplicate rows.
   - **Scenario C (Post-Kafka-Commit Crash)**: Post-offset-commit confirmation termination $\implies$ durable broker coordinator offsets, seamless failover resumption, zero unnecessary replays, zero duplicate increments, and 100% data consistency.
3. **Kafka Rebalance Handling & Dynamic Partition Ownership (Milestone 3)**: Cooperative-sticky rebalancing protocol with explicit incremental partition assignment callbacks, fail-closed ownership guards, configuration protocol protection, and empirical verification under live dynamic group reassignments:
   - **Step 3C (Dynamic Group Scaling)**: Two concurrent consumer processes; incremental subset partition migration, zero partition ownership overlap, 100% topic partition coverage, 0 lost partitions, and operational continuity on retained partitions.
   - **Step 3D - Experiment A (Active DB Batch Rebalance)**: Rebalance request arrival during in-flight database transaction $\implies$ database commits atomically before offset commit, zero lag.
   - **Step 3D - Experiment B (Lost Ownership & Stale Commit Rejection)**: Partition revocation due to `max.poll.interval.ms` expiration while paused in an active transaction $\implies$ database transaction commits durably, stale Kafka offset commit is rejected by coordinator (`UNKNOWN_MEMBER_ID`), worker enters fail-stop state, replacement consumer replays from durable committed offset, idempotent deduplication reconciles replayed events, and residual Kafka lag is zero.

### Day 9 Key Engineering Metrics:
- **Test Suite Growth**: **345 / 345 tests passing** (93 new tests added in Day 9 across unit and live integration suites; 0 regressions).
- **Production Code Hardening**: Strict fail-closed ownership guards, cooperative rebalance callbacks, protocol validation, and non-fatal broker discovery handling in [src/streamforge/consumer/worker.py](file:///e:/project/Streamforge/src/streamforge/consumer/worker.py).
- **Process Termination & Eviction Fidelity**: Live multi-process testing against real KRaft Kafka (3.6 @ 9092) and PostgreSQL (16 @ 5432) Docker containers, demonstrating actual coordinator eviction and failover recovery.
- **Delivery Semantic Boundary**: Strictly documented as **at-least-once Kafka delivery coupled with idempotent storage**, achieving **effectively-once database outcomes**.

---

## 2. Milestone 1: Database Failure Recovery

### 2.1 The Need for Bounded Retries
Prior to Day 9, transient PostgreSQL connectivity drops or deadlocks caused the consumer worker to immediately halt. While halting preserves offset safety (offsets are never committed past failed records), production systems experience ephemeral network hiccups, connection resets, and container failovers that should be tolerated without manual worker restart.

### 2.2 Retry Policy Architecture
Located in [src/streamforge/storage/retry.py](file:///e:/project/Streamforge/src/streamforge/storage/retry.py):
- **`RetryConfig`**: Parameterized configuration specifying:
  - `max_retries`: 3 (maximum retry attempts; total 4 attempts including initial try)
  - `initial_backoff`: 0.2 seconds
  - `backoff_factor`: 2.0 (exponential multiplier)
  - `max_backoff`: 2.0 seconds (hard ceiling)
  - `jitter`: True (randomized full jitter)
- **Full Jitter Algorithm**: To eliminate thundering herd synchronization against the database pool across concurrent processes, delay $D_n$ for attempt $n$ is calculated using AWS Full Jitter:
  $$D_n = \text{Uniform}\left(0, \min(D_{\max}, D_0 \cdot 2^n)\right)$$
- **Execution Hook**: `DatabaseRetryPolicy.execute(operation, *args, **kwargs)` encapsulates operation execution, backoff sleep invocation, and state tracking.

### 2.3 Transient vs. Non-Transient Error Classification
Deterministic error classification function `is_transient_database_error(exc)`:
- **Transient Errors (Retryable)**:
  - `psycopg.OperationalError` (connection drop, server closed socket, broken pipe, connection reset)
  - `psycopg.errors.ConnectionFailure`, `CannotConnectNow`, `AdminShutdown`, `CrashShutdown`
  - Concurrency conflicts: `psycopg.errors.DeadlockDetected`, `psycopg.errors.SerializationFailure`
- **Non-Transient Errors (Fail-Fast)**:
  - Data integrity violations: `psycopg.errors.UniqueViolation`, `ForeignKeyViolation`, `NotNullViolation`, `CheckViolation`
  - Schema / syntax errors: `psycopg.errors.DataError`, `UndefinedTable`, `UndefinedColumn`, `ProgrammingError`
  - Fail-fast exceptions bypass retry attempts immediately, preventing connection pool exhaustion and allowing downstream quarantine (DLQ) or immediate halting.

### 2.4 Transaction Atomicity & Offset Safety
- **Clean Transaction Boundaries**: Retried operations check out a fresh connection or reset the transaction state on each attempt. Each retry attempt executes within its own `with conn.transaction():` boundary. An attempt failure triggers a clean `ROLLBACK` before backoff sleeping.
- **Worker Offset Safety**: If all retries are exhausted, the exception propagates to [src/streamforge/consumer/worker.py](file:///e:/project/Streamforge/src/streamforge/consumer/worker.py), which catches the failure, marks `self._halted = True`, logs diagnostic context, and skips offset commit. Uncommitted offsets remain at the start of the failing batch.

---

## 3. Milestone 2: Consumer Crash & Restart Recovery

### 3.1 Test Harness Architecture
Located in:
- Subprocess Worker: [tests/integration/pipeline/helpers/crash_worker.py](file:///e:/project/Streamforge/tests/integration/pipeline/helpers/crash_worker.py)
- Test Orchestrator: [tests/integration/pipeline/test_kafka_postgres_crash_recovery.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_crash_recovery.py)

#### Harness Features:
1. **Isolated Subprocess Lifecycles**: Workers run as independent OS processes managed via `subprocess.Popen` with unbuffered I/O (`-u`), distinct PostgreSQL `application_name` tags, and isolated consumer groups (`streamforge-crash-<scenario>-<uuid>`).
2. **Synchronous Interception Points**:
   - Scenario A: Statement-level trigger on PostgreSQL `rides` projection upsert.
   - Scenario B: Intercepted boundary immediately after `processor.process_batch()` returns (DB committed) and before `worker._commit_batch_offsets()` is called.
   - Scenario C: Intercepted boundary immediately after `worker._commit_batch_offsets()` synchronous broker confirmation returns.
3. **Structured IPC Channel**: Synchronizes test milestones using deterministic stdout line prefixes:
   - `SIGNAL:READY`
   - `SIGNAL:TRANSACTION_STARTING`
   - `SIGNAL:DB_COMMITTED`
   - `SIGNAL:KAFKA_COMMITTED`
   - `SIGNAL:OBSERVED_EVENT_ID:<event_id>` (structured message accounting)
   - `SIGNAL:TARGET_REACHED`
   - `SIGNAL:BATCH_COMPLETED`
4. **Hard Process Termination**: `CrashWorkerController.kill_and_wait()` invokes Windows `TerminateProcess` (`Popen.kill()`), guaranteeing immediate OS termination without cooperative cleanup.

---

### 3.2 Scenario A: Pre-Commit Active Transaction Crash

```
Step 1: Produce 20 events across 3 partitions (Offsets 0..N).
Step 2: Consumer 1 polls 10 events. Bulk-inserts into processed_events.
Step 3: Consumer 1 executes upsert on rides projection.
Step 4: Trigger trg_streamforge_sleep_rides executes pg_sleep(6) on child connection.
Step 5: Harness detects active sleeping backend in pg_stat_activity (wait_event='PgSleep').
Step 6: Hard kill Consumer 1 (Popen.kill()).
Step 7: PostgreSQL detects socket EOF, aborts backend, and executes full transaction ROLLBACK.
Step 8: Harness asserts 0 rows in processed_events, 0 rows in rides, offsets unchanged.
Step 9: Consumer 2 (Recovery) starts with identical group.id, polls and persists all 20 events.
```

- **Rollback Verification**: Proved atomicity across multiple tables (`processed_events` bulk insert and `rides` projection upsert).
- **Residual Lag**: 0 across all 3 partitions upon Consumer 2 completion.

---

### 3.3 Scenario B: Post-Database-Commit Crash & Idempotent Replay

```
Step 1: Produce 20 events across 3 partitions.
Step 2: Consumer 1 polls 10 events.
Step 3: Database transaction commits durably to WAL.
Step 4: Subprocess emits SIGNAL:DB_COMMITTED and blocks before calling offset commit.
Step 5: Harness asserts 10 rows in processed_events, 10 in rides, Kafka offsets STILL UNCOMMITTED.
Step 6: Hard kill Consumer 1.
Step 7: Harness verifies database durability (10 rows retained) and stationary offsets.
Step 8: Record baseline duplicates_ignored counter.
Step 9: Consumer 2 starts with same group.id, auto.offset.reset="earliest".
Step 10: Kafka re-delivers the first 10 events from offset 0.
Step 11: PostgreSQL ON CONFLICT (event_id) DO NOTHING deduplicates all 10 events.
Step 12: duplicates_ignored counter increments by exactly 10.
Step 13: Consumer 2 polls remaining 10 events, persists them, and commits offsets.
Step 14: Final state: exactly 20 unique events, 20 rides, duplicates_ignored delta = 10, lag = 0.
```

- **Dual-Write Isolation**: Verified behavior when PostgreSQL succeeds but Kafka has no knowledge of consumption.
- **Idempotency Proof**: Deduplication was validated not just by row count, but by the transactionally updated `pipeline_counters.duplicates_ignored` metric.

---

### 3.4 Scenario C: Post-Kafka-Commit Crash & Committed-Offset Recovery

```
Step 1: Produce 20 events across 3 partitions. Build partition coordinate ledger.
Step 2: Consumer 1 processes 10 events, commits PostgreSQL, synchronously commits Kafka offsets.
Step 3: Kafka broker coordinator confirms offset commit.
Step 4: Subprocess emits SIGNAL:KAFKA_COMMITTED and blocks.
Step 5: Harness captures committed partition offsets and computes expected remaining IDs:
        expected_remaining_ids = {eid | offset >= committed_offsets[partition]}
Step 6: Hard kill Consumer 1.
Step 7: Harness verifies committed partition offsets remain unchanged on broker coordinator.
Step 8: Record baseline duplicates_ignored counter.
Step 9: Consumer 2 starts with same group.id and target_messages=len(expected_remaining_ids) (10).
Step 10: Consumer 2 resumes strictly from committed partition offsets.
Step 11: Structured IPC verification:
         assert set(recovery_observed_ids) == expected_remaining_ids (10/10)
         assert not (set(recovery_observed_ids) & committed_event_ids)
Step 12: Duplicate counter delta == 0 (zero replays).
Step 13: Final state: exactly 20 unique events, 20 rides, lag = 0.
```

- **Committed Offset Preservation**: Verified that Kafka's committed position persists across hard crashes.
- **Zero-Waste Resumption**: Proved mathematically via event IDs that already-committed messages were never replayed.

---

## 4. Consolidated Failure-Boundary Matrix

| Dimension | Baseline (Normal) | Scenario A (Pre-Commit Crash) | Scenario B (Post-DB Crash) | Scenario C (Post-Kafka Crash) |
| :--- | :--- | :--- | :--- | :--- |
| **Crash Point** | None (Clean exit) | During active DB transaction | After DB commit, before Kafka commit | After Kafka offset commit confirmation |
| **Trigger Mechanism** | Process loop end | PostgreSQL sleep trigger on `rides` | Python boundary interception | Python broker commit interception |
| **Termination Method** | `sys.exit(0)` | Win32 `TerminateProcess` | Win32 `TerminateProcess` | Win32 `TerminateProcess` |
| **Database Outcome at Crash** | Durably committed | Fully rolled back (0 rows) | Durably committed (10 rows) | Durably committed (10 rows) |
| **Kafka Offset at Crash** | Committed to high watermark | Stationary (uncommitted) | Stationary (uncommitted) | Committed to batch end |
| **Recovery Mechanism** | N/A | Full replay from offset 0 | Redelivery from offset 0 | Resumption from committed offsets |
| **Replay Behavior** | None | 20 events replayed as new | 10 events replayed as duplicates | 0 events replayed |
| **`duplicates_ignored` Delta** | 0 | 0 | +10 (all replayed items deduped) | 0 (no items replayed) |
| **Final `processed_events`** | 20 rows | 20 rows | 20 rows | 20 rows |
| **Final Distinct `event_id`s** | 20 unique | 20 unique | 20 unique | 20 unique |
| **Final `rides` Projections** | 20 projections | 20 projections | 20 projections | 20 projections |
| **Residual Kafka Lag** | 0 across all 3 partitions | 0 across all 3 partitions | 0 across all 3 partitions | 0 across all 3 partitions |

---

## 5. Offset & Coordinate Audit

In distributed event streaming, proving recovery correctness requires inspecting per-partition coordinates rather than summing scalar offsets across partitions. Below are the verified partition coordinates from live test runs:

### Scenario B Partition Coordinate Audit
- **Workload**: 20 events published across 3 partitions with Murmur2 hash keys (`ride_id`).
  - Partition 0: 6 events (offsets 0..5, end = 6)
  - Partition 1: 7 events (offsets 0..6, end = 7)
  - Partition 2: 7 events (offsets 0..6, end = 7)
- **At Consumer 1 Crash (Post-DB Commit)**:
  - Partition 0 committed offset: `-1001` (uncommitted)
  - Partition 1 committed offset: `-1001` (uncommitted)
  - Partition 2 committed offset: `-1001` (uncommitted)
- **Consumer 2 Recovery**:
  - Replays starting at Partition 0 @ 0, Partition 1 @ 0, Partition 2 @ 0.
  - Final committed offsets: P0 = 6, P1 = 7, P2 = 7.
  - Residual lag: $\text{watermark} - \text{committed} = 0$ for all partitions.

### Scenario C Partition Coordinate Audit
- **Workload**: 20 events published across 3 partitions.
  - High watermarks: P0 = $E_0$, P1 = $E_1$, P2 = $E_2$ where $E_0 + E_1 + E_2 = 20$.
- **At Consumer 1 Crash (Post-Kafka Commit)**:
  - Individual committed partition offsets:
    $$\begin{aligned}
    \text{Partition 0 Committed Offset}: &\quad C_0 \quad (\ge 0) \\
    \text{Partition 1 Committed Offset}: &\quad C_1 \quad (\ge 0) \\
    \text{Partition 2 Committed Offset}: &\quad C_2 \quad (\ge 0 \text{ or } -1001)
    \end{aligned}$$
  - First batch coordinate ledger verified: exactly 10 produced records had $\text{offset} < C_p$.
  - Remaining uncommitted coordinate ledger verified: exactly 10 produced records had $\text{offset} \ge \max(0, C_p)$.
- **Consumer 2 Resumption**:
  - Resumes fetching strictly at $C_p$ on each partition.
  - Observed event IDs: exactly matched the 10 uncommitted IDs derived from partition offsets.
  - Final committed offsets: P0 = $E_0$, P1 = $E_1$, P2 = $E_2$.
  - Residual lag: 0 across all 3 partitions.

---

## 6. Cleanup Audit

To guarantee test hygiene and prevent test pollution across successive test suite executions, all resources are hermetically reclaimed:
1. **Kafka Topics**: Each test run creates an isolated topic with a random 8-character hex suffix (`streamforge.crash.<hex>`). Topics are deleted during fixture teardown via `AdminClient.delete_topics()`.
2. **PostgreSQL Triggers & Functions**: Sleep triggers created for Scenario A (`trg_streamforge_sleep_rides` and `streamforge_test_sleep_rides()`) are installed with `CREATE OR REPLACE` and explicitly removed in a `finally` block via `drop_sleep_trigger_on_rides()`.
3. **Subprocesses**: `CrashWorkerController` ensures child processes are killed via `controller.kill_and_wait()` in test `finally` blocks, eliminating orphaned processes.
4. **Database Connections**: Database connection pools are cleanly closed upon fixture exit.

---

## 7. Distributed Systems Guarantees & Architectural Boundaries

### 7.1 At-Least-Once Transport + Idempotent Storage = Effectively-Once
StreamForge makes no claim of "end-to-end exactly-once" delivery. In a decoupled distributed system:
- **Kafka Delivery Semantic**: **At-Least-Once**. Network partitions, consumer crashes, and rebalance timeouts can cause Kafka to re-deliver previously delivered records.
- **PostgreSQL Storage Semantic**: **Idempotent / Deduplicating**. Primary key uniqueness on `processed_events(event_id)` and atomic conditional upserting on `rides(ride_id, status_rank)` guarantee that duplicate arrivals do not alter system state.
- **Net Pipeline Guarantee**: **Effectively-Once Outcome**. The state of the database and the projection tables is identical to a hypothetical execution where every message was processed exactly once.

### 7.2 Monotonic Offset Commit Ordering
The pipeline strictly enforces that Kafka offsets are committed **only after** durable persistence to PostgreSQL. Reversing this order (committing Kafka offsets *before* database persistence) would create a catastrophic failure mode where a crash results in **unrecoverable data loss**. Committing database transactions first and Kafka offsets second converts all crash failures into safe redeliveries handled by idempotency.

---

## 8. Milestone 3: Kafka Rebalance Handling & Partition Ownership

### 8.1 Cooperative-Sticky Rebalancing Architecture
In Milestone 3, StreamForge upgraded its partition assignment and lifecycle coordination from legacy eager assignment to **Incremental Cooperative Rebalancing** using `cooperative-sticky` and Kafka's `classic` consumer group protocol:

1. **Protocol Selection**:
   - `partition.assignment.strategy = "cooperative-sticky"`
   - `group.protocol = "classic"`
   - Tailored specifically for Apache Kafka 3.6 (KRaft) and `confluent-kafka 2.16.1` / `librdkafka 2.16.0`. Avoids experimental KIP-848 broker-side group protocols requiring Kafka 4.0+.
2. **Incremental Rebalance Callbacks**:
   - `on_assign(consumer, partitions)`: Calls `consumer.incremental_assign(partitions)`. Increments local `assigned_partitions` set without wiping existing partition tracking.
   - `on_revoke(consumer, partitions)`: Purges revoked partitions from local `assigned_partitions` *before* delegating to `consumer.incremental_unassign(partitions)`. Ensures zero window of stale ownership even if unassign throws.
   - `on_lost(consumer, partitions)`: Purges lost partitions immediately. Never commits offsets. If `incremental_unassign` raises an error during lost callback execution, the worker marks `self._halted = True` and raises `RuntimeError`, preserving fail-stop invariants.
3. **Fail-Closed Ownership Guard**:
   - Guard condition:
     ```python
     if not self.dry_run and tp_key not in self.assigned_partitions:
         raise RuntimeError(f"Cannot commit offset for unassigned partition: {topic}:{partition}")
     ```
   - An empty `assigned_partitions` set strictly fails closed. Offsets can never be committed for unowned, revoked, or lost partitions.
4. **Protocol & Config Protections**:
   - `StreamConsumerWorker.__init__` rejects overrides attempting to restore `eager` assignment strategies or set incompatible `group.protocol` (e.g. `consumer` / KIP-848).
   - Validates that `consumer` double supports required `incremental_assign` and `incremental_unassign` APIs, entering fail-stop immediately if missing.
5. **Transient Discovery Handling**:
   - [src/streamforge/consumer/worker.py](file:///e:/project/Streamforge/src/streamforge/consumer/worker.py) was hardened to identify non-fatal broker discovery statuses (`UNKNOWN_TOPIC_OR_PART` code 3, `_UNKNOWN_TOPIC` code -188, `_UNKNOWN_PARTITION` code -190) during topic subscription. Instead of crashing on transient metadata propagation delays, the worker logs debug and continues polling, while maintaining strict fatal error propagation for genuine broker failures.

---

### 8.2 Dynamic Consumer Group Testing (Step 3C)
Located in [tests/integration/pipeline/test_kafka_postgres_rebalance.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_rebalance.py):
- **Scenario**: Two independent OS processes running [rebalance_worker.py](file:///e:/project/Streamforge/tests/integration/pipeline/helpers/rebalance_worker.py) under the same consumer group on a live 3-partition KRaft Kafka topic.
- **Observed Execution**:
  1. Consumer 1 launches and acquires initial exclusive ownership of all 3 partitions: `{0, 1, 2}`.
  2. Consumer 2 joins the consumer group.
  3. KRaft coordinator initiates cooperative rebalance:
     - Consumer 1 receives `REVOKED` for migrating subset partition `{0}`.
     - Consumer 1 **retains** partitions `{1, 2}` and continues actively polling without interruption.
     - Consumer 2 receives `ASSIGNED` for partition `{0}`.
  4. Operational productivity verified: Events published to Consumer 1's retained partitions are processed and committed by C1; events published to Consumer 2's migrated partition are processed and committed by C2.
  5. Invariants verified:
     - Zero partition overlap: `C1 ∩ C2 = ∅`.
     - 100% partition coverage: `C1 ∪ C2 = {0, 1, 2}`.
     - Zero partition loss callbacks during normal cooperative migration.
     - Database persistence: 10/10 events, 0 duplicate rows.
     - Residual Kafka lag across all 3 partitions: **0**.

---

### 8.3 In-Flight Batch Safety Verification (Step 3D)

#### Experiment A: Active Transaction Rebalance Arrival
- **Scenario**: Consumer 1 is paused inside an active multi-table PostgreSQL transaction via a statement-level trigger on `rides` using a PostgreSQL session advisory lock. Consumer 2 joins the consumer group during the block.
- **Execution & Invariants**:
  - The advisory lock is released.
  - Consumer 1's database transaction commits atomically *before* Kafka offset commits (`DB_COMMITTED`).
  - Kafka offset commits complete successfully.
  - Exactly 20 unique records persisted across `processed_events` and `rides`.
  - Zero duplicate rows in PostgreSQL.
  - Residual Kafka lag across all partitions is **0**.

#### Experiment B: Lost Partition Ownership & Stale Commit Rejection
- **Scenario**: Simulates the most dangerous failure boundary in distributed streaming pipelines: an active consumer hangs or pauses inside a database transaction longer than `max.poll.interval.ms`, causing the Kafka group coordinator to mark it dead and revoke its partitions while its database transaction is in flight.
- **Execution & Invariants**:
  1. **Event Publication**: 30 events published across partitions 0, 1, and 2 (10 per partition).
  2. **Advisory Lock & Trigger Setup**: Parent advisory lock acquired; statement-level trigger installed on `rides` filtering on `application_name = sf-lost-c1-*`.
  3. **Consumer 1 Start**: Consumer 1 starts with `session.timeout.ms=6000` and `max.poll.interval.ms=6000`. C1 acquires all 3 partitions `{0, 1, 2}`.
  4. **Active Transaction Pause**: Consumer 1 polls its first batch (10 items) and enters an active database transaction. The trigger blocks C1 inside PostgreSQL (`wait_event=advisory`).
  5. **Consumer 2 Launch**: Consumer 2 launches with `pause_consumption=True` to prevent racing C1's uncommitted transaction.
  6. **Poll Interval Expiration**: Consumer 1 remains paused for 10.0 seconds, exceeding `max.poll.interval.ms` (6000ms). The Kafka KRaft coordinator marks C1 dead and reassigns all 3 partitions to Consumer 2.
  7. **Lock Release & DB Commit**: The advisory lock is released. Consumer 1 completes and commits its in-flight transaction (`count=10`).
  8. **Stale Commit Rejection**: Consumer 1 attempts to commit its batch offsets to Kafka. The broker coordinator **REJECTS** the stale commit with:
     ```text
     KafkaError{code=UNKNOWN_MEMBER_ID, val=25, str="Commit failed: Broker: Unknown member"}
     ```
  9. **Fail-Stop Guard Activated**: Consumer 1 captures `OFFSET_COMMIT_FAILURE`, logs the failure reason, enters fail-stop halted state, and exits (`WORKER_HALTED`).
  10. **Thread-Safe Resumption on Consumer 2**: Consumer 2 receives `RESUME` via IPC, dispatches `consumer.resume()` on its main event loop thread, unpauses broker consumption, and polls from Kafka's last durable committed offset (offset 0).
  11. **Idempotent Replay & Deduplication**: Consumer 2 replays all records. The 10 records previously committed by Consumer 1 are deduplicated via PostgreSQL idempotency. Consumer 2 persists the remaining 20 records and commits offsets for all 30 items.
  12. **Invariants Verified**:
      - Consumer 1 DB transaction: Durable (10 records).
      - Consumer 1 stale offset commit: **REJECTED** by Kafka coordinator (`UNKNOWN_MEMBER_ID`).
      - Consumer 1 worker: Halted in fail-stop state.
      - Consumer 2 ownership: Valid across all 3 partitions.
      - Duplicate database rows in PostgreSQL: **0**.
      - Total unique events persisted: exactly 30 in `processed_events` and `rides`.
      - Final partition watermarks: `{0: (0, 10), 1: (0, 10), 2: (0, 10)}`.
      - Final committed offsets: `{0: 10, 1: 10, 2: 10}`.
      - Residual Kafka lag across all partitions: **0**.

---

### 8.4 Deduplication & Projection Semantics Reconciliation

#### Deduplication vs. Projection SQL Contracts
The StreamForge storage layer deliberately enforces two distinct SQL mechanisms:

1. **`processed_events` Envelope Deduplication**:
   ```sql
   INSERT INTO processed_events (
       event_id, ride_id, event_type, schema_version,
       occurred_at, produced_at, ingested_at, producer,
       payload, source_topic, source_partition, source_offset
   ) VALUES (...)
   ON CONFLICT (event_id) DO NOTHING
   RETURNING event_id;
   ```
   - **Contract**: Pure message envelope deduplication.
   - **Behavior**: If `event_id` already exists, PostgreSQL inserts 0 rows and returns no `event_id`. The repository recognizes `succeeded=False`, registers a duplicate hit, and increments `duplicate_count` / `duplicates_ignored`. No projection update is performed.

2. **`rides` Projection Table State-Machine Upsert**:
   ```sql
   INSERT INTO rides (
       ride_id, rider_id, driver_id, pickup_city, dropoff_city,
       status, status_rank, estimated_fare, final_fare, currency,
       requested_at, accepted_at, started_at, completed_at, cancelled_at,
       updated_at
   ) VALUES (...)
   ON CONFLICT (ride_id) DO UPDATE SET
       rider_id = COALESCE(rides.rider_id, EXCLUDED.rider_id),
       driver_id = COALESCE(rides.driver_id, EXCLUDED.driver_id),
       pickup_city = COALESCE(rides.pickup_city, EXCLUDED.pickup_city),
       dropoff_city = COALESCE(rides.dropoff_city, EXCLUDED.dropoff_city),
       estimated_fare = COALESCE(rides.estimated_fare, EXCLUDED.estimated_fare),
       final_fare = COALESCE(rides.final_fare, EXCLUDED.final_fare),
       requested_at = COALESCE(rides.requested_at, EXCLUDED.requested_at),
       accepted_at = COALESCE(rides.accepted_at, EXCLUDED.accepted_at),
       started_at = COALESCE(rides.started_at, EXCLUDED.started_at),
       completed_at = COALESCE(rides.completed_at, EXCLUDED.completed_at),
       cancelled_at = COALESCE(rides.cancelled_at, EXCLUDED.cancelled_at),
       status = CASE
           WHEN EXCLUDED.status_rank > rides.status_rank THEN EXCLUDED.status
           ELSE rides.status
       END,
       status_rank = CASE
           WHEN EXCLUDED.status_rank > rides.status_rank THEN EXCLUDED.status_rank
           ELSE rides.status_rank
       END,
       updated_at = NOW()
   WHERE NOT (
       rides.status_rank = 4 AND
       EXCLUDED.status_rank = 4 AND
       rides.status <> EXCLUDED.status
   )
   RETURNING status, status_rank;
   ```
   - **Contract**: State-machine accumulation, monotonic status progression, and conflict detection.
   - **Behavior**: Keyed on domain `ride_id` (not `event_id`). Accumulates event lifecycle transitions, backfills missing fields via `COALESCE`, and enforces monotonic rank ordering (`status_rank`). The `WHERE NOT` clause causes conflicting terminal states (e.g. CANCELLED after COMPLETED) to return 0 rows, triggering an atomic transaction rollback.

#### Duplicate Counter Reconciliation (Experiment B)
- **Initial Batch (Consumer 1)**: 10 events polled and committed to DB. `processed_events` inserted 10 rows (`duplicates_ignored = 0`). Kafka offset commit was rejected by broker.
- **Replay Batch (Consumer 2)**: Replayed all 30 events from Kafka offset 0.
  - The 10 events already committed by Consumer 1 matched existing primary keys in `processed_events`.
  - `ON CONFLICT (event_id) DO NOTHING` rejected the 10 inserts, returning 0 rows.
  - Processor recorded exactly **`duplicate_count = 10`** (`duplicates_ignored` delta = +10).
  - The remaining 20 events were novel, resulting in **`accepted_count = 20`**.
  - Total unique persisted rows: **30 in `processed_events`**, **30 in `rides`**.
  - Duplicate rows in database: **0**.

---

## 9. Comprehensive Fault-Tolerance Test Matrix

| Experiment | Failure Boundary | Injection Mechanism | System Behavior | Data Integrity Invariant | Test Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **M1: DB Retry** | Transient DB Drop | Injected `OperationalError` | Exponential backoff + full jitter | Clean ROLLBACK per attempt; offset safety | **PASSED** (Unit) |
| **M2: Scenario A** | Pre-DB-Commit Crash | Hard kill (`Popen.kill`) during active DB tx | PG aborts socket; executes ROLLBACK | 0 rows in DB; full Kafka replay | **PASSED** (Live) |
| **M2: Scenario B** | Post-DB-Commit Crash | Hard kill after DB commit, before Kafka commit | DB durable; Kafka offsets uncommitted | At-least-once replay; 0 duplicate rows | **PASSED** (Live) |
| **M2: Scenario C** | Post-Kafka-Commit Crash | Hard kill after Kafka commit | Broker holds offset; replacement resumes | Zero replays; zero duplicate increments | **PASSED** (Live) |
| **M3: Step 3C** | Second Consumer Joins | Live 2-consumer group launch | Cooperative-sticky rebalance | Subsets migrate; zero overlap; 0 lag | **PASSED** (Live) |
| **M3: Step 3D-A** | Active DB Batch Rebalance | Rebalance during in-flight DB lock | Lock releases; DB commits first | DB commits before offset commit; 0 lag | **PASSED** (Live) |
| **M3: Step 3D-B** | Lost Partition Ownership | `max.poll.interval.ms` (6s) expires in DB lock | Stale commit rejected (`UNKNOWN_MEMBER_ID`) | C1 halts; C2 replays & deduplicates; 0 lag | **PASSED** (Live) |
| **M4: Step 4B** | Live Container Transient Outage | `docker stop -t 1 streamforge-postgres` | In-process bounded retry + auto-reconnect | Process PID preserved; 0 restarts; 0 lag | **PASSED** (Live) |

---

## 10. Milestone 4: Advanced Fault Injection & Chaos Engineering

### 10.1 Step 4A: Fault Injection Architecture Audit
- **Infrastructure Audited**: `docker-compose.yml`, Docker network topologies (`streamforge_default`), container healthcheck policies (`pg_isready`), and driver timeout settings.
- **Connection Boundary Findings**: `psycopg_pool.ConnectionPool` default connection acquisition timeout (30.0s) was unbounded for fast transient-fault testing. Configured test-specific acquisition timeout (`pool_timeout=1.0s`) and libpq connection timeout (`connect_timeout=2s`).
- **Container Interruption Strategy**: Validated that `docker stop -t 1` cleanly delivers SIGTERM and closes TCP sockets with RST, generating real `AdminShutdown` (SQLSTATE `57P01`) and `OperationalError` exceptions in client backends, whereas `docker pause` freezes cgroups without triggering immediate network drop exceptions.

### 10.2 Step 4B: PostgreSQL Transient Outage & In-Process Automatic Recovery
- **Test File**: [test_kafka_postgres_outage.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_outage.py)
- **Worker Subprocess**: [outage_worker.py](file:///e:/project/Streamforge/tests/integration/pipeline/helpers/outage_worker.py)
- **Retry Policy Math**:
  - `max_retries`: 4 (allowing up to 5 total execution attempts)
  - `initial_backoff`: 0.5s
  - `backoff_multiplier`: 1.5
  - `max_backoff`: 2.0s
  - `jitter`: True (AWS Full Jitter: $D_n = \text{Uniform}(0, \min(2.0, 0.5 \cdot 1.5^n))$)
  - Cumulative maximum backoff: 4.0625s (expected mean ~2.03s).
- **Execution Trace & Event Timeline**:
  1. **Topic & Partition Isolation**: Dynamically created `streamforge.outage.<uuid>` with 3 partitions.
  2. **Deterministic Query Interception**: Parent session acquired PostgreSQL advisory lock 987654. Statement-level trigger installed on `rides` matching `application_name = streamforge-outage-*`.
  3. **Event Ingestion**: 10 valid events published across all 3 partitions (P0: 4, P1: 3, P2: 3).
  4. **Subprocess Ingestion Start**: Outage consumer worker started with bounded pool timeout (`1.0s`), libpq connect timeout (`2s`), and `InstrumentedDatabaseRetryPolicy`. Emitted `SIGNAL:READY` (PID recorded) and `SIGNAL:DB_CONNECTION_READY`.
  5. **Transaction Entry & Trigger Pause**: Worker polled 10 events (`SIGNAL:BATCH_POLLED`), entered multi-table atomic transaction (`SIGNAL:DB_TRANSACTION_ACTIVE`), and executed ride projection update. Trigger paused worker inside PostgreSQL (`wait_event='advisory'`).
  6. **Live Fault Injection**: Parent confirmed backend was blocked in `pg_stat_activity` and executed `docker stop -t 1 streamforge-postgres`.
  7. **In-Process Failure Interception**: PostgreSQL abruptly terminated client connection. `DatabaseRetryPolicy` caught `AdminShutdown` (`terminating connection due to administrator command`, SQLSTATE 57P01), classified it as transient, and emitted `SIGNAL:DB_RETRYING` without crashing or restarting the worker process.
  8. **Infrastructure Restoration**: Parent executed `docker start streamforge-postgres` and polled `pg_isready` until accepting connections.
  9. **Automatic Pool Re-connection & Commit**: Worker retry loop attempted re-connection; `ConnectionPool` discarded closed pre-outage socket and acquired fresh connection. Atomic transaction completed and committed 10 events to PostgreSQL (`SIGNAL:DB_RETRY_SUCCEEDED` after attempt 2/3, `SIGNAL:DB_COMMITTED`).
  10. **Kafka Offset Durability Guarantee**: Worker committed Kafka offsets to coordinator ONLY after PostgreSQL commit (`SIGNAL:OFFSET_COMMIT_SUCCESS`). Batch completed cleanly (`SIGNAL:BATCH_COMPLETED`).
  11. **Invariants Verified**:
      - Worker process PID remained strictly identical throughout (zero process restarts).
      - Worker exit code was 0 (clean shutdown on `STOP`).
      - Worker `_halted is False` (no fail-stop trigger).
      - Exactly 10 unique events in `processed_events` and 10 rides in `rides` table.
      - Exactly 0 duplicate rows in database.
      - Exactly 0 dead letter events in `dead_letter_events`.
      - Final residual Kafka lag across all 3 partitions: **0**.

---

## 11. Production Code Audit & Invariant Verification

1. **Callback Failure Fail-Stop**:
   - `_on_partitions_assigned`: Raises `RuntimeError` and sets `_halted = True` if `incremental_assign` fails.
   - `_on_partitions_revoked`: Purges revoked partitions from local state before calling librdkafka.
   - `_on_partitions_lost`: Purges lost partitions immediately. Sets `_halted = True` and raises if unassign fails. Never attempts offset commits.
2. **Fail-Closed Ownership Guard**:
   - `StreamConsumerWorker._commit_batch_offsets` and `_commit_offset_for_message` verify that all target partitions are in `self.assigned_partitions`. If unassigned or empty, raises `RuntimeError` and blocks commit.
3. **Thread Safety & Process Tree Control**:
   - `confluent_kafka.Consumer` instances are never invoked concurrently. Subprocess IPC signals are queued safely; message resumption (`consumer.resume()`) is scheduled onto the main event loop thread.
   - On Windows, subprocess controllers employ tree-kill (`taskkill /F /T /PID`) to guarantee that child worker processes and database connections are hermetically torn down upon test termination.
4. **Hermetic Resource Cleanup**:
   - Subprocess controllers use dedicated cleanup handlers (`stop_and_wait()`, `kill_and_wait()`).
   - Every integration test dynamically creates and deletes unique Kafka topics (`streamforge.rebalance.<uuid>`, `streamforge.outage.<uuid>`).
   - Statement triggers and PostgreSQL functions are safely dropped using dedicated autocommit connections (`DROP TRIGGER IF EXISTS`, `DROP FUNCTION IF EXISTS`).
   - Standalone database connections and advisory locks are cleanly released in `finally` blocks.

---

## 12. Final Acceptance & Full Repository Metrics

### Full Regression Suite Status
```text
============================= test session starts =============================
platform win32 -- Python 3.13.7, pytest-9.2.0, pluggy-1.7.0
rootdir: E:\project\Streamforge
configfile: pyproject.toml
collected 346 items

346 passed in 109.84s (0:01:49)
```

### Breakdown by Reliability Suite
- **Chaos & Fault Injection Suite** ([test_kafka_postgres_outage.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_outage.py)): **1 / 1 passed** (Step 4B transient outage)
- **Rebalance Integration Suite** ([test_kafka_postgres_rebalance.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_rebalance.py)): **4 / 4 passed**
- **Rebalance Unit Suite** ([test_worker_rebalance.py](file:///e:/project/Streamforge/tests/unit/consumer/test_worker_rebalance.py)): **23 / 23 passed**
- **Crash Recovery Suite** ([test_kafka_postgres_crash_recovery.py](file:///e:/project/Streamforge/tests/integration/pipeline/test_kafka_postgres_crash_recovery.py)): **8 / 8 passed**
- **Worker Polling Unit Suite** ([test_worker_polling.py](file:///e:/project/Streamforge/tests/unit/consumer/test_worker_polling.py)): **13 / 13 passed**
- **Worker Safety Suite** ([test_worker_safety.py](file:///e:/project/Streamforge/tests/unit/consumer/test_worker_safety.py)): **31 / 31 passed**
- **PostgreSQL Storage Suites**: **38 / 38 passed**
- **Stream Processor Engine Suites**: **122 / 122 passed**

### Working Tree State (Unstaged & Uncommitted)
- **Modified Tracked Files**:
  - `src/streamforge/consumer/worker.py`
  - `src/streamforge/storage/__init__.py`
  - `src/streamforge/storage/postgres_repository.py`
  - `tests/unit/consumer/test_worker_polling.py`
  - `tests/unit/consumer/test_worker_safety.py`
  - `tests/unit/storage/test_postgres_repository.py`
- **Untracked Artifacts & Harness Files**:
  - `DAY_9.md`
  - `src/streamforge/storage/retry.py`
  - `tests/integration/pipeline/helpers/crash_worker.py`
  - `tests/integration/pipeline/helpers/outage_worker.py`
  - `tests/integration/pipeline/helpers/rebalance_worker.py`
  - `tests/integration/pipeline/test_kafka_postgres_crash_recovery.py`
  - `tests/integration/pipeline/test_kafka_postgres_outage.py`
  - `tests/integration/pipeline/test_kafka_postgres_rebalance.py`
  - `tests/unit/consumer/test_worker_rebalance.py`
  - `tests/unit/storage/test_postgres_retry.py`
  - `tests/unit/storage/test_retry.py`
- All changes remain strictly **unstaged and uncommitted**. Zero commits or pushes executed.
