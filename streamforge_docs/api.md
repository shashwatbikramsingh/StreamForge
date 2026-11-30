# StreamForge — API Specification

**API Framework:** FastAPI · **Role:** Read-Only Application & Analytics API · **Specification Version:** 1.1

---

## 1. Design Principles & Architecture

- **Read-Only Interface:** The API serves exclusively as a read-side analytics and telemetry provider. Kafka ingestion and PostgreSQL stream persistence remain isolated within the producer/consumer pipelines.
- **Engine-Enforced Read-Only Transactions:** All analytics queries execute via `PostgresRepository.read_only_connection()`, which sets native `conn.read_only = True`. Any attempt to execute `INSERT`, `UPDATE`, `DELETE`, `ALTER`, or `DROP` triggers `psycopg.errors.ReadOnlySqlTransaction` at the PostgreSQL engine level.
- **Non-Blocking Threadpool Execution:** Route handlers are declared as synchronous `def` functions (`def get_metrics_overview(...)`). FastAPI automatically offloads their execution to AnyIO worker threadpools, ensuring the asyncio event loop is never starved by synchronous PostgreSQL connection pooling or query execution.
- **Centralized Time-Boundary Validation:** All time intervals are half-open `[from, to)`. Timestamps are normalized to UTC. If both boundaries are present, `from < to` is strictly enforced across all analytics operations via `validate_and_normalize_time_range()`. Inverted ranges consistently produce `HTTP 400 Bad Request`.
- **Defensive Parameter Bounding:** Page sizes and entity limits are bounded (`ge=1, le=50` for routes, `ge=1, le=100` for events), preventing unbounded scans or memory exhaustion.
- **Information Protection & Error Sanitization:** Raw database errors, DSNs, internal connection strings, hostnames, and stack traces are never exposed to clients. Outages and database errors are converted into sanitized `HTTP 503 Service Unavailable` responses.

---

## 2. Base Path, Routing & Versioning

- **Health Probes:** Root level under `/health`:
  - `GET /health` (General health)
  - `GET /health/live` (Liveness probe for process orchestrators)
  - `GET /health/ready` (Readiness probe verifying database connectivity)
- **Application Analytics Endpoints:** Versioned under `/api/v1`:
  - `GET /api/v1/metrics/overview`
  - `GET /api/v1/metrics/events-over-time`
  - `GET /api/v1/metrics/ride-status`
  - `GET /api/v1/metrics/top-routes`
  - `GET /api/v1/metrics/pipeline`
  - `GET /api/v1/events`
  - `GET /api/v1/events/recent` (Backward-compatibility alias)

---

## 3. Detailed Endpoint Contracts

### 3.1 Health Endpoints

#### `GET /health/live`
- **Purpose:** Kubernetes / Docker liveness probe. Confirms the API process is alive and responsive.
- **Status Codes:** `200 OK`.
- **Isolation Guarantee:** Never fails due to downstream database outages.
- **Response Example:**
```json
{
  "status": "ok"
}
```

#### `GET /health/ready`
- **Purpose:** Readiness probe. Verifies database connectivity by executing a fast `SELECT 1` ping.
- **Status Codes:**
  - `200 OK`: Database connected and responsive.
  - `503 Service Unavailable`: Database unreachable or degraded.
- **Response Examples:**
*Healthy (200 OK):*
```json
{
  "status": "healthy",
  "storage": "connected",
  "timestamp": "2026-11-30T12:00:00Z"
}
```
*Degraded (503 Service Unavailable):*
```json
{
  "status": "degraded",
  "storage": "disconnected",
  "timestamp": "2026-11-30T12:00:00Z"
}
```

---

### 3.2 Analytics & Metrics Endpoints (`/api/v1`)

#### `GET /api/v1/metrics/overview`
- **Description:** High-level platform metrics covering total events, ride cohort counts, cancellation rates, and revenue.
- **Query Parameters:**
  - `from` (*optional*, ISO-8601 UTC timestamp): Interval start (inclusive).
  - `to` (*optional*, ISO-8601 UTC timestamp): Interval end (exclusive).
  - `time_basis` (*string*, default `"event_time"`): Column for `total_events`: `"event_time"` (`occurred_at`) or `"ingested_at"`.
- **Cohort Semantics:** `completed_rides`, `cancelled_terminal_rides`, and `cancellation_rate` select rides whose `requested_at` falls in `[from, to)`. `cancellation_rate = cancelled / (completed + cancelled)`. Returns `null` if denominator is 0.
- **Response (200 OK):**
```json
{
  "generated_at": "2026-11-30T12:00:00Z",
  "time_range": {
    "from_time": "2026-11-30T00:00:00Z",
    "to_time": "2026-11-30T12:00:00Z",
    "time_basis": "event_time"
  },
  "currency": "INR",
  "total_events": 1420,
  "completed_rides": 420,
  "cancelled_terminal_rides": 35,
  "eligible_terminal_rides": 455,
  "active_rides": 12,
  "cancellation_rate": 0.0769,
  "completed_fare_total": "105450.00"
}
```

#### `GET /api/v1/metrics/events-over-time`
- **Description:** Time-series event counts bucketed by interval with optional event type filtering.
- **Query Parameters:**
  - `from` (*optional*, ISO-8601 UTC timestamp): Window start.
  - `to` (*optional*, ISO-8601 UTC timestamp): Window end.
  - `interval` (*string*, default `"hour"`): Bucket size (`"minute"`, `"hour"`, or `"day"`).
  - `event_type` (*optional*, string): Filter by event type (e.g. `"ride.requested"`).
- **Response (200 OK):**
```json
{
  "time_range": {
    "from_time": "2026-11-30T08:00:00Z",
    "to_time": "2026-11-30T12:00:00Z",
    "time_basis": "event_time"
  },
  "interval": "hour",
  "buckets": [
    {
      "bucket": "2026-11-30T08:00:00Z",
      "count": 124,
      "event_type": "ride.requested"
    },
    {
      "bucket": "2026-11-30T09:00:00Z",
      "count": 180,
      "event_type": "ride.requested"
    }
  ]
}
```

#### `GET /api/v1/metrics/ride-status`
- **Description:** Distribution of distinct rides grouped by current derived lifecycle status.
- **Query Parameters:**
  - `from` (*optional*, ISO-8601 UTC timestamp): Filter rides requested on/after this time.
  - `to` (*optional*, ISO-8601 UTC timestamp): Filter rides requested before this time.
- **Response (200 OK):**
```json
[
  {"status": "ride.completed", "count": 420},
  {"status": "ride.cancelled", "count": 35},
  {"status": "ride.started", "count": 8},
  {"status": "ride.accepted", "count": 4}
]
```

#### `GET /api/v1/metrics/top-routes`
- **Description:** Ranking of top geographic routes (`pickup_city -> dropoff_city`) by ride count.
- **Query Parameters:**
  - `from` (*optional*, ISO-8601 UTC timestamp): Filter rides requested on/after.
  - `to` (*optional*, ISO-8601 UTC timestamp): Filter rides requested before.
  - `limit` (*integer*, default `10`, range `1` to `50`): Maximum routes to return.
- **Response (200 OK):**
```json
[
  {"pickup_city": "Koramangala", "dropoff_city": "Indiranagar", "ride_count": 85},
  {"pickup_city": "HSR Layout", "dropoff_city": "Whitefield", "ride_count": 62},
  {"pickup_city": "Bellandur", "dropoff_city": "Electronic City", "ride_count": 48}
]
```

#### `GET /api/v1/metrics/pipeline`
- **Description:** Operational streaming telemetry, durable atomic counters, DLQ totals, and ingestion latency.
- **Query Parameters:** None.
- **Response (200 OK):**
```json
{
  "duplicates_ignored": 142,
  "transient_retries": 18,
  "total_dlq_events": 0,
  "avg_ingestion_latency_ms": 24.5,
  "p95_ingestion_latency_ms": 42.1
}
```

#### `GET /api/v1/events` & `GET /api/v1/events/recent`
- **Description:** Recent processed streaming events in reverse chronological order (`occurred_at DESC`).
- **Query Parameters:**
  - `limit` (*integer*, default `20`, range `1` to `100`): Maximum records to retrieve.
  - `event_type` (*optional*, string): Filter by event type.
- **Response (200 OK):**
```json
[
  {
    "event_id": "evt-b475a830-001",
    "ride_id": "ride-9921",
    "event_type": "ride.completed",
    "occurred_at": "2026-11-30T11:58:30Z",
    "produced_at": "2026-11-30T11:58:30.010Z",
    "ingested_at": "2026-11-30T11:58:30.035Z",
    "ingestion_latency_ms": 25.0,
    "source_partition": 1,
    "source_offset": 842,
    "payload": {
      "ride_id": "ride-9921",
      "fare_amount": "345.50"
    }
  }
]
```

---

## 4. Standard Error Format & Status Codes

All API errors return a uniform, machine-readable JSON structure conforming to `ErrorResponse`:

```json
{
  "error": "Bad Request",
  "detail": "Query parameter 'from' must be strictly earlier than 'to'",
  "status_code": 400,
  "timestamp": "2026-11-30T12:00:00Z"
}
```

### Handled Status Codes:
- **`400 Bad Request`:** Raised for logical query validation failures (e.g. `from >= to`, unsupported interval, invalid `time_basis`).
- **`404 Not Found`:** Nonexistent routes or resource paths.
- **`422 Unprocessable Content`:** Schema-level input errors (malformed ISO-8601 strings, out-of-bound `limit` integers).
- **`500 Internal Server Error`:** Unexpected unhandled server exceptions (traceback sanitized and logged securely).
- **`503 Service Unavailable`:** Database connectivity failures, pool timeouts, or unexpected storage exceptions.
