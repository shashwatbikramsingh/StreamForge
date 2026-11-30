"""
StreamForge â€” Analytics Service & Read-Only Query Layer
Specification: streamforge_docs/api.md and streamforge_docs/database.md
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
from typing import Any, Dict, List, Optional, Tuple

from fastapi import HTTPException, status

from streamforge.api.schemas.analytics import (
    EventsOverTime,
    MetricsOverview,
    PipelineStats,
    RecentEventRecord,
    RideStatusCount,
    TimeBucketPoint,
    TimeRange,
    TopRoute,
)
from streamforge.storage.repository import EventRepository, InMemoryRepository
from streamforge.storage.postgres_repository import PostgresRepository

logger = logging.getLogger("streamforge.api.analytics")

_ALLOWED_INTERVALS = {"minute", "hour", "day"}
_DEFAULT_WINDOW_HOURS = 24


def _normalize_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def validate_and_normalize_time_range(
    from_time: Optional[datetime],
    to_time: Optional[datetime],
) -> Tuple[Optional[datetime], Optional[datetime]]:
    """
    Centralized validation and UTC normalization for query time boundaries.
    Enforces [from, to) half-open interval contracts per api.md:
      1. Naive datetimes are assumed UTC and made timezone-aware.
      2. Timezone-aware datetimes are normalized to UTC while retaining instant.
      3. If both bounds are present, from_time must be strictly earlier than to_time.
    """
    from_dt = _normalize_utc(from_time)
    to_dt = _normalize_utc(to_time)

    if from_dt is not None and to_dt is not None and from_dt >= to_dt:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Query parameter 'from' must be strictly earlier than 'to'",
        )

    return from_dt, to_dt


class AnalyticsService:
    """
    Read-only analytics query engine.
    Executes optimized queries against PostgreSQL, with complete fallback
    support for InMemoryRepository in testing environments.
    """

    def __init__(self, repository: EventRepository):
        self.repository = repository

    def _is_postgres(self) -> bool:
        return isinstance(self.repository, PostgresRepository) or hasattr(self.repository, "connection")

    def _read_only_connection(self):
        """Context manager yielding a read-only database connection or fallback."""
        if hasattr(self.repository, "read_only_connection"):
            return self.repository.read_only_connection()
        if hasattr(self.repository, "connection"):
            return self.repository.connection()
        from contextlib import nullcontext
        return nullcontext(self.repository)

    # -------------------------------------------------------------------------
    # 1. Overview Metrics Query
    # -------------------------------------------------------------------------
    def get_metrics_overview(
        self,
        from_time: Optional[datetime] = None,
        to_time: Optional[datetime] = None,
        time_basis: str = "event_time",
    ) -> MetricsOverview:
        """
        Computes high-level overview metrics across events and ride cohorts.
        Cohort metrics are based on rides.requested_at per api.md Section 3.
        """
        from_dt, to_dt = validate_and_normalize_time_range(from_time, to_time)

        if time_basis not in ("event_time", "ingested_at"):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Parameter 'time_basis' must be either 'event_time' or 'ingested_at'",
            )

        if self._is_postgres():
            return self._postgres_metrics_overview(from_dt, to_dt, time_basis)
        return self._in_memory_metrics_overview(from_dt, to_dt, time_basis)

    def _postgres_metrics_overview(
        self,
        from_dt: Optional[datetime],
        to_dt: Optional[datetime],
        time_basis: str,
    ) -> MetricsOverview:
        time_col = "occurred_at" if time_basis == "event_time" else "ingested_at"
        try:
            with self._read_only_connection() as conn:
                with conn.cursor() as cur:
                    # 1. Total events query
                    event_sql = f"""
                        SELECT COUNT(*) AS total_events
                        FROM processed_events
                        WHERE (%(from_dt)s::timestamptz IS NULL OR {time_col} >= %(from_dt)s)
                          AND (%(to_dt)s::timestamptz IS NULL OR {time_col} < %(to_dt)s);
                    """
                    cur.execute(event_sql, {"from_dt": from_dt, "to_dt": to_dt})
                    total_events = cur.fetchone()["total_events"]

                    # 2. Distinct ride cohort query
                    ride_sql = """
                        SELECT
                            COUNT(*) FILTER (WHERE status = 'ride.completed') AS completed_rides,
                            COUNT(*) FILTER (WHERE status = 'ride.cancelled') AS cancelled_terminal_rides,
                            COUNT(*) FILTER (WHERE status IN ('ride.completed', 'ride.cancelled')) AS eligible_terminal_rides,
                            COUNT(*) FILTER (WHERE status NOT IN ('ride.completed', 'ride.cancelled')) AS active_rides,
                            COALESCE(SUM(COALESCE(final_fare, estimated_fare)) FILTER (WHERE status = 'ride.completed'), 0) AS completed_fare_total
                        FROM rides
                        WHERE (%(from_dt)s::timestamptz IS NULL OR requested_at >= %(from_dt)s)
                          AND (%(to_dt)s::timestamptz IS NULL OR requested_at < %(to_dt)s);
                    """
                    cur.execute(ride_sql, {"from_dt": from_dt, "to_dt": to_dt})
                    ride_data = cur.fetchone()

            completed = ride_data["completed_rides"]
            cancelled = ride_data["cancelled_terminal_rides"]
            eligible = ride_data["eligible_terminal_rides"]
            active = ride_data["active_rides"]
            fare_total = Decimal(str(ride_data["completed_fare_total"] or 0))

            cancellation_rate = round(cancelled / eligible, 4) if eligible > 0 else None

            return MetricsOverview(
                generated_at=datetime.now(timezone.utc),
                time_range=TimeRange(from_time=from_dt, to_time=to_dt, time_basis=time_basis),
                currency="INR",
                total_events=total_events,
                completed_rides=completed,
                cancelled_terminal_rides=cancelled,
                eligible_terminal_rides=eligible,
                active_rides=active,
                cancellation_rate=cancellation_rate,
                completed_fare_total=fare_total,
            )
        except Exception as exc:
            logger.error("Database overview metrics query failed: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database query error while aggregating metrics overview",
            )

    def _in_memory_metrics_overview(
        self,
        from_dt: Optional[datetime],
        to_dt: Optional[datetime],
        time_basis: str,
    ) -> MetricsOverview:
        repo: InMemoryRepository = self.repository
        total_events = 0
        for ev in repo.processed_events.values():
            ts = ev["occurred_at"] if time_basis == "event_time" else ev["ingested_at"]
            if from_dt and ts < from_dt:
                continue
            if to_dt and ts >= to_dt:
                continue
            total_events += 1

        completed = 0
        cancelled = 0
        active = 0
        fare_total = Decimal("0.00")

        for r in repo.rides.values():
            req_at = r.get("requested_at")
            if req_at:
                if from_dt and req_at < from_dt:
                    continue
                if to_dt and req_at >= to_dt:
                    continue

            st = r.get("status")
            if st == "ride.completed":
                completed += 1
                fare = r.get("final_fare") or r.get("estimated_fare") or 0
                fare_total += Decimal(str(fare))
            elif st == "ride.cancelled":
                cancelled += 1
            else:
                active += 1

        eligible = completed + cancelled
        cancellation_rate = round(cancelled / eligible, 4) if eligible > 0 else None

        return MetricsOverview(
            generated_at=datetime.now(timezone.utc),
            time_range=TimeRange(from_time=from_dt, to_time=to_dt, time_basis=time_basis),
            currency="INR",
            total_events=total_events,
            completed_rides=completed,
            cancelled_terminal_rides=cancelled,
            eligible_terminal_rides=eligible,
            active_rides=active,
            cancellation_rate=cancellation_rate,
            completed_fare_total=fare_total,
        )

    # -------------------------------------------------------------------------
    # 2. Time Bucketing Query (Events Over Time)
    # -------------------------------------------------------------------------
    def get_events_over_time(
        self,
        from_time: Optional[datetime] = None,
        to_time: Optional[datetime] = None,
        interval: str = "hour",
        event_type: Optional[str] = None,
    ) -> EventsOverTime:
        """
        Groups events into time buckets by interval ('minute', 'hour', 'day').
        """
        if interval not in _ALLOWED_INTERVALS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Interval must be one of {sorted(_ALLOWED_INTERVALS)}, got '{interval}'",
            )

        from_dt, to_dt = validate_and_normalize_time_range(from_time, to_time)

        if self._is_postgres():
            return self._postgres_events_over_time(from_dt, to_dt, interval, event_type)
        return self._in_memory_events_over_time(from_dt, to_dt, interval, event_type)

    def _postgres_events_over_time(
        self,
        from_dt: Optional[datetime],
        to_dt: Optional[datetime],
        interval: str,
        event_type: Optional[str],
    ) -> EventsOverTime:
        try:
            with self._read_only_connection() as conn:
                with conn.cursor() as cur:
                    sql = f"""
                        SELECT
                            date_trunc(%(interval)s, occurred_at) AS bucket,
                            event_type,
                            COUNT(*) AS event_count
                        FROM processed_events
                        WHERE (%(from_dt)s::timestamptz IS NULL OR occurred_at >= %(from_dt)s)
                          AND (%(to_dt)s::timestamptz IS NULL OR occurred_at < %(to_dt)s)
                          AND (%(event_type)s::text IS NULL OR event_type = %(event_type)s)
                        GROUP BY bucket, event_type
                        ORDER BY bucket ASC;
                    """
                    cur.execute(
                        sql,
                        {
                            "interval": interval,
                            "from_dt": from_dt,
                            "to_dt": to_dt,
                            "event_type": event_type,
                        },
                    )
                    rows = cur.fetchall()

            buckets = [
                TimeBucketPoint(
                    bucket=r["bucket"],
                    count=r["event_count"],
                    event_type=r["event_type"],
                )
                for r in rows
            ]

            return EventsOverTime(
                time_range=TimeRange(from_time=from_dt, to_time=to_dt, time_basis="event_time"),
                interval=interval,
                buckets=buckets,
            )
        except Exception as exc:
            logger.error("Database events over time query failed: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database query error while aggregating events over time",
            )

    def _in_memory_events_over_time(
        self,
        from_dt: Optional[datetime],
        to_dt: Optional[datetime],
        interval: str,
        event_type: Optional[str],
    ) -> EventsOverTime:
        repo: InMemoryRepository = self.repository
        buckets_map: Dict[tuple, int] = {}

        for ev in repo.processed_events.values():
            occurred_at = ev["occurred_at"]
            if from_dt and occurred_at < from_dt:
                continue
            if to_dt and occurred_at >= to_dt:
                continue
            ev_type = ev["event_type"]
            if event_type and ev_type != event_type:
                continue

            # Bucket timestamp truncation
            if interval == "minute":
                b = occurred_at.replace(second=0, microsecond=0)
            elif interval == "hour":
                b = occurred_at.replace(minute=0, second=0, microsecond=0)
            else:  # day
                b = occurred_at.replace(hour=0, minute=0, second=0, microsecond=0)

            key = (b, ev_type)
            buckets_map[key] = buckets_map.get(key, 0) + 1

        points = [
            TimeBucketPoint(bucket=k[0], count=cnt, event_type=k[1])
            for k, cnt in sorted(buckets_map.items())
        ]
        return EventsOverTime(
            time_range=TimeRange(from_time=from_dt, to_time=to_dt, time_basis="event_time"),
            interval=interval,
            buckets=points,
        )

    # -------------------------------------------------------------------------
    # 3. Ride Status Breakdown Query
    # -------------------------------------------------------------------------
    def get_ride_status_breakdown(
        self,
        from_time: Optional[datetime] = None,
        to_time: Optional[datetime] = None,
    ) -> List[RideStatusCount]:
        """
        Counts distinct rides grouped by current lifecycle status.
        """
        from_dt, to_dt = validate_and_normalize_time_range(from_time, to_time)

        if self._is_postgres():
            try:
                with self._read_only_connection() as conn:
                    with conn.cursor() as cur:
                        sql = """
                            SELECT status, COUNT(*) AS count
                            FROM rides
                            WHERE (%(from_dt)s::timestamptz IS NULL OR requested_at >= %(from_dt)s)
                              AND (%(to_dt)s::timestamptz IS NULL OR requested_at < %(to_dt)s)
                            GROUP BY status
                            ORDER BY count DESC;
                        """
                        cur.execute(sql, {"from_dt": from_dt, "to_dt": to_dt})
                        rows = cur.fetchall()
                return [RideStatusCount(status=r["status"], count=r["count"]) for r in rows]
            except Exception as exc:
                logger.error("Database ride status query failed: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database query error while fetching ride status breakdown",
                )
        else:
            repo: InMemoryRepository = self.repository
            counts: Dict[str, int] = {}
            for r in repo.rides.values():
                req_at = r.get("requested_at")
                if req_at:
                    if from_dt and req_at < from_dt:
                        continue
                    if to_dt and req_at >= to_dt:
                        continue
                st = r.get("status", "unknown")
                counts[st] = counts.get(st, 0) + 1
            return [RideStatusCount(status=k, count=v) for k, v in sorted(counts.items(), key=lambda x: -x[1])]

    # -------------------------------------------------------------------------
    # 4. Top Routes Query
    # -------------------------------------------------------------------------
    def get_top_routes(
        self,
        from_time: Optional[datetime] = None,
        to_time: Optional[datetime] = None,
        limit: int = 10,
    ) -> List[TopRoute]:
        """
        Returns top routes (pickup -> dropoff) by ride count.
        """
        bounded_limit = max(1, min(limit, 50))
        from_dt, to_dt = validate_and_normalize_time_range(from_time, to_time)

        if self._is_postgres():
            try:
                with self._read_only_connection() as conn:
                    with conn.cursor() as cur:
                        sql = """
                            SELECT pickup_city, dropoff_city, COUNT(*) AS ride_count
                            FROM rides
                            WHERE (%(from_dt)s::timestamptz IS NULL OR requested_at >= %(from_dt)s)
                              AND (%(to_dt)s::timestamptz IS NULL OR requested_at < %(to_dt)s)
                              AND pickup_city IS NOT NULL
                              AND dropoff_city IS NOT NULL
                            GROUP BY pickup_city, dropoff_city
                            ORDER BY ride_count DESC
                            LIMIT %(limit)s;
                        """
                        cur.execute(sql, {"from_dt": from_dt, "to_dt": to_dt, "limit": bounded_limit})
                        rows = cur.fetchall()
                return [
                    TopRoute(
                        pickup_city=r["pickup_city"],
                        dropoff_city=r["dropoff_city"],
                        ride_count=r["ride_count"],
                    )
                    for r in rows
                ]
            except Exception as exc:
                logger.error("Database top routes query failed: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database query error while calculating top routes",
                )
        else:
            repo: InMemoryRepository = self.repository
            route_counts: Dict[tuple, int] = {}
            for r in repo.rides.values():
                p = r.get("pickup_city")
                d = r.get("dropoff_city")
                if not p or not d:
                    continue
                req_at = r.get("requested_at")
                if req_at:
                    if from_dt and req_at < from_dt:
                        continue
                    if to_dt and req_at >= to_dt:
                        continue
                key = (p, d)
                route_counts[key] = route_counts.get(key, 0) + 1

            sorted_routes = sorted(route_counts.items(), key=lambda x: -x[1])[:bounded_limit]
            return [
                TopRoute(pickup_city=k[0], dropoff_city=k[1], ride_count=cnt)
                for k, cnt in sorted_routes
            ]

    # -------------------------------------------------------------------------
    # 5. Recent Events Query
    # -------------------------------------------------------------------------
    def get_recent_events(
        self,
        limit: int = 20,
        event_type: Optional[str] = None,
    ) -> List[RecentEventRecord]:
        """
        Retrieves recent events ordered by occurred_at DESC.
        """
        bounded_limit = max(1, min(limit, 100))

        if self._is_postgres():
            try:
                with self._read_only_connection() as conn:
                    with conn.cursor() as cur:
                        sql = """
                            SELECT
                                event_id,
                                ride_id,
                                event_type,
                                occurred_at,
                                produced_at,
                                ingested_at,
                                payload,
                                source_partition,
                                source_offset,
                                ROUND(GREATEST(0.0, EXTRACT(EPOCH FROM (ingested_at - produced_at)) * 1000), 2) AS ingestion_latency_ms
                            FROM processed_events
                            WHERE (%(event_type)s::text IS NULL OR event_type = %(event_type)s)
                            ORDER BY occurred_at DESC
                            LIMIT %(limit)s;
                        """
                        cur.execute(sql, {"event_type": event_type, "limit": bounded_limit})
                        rows = cur.fetchall()

                results: List[RecentEventRecord] = []
                for r in rows:
                    p = r["payload"]
                    payload_dict = p if isinstance(p, dict) else (json.loads(p) if isinstance(p, str) else {})
                    results.append(
                        RecentEventRecord(
                            event_id=r["event_id"],
                            ride_id=r["ride_id"],
                            event_type=r["event_type"],
                            occurred_at=r["occurred_at"],
                            produced_at=r["produced_at"],
                            ingested_at=r["ingested_at"],
                            ingestion_latency_ms=float(r["ingestion_latency_ms"]) if r["ingestion_latency_ms"] is not None else None,
                            source_partition=r["source_partition"],
                            source_offset=r["source_offset"],
                            payload=payload_dict,
                        )
                    )
                return results
            except Exception as exc:
                logger.error("Database recent events query failed: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database query error while retrieving recent events",
                )
        else:
            repo: InMemoryRepository = self.repository
            ev_list = list(repo.processed_events.values())
            if event_type:
                ev_list = [e for e in ev_list if e.get("event_type") == event_type]
            ev_list.sort(key=lambda x: x["occurred_at"], reverse=True)
            ev_list = ev_list[:bounded_limit]

            results = []
            for e in ev_list:
                latency = None
                p_at = e.get("produced_at")
                i_at = e.get("ingested_at")
                if p_at and i_at:
                    latency = round((i_at - p_at).total_seconds() * 1000, 2)
                p = e.get("payload", {})
                results.append(
                    RecentEventRecord(
                        event_id=e["event_id"],
                        ride_id=e["ride_id"],
                        event_type=e["event_type"],
                        occurred_at=e["occurred_at"],
                        produced_at=p_at or e["occurred_at"],
                        ingested_at=i_at or e["occurred_at"],
                        ingestion_latency_ms=latency,
                        source_partition=e.get("source_partition"),
                        source_offset=e.get("source_offset"),
                        payload=p if isinstance(p, dict) else {},
                    )
                )
            return results

    # -------------------------------------------------------------------------
    # 6. Pipeline Statistics & Counters Query
    # -------------------------------------------------------------------------
    def get_pipeline_stats(self) -> PipelineStats:
        """
        Retrieves durable pipeline counters, DLQ totals, and ingestion latency.
        """
        if self._is_postgres():
            try:
                with self._read_only_connection() as conn:
                    with conn.cursor() as cur:
                        # 1. Pipeline counters
                        cur.execute("SELECT metric_key, metric_value FROM pipeline_counters;")
                        counter_rows = cur.fetchall()
                        counters = {r["metric_key"]: r["metric_value"] for r in counter_rows}

                        # 2. Total DLQ events
                        cur.execute("SELECT COUNT(*) AS total_dlq FROM dead_letter_events;")
                        total_dlq = cur.fetchone()["total_dlq"]

                        # 3. Latency percentiles on recent window
                        cur.execute("""
                            SELECT
                                ROUND(GREATEST(0.0, AVG(latency)), 2) AS avg_latency,
                                ROUND(GREATEST(0.0, PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency)::numeric), 2) AS p95_latency
                            FROM (
                                SELECT EXTRACT(EPOCH FROM (ingested_at - produced_at)) * 1000 AS latency
                                FROM processed_events
                                ORDER BY id DESC
                                LIMIT 1000
                            ) sub;
                        """)
                        latency_row = cur.fetchone()

                avg_lat = float(latency_row["avg_latency"]) if latency_row and latency_row["avg_latency"] is not None else None
                p95_lat = float(latency_row["p95_latency"]) if latency_row and latency_row["p95_latency"] is not None else None

                return PipelineStats(
                    duplicates_ignored=counters.get("duplicates_ignored", 0),
                    transient_retries=counters.get("transient_retries", 0),
                    total_dlq_events=total_dlq,
                    avg_ingestion_latency_ms=avg_lat,
                    p95_ingestion_latency_ms=p95_lat,
                )
            except Exception as exc:
                logger.error("Database pipeline stats query failed: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database query error while retrieving pipeline statistics",
                )
        else:
            repo: InMemoryRepository = self.repository
            dup = repo.get_counter("duplicates_ignored")
            retries = repo.get_counter("transient_retries")
            total_dlq = len(repo.dead_letter_events)

            latencies = []
            for ev in repo.processed_events.values():
                p_at = ev.get("produced_at")
                i_at = ev.get("ingested_at")
                if p_at and i_at:
                    latencies.append((i_at - p_at).total_seconds() * 1000)

            avg_lat = round(sum(latencies) / len(latencies), 2) if latencies else None
            p95_lat = avg_lat

            return PipelineStats(
                duplicates_ignored=dup,
                transient_retries=retries,
                total_dlq_events=total_dlq,
                avg_ingestion_latency_ms=avg_lat,
                p95_ingestion_latency_ms=p95_lat,
            )
