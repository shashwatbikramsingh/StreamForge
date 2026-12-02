"""Runnable StreamForge Kafka producer pipeline."""

import argparse
import logging
import math
import os
import signal
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

from streamforge.config.settings import get_settings
from streamforge.events.schemas import (
    RideAcceptedPayload,
    RideCancelledPayload,
    RideCompletedPayload,
    RideEvent,
    RideEventType,
    RideStartedPayload,
)
from streamforge.producer.generator import RideEventGenerator
from streamforge.producer.publisher import EventPublisher
from streamforge.telemetry import (
    bind_telemetry_context,
    configure_structured_logging,
    configure_tracing,
    generate_correlation_id,
    start_worker_metrics_server,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProducerRunResult:
    """Summary of one producer execution."""

    rides_requested: int
    events_generated: int
    enqueue_rejections: int
    enqueued_count: int
    acknowledged_count: int
    failed_count: int
    outstanding_count: int
    dry_run_count: int

    @property
    def succeeded(self) -> bool:
        return (
            self.enqueue_rejections == 0
            and self.failed_count == 0
            and self.outstanding_count == 0
        )


def run_pipeline(
    rides: int = 10,
    events_per_second: float = 50.0,
    seed: Optional[int] = None,
    dry_run: bool = False,
    publisher: Optional[Any] = None,
    generator: Optional[RideEventGenerator] = None,
    topic: Optional[str] = None,
    simulate_cancellation_probability: float = 0.2,
) -> ProducerRunResult:
    """
    Connects the generator to the publisher, orchestrating paced event production.

    Invariants:
    - Stops creating additional publish attempts if local queue acceptance fails.
    - Always flushes previously accepted messages.
    - Succeeded requires zero enqueue rejections, zero failed deliveries, and zero outstanding messages.
    """
    if rides <= 0:
        raise ValueError("rides must be positive")
    if math.isnan(events_per_second) or events_per_second <= 0:
        raise ValueError("events_per_second must be positive")

    gen = generator or RideEventGenerator(seed=seed)
    pub = publisher or EventPublisher(dry_run=dry_run)

    events_generated = 0
    enqueue_rejections = 0
    rides_requested = 0
    sleep_interval = 1.0 / events_per_second if events_per_second > 0 else 0.0

    for _ in range(rides):
        rides_requested += 1
        should_cancel = (
            gen._rng.random() < simulate_cancellation_probability
            if hasattr(gen, "_rng")
            else False
        )
        trace = gen.generate_full_ride_lifecycle(simulate_cancellation=should_cancel)
        ride_correlation_id = generate_correlation_id()

        abort_due_to_enqueue_failure = False
        for event in trace:
            events_generated += 1
            with bind_telemetry_context(
                correlation_id=ride_correlation_id,
                event_id=getattr(event, "event_id", None),
                ride_id=getattr(event, "ride_id", None),
            ):
                ok = pub.publish(event, topic=topic) if topic else pub.publish(event)
            if not ok:
                enqueue_rejections += 1
                logger.error(
                    "Enqueue rejected for event %s. Halting further event creation.",
                    getattr(event, "event_id", "unknown"),
                )
                abort_due_to_enqueue_failure = True
                break

            if sleep_interval > 0:
                time.sleep(sleep_interval)

        if abort_due_to_enqueue_failure:
            break

    # Flush outstanding messages through delivery callbacks
    pub.flush()

    enqueued = getattr(pub, "enqueued_count", 0)
    acked = getattr(pub, "acknowledged_count", 0)
    failed = getattr(pub, "failed_count", 0)
    dry_run_cnt = getattr(
        pub,
        "dry_run_count",
        enqueued if getattr(pub, "dry_run", False) else 0,
    )
    outstanding = max(0, enqueued - (acked + failed))

    return ProducerRunResult(
        rides_requested=rides_requested,
        events_generated=events_generated,
        enqueue_rejections=enqueue_rejections,
        enqueued_count=enqueued,
        acknowledged_count=acked,
        failed_count=failed,
        outstanding_count=outstanding,
        dry_run_count=dry_run_cnt,
    )


def run_continuous_pipeline(
    events_per_second: float = 5.0,
    seed: Optional[int] = None,
    dry_run: bool = False,
    publisher: Optional[Any] = None,
    generator: Optional[RideEventGenerator] = None,
    topic: Optional[str] = None,
    simulate_cancellation_probability: float = 0.2,
    enable_anomalies: bool = False,
    duplicate_rate: float = 0.02,
    malformed_rate: float = 0.03,
    max_rides: Optional[int] = None,
    stop_event: Optional[threading.Event] = None,
) -> ProducerRunResult:
    """
    Continuously produce ride lifecycle events until stop_event is set or max_rides reached.

    Malformed record injection is permitted only when enable_anomalies is True AND the
    active environment is development or test.
    """
    if math.isnan(events_per_second) or events_per_second <= 0:
        raise ValueError("events_per_second must be positive")
    if max_rides is not None and max_rides <= 0:
        raise ValueError("max_rides must be positive when provided")

    settings = get_settings()
    shutdown_event = stop_event or threading.Event()
    effective_dup_rate = duplicate_rate if enable_anomalies else 0.0
    effective_malformed_rate = (
        malformed_rate
        if enable_anomalies and settings.environment in ("development", "test")
        else 0.0
    )

    gen = generator or RideEventGenerator(
        seed=seed,
        duplicate_rate=effective_dup_rate,
        malformed_rate=effective_malformed_rate,
    )
    pub = publisher or EventPublisher(settings=settings, dry_run=dry_run)

    events_generated = 0
    enqueue_rejections = 0
    rides_requested = 0
    sleep_interval = 1.0 / events_per_second if events_per_second > 0 else 0.0
    active_rides: Dict[str, Dict[str, Any]] = {}
    recent_events: List[RideEvent] = []

    def _next_realtime_event() -> tuple[Optional[RideEvent], Optional[Dict[str, Any]], bool]:
        """Generate either a malformed dev record, duplicate replay, or next real-time ride step."""
        now = datetime.now(timezone.utc)
        occurred = now - timedelta(milliseconds=25)

        if (
            effective_malformed_rate > 0
            and hasattr(gen, "_rng")
            and hasattr(pub, "publish_raw_test_record")
            and gen._rng.random() < effective_malformed_rate
        ):
            now_iso = now.isoformat()
            return None, {
                "event_id": gen._generate_id("EVT-MALFORMED-"),
                "event_type": "malformed.corrupted",
                "schema_version": 1,
                "occurred_at": occurred.isoformat(),
                "produced_at": now_iso,
                "producer": gen.producer_name,
                "payload": {
                    "error_injection": "unrecognized_schema",
                    "corrupted": True,
                },
            }, False

        if (
            effective_dup_rate > 0
            and recent_events
            and hasattr(gen, "_rng")
            and gen._rng.random() < effective_dup_rate
        ):
            return gen._rng.choice(recent_events), None, False

        should_advance = bool(
            active_rides
            and (
                (max_rides is not None and rides_requested >= max_rides)
                or (hasattr(gen, "_rng") and gen._rng.random() < 0.65)
            )
        )

        if should_advance:
            ride_id = (
                gen._rng.choice(list(active_rides.keys()))
                if hasattr(gen, "_rng")
                else next(iter(active_rides))
            )
            state = active_rides[ride_id]
            step = state["step"]

            if step == RideEventType.REQUESTED:
                driver_id = f"drv_{gen._rng.randint(1000, 9999)}"
                state["driver_id"] = driver_id
                state["step"] = RideEventType.ACCEPTED
                evt = RideEvent(
                    event_id=gen._generate_id("EVT-"),
                    event_type=RideEventType.ACCEPTED,
                    schema_version=1,
                    occurred_at=occurred,
                    produced_at=now,
                    producer=gen.producer_name,
                    payload=RideAcceptedPayload(
                        ride_id=ride_id,
                        driver_id=driver_id,
                        eta_minutes=gen._rng.randint(3, 10),
                    ),
                )
            elif step == RideEventType.ACCEPTED:
                state["step"] = RideEventType.STARTED
                evt = RideEvent(
                    event_id=gen._generate_id("EVT-"),
                    event_type=RideEventType.STARTED,
                    schema_version=1,
                    occurred_at=occurred,
                    produced_at=now,
                    producer=gen.producer_name,
                    payload=RideStartedPayload(
                        ride_id=ride_id,
                        driver_id=state["driver_id"],
                        start_odometer_km=Decimal(str(gen._rng.randint(12000, 35000))),
                    ),
                )
            else:
                del active_rides[ride_id]
                if gen._rng.random() < simulate_cancellation_probability:
                    evt = RideEvent(
                        event_id=gen._generate_id("EVT-"),
                        event_type=RideEventType.CANCELLED,
                        schema_version=1,
                        occurred_at=occurred,
                        produced_at=now,
                        producer=gen.producer_name,
                        payload=RideCancelledPayload(
                            ride_id=ride_id,
                            cancelled_by="rider",
                            cancellation_reason="Trip cancelled by rider",
                            cancellation_fee="25.00",
                            currency="INR",
                        ),
                    )
                else:
                    distance = state["distance"]
                    final_fare = gen._calculate_fare(distance, Decimal("1.00"))
                    duration_sec = int(float(distance) * gen._rng.uniform(120, 180))
                    evt = RideEvent(
                        event_id=gen._generate_id("EVT-"),
                        event_type=RideEventType.COMPLETED,
                        schema_version=1,
                        occurred_at=occurred,
                        produced_at=now,
                        producer=gen.producer_name,
                        payload=RideCompletedPayload(
                            ride_id=ride_id,
                            driver_id=state["driver_id"],
                            fare_amount=f"{final_fare:.2f}",
                            distance_km=distance,
                            duration_seconds=duration_sec,
                            currency="INR",
                        ),
                    )
            return evt, None, False, state.get("correlation_id")

        req_event, distance = gen.generate_ride_requested(base_time=occurred)
        req_event = req_event.model_copy(update={"produced_at": now})
        ride_corr = generate_correlation_id()
        active_rides[req_event.ride_id] = {
            "distance": distance,
            "driver_id": None,
            "step": RideEventType.REQUESTED,
            "correlation_id": ride_corr,
        }
        return req_event, None, True, ride_corr

    try:
        while not shutdown_event.is_set():
            if max_rides is not None and rides_requested >= max_rides and not active_rides:
                break

            res_tuple = _next_realtime_event()
            if len(res_tuple) == 4:
                evt, malformed_record, started_new_ride, ride_corr = res_tuple
            else:
                evt, malformed_record, started_new_ride = res_tuple
                ride_corr = generate_correlation_id()
            if started_new_ride:
                rides_requested += 1

            events_generated += 1
            if malformed_record is not None:
                with bind_telemetry_context(correlation_id=ride_corr or generate_correlation_id()):
                    ok = (
                        pub.publish_raw_test_record(malformed_record, topic=topic)
                        if topic
                        else pub.publish_raw_test_record(malformed_record)
                    )
            else:
                assert evt is not None
                recent_events.append(evt)
                if len(recent_events) > 200:
                    recent_events.pop(0)
                with bind_telemetry_context(
                    correlation_id=ride_corr or generate_correlation_id(),
                    event_id=evt.event_id,
                    ride_id=evt.ride_id,
                ):
                    ok = pub.publish(evt, topic=topic) if topic else pub.publish(evt)

            if not ok:
                enqueue_rejections += 1
                logger.error("Enqueue rejected by producer queue. Halting continuous producer.")
                break

            if sleep_interval > 0:
                shutdown_event.wait(timeout=sleep_interval)
    finally:
        pub.flush()

    enqueued = getattr(pub, "enqueued_count", 0)
    acked = getattr(pub, "acknowledged_count", 0)
    failed = getattr(pub, "failed_count", 0)
    dry_run_cnt = getattr(
        pub,
        "dry_run_count",
        enqueued if getattr(pub, "dry_run", False) else 0,
    )
    outstanding = max(0, enqueued - (acked + failed))

    return ProducerRunResult(
        rides_requested=rides_requested,
        events_generated=events_generated,
        enqueue_rejections=enqueue_rejections,
        enqueued_count=enqueued,
        acknowledged_count=acked,
        failed_count=failed,
        outstanding_count=outstanding,
        dry_run_count=dry_run_cnt,
    )


def main() -> None:
    """CLI entry point for running the StreamForge producer pipeline."""
    settings = get_settings()
    default_rate = float(
        os.getenv("EVENTS_PER_SECOND")
        or os.getenv("GENERATOR_EVENTS_PER_SECOND")
        or settings.producer_target_rate_eps
    )
    default_anomalies = os.getenv("ENABLE_ANOMALIES", "false").lower() in ("true", "1", "yes")

    parser = argparse.ArgumentParser(
        description="StreamForge Kafka Producer Pipeline Runner"
    )
    parser.add_argument(
        "--rides", type=int, default=10, help="Number of rides to generate (ignored when --continuous)"
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=default_rate,
        help="Target events per second generation rate",
    )
    parser.add_argument(
        "--seed", type=int, default=None, help="Deterministic random seed"
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Run continuously until SIGINT/SIGTERM",
    )
    parser.add_argument(
        "--enable-anomalies",
        action="store_true",
        default=default_anomalies,
        help="Inject controlled duplicate/malformed events in dev/test environments",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run in standalone simulation mode without connecting to Kafka broker",
    )
    parser.add_argument(
        "--topic", type=str, default=None, help="Target Kafka topic"
    )
    parser.add_argument(
        "--log-level", type=str, default=settings.log_level, help="Logging level"
    )
    args = parser.parse_args()

    configure_structured_logging(
        service_name=settings.otel_service_name or "streamforge-producer",
        level=args.log_level,
        json_format=settings.log_json,
    )
    if settings.otel_enabled:
        configure_tracing(
            service_name=settings.otel_service_name or "streamforge-producer",
            environment=settings.environment,
            otlp_endpoint=settings.otel_exporter_otlp_endpoint,
        )

    if args.continuous:
        stop_event = threading.Event()
        metrics_server = None
        if settings.metrics_enabled:
            metrics_port = int(os.getenv("METRICS_PORT", "9102"))
            metrics_server = start_worker_metrics_server(port=metrics_port)

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info("Received signal %s; initiating graceful producer shutdown...", signum)
            stop_event.set()

        signal.signal(signal.SIGINT, _handle_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _handle_signal)

        logger.info(
            "Starting continuous StreamForge producer (rate=%.2f/s, anomalies=%s, dry_run=%s)",
            args.rate,
            args.enable_anomalies,
            args.dry_run,
        )
        try:
            result = run_continuous_pipeline(
                events_per_second=args.rate,
                seed=args.seed,
                dry_run=args.dry_run,
                topic=args.topic,
                enable_anomalies=args.enable_anomalies,
                stop_event=stop_event,
            )
        finally:
            if metrics_server is not None:
                metrics_server.stop()
    else:
        print(
            f"[*] Starting StreamForge Producer Runner (rides={args.rides}, rate={args.rate}/s, dry_run={args.dry_run})"
        )
        result = run_pipeline(
            rides=args.rides,
            events_per_second=args.rate,
            seed=args.seed,
            dry_run=args.dry_run,
            topic=args.topic,
        )

    print("[+] Producer Run Summary:")
    print(f"    Rides requested:     {result.rides_requested}")
    print(f"    Events generated:    {result.events_generated}")
    print(f"    Enqueued count:      {result.enqueued_count}")
    print(f"    Acknowledged count:  {result.acknowledged_count}")
    print(f"    Failed count:        {result.failed_count}")
    print(f"    Enqueue rejections:  {result.enqueue_rejections}")
    print(f"    Outstanding count:   {result.outstanding_count}")
    print(f"    Dry-run count:       {result.dry_run_count}")
    print(f"    Overall status:      {'SUCCESS' if result.succeeded else 'FAILED'}")

    sys.exit(0 if result.succeeded else 1)


if __name__ == "__main__":
    main()
