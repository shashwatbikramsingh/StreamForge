"""
Decoupled Kafka Partition Lag Observer.

Collects partition low/high watermarks and consumer group committed offsets
out-of-band using a dedicated AdminClient and a single-flight background sampling loop.
Never interacts with or blocks the primary Kafka Consumer instance.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    OFFSET_INVALID,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, OffsetSpec

from streamforge.telemetry.metrics import get_metrics

logger = logging.getLogger("streamforge.telemetry.lag_observer")


def calculate_partition_lag(
    low: int,
    high: int,
    committed: int,
) -> Dict[str, Any]:
    """Calculate consumer lag using Kafka next-offset semantics."""
    if low < 0 or high < low:
        raise ValueError(f"Invalid Kafka watermarks: low={low}, high={high}")
    if committed == OFFSET_INVALID or committed < 0:
        effective_offset = low
        status = "uninitialized"
        committed_value = None
    else:
        effective_offset = committed
        status = "active"
        committed_value = committed
    return {
        "lowwater": low,
        "highwater": high,
        "committed": committed_value,
        "effective_offset": effective_offset,
        "status": status,
        "lag": max(0, high - effective_offset),
    }


class BackgroundLagObserver:
    """
    Decoupled out-of-band partition lag observer.

    Runs on a dedicated background thread using its own AdminClient instance.
    Collects partition lag via batched administrative RPCs without touching
    or blocking the worker's Consumer instance.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        partitions: int,
        interval_seconds: float = 1.0,
        request_timeout_seconds: float = 5.0,
        admin_client: Optional[AdminClient] = None,
    ):
        if partitions <= 0:
            raise ValueError("partitions must be positive")
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        if request_timeout_seconds <= 0:
            raise ValueError("request_timeout_seconds must be positive")

        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.partitions = partitions
        self.interval_seconds = interval_seconds
        self.request_timeout_seconds = request_timeout_seconds

        # AdminClient injection for hermetic unit testing
        self._admin: Optional[AdminClient] = admin_client
        self._owns_admin: bool = admin_client is None

        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()  # Protects metrics, snapshots, and state
        self._query_lock = threading.Lock()  # Serializes AdminClient queries
        self._is_sampling: bool = False  # In-flight query flag

        # Telemetry metrics
        self._samples: int = 0
        self._failed_samples: int = 0
        self._skipped_samples: int = 0
        self._sampling_durations_ms: List[float] = []
        self._sampling_intervals: List[Tuple[float, float]] = []
        self._peak_by_partition: Dict[str, int] = {
            str(p): 0 for p in range(partitions)
        }
        self._snapshots: List[Dict[str, Any]] = []
        self._final_snapshot: Optional[Dict[str, Any]] = None
        self._last_error: Optional[Exception] = None

    def start(self) -> None:
        """Starts the background lag observation thread."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                logger.warning("BackgroundLagObserver is already running.")
                return

            if self._admin is None:
                self._admin = AdminClient(
                    {"bootstrap.servers": self.bootstrap_servers}
                )

            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name=f"streamforge-lag-observer-{self.topic}",
                daemon=True,
            )
            self._thread.start()
            logger.info(
                "Started BackgroundLagObserver for topic '%s' (group '%s', interval %.2fs)",
                self.topic,
                self.group_id,
                self.interval_seconds,
            )

    def _run_loop(self) -> None:
        """
        Periodic background sampling loop with monotonic-time scheduling
        and single-flight query execution.
        """
        next_sample_time = time.monotonic() + self.interval_seconds

        while not self._stop_event.is_set():
            now = time.monotonic()
            time_to_wait = next_sample_time - now

            if time_to_wait > 0:
                if self._stop_event.wait(timeout=time_to_wait):
                    break

            if self._stop_event.is_set():
                break

            # Acquire query lock to guarantee exclusive access to AdminClient
            with self._query_lock:
                if self._stop_event.is_set():
                    break
                with self._lock:
                    self._is_sampling = True

                try:
                    snapshot = self.query_lag(is_final=False)
                    with self._lock:
                        self._record_snapshot(snapshot)
                except Exception as exc:
                    with self._lock:
                        self._failed_samples += 1
                        self._last_error = exc
                    get_metrics().kafka_lag_observer_failures_total.labels(
                        topic=self.topic,
                        group=self.group_id,
                    ).inc()
                    logger.warning("Background lag observation cycle failed: %s", exc)
                finally:
                    with self._lock:
                        self._is_sampling = False

            # Query complete. Check whether query duration overran scheduled intervals
            completion_time = time.monotonic()
            next_sample_time += self.interval_seconds
            if completion_time > next_sample_time:
                missed_intervals = (
                    int((completion_time - next_sample_time) // self.interval_seconds)
                    + 1
                )
                with self._lock:
                    self._skipped_samples += missed_intervals
                next_sample_time += missed_intervals * self.interval_seconds
                logger.debug(
                    "Lag observation cycle overrun: skipped %d missed scheduled interval(s).",
                    missed_intervals,
                )

    def query_lag(
        self,
        is_final: bool = False,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Queries broker-level partition lag out-of-band using AdminClient.

        This call is completely decoupled from the consumer worker and can be
        executed while the background thread is running, stopped, or unstarted.
        """
        admin = self._get_admin()
        t_start = time.perf_counter()
        req_timeout = timeout if timeout is not None else self.request_timeout_seconds

        # 1. Batch query earliest offsets (low watermarks) across all partitions
        earliest_req = {
            TopicPartition(self.topic, p): OffsetSpec.earliest()
            for p in range(self.partitions)
        }
        earliest_futures = admin.list_offsets(
            earliest_req,
            request_timeout=req_timeout,
        )

        # 2. Batch query latest offsets (high watermarks) across all partitions
        latest_req = {
            TopicPartition(self.topic, p): OffsetSpec.latest()
            for p in range(self.partitions)
        }
        latest_futures = admin.list_offsets(
            latest_req,
            request_timeout=req_timeout,
        )

        # 3. Batch query consumer group committed offsets
        cgtp = ConsumerGroupTopicPartitions(
            self.group_id,
            [TopicPartition(self.topic, p) for p in range(self.partitions)],
        )
        cg_futures = admin.list_consumer_group_offsets(
            [cgtp],
            request_timeout=req_timeout,
        )

        # Await all futures
        earliest_offsets: Dict[int, int] = {}
        for tp, fut in earliest_futures.items():
            res = fut.result()
            earliest_offsets[tp.partition] = res.offset

        latest_offsets: Dict[int, int] = {}
        for tp, fut in latest_futures.items():
            res = fut.result()
            latest_offsets[tp.partition] = res.offset

        cg_result = cg_futures[self.group_id].result()
        committed_offsets: Dict[int, int] = {}
        for tp in cg_result.topic_partitions:
            if tp.error is not None:
                raise RuntimeError(
                    f"Broker returned partition error for {tp.topic}[{tp.partition}]: {tp.error}"
                )
            committed_offsets[tp.partition] = tp.offset

        t_end = time.perf_counter()
        duration_ms = (t_end - t_start) * 1000.0

        by_partition: Dict[int, Dict[str, Any]] = {}
        total_lag = 0
        for p in range(self.partitions):
            low = earliest_offsets[p]
            high = latest_offsets[p]
            committed = committed_offsets.get(p, OFFSET_INVALID)
            part_lag = calculate_partition_lag(low, high, committed)
            by_partition[p] = part_lag
            total_lag += part_lag["lag"]

        return {
            "timestamp": t_start,
            "end_timestamp": t_end,
            "duration_ms": round(duration_ms, 3),
            "total_lag": total_lag,
            "by_partition": by_partition,
            "is_final": is_final,
        }

    def _record_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """Records snapshot data under mutex (internal helper)."""
        self._samples += 1
        duration_ms = snapshot["duration_ms"]
        t_start = snapshot["timestamp"]
        t_end = snapshot["end_timestamp"]

        self._sampling_durations_ms.append(duration_ms)
        self._sampling_intervals.append((t_start, t_end))
        self._snapshots.append(snapshot)

        for p, p_data in snapshot["by_partition"].items():
            pkey = str(p)
            current_peak = self._peak_by_partition.get(pkey, 0)
            self._peak_by_partition[pkey] = max(current_peak, p_data["lag"])

        try:
            get_metrics().record_lag_snapshot(self.topic, self.group_id, snapshot)
        except Exception:
            pass

    def take_final_snapshot(self, timeout: Optional[float] = None) -> Dict[str, Any]:
        """
        Explicitly performs one final synchronous observation.

        Synchronized via _query_lock so it cannot execute concurrently with a background
        query. Honors the specified timeout for both lock acquisition and broker RPCs.
        Does not depend on the background thread still running.
        Can be called before or after stop().
        """
        lock_timeout = timeout if timeout is not None else -1
        acquired = self._query_lock.acquire(timeout=lock_timeout)
        if not acquired:
            raise TimeoutError(
                f"Timed out after {timeout} seconds waiting to acquire query lock for final lag snapshot"
            )
        try:
            snapshot = self.query_lag(is_final=True, timeout=timeout)
            with self._lock:
                self._final_snapshot = snapshot
                self._record_snapshot(snapshot)
        finally:
            self._query_lock.release()

        logger.info(
            "Final lag snapshot captured: total_lag=%d across %d partitions",
            snapshot["total_lag"],
            self.partitions,
        )
        return snapshot

    def stop(self, timeout: float = 5.0) -> None:
        """
        Stops background sampling and joins the observer thread within timeout.

        Raises RuntimeError if the background thread fails to terminate within timeout.
        Does not close the AdminClient, permitting a subsequent take_final_snapshot().
        To release all client resources, call close().
        """
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
            if thread.is_alive():
                raise RuntimeError(
                    f"BackgroundLagObserver thread failed to terminate within {timeout} seconds"
                )
            logger.debug("BackgroundLagObserver thread stopped cleanly.")

    def close(self) -> None:
        """Stops the thread and releases the owned AdminClient instance."""
        try:
            self.stop(timeout=5.0)
        finally:
            with self._lock:
                # Confluent AdminClient releases its handle on garbage collection
                self._admin = None

    def _get_admin(self) -> AdminClient:
        """Returns the active AdminClient or creates one if needed."""
        with self._lock:
            if self._admin is None:
                self._admin = AdminClient(
                    {"bootstrap.servers": self.bootstrap_servers}
                )
            return self._admin

    # --- Thread-Safe Telemetry Properties ---

    @property
    def samples(self) -> int:
        with self._lock:
            return self._samples

    @property
    def failed_samples(self) -> int:
        with self._lock:
            return self._failed_samples

    @property
    def skipped_samples(self) -> int:
        with self._lock:
            return self._skipped_samples

    @property
    def is_sampling(self) -> bool:
        with self._lock:
            return self._is_sampling

    @property
    def peak_by_partition(self) -> Dict[str, int]:
        with self._lock:
            return dict(self._peak_by_partition)

    @property
    def sampling_durations_ms(self) -> List[float]:
        with self._lock:
            return list(self._sampling_durations_ms)

    @property
    def sampling_intervals(self) -> List[Tuple[float, float]]:
        with self._lock:
            return list(self._sampling_intervals)

    @property
    def snapshots(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._snapshots)

    @property
    def final_snapshot(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._final_snapshot

    @property
    def last_error(self) -> Optional[Exception]:
        with self._lock:
            return self._last_error

    def get_summary(self) -> Dict[str, Any]:
        """Returns an aggregated telemetry summary dictionary."""
        with self._lock:
            durations = list(self._sampling_durations_ms)
            sample_count = len(durations)
            total_seconds = sum(durations) / 1000.0
            mean_ms = sum(durations) / sample_count if sample_count else 0.0

            return {
                "samples": self._samples,
                "failed_samples": self._failed_samples,
                "skipped_samples": self._skipped_samples,
                "total_sampling_overhead_seconds": round(total_seconds, 3),
                "mean_sample_duration_ms": round(mean_ms, 3),
                "peak_by_partition": dict(self._peak_by_partition),
                "final_snapshot": self._final_snapshot,
                "final_total_lag": (
                    self._final_snapshot["total_lag"]
                    if self._final_snapshot is not None
                    else None
                ),
            }
