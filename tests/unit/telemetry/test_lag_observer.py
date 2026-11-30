"""
Unit tests for streamforge.telemetry.lag_observer.

Validates the decoupled BackgroundLagObserver and pure calculate_partition_lag
logic under mock conditions, including watermark edge cases, uninitialized partitions,
broker errors, single-flight skipping, thread safety, and final snapshot decoupling.
"""

import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional
from unittest.mock import MagicMock, call

import pytest
from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    OFFSET_INVALID,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, OffsetSpec

from streamforge.telemetry.lag_observer import (
    BackgroundLagObserver,
    calculate_partition_lag,
)


# --- Helper for Mock AdminClient ---

@dataclass
class MockTopicPartition:
    topic: str
    partition: int
    offset: int = OFFSET_INVALID
    error: Optional[Any] = None


def create_mock_admin(
    topic: str,
    group_id: str,
    partitions: int,
    low_offsets: Dict[int, int],
    high_offsets: Dict[int, int],
    committed_offsets: Dict[int, int],
    partition_errors: Optional[Dict[int, Any]] = None,
) -> MagicMock:
    """Creates a mock AdminClient configured with partition offsets and errors."""
    mock_admin = MagicMock(spec=AdminClient)

    def mock_list_offsets(requests, request_timeout=5.0):
        res_dict = {}
        for tp, spec in requests.items():
            p = tp.partition
            spec_name = spec.__class__.__name__
            offset_val = low_offsets.get(p, 0) if "Earliest" in spec_name else high_offsets.get(p, 0)
            fut = MagicMock()
            result_info = MagicMock()
            result_info.offset = offset_val
            fut.result.return_value = result_info
            res_dict[tp] = fut
        return res_dict

    def mock_list_consumer_group_offsets(cgtp_list, request_timeout=5.0):
        res_dict = {}
        for cgtp in cgtp_list:
            fut = MagicMock()
            tps = []
            for tp in cgtp.topic_partitions:
                p = tp.partition
                err = partition_errors.get(p) if partition_errors else None
                committed = committed_offsets.get(p, OFFSET_INVALID)
                tps.append(MockTopicPartition(tp.topic, p, offset=committed, error=err))
            cg_result = MagicMock()
            cg_result.topic_partitions = tps
            fut.result.return_value = cg_result
            res_dict[cgtp.group_id] = fut
        return res_dict

    mock_admin.list_offsets.side_effect = mock_list_offsets
    mock_admin.list_consumer_group_offsets.side_effect = mock_list_consumer_group_offsets
    return mock_admin


# --- Pure Function Tests: calculate_partition_lag ---

class TestCalculatePartitionLag:
    """Tests for the pure calculate_partition_lag helper."""

    def test_active_partition_with_lag(self):
        result = calculate_partition_lag(low=0, high=1000, committed=400)
        assert result["lowwater"] == 0
        assert result["highwater"] == 1000
        assert result["committed"] == 400
        assert result["effective_offset"] == 400
        assert result["status"] == "active"
        assert result["lag"] == 600

    def test_fully_caught_up(self):
        result = calculate_partition_lag(low=0, high=500, committed=500)
        assert result["committed"] == 500
        assert result["status"] == "active"
        assert result["lag"] == 0

    def test_committed_ahead_of_highwater(self):
        # Edge case: consumer committed ahead of highwater due to metadata timing
        result = calculate_partition_lag(low=0, high=500, committed=505)
        assert result["committed"] == 505
        assert result["status"] == "active"
        assert result["lag"] == 0

    def test_uninitialized_offset_invalid(self):
        result = calculate_partition_lag(low=0, high=250, committed=OFFSET_INVALID)
        assert result["committed"] is None
        assert result["effective_offset"] == 0
        assert result["status"] == "uninitialized"
        assert result["lag"] == 250

    def test_negative_committed_offset(self):
        result = calculate_partition_lag(low=100, high=300, committed=-1)
        assert result["committed"] is None
        assert result["effective_offset"] == 100
        assert result["status"] == "uninitialized"
        assert result["lag"] == 200

    def test_empty_partition(self):
        result = calculate_partition_lag(low=0, high=0, committed=0)
        assert result["committed"] == 0
        assert result["status"] == "active"
        assert result["lag"] == 0

    def test_nonzero_low_watermark_lag(self):
        result = calculate_partition_lag(low=500, high=1500, committed=800)
        assert result["lowwater"] == 500
        assert result["highwater"] == 1500
        assert result["committed"] == 800
        assert result["status"] == "active"
        assert result["lag"] == 700

    def test_invalid_negative_low_watermark_raises(self):
        with pytest.raises(ValueError, match="Invalid Kafka watermarks"):
            calculate_partition_lag(low=-1, high=100, committed=50)

    def test_invalid_high_below_low_raises(self):
        with pytest.raises(ValueError, match="Invalid Kafka watermarks"):
            calculate_partition_lag(low=100, high=50, committed=50)


# --- Initialization & Validation Tests ---

class TestBackgroundLagObserverInit:
    """Tests for observer initialization and parameter validation."""

    def test_valid_initialization(self):
        obs = BackgroundLagObserver(
            bootstrap_servers="localhost:9092",
            topic="rides",
            group_id="streamforge-workers",
            partitions=4,
            interval_seconds=0.5,
            request_timeout_seconds=2.0,
        )
        assert obs.bootstrap_servers == "localhost:9092"
        assert obs.topic == "rides"
        assert obs.group_id == "streamforge-workers"
        assert obs.partitions == 4
        assert obs.interval_seconds == 0.5
        assert obs.request_timeout_seconds == 2.0
        assert obs.samples == 0
        assert obs.failed_samples == 0
        assert obs.skipped_samples == 0
        assert obs.final_snapshot is None
        assert obs.last_error is None
        assert obs.peak_by_partition == {"0": 0, "1": 0, "2": 0, "3": 0}

    @pytest.mark.parametrize("partitions", [0, -1, -10])
    def test_invalid_partitions_raises(self, partitions):
        with pytest.raises(ValueError, match="partitions must be positive"):
            BackgroundLagObserver("localhost:9092", "rides", "grp", partitions=partitions)

    @pytest.mark.parametrize("interval", [0.0, -0.1, -5.0])
    def test_invalid_interval_raises(self, interval):
        with pytest.raises(ValueError, match="interval_seconds must be positive"):
            BackgroundLagObserver("localhost:9092", "rides", "grp", 4, interval_seconds=interval)

    @pytest.mark.parametrize("timeout", [0.0, -1.0, -0.01])
    def test_invalid_timeout_raises(self, timeout):
        with pytest.raises(ValueError, match="request_timeout_seconds must be positive"):
            BackgroundLagObserver("localhost:9092", "rides", "grp", 4, request_timeout_seconds=timeout)


# --- Synchronous Query Tests ---

class TestBackgroundLagObserverQuery:
    """Tests for out-of-band synchronous query_lag execution."""

    def test_query_lag_offset_parity(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=4,
            low_offsets={0: 0, 1: 0, 2: 0, 3: 0},
            high_offsets={0: 2500, 1: 2500, 2: 2500, 3: 2500},
            committed_offsets={0: 2000, 1: 1500, 2: 2500, 3: 1000},
        )
        obs = BackgroundLagObserver(
            "localhost:9092", "rides", "streamforge-workers", 4, admin_client=mock_admin
        )
        snap = obs.query_lag(is_final=False)

        assert snap["is_final"] is False
        assert snap["total_lag"] == 3000  # (500 + 1000 + 0 + 1500)
        assert snap["duration_ms"] >= 0.0
        assert snap["timestamp"] <= snap["end_timestamp"]

        p_data = snap["by_partition"]
        assert p_data[0]["lag"] == 500
        assert p_data[1]["lag"] == 1000
        assert p_data[2]["lag"] == 0
        assert p_data[3]["lag"] == 1500

    def test_query_lag_uninitialized_partitions(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 100},
            high_offsets={0: 500, 1: 600},
            committed_offsets={0: OFFSET_INVALID, 1: 400},
        )
        obs = BackgroundLagObserver(
            "localhost:9092", "rides", "streamforge-workers", 2, admin_client=mock_admin
        )
        snap = obs.query_lag(is_final=False)

        assert snap["by_partition"][0]["status"] == "uninitialized"
        assert snap["by_partition"][0]["committed"] is None
        assert snap["by_partition"][0]["lag"] == 500

        assert snap["by_partition"][1]["status"] == "active"
        assert snap["by_partition"][1]["committed"] == 400
        assert snap["by_partition"][1]["lag"] == 200
        assert snap["total_lag"] == 700

    def test_query_lag_broker_partition_error_raises_runtime_error(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 0},
            high_offsets={0: 100, 1: 100},
            committed_offsets={0: 50, 1: 50},
            partition_errors={1: "COORDINATOR_NOT_AVAILABLE"},
        )
        obs = BackgroundLagObserver(
            "localhost:9092", "rides", "streamforge-workers", 2, admin_client=mock_admin
        )
        with pytest.raises(RuntimeError, match="Broker returned partition error for rides\\[1\\]"):
            obs.query_lag()


# --- Background Thread & Single-Flight Tests ---

class TestBackgroundLagObserverThread:
    """Tests for background thread loop, single-flight guard, and telemetry tracking."""

    def test_background_sampling_loop_collects_samples(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 0},
            high_offsets={0: 100, 1: 200},
            committed_offsets={0: 50, 1: 120},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            2,
            interval_seconds=0.01,
            admin_client=mock_admin,
        )
        obs.start()
        start_wait = time.time()
        while time.time() - start_wait < 1.0 and obs.samples < 2:
            time.sleep(0.01)
        obs.stop()

        assert obs.samples >= 2
        assert obs.failed_samples == 0
        assert len(obs.sampling_durations_ms) == obs.samples
        assert len(obs.sampling_intervals) == obs.samples
        assert len(obs.snapshots) == obs.samples
        assert obs.peak_by_partition["0"] == 50
        assert obs.peak_by_partition["1"] == 80

    def test_background_sampling_error_resilience(self):
        mock_admin = MagicMock(spec=AdminClient)
        call_count = 0

        def failing_list_offsets(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count <= 2:
                raise ConnectionError("Transient network partition")
            fut = MagicMock()
            info = MagicMock()
            info.offset = 100
            fut.result.return_value = info
            return {TopicPartition("rides", 0): fut}

        def mock_cg(*args, **kwargs):
            fut = MagicMock()
            cg_res = MagicMock()
            cg_res.topic_partitions = [MockTopicPartition("rides", 0, offset=80, error=None)]
            fut.result.return_value = cg_res
            return {"streamforge-workers": fut}

        mock_admin.list_offsets.side_effect = failing_list_offsets
        mock_admin.list_consumer_group_offsets.side_effect = mock_cg

        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            interval_seconds=0.01,
            admin_client=mock_admin,
        )
        obs.start()
        time.sleep(0.05)
        obs.stop()

        assert obs.failed_samples >= 1
        assert obs.last_error is not None
        assert isinstance(obs.last_error, ConnectionError)

    def test_monotonic_scheduling_counts_missed_intervals_on_overrun(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 100},
            committed_offsets={0: 100},
        )
        original_list_offsets = mock_admin.list_offsets.side_effect

        def slow_list_offsets(*args, **kwargs):
            time.sleep(0.035)  # 35ms delay > 3 scheduled 10ms intervals
            return original_list_offsets(*args, **kwargs)

        mock_admin.list_offsets.side_effect = slow_list_offsets

        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            interval_seconds=0.01,  # 10 ms
            admin_client=mock_admin,
        )
        obs.start()
        start_wait = time.time()
        while time.time() - start_wait < 1.0 and obs.samples < 2:
            time.sleep(0.01)
        obs.stop()

        # Overrun of 35 ms with 10 ms interval genuinely misses scheduled intervals
        assert obs.skipped_samples >= 1
        assert obs.samples >= 1

    def test_take_final_snapshot_synchronization_with_active_query(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 100},
            committed_offsets={0: 100},
        )
        in_query = threading.Event()
        allow_query_finish = threading.Event()
        call_count = 0

        original_list_offsets = mock_admin.list_offsets.side_effect

        def blocking_list_offsets(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                in_query.set()
                allow_query_finish.wait(timeout=2.0)
            return original_list_offsets(*args, **kwargs)

        mock_admin.list_offsets.side_effect = blocking_list_offsets

        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            interval_seconds=0.005,
            admin_client=mock_admin,
        )
        obs.start()
        assert in_query.wait(timeout=1.0)
        assert obs.is_sampling is True

        final_result = None

        def call_final():
            nonlocal final_result
            final_result = obs.take_final_snapshot()

        t_final = threading.Thread(target=call_final)
        t_final.start()

        # Final snapshot thread should block waiting for _query_lock
        time.sleep(0.02)
        assert t_final.is_alive()

        allow_query_finish.set()
        t_final.join(timeout=1.0)
        obs.stop()

        assert not t_final.is_alive()
        assert final_result is not None
        assert final_result["is_final"] is True

    def test_take_final_snapshot_timeout_raises_timeout_error(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 100},
            committed_offsets={0: 100},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            admin_client=mock_admin,
        )
        # Hold _query_lock externally
        with obs._query_lock:
            with pytest.raises(TimeoutError, match="Timed out after 0.05 seconds waiting to acquire"):
                obs.take_final_snapshot(timeout=0.05)

    def test_stop_timeout_raises_runtime_error(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 100},
            committed_offsets={0: 100},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            admin_client=mock_admin,
        )
        hang_event = threading.Event()

        def uncooperative_task():
            hang_event.wait(timeout=2.0)

        obs._thread = threading.Thread(target=uncooperative_task, daemon=True)
        obs._thread.start()

        with pytest.raises(RuntimeError, match="thread failed to terminate within 0.05 seconds"):
            obs.stop(timeout=0.05)

        hang_event.set()
        obs._thread.join(timeout=1.0)


# --- Final Snapshot & Summary Tests ---

class TestFinalSnapshotAndSummary:
    """Tests for take_final_snapshot and get_summary arithmetic."""

    def test_take_final_snapshot_without_starting_thread(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 0},
            high_offsets={0: 2500, 1: 2500},
            committed_offsets={0: 2500, 1: 2500},
        )
        obs = BackgroundLagObserver(
            "localhost:9092", "rides", "streamforge-workers", 2, admin_client=mock_admin
        )
        snapshot = obs.take_final_snapshot()

        assert snapshot["is_final"] is True
        assert snapshot["total_lag"] == 0
        assert obs.samples == 1
        assert obs.final_snapshot == snapshot

    def test_take_final_snapshot_after_stop(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 500},
            committed_offsets={0: 500},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            interval_seconds=0.01,
            admin_client=mock_admin,
        )
        obs.start()
        time.sleep(0.02)
        obs.stop()

        initial_samples = obs.samples
        final_snap = obs.take_final_snapshot()
        assert final_snap["is_final"] is True
        assert obs.samples == initial_samples + 1
        assert obs.final_snapshot == final_snap

    def test_get_summary_arithmetic_consistency(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 0},
            high_offsets={0: 100, 1: 100},
            committed_offsets={0: 80, 1: 90},
        )
        obs = BackgroundLagObserver(
            "localhost:9092", "rides", "streamforge-workers", 2, admin_client=mock_admin
        )
        # Record 2 manual snapshots and 1 final snapshot
        snap1 = obs.query_lag()
        with obs._lock:
            obs._record_snapshot(snap1)
        snap2 = obs.query_lag()
        with obs._lock:
            obs._record_snapshot(snap2)
        obs.take_final_snapshot()

        summary = obs.get_summary()
        assert summary["samples"] == 3  # two manual recorded + one final snapshot
        assert summary["failed_samples"] == 0
        assert summary["skipped_samples"] == 0
        assert summary["final_total_lag"] == 30  # (20 + 10)
        assert summary["peak_by_partition"]["0"] == 20
        assert summary["peak_by_partition"]["1"] == 10

        # Check arithmetic relationship
        expected_total = sum(obs.sampling_durations_ms) / 1000.0
        assert summary["total_sampling_overhead_seconds"] == round(expected_total, 3)

    def test_lifecycle_start_stop_close_idempotent(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=1,
            low_offsets={0: 0},
            high_offsets={0: 10},
            committed_offsets={0: 10},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            1,
            interval_seconds=0.01,
            admin_client=mock_admin,
        )
        obs.start()
        # Calling start again while running should be a no-op
        obs.start()
        time.sleep(0.02)
        obs.stop()
        # Calling stop again should be safe
        obs.stop()
        obs.close()
        assert obs._admin is None


# --- Thread Safety & Concurrency Tests ---

class TestThreadSafety:
    """Tests thread safety under concurrent reader access while observer is running."""

    def test_concurrent_reads_during_background_sampling(self):
        mock_admin = create_mock_admin(
            topic="rides",
            group_id="streamforge-workers",
            partitions=2,
            low_offsets={0: 0, 1: 0},
            high_offsets={0: 1000, 1: 1000},
            committed_offsets={0: 800, 1: 850},
        )
        obs = BackgroundLagObserver(
            "localhost:9092",
            "rides",
            "streamforge-workers",
            2,
            interval_seconds=0.005,
            admin_client=mock_admin,
        )
        obs.start()

        errors = []

        def reader_task():
            for _ in range(50):
                try:
                    _ = obs.samples
                    _ = obs.failed_samples
                    _ = obs.skipped_samples
                    _ = obs.peak_by_partition
                    _ = obs.sampling_durations_ms
                    _ = obs.sampling_intervals
                    _ = obs.snapshots
                    _ = obs.final_snapshot
                    _ = obs.get_summary()
                    time.sleep(0.001)
                except Exception as ex:
                    errors.append(ex)

        threads = [threading.Thread(target=reader_task) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        obs.stop()
        obs.close()

        assert not errors, f"Concurrent property access caused exceptions: {errors}"
