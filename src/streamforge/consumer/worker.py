"""
StreamForge — Kafka Stream Consumer Worker
Specification: streamforge_docs/adr/0001-mvp-baseline-decisions.md (Decisions 2, 3, 5) & RULES.md

Core invariants:
1. At-least-once delivery with manual offset commitment (enable.auto.commit = false).
2. Kafka source partition offsets are committed ONLY AFTER the downstream database transaction
   (processed_events or dead_letter_events) is durable.
3. If an unhandled failure occurs during processing, the offset is NOT committed, ensuring
   re-delivery on consumer restart.
4. Quarantined messages (DLQ) commit the offset once stored in dead_letter_events to prevent
   partition head-of-line blocking while maintaining complete audit trails.
"""

import logging
import time
from dataclasses import dataclass
from typing import Optional, Dict, Any, List, Tuple, Set
from opentelemetry.trace import SpanKind
from streamforge.config.settings import Settings, get_settings
from streamforge.events.deserializer import deserialize_kafka_value
from streamforge.processor.engine import (
    StreamProcessor,
    ProcessResult,
    RawMessageItem,
    BatchProcessResult,
)
from streamforge.telemetry.context import (
    bind_telemetry_context,
    extract_kafka_headers,
    generate_correlation_id,
)
from streamforge.telemetry.metrics import get_metrics
from streamforge.telemetry.tracing import trace_span

logger = logging.getLogger(__name__)

try:
    import confluent_kafka
    CONFLUENT_KAFKA_AVAILABLE = True
except ImportError:
    CONFLUENT_KAFKA_AVAILABLE = False


def _is_kafka_eof_error(err: Any) -> bool:
    """Return True if the Kafka message error indicates EOF (end of partition)."""
    if err is None:
        return False
    if getattr(err, "is_eof", False):
        return True
    if hasattr(err, "code") and callable(err.code):
        eof_code = (
            getattr(confluent_kafka.KafkaError, "_PARTITION_EOF", -191)
            if (CONFLUENT_KAFKA_AVAILABLE and hasattr(confluent_kafka, "KafkaError"))
            else -191
        )
        return err.code() == eof_code
    return False


def _is_kafka_discovery_error(err: Any) -> bool:
    """Return True if the Kafka error is a transient topic/partition discovery status."""
    if err is None:
        return False
    if hasattr(err, "code") and callable(err.code):
        err_code = err.code()
        ignorable_discovery_codes = {
            getattr(confluent_kafka.KafkaError, "UNKNOWN_TOPIC_OR_PART", 3)
            if (CONFLUENT_KAFKA_AVAILABLE and hasattr(confluent_kafka, "KafkaError"))
            else 3,
            getattr(confluent_kafka.KafkaError, "_UNKNOWN_TOPIC", -188)
            if (CONFLUENT_KAFKA_AVAILABLE and hasattr(confluent_kafka, "KafkaError"))
            else -188,
            getattr(confluent_kafka.KafkaError, "_UNKNOWN_PARTITION", -190)
            if (CONFLUENT_KAFKA_AVAILABLE and hasattr(confluent_kafka, "KafkaError"))
            else -190,
        }
        return err_code in ignorable_discovery_codes
    return False


@dataclass(frozen=True)
class StageTiming:
    """Decoupled stage breakdown for a single consumer event loop iteration (in milliseconds)."""
    poll_ms: float
    validation_ms: float
    db_persist_ms: float
    offset_commit_ms: float
    total_processing_ms: float


class MockMessage:
    """Mock Kafka message for hermetic unit testing and dry-run operation."""

    def __init__(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[bytes],
        value: bytes,
        error: Optional[Exception] = None,
        headers: Optional[Any] = None,
    ):
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._error = error
        self._headers = headers

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> Optional[bytes]:
        return self._key

    def value(self) -> bytes:
        return self._value

    def error(self) -> Optional[Exception]:
        return self._error

    def headers(self) -> Optional[Any]:
        return self._headers


class StreamConsumerWorker:
    """
    Kafka consumer worker coordinating message polling, processor handoff,
    and post-persistence manual offset commits.
    """

    def __init__(
        self,
        processor: StreamProcessor,
        topic: Optional[str] = None,
        settings: Optional[Settings] = None,
        consumer_config: Optional[Dict[str, Any]] = None,
        dry_run: bool = False,
    ):
        self.processor = processor
        self.settings = settings or get_settings()
        self.topic = topic or self.settings.kafka_topic_rides
        self.dry_run = dry_run
        self.is_running = False
        self.messages_processed = 0
        self.messages_committed = 0

        self.committed_offsets: Dict[str, int] = {}  # key: f"{topic}:{partition}" -> offset
        self.assigned_partitions: Set[Tuple[str, int]] = set()
        self._in_memory_queue: List[MockMessage] = []
        self._consumer = None

        # Prevent processing later offsets after an uncommitted failure.
        self._halted = False
        self._halt_reason: Optional[str] = None
        self.last_stage_timing: Optional[StageTiming] = None

        # Explicit dry-run mode is permitted for tests and offline development.
        if self.dry_run:
            logger.info("StreamConsumerWorker initialized in explicit dry-run mode.")
        else:
            # Never silently convert a production consumer into dry-run mode.
            if not CONFLUENT_KAFKA_AVAILABLE:
                raise RuntimeError(
                    "confluent-kafka is not installed. "
                    "Install the dependency or explicitly enable dry_run=True."
                )

            if self.settings.kafka_enable_auto_commit is not False:
                raise ValueError(
                    "Automatic Kafka offset commits must remain disabled."
                )

            # These settings protect our at-least-once delivery guarantee and cooperative rebalancing.
            protected_config = {
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "partition.assignment.strategy": "cooperative-sticky",
                "group.protocol": "classic",
            }

            overrides = consumer_config or {}

            # Reject attempts to weaken our delivery guarantees or assignment strategy.
            for key, required_value in protected_config.items():
                if key in overrides and overrides[key] != required_value:
                    raise ValueError(
                        f"Unsafe consumer configuration override: '{key}' must be {required_value}, "
                        f"got {overrides[key]}."
                    )

            base_config = {
                "bootstrap.servers": self.settings.kafka_bootstrap_servers,
                "group.id": self.settings.kafka_consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "partition.assignment.strategy": "cooperative-sticky",
                "group.protocol": "classic",
            }
            if consumer_config:
                base_config.update(consumer_config)
            base_config.update(protected_config)
            self.consumer_config = base_config

            try:
                self._consumer = confluent_kafka.Consumer(base_config)
                self._consumer.subscribe(
                    [self.topic],
                    on_assign=self._on_partitions_assigned,
                    on_revoke=self._on_partitions_revoked,
                    on_lost=self._on_partitions_lost,
                )
                self.is_running = True
            except Exception as e:
                logger.error("Failed to initialize confluent_kafka.Consumer: %s", e)
                raise RuntimeError(f"Failed to initialize Kafka consumer: {e}") from e

    def inject_mock_message(
        self,
        payload_bytes: bytes,
        topic: Optional[str] = None,
        partition: int = 0,
        offset: int = 0,
        key: Optional[bytes] = None,
        error: Optional[Exception] = None,
        headers: Optional[Any] = None,
    ):
        """Inject a mock message into the queue for hermetic unit testing."""
        msg = MockMessage(
            topic=topic or self.topic,
            partition=partition,
            offset=offset,
            key=key,
            value=payload_bytes,
            error=error,
            headers=headers,
        )
        self._in_memory_queue.append(msg)

    # -------------------------------------------------------------------------
    # Cooperative Rebalance Callbacks (Milestone 3)
    # -------------------------------------------------------------------------

    def _on_partitions_assigned(self, consumer: Any, partitions: List[Any]) -> None:
        """
        Handle incremental partition assignment under cooperative-sticky protocol.
        Adds assigned partitions without clearing existing assignments.
        """
        logger.info(
            "Cooperative partition assignment received for %d partitions: %s",
            len(partitions),
            [(getattr(p, "topic", self.topic), getattr(p, "partition", p)) for p in partitions],
        )
        try:
            if not hasattr(consumer, "incremental_assign") or not callable(consumer.incremental_assign):
                raise RuntimeError(
                    "Consumer instance does not support required incremental_assign API for cooperative rebalancing."
                )
            consumer.incremental_assign(partitions)

            self.assigned_partitions.update(
                (getattr(p, "topic", self.topic), getattr(p, "partition", p))
                for p in partitions
            )
        except Exception as e:
            self._halted = True
            self._halt_reason = f"Fatal error during incremental partition assignment: {e}"
            logger.error(self._halt_reason, exc_info=True)
            raise

    def _on_partitions_revoked(self, consumer: Any, partitions: List[Any]) -> None:
        """
        Handle incremental partition revocation under cooperative-sticky protocol.
        Removes only the revoked partitions from assigned_partitions.
        """
        revoked = {
            (getattr(p, "topic", self.topic), getattr(p, "partition", p))
            for p in partitions
        }
        logger.info(
            "Cooperative partition revocation received for %d partitions: %s",
            len(partitions),
            sorted(list(revoked)),
        )
        # Update local tracking before calling librdkafka so worker does not retain stale ownership
        # even if incremental_unassign raises an exception.
        self.assigned_partitions.difference_update(revoked)
        try:
            if not hasattr(consumer, "incremental_unassign") or not callable(consumer.incremental_unassign):
                raise RuntimeError(
                    "Consumer instance does not support required incremental_unassign API for cooperative rebalancing."
                )
            consumer.incremental_unassign(partitions)
        except Exception as e:
            self._halted = True
            self._halt_reason = f"Fatal error during incremental partition unassignment: {e}"
            logger.error(self._halt_reason, exc_info=True)
            raise

    def _on_partitions_lost(self, consumer: Any, partitions: List[Any]) -> None:
        """
        Handle abnormal loss of partition ownership (e.g. heartbeat/session timeout).
        CRITICAL: Never commit offsets in on_lost, as partitions may already be owned
        and advanced by another consumer.
        """
        lost = {
            (getattr(p, "topic", self.topic), getattr(p, "partition", p))
            for p in partitions
        }
        logger.warning(
            "Lost ownership of %d Kafka partitions (rebalance/timeout): %s",
            len(partitions),
            sorted(list(lost)),
        )
        self.assigned_partitions.difference_update(lost)
        try:
            if not hasattr(consumer, "incremental_unassign") or not callable(consumer.incremental_unassign):
                raise RuntimeError(
                    "Consumer instance does not support required incremental_unassign API for cooperative rebalancing."
                )
            consumer.incremental_unassign(partitions)
        except Exception as e:
            self._halted = True
            self._halt_reason = f"Fatal error during incremental partition unassignment on lost partitions: {e}"
            logger.error(self._halt_reason, exc_info=True)
            raise

    def poll_and_process(
        self,
        timeout_seconds: float = 1.0,
    ) -> Optional[ProcessResult]:
        """
        Poll one Kafka message, validate its JSON representation,
        hand it to the processor, and commit only after durable processing.

        A processing or commit failure halts this worker so that a later
        message cannot cause the failed message's offset to be skipped.
        """
        if self._halted:
            raise RuntimeError(
                "Consumer worker is halted after an uncommitted failure. "
                "Close and recreate the worker to resume from Kafka's "
                "last committed offset. "
                f"Reason: {self._halt_reason}"
            )

        if timeout_seconds < 0:
            raise ValueError("timeout_seconds must be non-negative.")

        t_iter_start = time.perf_counter()

        # STEP 1: Retrieve one message.
        t_poll_start = time.perf_counter()
        if self.dry_run:
            if not self._in_memory_queue:
                return None
            msg = self._in_memory_queue.pop(0)
        else:
            if self._consumer is None:
                raise RuntimeError(
                    "Kafka consumer is not initialized."
                )
            try:
                msg = self._consumer.poll(timeout=timeout_seconds)
            except Exception as e:
                logger.error("Error while polling Kafka: %s", e)
                raise
        t_poll_end = time.perf_counter()
        poll_ms = max(0.0, (t_poll_end - t_poll_start) * 1000.0)

        if msg is None:
            return None

        # Check for Kafka-level delivery errors
        if msg.error() is not None:
            err = msg.error()
            if _is_kafka_eof_error(err):
                logger.debug(
                    "Reached end of partition: %s [%s] @ offset %s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )
                return None

            if _is_kafka_discovery_error(err):
                logger.debug(
                    "Transient Kafka topic/partition discovery status: %s",
                    err,
                )
                return None

            # Surface other Kafka message errors instead of silently swallowing
            logger.error("Consumer received error from Kafka broker: %s", err)
            raise RuntimeError(f"Kafka message error: {err}")

        raw_hdrs = msg.headers() if hasattr(msg, "headers") and callable(msg.headers) else None
        hdr_ctx = extract_kafka_headers(raw_hdrs)
        corr_id = hdr_ctx["correlation_id"] or generate_correlation_id()

        # STEP 1: Deserialize & process inside trace/correlation scope.
        with bind_telemetry_context(
            correlation_id=corr_id,
            event_id=hdr_ctx.get("event_id"),
            ride_id=hdr_ctx.get("ride_id"),
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
        ):
            with trace_span(
                "kafka.consume",
                parent_context=hdr_ctx.get("otel_context"),
                kind=SpanKind.CONSUMER,
                attributes={
                    "messaging.system": "kafka",
                    "messaging.destination.name": msg.topic(),
                    "messaging.kafka.partition": msg.partition(),
                    "messaging.kafka.offset": msg.offset(),
                    "correlation_id": corr_id,
                },
            ):
                try:
                    deserialization_result = deserialize_kafka_value(
                        msg.value()
                    )
                    # STEP 2: Route according to deserialization outcome.
                    if deserialization_result.succeeded:
                        if deserialization_result.payload is None:
                            raise RuntimeError(
                                "Deserializer succeeded without producing a JSON object."
                            )
                        # Valid JSON object: perform semantic schema validation.
                        result = self.processor.process_raw_message(
                            raw_message=deserialization_result.payload,
                            source_partition=msg.partition(),
                            source_offset=msg.offset(),
                            source_topic=msg.topic(),
                        )
                    else:
                        # Invalid transport representation: write directly to DLQ.
                        result = self.processor.process_deserialization_failure(
                            result=deserialization_result,
                            source_topic=msg.topic(),
                            source_partition=msg.partition(),
                            source_offset=msg.offset(),
                        )
                    # STEP 3: Processing or quarantine completed successfully.
                    self.messages_processed += 1

                    # STEP 4: Commit only after repository operation succeeds.
                    t_commit_start = time.perf_counter()
                    self._commit_offset(msg)
                    t_commit_end = time.perf_counter()
                    commit_ms = max(0.0, (t_commit_end - t_commit_start) * 1000.0)

                    val_ms = getattr(self.processor, "last_validation_ms", 0.0)
                    db_ms = getattr(self.processor, "last_db_persist_ms", 0.0)
                    total_proc_ms = max(0.0, (time.perf_counter() - t_iter_start) * 1000.0)

                    self.last_stage_timing = StageTiming(
                        poll_ms=round(poll_ms, 3),
                        validation_ms=round(val_ms, 3),
                        db_persist_ms=round(db_ms, 3),
                        offset_commit_ms=round(commit_ms, 3),
                        total_processing_ms=round(total_proc_ms, 3),
                    )
                    metrics = get_metrics()
                    metrics.record_stage_timing(self.last_stage_timing)
                    metrics.consumer_halted.labels(topic=self.topic).set(0)
                    return result
                except Exception as e:
                    self._halted = True
                    self._halt_reason = (
                        f"Processing/commit failure at {msg.topic()} [{msg.partition()}] "
                        f"offset {msg.offset()}: {e}"
                    )
                    get_metrics().consumer_halted.labels(topic=self.topic).set(1)
                    logger.error(
                        "Halting consumer worker due to unhandled processing/storage failure: %s",
                        self._halt_reason,
                        exc_info=True,
                    )
                    raise

    def poll_and_process_batch(
        self,
        max_batch_size: int = 50,
        timeout_seconds: float = 0.1,
        *,
        batch_size: Optional[int] = None,
        batch_timeout_ms: Optional[float] = None,
    ) -> Optional[BatchProcessResult]:
        """
        Poll Kafka messages up to max_batch_size (or until timeout_seconds elapses),
        convert records into RawMessageItem objects, pass the batch to
        StreamProcessor.process_batch(), and commit per-partition highest contiguous
        delivered offsets only after durable persistence and DLQ handling.

        A processing or commit failure halts this worker so that subsequent messages
        cannot advance offsets past unhandled records, preserving at-least-once delivery.
        """
        if self._halted:
            raise RuntimeError(
                "Consumer worker is halted after an uncommitted failure. "
                "Close and recreate the worker to resume from Kafka's "
                "last committed offset. "
                f"Reason: {self._halt_reason}"
            )

        if batch_size is not None:
            max_batch_size = batch_size
        if batch_timeout_ms is not None:
            timeout_seconds = batch_timeout_ms / 1000.0

        if max_batch_size <= 0:
            raise ValueError("max_batch_size must be positive.")
        if timeout_seconds < 0:
            raise ValueError("timeout_seconds must be non-negative.")

        t_iter_start = time.perf_counter()

        # STEP 1: Retrieve batch of messages
        t_poll_start = time.perf_counter()
        raw_msgs = []
        if self.dry_run:
            count = min(max_batch_size, len(self._in_memory_queue))
            for _ in range(count):
                raw_msgs.append(self._in_memory_queue.pop(0))
        else:
            if self._consumer is None:
                raise RuntimeError("Kafka consumer is not initialized.")
            try:
                # Use native consume() to retrieve up to max_batch_size messages
                raw_msgs = self._consumer.consume(
                    num_messages=max_batch_size,
                    timeout=timeout_seconds,
                )
            except Exception as e:
                logger.error("Error while polling Kafka in batch: %s", e)
                raise

        t_poll_end = time.perf_counter()
        poll_ms = max(0.0, (t_poll_end - t_poll_start) * 1000.0)

        if not raw_msgs:
            return None

        # Filter and validate polled messages
        valid_msgs = []
        for msg in raw_msgs:
            if msg.error() is not None:
                err = msg.error()
                if _is_kafka_eof_error(err):
                    logger.debug(
                        "Reached end of partition: %s [%s] @ offset %s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                    )
                    continue

                if _is_kafka_discovery_error(err):
                    logger.debug(
                        "Transient Kafka topic/partition discovery status in batch: %s",
                        err,
                    )
                    continue

                logger.error("Consumer received error from Kafka broker in batch: %s", err)
                raise RuntimeError(f"Kafka message error: {err}")

            valid_msgs.append(msg)

        if not valid_msgs:
            return None

        # STEP 2: Convert Kafka messages into RawMessageItem objects with header trace/correlation propagation
        raw_items: List[RawMessageItem] = []
        first_hdr_ctx: Optional[Dict[str, Any]] = None
        for msg in valid_msgs:
            try:
                raw_hdrs = msg.headers() if hasattr(msg, "headers") and callable(msg.headers) else None
                hdr_ctx = extract_kafka_headers(raw_hdrs)
                if first_hdr_ctx is None:
                    first_hdr_ctx = hdr_ctx
                corr_id = hdr_ctx.get("correlation_id") or generate_correlation_id()
                deserialization_result = deserialize_kafka_value(msg.value())
                if deserialization_result.succeeded:
                    raw_items.append(
                        RawMessageItem(
                            raw_payload=deserialization_result.payload,
                            source_partition=msg.partition(),
                            source_offset=msg.offset(),
                            source_topic=msg.topic(),
                            correlation_id=corr_id,
                            trace_id=hdr_ctx.get("trace_id"),
                        )
                    )
                else:
                    raw_items.append(
                        RawMessageItem(
                            deserialization_result=deserialization_result,
                            source_partition=msg.partition(),
                            source_offset=msg.offset(),
                            source_topic=msg.topic(),
                            correlation_id=corr_id,
                            trace_id=hdr_ctx.get("trace_id"),
                        )
                    )
            except Exception as e:
                self._halted = True
                self._halt_reason = (
                    f"Fatal deserializer failure at {msg.topic()} [{msg.partition()}] offset {msg.offset()}: {e}"
                )
                get_metrics().consumer_halted.labels(topic=self.topic).set(1)
                logger.error(self._halt_reason, exc_info=True)
                raise

        batch_corr = (first_hdr_ctx or {}).get("correlation_id") or (
            raw_items[0].correlation_id if raw_items else generate_correlation_id()
        )
        batch_parent_ctx = (first_hdr_ctx or {}).get("otel_context")

        with bind_telemetry_context(
            correlation_id=batch_corr,
            topic=self.topic,
        ):
            with trace_span(
                "kafka.consume_batch",
                parent_context=batch_parent_ctx,
                kind=SpanKind.CONSUMER,
                attributes={
                    "messaging.system": "kafka",
                    "messaging.destination.name": self.topic,
                    "messaging.batch.message_count": len(valid_msgs),
                    "correlation_id": batch_corr,
                },
            ):
                # STEP 3: Pass batch to StreamProcessor
                try:
                    batch_result = self.processor.process_batch(raw_items)
                except Exception as e:
                    self._halted = True
                    first_msg = valid_msgs[0]
                    last_msg = valid_msgs[-1]
                    self._halt_reason = (
                        f"Batch processing/storage failure for {len(valid_msgs)} messages "
                        f"(first: {first_msg.topic()} [{first_msg.partition()}] offset {first_msg.offset()}, "
                        f"last: {last_msg.topic()} [{last_msg.partition()}] offset {last_msg.offset()}): {e}"
                    )
                    metrics = get_metrics()
                    metrics.consumer_batches_total.labels(outcome="failed").inc()
                    metrics.consumer_halted.labels(topic=self.topic).set(1)
                    logger.error(
                        "Halting consumer worker due to unhandled batch processing/storage failure: %s",
                        self._halt_reason,
                        exc_info=True,
                    )
                    raise

                self.messages_processed += len(valid_msgs)

                # STEP 4: Calculate highest delivered contiguous offsets per partition
                target_offsets: Dict[Tuple[str, int], int] = {}
                for msg in valid_msgs:
                    key = (msg.topic(), msg.partition())
                    next_off = msg.offset() + 1
                    if key not in target_offsets or next_off > target_offsets[key]:
                        target_offsets[key] = next_off

                # STEP 5: Commit offsets only after durable persistence
                t_commit_start = time.perf_counter()
                try:
                    self._commit_batch_offsets(target_offsets, message_count=len(valid_msgs))
                except Exception as e:
                    self._halted = True
                    self._halt_reason = f"Batch offset commit failure for partitions {list(target_offsets.keys())}: {e}"
                    metrics = get_metrics()
                    metrics.consumer_batches_total.labels(outcome="commit_failed").inc()
                    metrics.consumer_halted.labels(topic=self.topic).set(1)
                    logger.error(
                        "Halting consumer worker due to offset commit failure: %s",
                        self._halt_reason,
                        exc_info=True,
                    )
                    raise
                t_commit_end = time.perf_counter()
                commit_ms = max(0.0, (t_commit_end - t_commit_start) * 1000.0)

                val_ms = getattr(self.processor, "last_validation_ms", 0.0)
                db_ms = getattr(self.processor, "last_db_persist_ms", 0.0)
                total_proc_ms = max(0.0, (time.perf_counter() - t_iter_start) * 1000.0)

                self.last_stage_timing = StageTiming(
                    poll_ms=round(poll_ms, 3),
                    validation_ms=round(val_ms, 3),
                    db_persist_ms=round(db_ms, 3),
                    offset_commit_ms=round(commit_ms, 3),
                    total_processing_ms=round(total_proc_ms, 3),
                )
                metrics = get_metrics()
                metrics.record_stage_timing(self.last_stage_timing)
                metrics.consumer_batches_total.labels(outcome="ok").inc()
                metrics.consumer_halted.labels(topic=self.topic).set(0)

                return batch_result

    def _commit_offset(self, msg: Any):
        """
        Commit a Kafka offset only after downstream processing is durable.

        Live mode:
            Wait for broker confirmation before updating metrics.

        Dry-run mode:
            Record a simulated commit in local memory.
        """
        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()

        # Guard: Fail-closed ownership check. Must hold partition ownership to commit offset.
        tp_key = (topic, partition)
        if not self.dry_run and tp_key not in self.assigned_partitions:
            raise RuntimeError(
                f"Cannot commit offset for unassigned partition: {tp_key}. "
                f"Current assigned partitions: {sorted(list(self.assigned_partitions))}"
            )

        topic_partition_key = f"{topic}:{partition}"

        # Explicit simulation mode.
        if self.dry_run:
            self.committed_offsets[topic_partition_key] = offset + 1
            self.messages_committed += 1

            logger.debug(
                "[Dry-run] Simulated offset commit: %s [%s] -> %s",
                topic,
                partition,
                offset + 1,
            )
            return

        if self._consumer is None:
            raise RuntimeError(
                "Cannot commit Kafka offset: consumer is not initialized."
            )

        try:
            partitions = self._consumer.commit(
                message=msg,
                asynchronous=False,
            )
            if not partitions:
                raise RuntimeError(
                    "Kafka returned no offset commit confirmation."
                )

            for tp in partitions:
                err = getattr(tp, "error", None)
                if err is not None:
                    err_val = err() if callable(err) else err
                    if err_val:
                        raise RuntimeError(
                            f"Broker returned partition error during offset commit: {err_val}"
                        )

            self.committed_offsets[topic_partition_key] = offset + 1
            self.messages_committed += 1
            logger.debug(
                "Committed offset %s for topic %s [%s]",
                offset + 1,
                topic,
                partition,
            )
        except Exception as e:
            logger.error("Failed to commit offset to Kafka broker: %s", e)
            raise

    def _commit_batch_offsets(
        self,
        target_offsets: Dict[Tuple[str, int], int],
        message_count: int,
    ):
        """
        Commit highest contiguous delivered offsets per partition for a batch.

        target_offsets: Dict of (topic, partition) -> next_offset (last_offset + 1)
        """
        # Guard: Fail-closed ownership check. Must hold partition ownership to commit batch offsets.
        if not self.dry_run:
            unassigned = [key for key in target_offsets.keys() if key not in self.assigned_partitions]
            if unassigned:
                raise RuntimeError(
                    f"Cannot commit batch offsets for unassigned/revoked partitions: {unassigned}. "
                    f"Current assigned partitions: {sorted(list(self.assigned_partitions))}"
                )

        if self.dry_run:
            for (topic, partition), next_offset in target_offsets.items():
                self.committed_offsets[f"{topic}:{partition}"] = next_offset
            self.messages_committed += message_count
            logger.debug(
                "[Dry-run] Simulated batch offset commit for %d partitions: %s",
                len(target_offsets),
                target_offsets,
            )
            return

        if self._consumer is None:
            raise RuntimeError("Cannot commit Kafka offset: consumer is not initialized.")

        try:
            topic_partitions = [
                confluent_kafka.TopicPartition(topic, partition, next_offset)
                for (topic, partition), next_offset in target_offsets.items()
            ]
            partitions = self._consumer.commit(
                offsets=topic_partitions,
                asynchronous=False,
            )
            if not partitions:
                raise RuntimeError("Kafka returned no offset commit confirmation.")

            for tp in partitions:
                err = getattr(tp, "error", None)
                if err is not None:
                    err_val = err() if callable(err) else err
                    if err_val:
                        raise RuntimeError(
                            f"Broker returned partition error during offset commit: {err_val}"
                        )

            for (topic, partition), next_offset in target_offsets.items():
                self.committed_offsets[f"{topic}:{partition}"] = next_offset
            self.messages_committed += message_count
            logger.debug(
                "Committed batch offsets for %d partitions: %s",
                len(target_offsets),
                target_offsets,
            )
        except Exception as e:
            logger.error("Failed to commit batch offsets to Kafka broker: %s", e)
            raise

    def close(self):
        """Close the Kafka consumer cleanly."""
        self.is_running = False
        self.assigned_partitions.clear()
        if not self.dry_run and self._consumer:
            try:
                self._consumer.close()
            except Exception as e:
                logger.warning("Error closing Kafka consumer: %s", e)
