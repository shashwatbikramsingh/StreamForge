"""
StreamForge — Storage Retry Policy & Database Error Classifier.
Specification: Day 9 Milestone 1 — Database Failure Recovery & Fault Tolerance.

Implements bounded retries with exponential backoff and full jitter for transient
database failures, preserving atomic transaction boundaries and Kafka offset safety.
"""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional, TypeVar

from streamforge.telemetry.metrics import get_metrics

try:
    import psycopg
    import psycopg.errors as err
    import psycopg_pool
    PSYCOPG_AVAILABLE = True
except ImportError:
    PSYCOPG_AVAILABLE = False
    psycopg = None
    err = None
    psycopg_pool = None

logger = logging.getLogger("streamforge.storage.retry")

T = TypeVar("T")

# SQLSTATE error codes representing ambiguous completion outcomes.
# For these errors, the client cannot verify whether the broker or server committed
# the transaction before connection drop. In-process retry is unsafe; the system must
# fail-stop without committing Kafka offsets to rely on idempotent replay on restart.
AMBIGUOUS_SQLSTATES = frozenset({
    "40003",  # statement_completion_unknown
    "08007",  # connection_failure_during_transaction
})

# Explicit transient SQLSTATE codes safe to retry with clean transaction rollback.
TRANSIENT_SQLSTATES = frozenset({
    "40P01",  # deadlock_detected
    "40001",  # serialization_failure
    "57P01",  # admin_shutdown
    "57P02",  # crash_shutdown
    "57P03",  # cannot_connect_now
    "08001",  # sqlclient_unable_to_establish_sqlconnection
    "08003",  # connection_does_not_exist
    "08004",  # sqlserver_rejected_establishment_of_sqlconnection
    "08006",  # connection_failure
})

TRANSIENT_MESSAGE_SUBSTRINGS = (
    "connection refused",
    "connection reset",
    "connection closed",
    "server closed the connection unexpectedly",
    "terminating connection due to administrator command",
    "terminating connection due to conflict with recovery",
    "the database system is starting up",
    "the database system is in recovery mode",
    "the database system is shutting down",
    "could not connect to server",
    "timeout expired",
    "network is unreachable",
    "broken pipe",
)


def is_transient_database_error(exc: Exception) -> bool:
    """
    Classifies whether a database exception is transient and safe to retry.

    Rules:
    1. PoolClosed is NOT transient (indicates a permanently closed pool).
    2. PoolTimeout IS transient (connection could not be checked out in time).
    3. Ambiguous transaction outcomes (40003, 08007) are NOT transient for in-process retry.
    4. Concurrency deadlocks (40P01) and serialization conflicts (40001) ARE transient.
    5. Connection drops, network resets, and server recovery errors ARE transient.
    6. Schema, syntax, constraint, and programming errors are NEVER transient.
    """
    if not PSYCOPG_AVAILABLE:
        # Fallback for mock environments without psycopg installed
        msg = str(exc).lower()
        if "poolclosed" in type(exc).__name__.lower():
            return False
        if "ambiguous" in msg or "40003" in msg or "08007" in msg:
            return False
        return any(sub in msg for sub in ("transient", "timeout", "deadlock", "connection"))

    # 1. Connection pool state checks
    if psycopg_pool is not None:
        if isinstance(exc, getattr(psycopg_pool, "PoolClosed", ())):
            return False
        if isinstance(exc, getattr(psycopg_pool, "PoolTimeout", ())):
            return True

    # 2. SQLSTATE code inspection
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate is not None:
        # Ambiguous outcomes must fail-stop without in-process retry
        if sqlstate in AMBIGUOUS_SQLSTATES:
            return False
        if sqlstate in TRANSIENT_SQLSTATES:
            return True
        # Explicit permanent SQLSTATE classes: 42 (Syntax/Schema), 22 (Data), 23 (Integrity), 28 (Auth)
        if any(sqlstate.startswith(prefix) for prefix in ("42", "22", "23", "28")):
            return False

    # 3. Permanent Psycopg exception types
    if isinstance(exc, (psycopg.ProgrammingError, psycopg.DataError, psycopg.IntegrityError)):
        return False

    # 4. Operational / Connection exceptions: verify against known recoverable conditions
    if isinstance(exc, (psycopg.OperationalError, getattr(err, "ConnectionException", ()))):
        msg = str(exc).lower()
        if any(sub in msg for sub in TRANSIENT_MESSAGE_SUBSTRINGS):
            return True
        # If OperationalError has no specific permanent indicator, treat as potentially transient
        return True

    return False


@dataclass(frozen=True)
class RetryConfig:
    """Configuration parameters for exponential backoff with full jitter."""

    max_retries: int = 3
    initial_backoff: float = 0.2
    backoff_multiplier: float = 2.0
    max_backoff: float = 2.0
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if self.initial_backoff <= 0:
            raise ValueError("initial_backoff must be positive")
        if self.backoff_multiplier < 1.0:
            raise ValueError("backoff_multiplier must be >= 1.0")
        if self.max_backoff < self.initial_backoff:
            raise ValueError("max_backoff must be >= initial_backoff")

    def calculate_backoff(
        self,
        retry_index: int,
        random_uniform: Optional[Callable[[float, float], float]] = None,
    ) -> float:
        """
        Calculate backoff for retry_index (0-indexed).
        Uses Full Jitter formula: D_n = U(0, min(D_max, D_0 * 2^n)).
        """
        if retry_index < 0:
            raise ValueError("retry_index must be non-negative")
        raw_backoff = min(
            self.max_backoff,
            self.initial_backoff * (self.backoff_multiplier ** retry_index),
        )
        if not self.jitter:
            return round(raw_backoff, 4)
        u_fn = random_uniform or random.uniform
        return round(u_fn(0.0, raw_backoff), 4)


class DatabaseRetryPolicy:
    """
    Executes database operations with bounded retries and exponential backoff.

    Ensures that each attempt executes a complete transaction from connection checkout
    to commit/rollback, preserving atomicity and offset safety.
    """

    def __init__(
        self,
        config: Optional[RetryConfig] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
        classifier: Optional[Callable[[Exception], bool]] = None,
        random_uniform: Optional[Callable[[float, float], float]] = None,
    ):
        self.config = config or RetryConfig()
        self.sleep_fn = sleep_fn or time.sleep
        self.classifier = classifier or is_transient_database_error
        self.random_uniform = random_uniform

    def execute(self, operation: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        """
        Executes operation with bounded retries upon transient database failure.

        Raises:
            Exception: The underlying exception if permanent, ambiguous, or retries exhausted.
        """
        attempts = 0
        while True:
            try:
                return operation(*args, **kwargs)
            except Exception as exc:
                metrics = get_metrics()
                is_transient = self.classifier(exc)
                if not is_transient:
                    metrics.postgres_retries_total.labels(outcome="fail_fast").inc()
                    logger.debug(
                        "Non-transient or ambiguous database error (%s: %s). Failing fast without retry.",
                        type(exc).__name__,
                        exc,
                    )
                    raise

                if attempts >= self.config.max_retries:
                    metrics.postgres_retries_total.labels(outcome="exhausted").inc()
                    logger.error(
                        "Database transaction retries exhausted after %d attempts. Last error (%s): %s",
                        attempts + 1,
                        type(exc).__name__,
                        exc,
                    )
                    raise

                backoff = self.config.calculate_backoff(
                    retry_index=attempts,
                    random_uniform=self.random_uniform,
                )
                attempts += 1
                metrics.postgres_retries_total.labels(outcome="retry").inc()
                logger.warning(
                    "Transient database error on attempt %d/%d (%s: %s). Retrying in %.4fs...",
                    attempts,
                    self.config.max_retries + 1,
                    type(exc).__name__,
                    exc,
                    backoff,
                )
                self.sleep_fn(backoff)
