"""
Unit tests for StreamForge database retry policy and error classifier.
Specification: Day 9 Milestone 1 — Database Failure Recovery & Fault Tolerance.
"""

from __future__ import annotations

from typing import List
from unittest.mock import MagicMock

import pytest
import psycopg
import psycopg.errors as err
import psycopg_pool

from streamforge.storage.retry import (
    AMBIGUOUS_SQLSTATES,
    TRANSIENT_SQLSTATES,
    DatabaseRetryPolicy,
    RetryConfig,
    is_transient_database_error,
)


# =====================================================================
# 1. RetryConfig Tests
# =====================================================================

class TestRetryConfig:
    def test_default_values(self):
        config = RetryConfig()
        assert config.max_retries == 3
        assert config.initial_backoff == 0.2
        assert config.backoff_multiplier == 2.0
        assert config.max_backoff == 2.0
        assert config.jitter is True

    def test_validation_negative_max_retries(self):
        with pytest.raises(ValueError, match="max_retries must be non-negative"):
            RetryConfig(max_retries=-1)

    def test_validation_non_positive_initial_backoff(self):
        with pytest.raises(ValueError, match="initial_backoff must be positive"):
            RetryConfig(initial_backoff=0.0)
        with pytest.raises(ValueError, match="initial_backoff must be positive"):
            RetryConfig(initial_backoff=-0.1)

    def test_validation_multiplier_less_than_one(self):
        with pytest.raises(ValueError, match="backoff_multiplier must be >= 1.0"):
            RetryConfig(backoff_multiplier=0.9)

    def test_validation_max_backoff_less_than_initial(self):
        with pytest.raises(ValueError, match="max_backoff must be >= initial_backoff"):
            RetryConfig(initial_backoff=1.0, max_backoff=0.5)

    def test_calculate_backoff_negative_index_raises(self):
        config = RetryConfig()
        with pytest.raises(ValueError, match="retry_index must be non-negative"):
            config.calculate_backoff(-1)

    def test_calculate_backoff_without_jitter(self):
        config = RetryConfig(
            initial_backoff=0.2,
            backoff_multiplier=2.0,
            max_backoff=2.0,
            jitter=False,
        )
        assert config.calculate_backoff(0) == 0.2
        assert config.calculate_backoff(1) == 0.4
        assert config.calculate_backoff(2) == 0.8
        assert config.calculate_backoff(3) == 1.6
        assert config.calculate_backoff(4) == 2.0  # Capped at max_backoff
        assert config.calculate_backoff(5) == 2.0  # Still capped

    def test_calculate_backoff_full_jitter_formula(self):
        config = RetryConfig(
            initial_backoff=0.2,
            backoff_multiplier=2.0,
            max_backoff=2.0,
            jitter=True,
        )

        def mock_uniform(a: float, b: float) -> float:
            # Deterministic mid-point
            return (a + b) / 2.0

        assert config.calculate_backoff(0, random_uniform=mock_uniform) == 0.1
        assert config.calculate_backoff(1, random_uniform=mock_uniform) == 0.2
        assert config.calculate_backoff(2, random_uniform=mock_uniform) == 0.4
        assert config.calculate_backoff(3, random_uniform=mock_uniform) == 0.8
        assert config.calculate_backoff(4, random_uniform=mock_uniform) == 1.0  # min(2.0, 3.2)/2

    def test_calculate_backoff_bounds(self):
        config = RetryConfig(
            initial_backoff=0.2,
            backoff_multiplier=2.0,
            max_backoff=2.0,
            jitter=True,
        )
        for idx in range(5):
            val = config.calculate_backoff(idx)
            max_allowed = min(config.max_backoff, config.initial_backoff * (config.backoff_multiplier ** idx))
            assert 0.0 <= val <= max_allowed


# =====================================================================
# 2. Exception Classifier Tests
# =====================================================================

class TestExceptionClassifier:
    def test_pool_closed_is_not_transient(self):
        exc = psycopg_pool.PoolClosed("pool closed permanently")
        assert is_transient_database_error(exc) is False

    def test_pool_timeout_is_transient(self):
        exc = psycopg_pool.PoolTimeout("connection checkout timed out")
        assert is_transient_database_error(exc) is True

    @pytest.mark.parametrize("sqlstate", list(AMBIGUOUS_SQLSTATES))
    def test_ambiguous_sqlstates_are_not_transient_for_in_process_retry(self, sqlstate):
        exc = psycopg.OperationalError(f"Ambiguous failure {sqlstate}")
        setattr(exc, "sqlstate", sqlstate)
        assert is_transient_database_error(exc) is False

    @pytest.mark.parametrize("sqlstate", list(TRANSIENT_SQLSTATES))
    def test_transient_sqlstates_are_classified_transient(self, sqlstate):
        exc = psycopg.OperationalError(f"Transient error {sqlstate}")
        setattr(exc, "sqlstate", sqlstate)
        assert is_transient_database_error(exc) is True

    @pytest.mark.parametrize("sqlstate", ["42P01", "42601", "23505", "22001", "28P01"])
    def test_permanent_sqlstates_are_not_transient(self, sqlstate):
        exc = psycopg.OperationalError(f"Permanent SQLSTATE error {sqlstate}")
        setattr(exc, "sqlstate", sqlstate)
        assert is_transient_database_error(exc) is False

    def test_programming_error_is_not_transient(self):
        exc = psycopg.ProgrammingError('relation "rides" does not exist')
        assert is_transient_database_error(exc) is False

    def test_integrity_error_is_not_transient(self):
        exc = psycopg.IntegrityError("duplicate key value violates unique constraint")
        assert is_transient_database_error(exc) is False

    def test_data_error_is_not_transient(self):
        exc = psycopg.DataError("value too long for type character varying(64)")
        assert is_transient_database_error(exc) is False

    @pytest.mark.parametrize("msg", [
        "could not connect to server: Connection refused",
        "server closed the connection unexpectedly",
        "Connection reset by peer",
        "broken pipe",
        "terminating connection due to administrator command",
        "the database system is starting up",
        "the database system is in recovery mode",
    ])
    def test_operational_error_with_transient_messages(self, msg):
        exc = psycopg.OperationalError(msg)
        assert is_transient_database_error(exc) is True

    def test_generic_python_exception_is_not_transient(self):
        assert is_transient_database_error(ValueError("bad input")) is False
        assert is_transient_database_error(RuntimeError("system crash")) is False
        assert is_transient_database_error(KeyError("missing key")) is False


# =====================================================================
# 3. DatabaseRetryPolicy Execution Tests
# =====================================================================

class TestDatabaseRetryPolicy:
    def test_immediate_success_zero_retries(self):
        sleeps: List[float] = []
        policy = DatabaseRetryPolicy(
            sleep_fn=sleeps.append,
        )

        op = MagicMock(return_value="persisted")
        result = policy.execute(op, "arg1", kw="val")

        assert result == "persisted"
        assert op.call_count == 1
        assert sleeps == []

    def test_success_after_single_transient_failure(self):
        sleeps: List[float] = []
        config = RetryConfig(jitter=False, initial_backoff=0.2)
        policy = DatabaseRetryPolicy(
            config=config,
            sleep_fn=sleeps.append,
        )

        op = MagicMock(
            side_effect=[
                psycopg.OperationalError("server closed the connection unexpectedly"),
                "persisted_on_retry",
            ]
        )

        result = policy.execute(op)

        assert result == "persisted_on_retry"
        assert op.call_count == 2
        assert sleeps == [0.2]

    def test_success_after_two_transient_failures(self):
        sleeps: List[float] = []
        config = RetryConfig(jitter=False, initial_backoff=0.2, backoff_multiplier=2.0)
        policy = DatabaseRetryPolicy(
            config=config,
            sleep_fn=sleeps.append,
        )

        deadlock_exc = psycopg.OperationalError("deadlock detected")
        setattr(deadlock_exc, "sqlstate", "40P01")

        op = MagicMock(
            side_effect=[
                psycopg_pool.PoolTimeout("pool checkout timeout"),
                deadlock_exc,
                "success_attempt_3",
            ]
        )

        result = policy.execute(op)

        assert result == "success_attempt_3"
        assert op.call_count == 3
        assert sleeps == [0.2, 0.4]

    def test_permanent_error_fails_immediately_without_retry(self):
        sleeps: List[float] = []
        policy = DatabaseRetryPolicy(sleep_fn=sleeps.append)

        op = MagicMock(
            side_effect=psycopg.ProgrammingError('syntax error at or near "SELCT"')
        )

        with pytest.raises(psycopg.ProgrammingError, match="syntax error"):
            policy.execute(op)

        assert op.call_count == 1
        assert sleeps == []

    def test_ambiguous_outcome_fails_immediately_without_retry(self):
        sleeps: List[float] = []
        policy = DatabaseRetryPolicy(sleep_fn=sleeps.append)

        ambig_exc = psycopg.OperationalError("statement completion unknown")
        setattr(ambig_exc, "sqlstate", "40003")

        op = MagicMock(side_effect=ambig_exc)

        with pytest.raises(psycopg.OperationalError, match="statement completion unknown"):
            policy.execute(op)

        assert op.call_count == 1
        assert sleeps == []

    def test_exhausted_retries_raises_last_transient_error(self):
        sleeps: List[float] = []
        config = RetryConfig(max_retries=3, jitter=False, initial_backoff=0.1, backoff_multiplier=2.0)
        policy = DatabaseRetryPolicy(
            config=config,
            sleep_fn=sleeps.append,
        )

        op = MagicMock(
            side_effect=psycopg.OperationalError("connection refused")
        )

        with pytest.raises(psycopg.OperationalError, match="connection refused"):
            policy.execute(op)

        # 4 attempts total (1 initial + 3 retries)
        assert op.call_count == 4
        assert sleeps == [0.1, 0.2, 0.4]

    def test_custom_classifier_injection(self):
        sleeps: List[float] = []
        custom_classifier = MagicMock(side_effect=[True, False])
        policy = DatabaseRetryPolicy(
            classifier=custom_classifier,
            sleep_fn=sleeps.append,
        )

        op = MagicMock(side_effect=[RuntimeError("first"), RuntimeError("second")])

        with pytest.raises(RuntimeError, match="second"):
            policy.execute(op)

        assert op.call_count == 2
        assert len(sleeps) == 1
