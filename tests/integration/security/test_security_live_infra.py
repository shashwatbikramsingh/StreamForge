"""
StreamForge — Day 12 M4 Live Security Integration Tests
Verifies:
1. PostgreSQL least-privilege role enforcement (`streamforge_reader`, `streamforge_writer`)
   on the live PostgreSQL 16 database (including idempotent provisioning on existing volumes).
2. Live Redis distributed rate limiting under concurrent requests.
"""

from __future__ import annotations

import concurrent.futures
from datetime import datetime, timezone
from decimal import Decimal
import os
import secrets
import pytest
import psycopg
from psycopg.errors import InsufficientPrivilege
import redis
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.api.auth import hash_password
from streamforge.config.settings import Settings
from streamforge.events.schemas import (
    RideCancelledPayload,
    RideCompletedPayload,
    RideEvent,
    RideEventType,
)
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.roles import provision_least_privilege_roles
from streamforge.storage.repository import BatchItem, InMemoryRepository

_WRITER_PW = os.getenv("POSTGRES_WRITER_PASSWORD", "sf_writer_dev_password")
_READER_PW = os.getenv("POSTGRES_READER_PASSWORD", "sf_reader_dev_password")


def _is_postgres_up() -> bool:
    try:
        repo = PostgresRepository()
        ok = repo.ping(timeout_seconds=2.0)
        repo.close()
        return ok
    except Exception:
        return False


def _is_redis_up() -> bool:
    try:
        client = redis.Redis(host="localhost", port=6379, db=15, socket_connect_timeout=1.0)
        ok = bool(client.ping())
        client.close()
        return ok
    except Exception:
        return False


@pytest.mark.skipif(not _is_postgres_up(), reason="PostgreSQL container not reachable")
def test_postgres_least_privilege_roles_enforced():
    """
    Verify idempotent provisioning and strict SQL privilege boundaries for
    streamforge_reader (SELECT-only) and streamforge_writer (DML-only, no DDL).
    """
    admin_settings = Settings.from_env()
    provision_least_privilege_roles(
        admin_dsn=admin_settings.postgres_dsn,
        writer_password=_WRITER_PW,
        reader_password=_READER_PW,
    )

    # Confirm non-superuser attributes on both roles
    with psycopg.connect(admin_settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT rolname, rolsuper, rolcreaterole, rolcreatedb
                FROM pg_roles
                WHERE rolname IN ('streamforge_reader', 'streamforge_writer')
                ORDER BY rolname;
                """
            )
            roles = {row[0]: row[1:] for row in cur.fetchall()}
            assert roles["streamforge_reader"] == (False, False, False)
            assert roles["streamforge_writer"] == (False, False, False)

    # 1. streamforge_reader: SELECT allowed, all mutations & DDL denied
    reader_dsn = (
        f"postgresql://streamforge_reader:{_READER_PW}"
        f"@{admin_settings.postgres_host}:{admin_settings.postgres_port}/{admin_settings.postgres_db}"
    )
    with psycopg.connect(reader_dsn) as rconn:
        with rconn.cursor() as rcur:
            rcur.execute("SELECT COUNT(*) FROM processed_events;")
            assert rcur.fetchone()[0] >= 0
            rcur.execute("SELECT COUNT(*) FROM rides;")
            assert rcur.fetchone()[0] >= 0

        for forbidden_sql in (
            "INSERT INTO pipeline_counters (metric_key, metric_value) VALUES ('hack', 1);",
            "UPDATE pipeline_counters SET metric_value = 999 WHERE metric_key = 'duplicates_ignored';",
            "DELETE FROM processed_events WHERE event_id = 'nonexistent-event-id';",
            "DELETE FROM rides WHERE ride_id = 'nonexistent-ride-id';",
            "DELETE FROM dead_letter_events WHERE id = -1;",
            "DELETE FROM pipeline_counters WHERE metric_key = 'duplicates_ignored';",
            "CREATE TABLE m4_illegal_table (id INT);",
            "DROP TABLE rides;",
        ):
            with pytest.raises(InsufficientPrivilege):
                with rconn.cursor() as rcur:
                    rcur.execute(forbidden_sql)
            rconn.rollback()

    # 2. streamforge_writer: DML allowed on ingestion tables, DDL/DROP/TRUNCATE & unjustified DELETE denied
    writer_dsn = (
        f"postgresql://streamforge_writer:{_WRITER_PW}"
        f"@{admin_settings.postgres_host}:{admin_settings.postgres_port}/{admin_settings.postgres_db}"
    )
    with psycopg.connect(writer_dsn) as wconn:
        with wconn.cursor() as wcur:
            wcur.execute(
                "INSERT INTO pipeline_counters (metric_key, metric_value) VALUES ('m4_role_test', 1) "
                "ON CONFLICT (metric_key) DO UPDATE SET metric_value = pipeline_counters.metric_value + 1;"
            )
            wconn.rollback()

        for forbidden_sql in (
            "TRUNCATE TABLE pipeline_counters;",
            "CREATE TABLE m4_writer_illegal (id INT);",
            "ALTER TABLE rides ADD COLUMN m4_extra TEXT;",
            "DROP TABLE processed_events;",
            "DELETE FROM rides WHERE ride_id = 'nonexistent-ride';",
            "DELETE FROM dead_letter_events WHERE id = -1;",
            "DELETE FROM pipeline_counters WHERE metric_key = 'duplicates_ignored';",
            "UPDATE dead_letter_events SET attempt_count = 99 WHERE id = -1;",
        ):
            with pytest.raises(InsufficientPrivilege):
                with wconn.cursor() as wcur:
                    wcur.execute(forbidden_sql)
            wconn.rollback()

    # 3. Verify real consumer repository operations succeed as streamforge_writer
    #    (single insert + batch insert with terminal conflict compensating delete on processed_events)
    writer_repo = PostgresRepository(dsn=writer_dsn, min_size=1, max_size=2)
    base_time = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    ride_id = "ride-m4-priv-001"
    ev_completed = RideEvent(
        event_id="evt-m4-priv-completed-001",
        event_type=RideEventType.COMPLETED,
        occurred_at=base_time,
        produced_at=base_time,
        producer="m4-security-test",
        payload=RideCompletedPayload(
            ride_id=ride_id,
            driver_id="DRIVER-M4-1",
            fare_amount=Decimal("242.50"),
            distance_km=Decimal("6.40"),
            duration_seconds=900,
        ),
    )
    ev_terminal_conflict = RideEvent(
        event_id="evt-m4-priv-conflict-002",
        event_type=RideEventType.CANCELLED,
        occurred_at=base_time,
        produced_at=base_time,
        producer="m4-security-test",
        payload=RideCancelledPayload(
            ride_id=ride_id,
            cancelled_by="rider",
            cancellation_reason="Conflicting cancel after completed",
            cancellation_fee=Decimal("0.00"),
        ),
    )
    try:
        res_ok = writer_repo.persist_event_and_projection(
            ev_completed,
            source_topic="streamforge.rides.v1",
            source_partition=0,
            source_offset=1,
        )
        assert res_ok.status == "accepted"

        # Batch with terminal conflict triggers compensating DELETE on processed_events + DLQ insert
        batch_res = writer_repo.persist_events_batch(
            [
                BatchItem(
                    event=ev_terminal_conflict,
                    source_topic="streamforge.rides.v1",
                    source_partition=0,
                    source_offset=2,
                )
            ]
        )
        assert batch_res.quarantined_count == 1
    finally:
        writer_repo.close()
        with psycopg.connect(admin_settings.postgres_dsn, autocommit=True) as aconn:
            with aconn.cursor() as acur:
                acur.execute("DELETE FROM dead_letter_events WHERE ride_id = %s;", (ride_id,))
                acur.execute("DELETE FROM processed_events WHERE ride_id = %s;", (ride_id,))
                acur.execute("DELETE FROM rides WHERE ride_id = %s;", (ride_id,))

    # 4. Verify ALTER DEFAULT PRIVILEGES applies least-privilege to future migration tables
    with psycopg.connect(admin_settings.postgres_dsn, autocommit=True) as aconn:
        with aconn.cursor() as acur:
            acur.execute("DROP TABLE IF EXISTS m4_future_migration_test;")
            acur.execute("CREATE TABLE m4_future_migration_test (id INT PRIMARY KEY, label TEXT);")
            acur.execute("INSERT INTO m4_future_migration_test VALUES (1, 'seed');")

    try:
        with psycopg.connect(reader_dsn) as rconn:
            with rconn.cursor() as rcur:
                rcur.execute("SELECT COUNT(*) FROM m4_future_migration_test;")
                assert rcur.fetchone()[0] == 1
            for sql_denied in (
                "INSERT INTO m4_future_migration_test VALUES (2, 'bad');",
                "DELETE FROM m4_future_migration_test WHERE id = 1;",
            ):
                with pytest.raises(InsufficientPrivilege):
                    with rconn.cursor() as rcur:
                        rcur.execute(sql_denied)
                rconn.rollback()

        with psycopg.connect(writer_dsn) as wconn:
            with wconn.cursor() as wcur:
                wcur.execute("INSERT INTO m4_future_migration_test VALUES (2, 'ok');")
                wcur.execute("UPDATE m4_future_migration_test SET label = 'updated' WHERE id = 2;")
            wconn.rollback()
            for sql_denied in (
                "DELETE FROM m4_future_migration_test WHERE id = 1;",
                "DROP TABLE m4_future_migration_test;",
            ):
                with pytest.raises(InsufficientPrivilege):
                    with wconn.cursor() as wcur:
                        wcur.execute(sql_denied)
                wconn.rollback()
    finally:
        with psycopg.connect(admin_settings.postgres_dsn, autocommit=True) as aconn:
            with aconn.cursor() as acur:
                acur.execute("DROP TABLE IF EXISTS m4_future_migration_test;")


@pytest.mark.skipif(not _is_redis_up(), reason="Redis container not reachable on localhost:6379")
def test_live_redis_distributed_rate_limiting():
    """Verify real Redis Lua atomic rate limiting under concurrent HTTP load."""
    client_redis = redis.Redis(host="localhost", port=6379, db=15, decode_responses=True)
    client_redis.flushdb()

    try:
        settings = Settings(
            environment="staging",
            auth_enabled=True,
            api_auth_secret="staging-test-secret-000000000000000000000",
            api_keys="live-rl:rl-secret-key:viewer",
            rate_limit_enabled=True,
            rate_limit_requests=4,
            rate_limit_window_seconds=60,
            rate_limit_failure_policy="fail_closed",
        )
        app = create_app(
            settings=settings,
            repository=InMemoryRepository(),
            redis_client=client_redis,
        )

        with TestClient(app) as client:
            def hit(_):
                return client.get(
                    "/api/v1/metrics/overview",
                    headers={"X-API-Key": "rl-secret-key"},
                ).status_code

            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
                codes = list(pool.map(hit, range(10)))

            assert codes.count(200) == 4
            assert codes.count(429) == 6
    finally:
        client_redis.flushdb()
        client_redis.close()


@pytest.mark.skipif(not _is_redis_up(), reason="Redis container not reachable on localhost:6379")
def test_live_redis_multi_instance_revocation_and_outage():
    """Verify multi-instance revocation across live Redis and fail-closed rejection when Redis fails."""
    client_redis = redis.Redis(host="localhost", port=6379, db=15, decode_responses=True)
    client_redis.flushdb()

    try:
        op_pw = f"Op-{secrets.token_hex(8)}"
        pw_hash = hash_password(op_pw)
        settings = Settings(
            environment="production",
            postgres_user="streamforge_reader",
            postgres_password=f"Db-{secrets.token_hex(10)}",
            api_cors_origins="https://app.streamforge.example",
            api_allowed_hosts="api.streamforge.example,testserver",
            auth_enabled=True,
            api_auth_secret=secrets.token_urlsafe(32),
            auth_users=f"operator:{pw_hash}:analyst",
            rate_limit_enabled=True,
            rate_limit_failure_policy="fail_closed",
            redis_password=f"Rd-{secrets.token_hex(10)}",
        )
        app1 = create_app(settings=settings, repository=InMemoryRepository(), redis_client=client_redis)
        app2 = create_app(settings=settings, repository=InMemoryRepository(), redis_client=client_redis)

        with (
            TestClient(app1, base_url="https://api.streamforge.example") as c1,
            TestClient(app2, base_url="https://api.streamforge.example") as c2,
        ):
            login_res = c1.post(
                "/api/v1/auth/login",
                json={"username": "operator", "password": op_pw},
            )
            assert login_res.status_code == 200
            token = login_res.json()["access_token"]

            assert c2.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 200

            # Logout via instance 1 revokes token across instance 2
            out_res = c1.post(
                "/api/v1/auth/logout",
                headers={"Origin": "https://app.streamforge.example"},
            )
            assert out_res.status_code == 200
            assert c2.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 401

        # Simulated unreachable Redis client on protected route fails closed with 503
        dead_redis = redis.Redis(host="127.0.0.1", port=6399, socket_connect_timeout=0.2)
        app_down = create_app(
            settings=settings.model_copy(update={"rate_limit_enabled": False}),
            repository=InMemoryRepository(),
            redis_client=dead_redis,
        )
        with TestClient(app_down, base_url="https://api.streamforge.example") as c_down:
            assert c_down.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 503
    finally:
        client_redis.flushdb()
        client_redis.close()
