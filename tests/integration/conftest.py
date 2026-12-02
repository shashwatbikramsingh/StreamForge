"""Session-scoped disposable PostgreSQL isolation for all integration tests.

Ensures integration suites (storage, pipeline, security, observability, and API)
never write to or mutate the persistent ``streamforge`` database or volume data.
"""

from __future__ import annotations

from pathlib import Path
import pytest

_DOCKER_HTTP_ONLY_TESTS = frozenset(
    {
        "test_canonical_docker_api_live.py",
        "test_observability_stack_live.py",
    }
)


def _needs_disposable_postgres(session: pytest.Session) -> bool:
    """Skip DB provisioning when running Docker-only HTTP smoke tests (ci docker job has no psycopg)."""
    if not session.items:
        return False
    return any(Path(item.fspath).name not in _DOCKER_HTTP_ONLY_TESTS for item in session.items)


@pytest.fixture(scope="session", autouse=True)
def isolated_integration_database(request: pytest.FixtureRequest):
    """Route all live PostgreSQL integration tests to an isolated disposable database."""
    if not _needs_disposable_postgres(request.session):
        yield None
        return

    from tests.disposable_postgres import (
        active_disposable_db_env,
        create_disposable_database,
        drop_disposable_database,
    )

    db = create_disposable_database(prefix="streamforge_int", initialize_schema=True)
    try:
        with active_disposable_db_env(db):
            yield db
    finally:
        drop_disposable_database(db)
