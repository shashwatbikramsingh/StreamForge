"""
StreamForge — PostgreSQL Least-Privilege Role Provisioning Utility (Day 12 M4.3)
Idempotently provisions `streamforge_writer` and `streamforge_reader` on new or
existing PostgreSQL databases.
"""

from __future__ import annotations

import psycopg
from psycopg import sql


def provision_least_privilege_roles(
    admin_dsn: str,
    writer_password: str,
    reader_password: str,
) -> None:
    """
    Create or update `streamforge_writer` and `streamforge_reader` roles with
    strictly scoped table and sequence privileges.
    """
    if not writer_password or len(writer_password) < 8:
        raise ValueError("writer_password must be at least 8 characters")
    if not reader_password or len(reader_password) < 8:
        raise ValueError("reader_password must be at least 8 characters")

    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for role_name, password in (
                ("streamforge_writer", writer_password),
                ("streamforge_reader", reader_password),
            ):
                cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (role_name,))
                exists = cur.fetchone() is not None
                if exists:
                    cur.execute(
                        sql.SQL(
                            "ALTER ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {}"
                        ).format(sql.Identifier(role_name), sql.Literal(password))
                    )
                else:
                    cur.execute(
                        sql.SQL(
                            "CREATE ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {}"
                        ).format(sql.Identifier(role_name), sql.Literal(password))
                    )

            statements = [
                "REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC;",
                "GRANT USAGE ON SCHEMA public TO streamforge_writer;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_writer;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_writer;",
                # DELETE on processed_events is strictly for compensating batch terminal-conflict rollback
                "GRANT SELECT, INSERT, DELETE ON TABLE processed_events TO streamforge_writer;",
                "GRANT SELECT, INSERT, UPDATE ON TABLE rides TO streamforge_writer;",
                "GRANT SELECT, INSERT ON TABLE dead_letter_events TO streamforge_writer;",
                "GRANT SELECT, INSERT, UPDATE ON TABLE pipeline_counters TO streamforge_writer;",
                "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO streamforge_writer;",
                "GRANT USAGE ON SCHEMA public TO streamforge_reader;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_reader;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_reader;",
                "GRANT SELECT ON TABLE processed_events, rides, dead_letter_events, pipeline_counters TO streamforge_reader;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO streamforge_reader;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO streamforge_writer;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO streamforge_writer;",
            ]
            for stmt in statements:
                cur.execute(stmt)
