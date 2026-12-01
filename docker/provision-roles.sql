-- =============================================================================
-- StreamForge — Idempotent Least-Privilege Role Provisioning (Day 12 M4.3)
-- Works on both fresh databases and existing persistent PostgreSQL volumes.
-- Expects psql variables :writer_pw and :reader_pw.
-- =============================================================================

SELECT set_config('streamforge.writer_pw', :'writer_pw', false);
SELECT set_config('streamforge.reader_pw', :'reader_pw', false);

DO $$
DECLARE
    v_writer_pw TEXT := current_setting('streamforge.writer_pw');
    v_reader_pw TEXT := current_setting('streamforge.reader_pw');
BEGIN
    IF v_writer_pw IS NULL OR char_length(v_writer_pw) < 8 THEN
        RAISE EXCEPTION 'writer_pw must be provided and at least 8 characters';
    END IF;
    IF v_reader_pw IS NULL OR char_length(v_reader_pw) < 8 THEN
        RAISE EXCEPTION 'reader_pw must be provided and at least 8 characters';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamforge_writer') THEN
        EXECUTE format(
            'CREATE ROLE streamforge_writer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_writer_pw
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE streamforge_writer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_writer_pw
        );
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamforge_reader') THEN
        EXECUTE format(
            'CREATE ROLE streamforge_reader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_reader_pw
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE streamforge_reader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
            v_reader_pw
        );
    END IF;
END $$;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC;

-- Least-privilege writer permissions (consumer ingestion & DLQ only)
-- NOTE: DELETE on processed_events is strictly required by
-- PostgresRepository.persist_events_batch() compensating rollback on terminal
-- ride conflicts inside a batch transaction (never granted on rides/dlq/counters).
GRANT USAGE ON SCHEMA public TO streamforge_writer;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_writer;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_writer;
GRANT SELECT, INSERT, DELETE ON TABLE processed_events TO streamforge_writer;
GRANT SELECT, INSERT, UPDATE ON TABLE rides TO streamforge_writer;
GRANT SELECT, INSERT ON TABLE dead_letter_events TO streamforge_writer;
GRANT SELECT, INSERT, UPDATE ON TABLE pipeline_counters TO streamforge_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO streamforge_writer;

-- Least-privilege reader permissions (read-only analytics API)
GRANT USAGE ON SCHEMA public TO streamforge_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_reader;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_reader;
GRANT SELECT ON TABLE processed_events, rides, dead_letter_events, pipeline_counters TO streamforge_reader;

-- Default privileges for future migration-created tables/sequences
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO streamforge_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO streamforge_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO streamforge_writer;
