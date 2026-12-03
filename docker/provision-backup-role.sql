-- =============================================================================
-- StreamForge — Manual Opt-In Least-Privilege Backup Role Provisioning (M6.3.1)
-- Never executed automatically by application startup or db-init-roles.
-- Provisions:
--   1. streamforge_backup_reader (NOLOGIN, database-scoped SELECT + USAGE)
--   2. streamforge_backup (LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS)
--   3. Membership GRANT streamforge_backup_reader TO streamforge_backup
--      WITH INHERIT TRUE, SET FALSE
-- Expects psql variables :backup_pw and :target_db (e.g. streamforge).
-- =============================================================================

SELECT set_config('streamforge.backup_pw', :'backup_pw', false);
SELECT set_config('streamforge.target_db', :'target_db', false);

DO $$
DECLARE
    v_backup_pw TEXT := current_setting('streamforge.backup_pw');
    v_target_db TEXT := current_setting('streamforge.target_db');
BEGIN
    IF v_backup_pw IS NULL OR char_length(v_backup_pw) < 12 THEN
        RAISE EXCEPTION 'backup_pw must be provided and at least 12 characters';
    END IF;
    IF v_target_db IS NULL OR char_length(btrim(v_target_db)) = 0 THEN
        RAISE EXCEPTION 'target_db must be provided';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamforge_backup_reader') THEN
        CREATE ROLE streamforge_backup_reader NOLOGIN;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamforge_backup') THEN
        EXECUTE format(
            'CREATE ROLE streamforge_backup WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS PASSWORD %L',
            v_backup_pw
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE streamforge_backup WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS PASSWORD %L',
            v_backup_pw
        );
    END IF;

    GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO streamforge_backup', v_target_db);
END $$;

GRANT USAGE ON SCHEMA public TO streamforge_backup_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO streamforge_backup_reader;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO streamforge_backup_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
    GRANT SELECT ON TABLES TO streamforge_backup_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
    GRANT SELECT ON SEQUENCES TO streamforge_backup_reader;
