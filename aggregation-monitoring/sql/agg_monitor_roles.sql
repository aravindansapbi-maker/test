-- agg_monitor roles and grants. Run once per database, as an admin, BEFORE agg_monitor_ddl.sql.
-- No passwords in Git: set them afterwards with \password agg_owner and \password agg_reader.
--
--   agg_owner   owns the schema and tables; the loader connects as this role
--   agg_reader  read only; the Grafana data source connects as this role

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agg_owner') THEN
        CREATE ROLE agg_owner LOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agg_reader') THEN
        CREATE ROLE agg_reader LOGIN;
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS agg_monitor AUTHORIZATION agg_owner;

-- lets agg_owner run agg_monitor_ddl.sql, which starts with CREATE SCHEMA IF NOT EXISTS
DO $$
BEGIN
    EXECUTE format('GRANT CREATE ON DATABASE %I TO agg_owner', current_database());
END $$;

GRANT USAGE  ON SCHEMA agg_monitor TO agg_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA agg_monitor TO agg_reader;

-- tables agg_owner creates later (agg_monitor_ddl.sql, upgrades) are readable by Grafana automatically
ALTER DEFAULT PRIVILEGES FOR ROLE agg_owner IN SCHEMA agg_monitor GRANT SELECT ON TABLES TO agg_reader;
