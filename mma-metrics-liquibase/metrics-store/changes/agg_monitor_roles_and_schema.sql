-- Roles and schema for aggregation monitoring. No passwords here: they are set outside Liquibase.
--
--   agg_owner   the loader connects as this role and writes the metrics
--   agg_reader  read only; the Grafana data source connects as this role
--
-- Roles are cluster-wide, so they are only created when missing.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agg_owner') THEN
        CREATE ROLE agg_owner LOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agg_reader') THEN
        CREATE ROLE agg_reader LOGIN;
    END IF;
END $$;

CREATE SCHEMA agg_monitor;
