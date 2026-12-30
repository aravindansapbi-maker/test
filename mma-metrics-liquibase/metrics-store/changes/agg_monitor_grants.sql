-- Access to the aggregation monitoring tables.
-- The tables are owned by the user Liquibase runs as; the two roles get only what they need.

GRANT USAGE ON SCHEMA agg_monitor TO agg_owner, agg_reader;

-- loader: read and write rows, and take run ids from the run_log sequence. No DDL.
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA agg_monitor TO agg_owner;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA agg_monitor TO agg_owner;

-- Grafana: read only
GRANT SELECT ON ALL TABLES IN SCHEMA agg_monitor TO agg_reader;

-- tables and sequences added by later changesets get the same access
ALTER DEFAULT PRIVILEGES IN SCHEMA agg_monitor GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO agg_owner;
ALTER DEFAULT PRIVILEGES IN SCHEMA agg_monitor GRANT USAGE, SELECT ON SEQUENCES TO agg_owner;
ALTER DEFAULT PRIVILEGES IN SCHEMA agg_monitor GRANT SELECT ON TABLES TO agg_reader;
