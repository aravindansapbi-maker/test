# mma-metrics-liquibase - database scripts for the metrics database

Liquibase scripts for `mmametricsdb`, the reporting database behind the MMA metrics dashboards in Grafana.
The loader and the dashboards are in `mma-metrics`. This repo only holds the database objects.

It follows the same layout and rules as `mma-cdc-liquibase`:

- only append to changelogs, never rewrite a changeset that has been applied;
- every changeset has a unique author / id / file name (author is the Jira ticket, id is `<ticket>_<n>`);
- keep changesets small, and add a new changelog file per ticket, named `x-<summary-of-change>-changelog.yaml`,
  then add it to `0-master-changelog.yaml`.

## Structure

| Path | What it is |
|---|---|
| `metrics-store/0-master-changelog.yaml` | Master changelog. Lists the changelog files in the order they run. |
| `metrics-store/1-agg-monitor-baseline-changelog.yaml` | MMA-41617: schema `agg_monitor`, its tables and access. |
| `metrics-store/changes/` | The SQL each changeset runs, kept as plain SQL so it is easy to review. |

## What MMA-41617 creates

| Changeset | SQL file | Creates |
|---|---|---|
| `MMA-41617_1` | `agg_monitor_roles_and_schema.sql` | Roles `agg_owner` and `agg_reader` if they don't exist, and schema `agg_monitor` |
| `MMA-41617_2` | `agg_monitor_tables.sql` | `run_log`, `summary_snapshot`, `flight_snapshot`, `booking_detail`, `movement_detail`, `movement_pair`, with indexes |
| `MMA-41617_3` | `agg_monitor_grants.sql` | `agg_owner` can read and write rows (the loader), `agg_reader` can only read (Grafana) |

No passwords are in this repo. The two role passwords are set outside Liquibase.

The tables hold counts and ids only: no names, dates of birth or document numbers.

## Before the first run in an environment

- The user Liquibase connects as needs `CREATE` on the database and `CREATEROLE` (or the two roles already exist).
- SIT only: the `agg_monitor` schema was first built by hand. Drop it before the first Liquibase run
  (`DROP SCHEMA agg_monitor CASCADE;`), otherwise `MMA-41617_1` stops with "schema already exists" and changes nothing.
  The loader refills SIT in a few minutes.

## Run locally

```
liquibase --url=jdbc:postgresql://<host>:5432/mmametricsdb --username=<user> --password=<password> \
          --changeLogFile=metrics-store/0-master-changelog.yaml update
```

Each changeset has a rollback, so `rollback-count` works for testing.

## Still to do

Build and deployment (Dockerfile, entrypoint, Helm chart, Drone pipeline) are not set up yet. They need copying
from `mma-cdc-liquibase` and pointing at `mmametricsdb`.
