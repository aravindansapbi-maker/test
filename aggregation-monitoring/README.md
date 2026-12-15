# Aggregation monitoring (airpax)

Measures how well Cerberus aggregates airpax movements (perfect / under / over) and shows it in Grafana.
A loader reads the CDC store, works out the counts and writes them to a small reporting database.
Grafana only reads that database.

Everything needed to rebuild it is in this folder: the tables, the loader and the dashboards with their queries.

## What is where

| Path | What it is |
|---|---|
| `sql/agg_monitor_roles.sql` | Roles and grants: `agg_owner` (owns the tables, loader writes as it) and `agg_reader` (Grafana, read only). No passwords. |
| `sql/agg_monitor_ddl.sql` | Full table build: schema `agg_monitor`, 6 tables and indexes. With the roles file, this is what becomes the Liquibase changelog. |
| `sql/agg_monitor_v1_2_upgrade.sql` | One-off upgrade for a database built before v1.2. Not needed on a fresh build. |
| `agg_metrics_loader.py` | The loader. Reads `mma_ms.airpax_aggregation_keys` and `mma_ms.cdc_movement`, writes to `agg_monitor`. Modes: `check`, `inspect`, `hourly`, `postdep`, `retention`, `selftest`. |
| `dashboards/*.json` | The four Grafana dashboards, ready to import. |
| `dashboards/queries/*.sql` | Every query the dashboards run, one file per dashboard, in readable form for review. |
| `tools/extract_dashboard_queries.py` | Writes `dashboards/queries/*.sql` from the dashboard JSON. |
| `SETUP_AND_FIRST_LOAD.md` | Step-by-step: first load from the tools pod, checks, Grafana data source and import. |

## Tables (schema `agg_monitor`)

| Table | One row per | Filled by |
|---|---|---|
| `run_log` | loader run | every run |
| `summary_snapshot` | run, carrier, country, hours-to-departure bucket | `hourly` |
| `flight_snapshot` | run, flight | `hourly` and `postdep` |
| `booking_detail` | problem booking on a departed flight | `postdep` |
| `movement_detail` | movement in those bookings | `postdep` |
| `movement_pair` | two movements sharing a DOB or document | `postdep` |

No names, dates of birth or document numbers are stored, only counts and yes/no flags.
Booking and movement ids are the Cerberus ids (already system hashes). POLE ids are stored as a salted hash.

## Dashboards

| Dashboard | Use | Time picker applies to | Queries |
|---|---|---|---|
| Aggregation Daily Report | Perfect / under / over for a departure day, why bookings are over-aggregated, same-DOB filter | scheduled departure | `queries/Aggregation_Daily_Report.sql` |
| Aggregation Quality by Departure | Quality by hours to departure, API vs PNR, CI / DC | snapshot time | `queries/Aggregation_Quality_by_Departure.sql` |
| Aggregation Drill-Down | Flights worst first, a flight over time, its problem bookings | snapshot time | `queries/Aggregation_Drill_Down.sql` |
| Aggregation Flight Report | Everything known about one flight and its movements | not used: pick the flight and departure from the dropdowns | `queries/Aggregation_Flight_Report.sql` |

All dashboards use one Postgres data source (`DS_AGG_MONITOR`) connected as `agg_reader`.

## Changing a dashboard query

The dashboard JSON is the source of truth; the `.sql` files are a readable copy.

1. Change the query in Grafana and export the dashboard JSON (Share > Export > "Export for sharing externally"), or edit the JSON.
2. Save it over the file in `dashboards/`.
3. Run `python3 tools/extract_dashboard_queries.py`.
4. Commit the JSON and the `.sql` together, so the query change shows as a normal diff in the merge request.

`python3 tools/extract_dashboard_queries.py --check` fails if the `.sql` files don't match the JSON.

## Rebuild from Git

1. As a database admin, run `sql/agg_monitor_roles.sql`, then set the two passwords with `\password`.
2. As `agg_owner`, run `sql/agg_monitor_ddl.sql`. (Both files become the Liquibase changelog once in the team repo.)
3. Run the loader: `SETUP_AND_FIRST_LOAD.md`, sections A and B.
4. Add the Grafana Postgres data source as `agg_reader` and import the four JSON files: sections C and D.

## Not done yet

- Liquibase changelog in the team's format.
- Scheduling (hourly snapshot, post-departure every 15 minutes, daily retention). Run by hand from the tools pod for now.
- One table with an `env` column or a schema per environment: to be decided.
