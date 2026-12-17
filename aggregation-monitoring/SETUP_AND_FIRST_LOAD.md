# Aggregation monitoring: setup, first load and Grafana

Order: **A** first load from the SIT pod → **B** check the numbers in the DB → **C** Grafana data source → **D** import the dashboards → **E** sanity-check → **F** take it to Rob. Scheduling comes after Rob.

You need these files:

- `agg_metrics_loader.py`
- `Aggregation_Daily_Report.json`
- `Aggregation_Quality_by_Departure.json`
- `Aggregation_Drill_Down.json`
- `Aggregation_Flight_Report.json`

---

## A. First load (SIT tools pod)

**A1. Copy the script in (from the Workspace)**

```bash
kubectl --context acp-notprod_DSA -n dsa-mma-sit cp agg_metrics_loader.py mma-tools-0:/tmp/agg_metrics_loader.py
kubectl --context acp-notprod_DSA -n dsa-mma-sit exec -it mma-tools-0 -- bash
```

**A2. Make the hash salt (one time only)**

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

Save the output in your password manager as "agg_monitor hash salt", then `clear`. Use the same salt for every run in every environment, so a booking keeps the same hash and can be followed over time.

**A3. Session variables (every new pod session)**

```bash
cd /tmp
export AGG_ENV=SIT
export METRICS_HOST=mmametricsdb.cluster-cptlzykvnlia.eu-west-2.rds.amazonaws.com
export METRICS_USER=agg_owner
read -rsp 'agg_owner password: ' METRICS_PASSWORD; echo; export METRICS_PASSWORD
read -rsp 'hash salt: ' AGG_HASH_SALT; echo; export AGG_HASH_SALT
```

**A4. Checks (nothing is written)**

```bash
python3 agg_metrics_loader.py selftest
python3 agg_metrics_loader.py check
python3 agg_metrics_loader.py inspect
```

- `check` must end with "agg_owner sees 6 tables", and "all columns found (incl. superseded_by)".
- `inspect` prints the field names in the movement payload, with no values. Compare them with the list at the bottom of its output. If the flight, carrier or port keys have different names, add `--field` to every command below, e.g. `--field flight=flightId`.

**A5. Dry run the hourly snapshot**

```bash
python3 agg_metrics_loader.py hourly --dry-run
```

Look at the totals line. If it's all zeros, nothing is due to depart in the 72-hour window in SIT. Widen it with `--back-hours 48 --ahead-hours 168`, and use the same options in A6.

**A6. Real hourly load**

```bash
python3 agg_metrics_loader.py hourly
```

**A7. Post-departure detail**

For the first load, take every flight that left in the last 6 hours, so the flight report has something to show:

```bash
python3 agg_metrics_loader.py postdep --dry-run --from-mins 360 --to-mins 0
python3 agg_metrics_loader.py postdep --from-mins 360 --to-mins 0
```

**A8. Build a little history**

Run `hourly` again in a couple of hours, and once more later in the day, so "Accuracy Over Time" has more than one point.

Don't backfill with `--snapshot` for past hours. The CDC store holds the current state, so a backfilled hour would just repeat today's picture with an old time on it.

---

## B. Check the load in the DB (still in the pod)

```bash
psql "host=$METRICS_HOST dbname=mmametricsdb user=agg_owner sslmode=require"
```

```sql
SELECT run_id, run_type, flight_no, snapshot_utc, rows_read, bookings_read, status, message
FROM agg_monitor.run_log ORDER BY run_id;

-- share of flights where the flight number could not be read from the payload (should be ~0)
SELECT round(100.0 * count(*) FILTER (WHERE flight_no = 'UNKNOWN') / nullif(count(*), 0), 1) AS pct_unknown_flight,
       count(*) AS flights
FROM agg_monitor.flight_snapshot;

-- totals for the latest hourly run
SELECT sum(bookings) bookings, sum(assessable) assessable, sum(perfect) perfect, sum(under) under,
       sum(over) over, sum(no_pax) no_pax, sum(api_only_movements) api_only, sum(pnr_only_movements) pnr_only
FROM agg_monitor.summary_snapshot
WHERE run_id = (SELECT max(run_id) FROM agg_monitor.run_log WHERE run_type = 'hourly' AND status = 'OK');

-- worst flights now
SELECT flight_no, carrier, dep_port, hrs_to_dep, bookings, assessable, perfect, under, over
FROM agg_monitor.flight_snapshot
WHERE run_id = (SELECT max(run_id) FROM agg_monitor.run_log WHERE run_type = 'hourly' AND status = 'OK')
ORDER BY under DESC LIMIT 10;
```

What to look for:

- **`pct_unknown_flight` well above 0:** the payload key names are off. Go back to A4, then rerun with `--replace` and the right `--field` options.
- **`pnr_only` is 0 everywhere:** the pod's CDC role probably can't see PNR (row-level security). Note it for Rob; the numbers will under-count API/PNR splits.

`\q` to exit.

---

## C. Grafana data source (needs someone who can add data sources)

**Connections → Data sources → Add → PostgreSQL**

| Setting | Value |
|---|---|
| Name | `Aggregation metrics (SIT)` |
| Host URL | `mmametricsdb.cluster-cptlzykvnlia.eu-west-2.rds.amazonaws.com:5432`, or the `endpoint_ro` value from the secret |
| Database | `mmametricsdb` |
| Username / Password | `agg_reader` / its password |
| TLS/SSL mode | `require` |
| Version | 15+ (the highest offered) |
| TimescaleDB | off |

Press **Save & test**. It should show "Database Connection OK".

If the test times out, Grafana can't reach the RDS over the network: a security group or network policy, not the password. That's one for Rob or the platform team.

**Never use agg_owner here.** agg_reader is read-only with a 30-second query limit, so a dashboard can't change or block anything.

---

## D. Import the four dashboards

**Dashboards → New → Import → Upload JSON file**

For each file:

1. Pick your own folder (not Rob's).
2. For **Aggregation metrics (Postgres)**, choose the data source from C.
3. Click Import.

These have new UIDs (ending `-pg`), so they won't overwrite the dummy-data versions.

If the import screen doesn't offer your Postgres data source, your Grafana is older and calls the plugin `postgres`. Tell me and I'll send versions built for that.

---

## E. Sanity-check the dashboards against B

- **Environment** dropdown: `SIT`.
- **Quality by Departure:**
  - "Latest Snapshot" totals equal the totals query in B.
  - Set the time range to "Last 24 hours" for "Accuracy Over Time".
- **Drill-Down:**
  - "Flights Now" lists the same worst flights as B.
  - Type a flight number in **Flight** to see it over time and its bookings.
- **Flight Report:**
  - **Flight** lists only flights with a post-departure run. **Departure (UTC)** picks which day.
  - The tiles, bookings, movements and pairs fill in.
  - Hashes start with B/M/P. There are no names, DOBs or document numbers anywhere.

---

## F. For Rob

**Show:**

- The four dashboards on real SIT data.
- `run_log` with a few hourly runs and the post-departure run.

**Ask:**

1. **Scheduling:** a CronJob running `hourly` at :05, `postdep` every 15 mins and `retention` daily. Who owns the image and the CronJob, and where does the code live?
2. **Secrets:** where the agg_owner and agg_reader passwords and the hash salt are stored (a Kubernetes secret or the AWS secret).
3. **PNR visibility:** does the SIT pod role see PNR? If not, what role should the job use?
4. **Scope:**
   - Is GA/GM in or out? It's in for now.
   - Is the rail, RoRo, ferry and 9F exclusion right?
5. **PROD:** when does the PROD metrics instance (BEVAL/PREPROD/PROD) come, and who creates its roles and tables?
