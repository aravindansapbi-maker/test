-- =====================================================================
-- Aggregation monitoring - reporting tables
-- Feeds: Aggregation Quality by Departure (summary dashboard),
--        Aggregation Drill-Down (flights / bookings),
--        Single-flight report (Rob's EK0001: movements and DOB/doc pairs)
--
-- v1.2. Counts and ids only - no names, DOBs or document numbers.
-- Booking / movement ids are the Cerberus ids (already system hashes);
-- POLE ids are salted hashes.
-- Soft-deleted movements are excluded from all counts, except the
-- soft_deleted / merged_into_soft_deleted columns that report them.
-- Deleting a run_log row removes that run from every table (cascade).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS agg_monitor;

-- ---------------------------------------------------------------------
-- 1. run_log: one row per script run
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.run_log (
    run_id            bigserial    PRIMARY KEY,
    run_type          text         NOT NULL DEFAULT 'hourly'
                      CHECK (run_type IN ('hourly', 'post_departure', 'adhoc')),
    flight_no         text,                         -- set for post_departure runs
    snapshot_utc      timestamptz  NOT NULL,        -- "as at" time of the data
    env               text         NOT NULL
                      CHECK (env IN ('DEV', 'SIT', 'NFT', 'BEVAL', 'PREPROD', 'PROD')),
    window_start_utc  timestamptz  NOT NULL,        -- departures covered
    window_end_utc    timestamptz  NOT NULL,
    script_version    text         NOT NULL,
    rows_read         integer,
    bookings_read     integer,
    status            text         NOT NULL DEFAULT 'RUNNING'
                      CHECK (status IN ('RUNNING', 'OK', 'PARTIAL', 'FAILED')),
    message           text,
    started_utc       timestamptz  NOT NULL DEFAULT now(),
    finished_utc      timestamptz,
    CHECK (window_end_utc > window_start_utc),
    CHECK (run_type <> 'post_departure' OR flight_no IS NOT NULL)
);

CREATE INDEX ix_run_log_snapshot ON agg_monitor.run_log (snapshot_utc, env, run_type);

-- ---------------------------------------------------------------------
-- 2. summary_snapshot: summary dashboard
--    one row per run x country x carrier x departure window x arrival window
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.summary_snapshot (
    run_id                    bigint   NOT NULL REFERENCES agg_monitor.run_log (run_id) ON DELETE CASCADE,
    snapshot_utc              timestamptz NOT NULL,
    dep_country               text     NOT NULL DEFAULT 'UNKNOWN',   -- 2-letter code
    carrier                   text     NOT NULL DEFAULT 'UNKNOWN',
    dep_bucket                text     NOT NULL,                     -- '07 0-2h', '06 2-6h' ...
    arr_bucket                text     NOT NULL DEFAULT 'UNKNOWN',
    bookings                  integer  NOT NULL DEFAULT 0,
    assessable                integer  NOT NULL DEFAULT 0,           -- pax count > 0
    perfect                   integer  NOT NULL DEFAULT 0,
    under                     integer  NOT NULL DEFAULT 0,
    over                      integer  NOT NULL DEFAULT 0,
    no_pax                    integer  NOT NULL DEFAULT 0,
    under_api_pnr_split       integer  NOT NULL DEFAULT 0,
    under_pnr_pnr             integer  NOT NULL DEFAULT 0,
    under_api_api             integer  NOT NULL DEFAULT 0,
    api_only_movements        integer  NOT NULL DEFAULT 0,
    pnr_only_movements        integer  NOT NULL DEFAULT 0,
    merged_movements          integer  NOT NULL DEFAULT 0,           -- API + PNR
    soft_deleted_movements    integer  NOT NULL DEFAULT 0,
    merged_into_soft_deleted  integer  NOT NULL DEFAULT 0,           -- known defect
    missing_name              integer  NOT NULL DEFAULT 0,
    missing_dob               integer  NOT NULL DEFAULT 0,
    missing_doc               integer  NOT NULL DEFAULT 0,
    api_ci_only_movements     integer  NOT NULL DEFAULT 0,           -- API movements with a check-in message only
    api_dc_only_movements     integer  NOT NULL DEFAULT 0,           -- departure confirmed only
    api_ci_dc_movements       integer  NOT NULL DEFAULT 0,           -- both
    api_no_event_movements    integer  NOT NULL DEFAULT 0,           -- no readable event code
    PRIMARY KEY (run_id, dep_country, carrier, dep_bucket, arr_bucket),
    CHECK (assessable <= bookings),
    CHECK (perfect + under + over = assessable)
);

CREATE INDEX ix_summary_snapshot ON agg_monitor.summary_snapshot (snapshot_utc, carrier, dep_bucket);

-- ---------------------------------------------------------------------
-- 3. flight_snapshot: drill-down panels 1 and 2
--    one row per run x flight
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.flight_snapshot (
    run_id                    bigint   NOT NULL REFERENCES agg_monitor.run_log (run_id) ON DELETE CASCADE,
    snapshot_utc              timestamptz NOT NULL,
    flight_no                 text     NOT NULL,                     -- normalised, e.g. EK1
    carrier                   text     NOT NULL,
    dep_port                  text,
    arr_port                  text,
    sched_dep_utc             timestamptz NOT NULL,
    hrs_to_dep                numeric(6,1) NOT NULL,                 -- negative = departed
    dep_bucket                text     NOT NULL,
    bookings                  integer  NOT NULL DEFAULT 0,
    assessable                integer  NOT NULL DEFAULT 0,
    perfect                   integer  NOT NULL DEFAULT 0,
    under                     integer  NOT NULL DEFAULT 0,
    over                      integer  NOT NULL DEFAULT 0,
    no_pax                    integer  NOT NULL DEFAULT 0,
    under_api_pnr_split       integer  NOT NULL DEFAULT 0,
    under_pnr_pnr             integer  NOT NULL DEFAULT 0,
    under_api_api             integer  NOT NULL DEFAULT 0,
    api_only_movements        integer  NOT NULL DEFAULT 0,
    pnr_only_movements        integer  NOT NULL DEFAULT 0,
    merged_movements          integer  NOT NULL DEFAULT 0,
    soft_deleted_movements    integer  NOT NULL DEFAULT 0,
    merged_into_soft_deleted  integer  NOT NULL DEFAULT 0,
    missing_name              integer  NOT NULL DEFAULT 0,
    missing_dob               integer  NOT NULL DEFAULT 0,
    missing_doc               integer  NOT NULL DEFAULT 0,
    api_ci_only_movements     integer  NOT NULL DEFAULT 0,           -- API movements with a check-in message only
    api_dc_only_movements     integer  NOT NULL DEFAULT 0,           -- departure confirmed only
    api_ci_dc_movements       integer  NOT NULL DEFAULT 0,           -- both
    api_no_event_movements    integer  NOT NULL DEFAULT 0,           -- no readable event code
    PRIMARY KEY (run_id, flight_no, sched_dep_utc)
);

CREATE INDEX ix_flight_snapshot_time   ON agg_monitor.flight_snapshot (snapshot_utc, dep_bucket, carrier);
CREATE INDEX ix_flight_snapshot_flight ON agg_monitor.flight_snapshot (flight_no, sched_dep_utc, snapshot_utc);
CREATE INDEX ix_flight_snapshot_dep    ON agg_monitor.flight_snapshot (sched_dep_utc);

-- ---------------------------------------------------------------------
-- 4. booking_detail: drill-down panel 3 and the single-flight report
--    one row per run x booking (all bookings on the flight, not only problems)
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.booking_detail (
    run_id                    bigint   NOT NULL REFERENCES agg_monitor.run_log (run_id) ON DELETE CASCADE,
    snapshot_utc              timestamptz NOT NULL,
    booking_ref_hash          text     NOT NULL,                     -- Cerberus booking movement id
    flight_no                 text     NOT NULL,
    sched_dep_utc             timestamptz NOT NULL,
    hrs_to_dep                numeric(6,1) NOT NULL,
    class                     text     NOT NULL
                              CHECK (class IN ('perfect', 'under', 'over', 'no_pax', 'empty')),
    under_type                text
                              CHECK (under_type IN ('API/PNR split', 'PNR-PNR', 'API-API')),
    pax_expected              integer,
    movements_live            integer  NOT NULL DEFAULT 0,
    movements_soft_deleted    integer  NOT NULL DEFAULT 0,
    api_only                  integer  NOT NULL DEFAULT 0,
    pnr_only                  integer  NOT NULL DEFAULT 0,
    merged                    integer  NOT NULL DEFAULT 0,
    merged_into_soft_deleted  integer  NOT NULL DEFAULT 0,
    merged_into_other_booking integer  NOT NULL DEFAULT 0,           -- Rob's "never outside the booking"
    pairs_dob_match           integer  NOT NULL DEFAULT 0,           -- within this booking
    pairs_doc_match           integer  NOT NULL DEFAULT 0,
    pairs_across_bookings     integer  NOT NULL DEFAULT 0,           -- possible broken booking link
    dob_conflict              integer  NOT NULL DEFAULT 0,           -- movements holding 2+ DOBs
    merged_same_dob           integer  NOT NULL DEFAULT 0,           -- merges where both movements share a DOB
    merged_diff_dob           integer  NOT NULL DEFAULT 0,           -- merges where both have a DOB and they differ
    merged_same_doc           integer  NOT NULL DEFAULT 0,           -- merges where both share a document number
    PRIMARY KEY (run_id, booking_ref_hash),
    CHECK (under_type IS NULL OR class = 'under')
);

CREATE INDEX ix_booking_detail_flight  ON agg_monitor.booking_detail (flight_no, sched_dep_utc, snapshot_utc);
CREATE INDEX ix_booking_detail_booking ON agg_monitor.booking_detail (booking_ref_hash, snapshot_utc);
CREATE INDEX ix_booking_detail_dep ON agg_monitor.booking_detail (sched_dep_utc, class);
CREATE INDEX ix_booking_detail_class   ON agg_monitor.booking_detail (snapshot_utc, class) WHERE class <> 'perfect';

-- ---------------------------------------------------------------------
-- 5. movement_detail: what we know about each movement (Rob's EK0001 ask)
--    one row per run x movement, including soft-deleted ones
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.movement_detail (
    run_id                    bigint   NOT NULL REFERENCES agg_monitor.run_log (run_id) ON DELETE CASCADE,
    movement_hash             text     NOT NULL,
    booking_ref_hash          text     NOT NULL,
    flight_no                 text     NOT NULL,
    sched_dep_utc             timestamptz NOT NULL,
    source                    text     NOT NULL
                              CHECK (source IN ('API', 'PNR', 'API+PNR')),
    messages                  integer  NOT NULL DEFAULT 0,
    soft_deleted              boolean  NOT NULL DEFAULT false,
    merged_into_hash          text,                                  -- UNDER-AGGREGATED-MOVEMENTS-ID target
    merged_into_soft_deleted  boolean  NOT NULL DEFAULT false,       -- defect
    merged_into_other_booking boolean  NOT NULL DEFAULT false,
    svx_id_count              integer  NOT NULL DEFAULT 0,
    pole_id_count             integer  NOT NULL DEFAULT 0,
    person_pole_hash          text,                                  -- the P= pole
    name_present              boolean  NOT NULL,
    dob_present               boolean  NOT NULL,
    doc_present               boolean  NOT NULL,
    passenger_ref_present     boolean  NOT NULL,
    dob_conflict              boolean  NOT NULL DEFAULT false,       -- 2+ DOBs: possible over-aggregation
    name_conflict             boolean  NOT NULL DEFAULT false,
    api_event                 text     CHECK (api_event IN ('CI', 'DC', 'CI+DC', 'OTHER', 'NONE')),
    merged_same_dob           boolean,                               -- soft-deleted: same DOB as the movement it merged into
    merged_same_doc           boolean,
    merged_name_match         text     CHECK (merged_name_match IN ('exact', 'token_order', 'subset', 'partial', 'different', 'missing')),
    PRIMARY KEY (run_id, movement_hash),
    FOREIGN KEY (run_id, booking_ref_hash)
        REFERENCES agg_monitor.booking_detail (run_id, booking_ref_hash) ON DELETE CASCADE
);

CREATE INDEX ix_movement_detail_booking ON agg_monitor.movement_detail (run_id, booking_ref_hash);
CREATE INDEX ix_movement_detail_flight  ON agg_monitor.movement_detail (flight_no, sched_dep_utc);

-- ---------------------------------------------------------------------
-- 6. movement_pair: two movements sharing a DOB or a document
--    within a booking (should have merged) or across bookings (broken link)
-- ---------------------------------------------------------------------
CREATE TABLE agg_monitor.movement_pair (
    run_id                    bigint   NOT NULL REFERENCES agg_monitor.run_log (run_id) ON DELETE CASCADE,
    flight_no                 text     NOT NULL,
    sched_dep_utc             timestamptz NOT NULL,
    movement_a_hash           text     NOT NULL,
    movement_b_hash           text     NOT NULL,
    booking_a_hash            text     NOT NULL,
    booking_b_hash            text     NOT NULL,
    scope                     text     NOT NULL
                              CHECK (scope IN ('within_booking', 'across_bookings')),
    source_a                  text     NOT NULL,
    source_b                  text     NOT NULL,
    dob_match                 boolean  NOT NULL,
    doc_match                 boolean  NOT NULL,
    name_match                text     NOT NULL
                              CHECK (name_match IN ('exact', 'token_order', 'subset', 'partial', 'different', 'missing')),
    passenger_ref_match       boolean,                               -- null = one side has none
    likely_same_person        boolean  NOT NULL,
    PRIMARY KEY (run_id, movement_a_hash, movement_b_hash),
    CHECK (movement_a_hash < movement_b_hash),                       -- store each pair once
    CHECK (dob_match OR doc_match),
    CHECK ((scope = 'within_booking') = (booking_a_hash = booking_b_hash)),
    FOREIGN KEY (run_id, movement_a_hash)
        REFERENCES agg_monitor.movement_detail (run_id, movement_hash) ON DELETE CASCADE,
    FOREIGN KEY (run_id, movement_b_hash)
        REFERENCES agg_monitor.movement_detail (run_id, movement_hash) ON DELETE CASCADE
);

CREATE INDEX ix_movement_pair_flight ON agg_monitor.movement_pair (flight_no, sched_dep_utc, scope);

-- ---------------------------------------------------------------------
-- Grafana: read-only role (the script's write role is set up separately)
-- ---------------------------------------------------------------------
-- CREATE ROLE agg_monitor_reader NOLOGIN;
-- GRANT USAGE  ON SCHEMA agg_monitor TO agg_monitor_reader;
-- GRANT SELECT ON ALL TABLES IN SCHEMA agg_monitor TO agg_monitor_reader;
-- ALTER DEFAULT PRIVILEGES IN SCHEMA agg_monitor GRANT SELECT ON TABLES TO agg_monitor_reader;

-- Retention, e.g. 90 days (cascades to every table):
-- DELETE FROM agg_monitor.run_log WHERE snapshot_utc < now() - interval '90 days';
