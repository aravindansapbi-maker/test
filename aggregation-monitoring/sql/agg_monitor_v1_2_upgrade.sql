-- agg_monitor v1.2 upgrade - for the tables already created in mmametricsdb (v1.0/1.1).
-- Run once, as agg_owner (or as root after: SET ROLE agg_owner;). Safe to rerun (IF NOT EXISTS).
--   * API message type counts (CI = check-in, DC = departure confirmed)
--   * how each merged (soft-deleted) movement compares with the movement it merged into
--   * booking/movement id columns now hold the Cerberus ids (already system hashes; agreed with Rob 11/12)
--   * indexes for the daily (departure date) views

BEGIN;

ALTER TABLE agg_monitor.summary_snapshot
    ADD COLUMN IF NOT EXISTS api_ci_only_movements  integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_dc_only_movements  integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_ci_dc_movements    integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_no_event_movements integer NOT NULL DEFAULT 0;

ALTER TABLE agg_monitor.flight_snapshot
    ADD COLUMN IF NOT EXISTS api_ci_only_movements  integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_dc_only_movements  integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_ci_dc_movements    integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS api_no_event_movements integer NOT NULL DEFAULT 0;

ALTER TABLE agg_monitor.booking_detail
    ADD COLUMN IF NOT EXISTS merged_same_dob integer NOT NULL DEFAULT 0,   -- merges where both movements share a DOB
    ADD COLUMN IF NOT EXISTS merged_diff_dob integer NOT NULL DEFAULT 0,   -- merges where both have a DOB and they differ
    ADD COLUMN IF NOT EXISTS merged_same_doc integer NOT NULL DEFAULT 0;   -- merges where both share a document number

ALTER TABLE agg_monitor.movement_detail
    ADD COLUMN IF NOT EXISTS api_event text
        CHECK (api_event IN ('CI', 'DC', 'CI+DC', 'OTHER', 'NONE')),
    ADD COLUMN IF NOT EXISTS merged_same_dob boolean,
    ADD COLUMN IF NOT EXISTS merged_same_doc boolean,
    ADD COLUMN IF NOT EXISTS merged_name_match text
        CHECK (merged_name_match IN ('exact', 'token_order', 'subset', 'partial', 'different', 'missing'));

CREATE INDEX IF NOT EXISTS ix_flight_snapshot_dep ON agg_monitor.flight_snapshot (sched_dep_utc);
CREATE INDEX IF NOT EXISTS ix_booking_detail_dep  ON agg_monitor.booking_detail (sched_dep_utc, class);

COMMENT ON COLUMN agg_monitor.booking_detail.booking_ref_hash IS 'Cerberus booking movement id (from loader v1.2; salted hash before)';
COMMENT ON COLUMN agg_monitor.movement_detail.movement_hash   IS 'Cerberus movement id, without source prefix (from loader v1.2)';
COMMENT ON COLUMN agg_monitor.movement_detail.person_pole_hash IS 'salted hash of the P= POLE id (points at a person, so never stored raw)';

COMMIT;

-- Optional, recommended: clear the SIT test runs loaded with the old double-hashed ids,
-- so the drill-downs only show ids that can be searched in Cerberus. Everything cascades from run_log.
-- DELETE FROM agg_monitor.run_log WHERE env = 'SIT';
