-- Explicit local T5.8 manifest boundary fixture only. It is not production DDL
-- and does not represent an executed T5.8 publisher.
CREATE TABLE IF NOT EXISTS horizon_api.project_summaries (
    run_id text NOT NULL,
    as_of timestamptz NOT NULL,
    season_type text NOT NULL,
    season_year integer NOT NULL,
    project_pk text NOT NULL,
    window_end date NOT NULL,
    has_sow boolean NOT NULL,
    PRIMARY KEY (run_id, project_pk)
);
CREATE TABLE IF NOT EXISTS horizon_api.project_sow_timeline (
    run_id text NOT NULL,
    project_pk text NOT NULL,
    document jsonb NOT NULL,
    PRIMARY KEY (run_id, project_pk)
);
