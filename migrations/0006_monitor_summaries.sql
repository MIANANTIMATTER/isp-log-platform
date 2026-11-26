-- Step 1.10b3b2 (ADR 0022 decision 6): isp-monitor's one-minute summaries, kept 30 days by default.
-- Minimum, maximum, last value and number of samples of one series in one minute. Numbers only.
-- The migration runner applies this file in one transaction. Never edit it after release.

-- isp-monitor writes a minute when it closes. A monitor that restarts within a minute merges its part with
-- the row the earlier process wrote. Rows older than summary_keep_days are removed in bounded batches.
CREATE TABLE isp_monitor.minute_summaries (
    series_id  integer NOT NULL REFERENCES isp_monitor.series (series_id),
    minute     timestamptz NOT NULL CHECK (minute = date_trunc('minute', minute)),
    min_value  double precision NOT NULL,
    max_value  double precision NOT NULL,
    last_value double precision NOT NULL,
    samples    integer NOT NULL CHECK (samples > 0),
    PRIMARY KEY (series_id, minute),
    CHECK (min_value <= max_value)
);
CREATE INDEX minute_summaries_minute_idx ON isp_monitor.minute_summaries (minute);

GRANT SELECT, INSERT, UPDATE, DELETE ON isp_monitor.minute_summaries TO monitor_writer;
GRANT SELECT ON isp_monitor.minute_summaries TO catalog_auditor;
