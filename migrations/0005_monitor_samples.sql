-- Step 1.10b3b1 (ADR 0022 decision 6): isp-monitor's raw samples, kept 48 hours by default.
-- Counters and gauges only: a metric name, its labels (device ids, service names, paths, sender addresses)
-- and a number. Never log lines or subscriber data.
-- The migration runner applies this file in one transaction. Never edit it after release.

-- One row per series, so that each sample is only an id, a time and a value.
CREATE TABLE isp_monitor.series (
    series_id  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    target     text NOT NULL CHECK (length(target) BETWEEN 1 AND 128),
    name       text NOT NULL CHECK (name ~ '^[a-zA-Z_:][a-zA-Z0-9_:]{0,199}$'),
    labels     text NOT NULL CHECK (length(labels) <= 4000),
    first_seen timestamptz NOT NULL DEFAULT now(),
    UNIQUE (target, name, labels)
);

-- isp-monitor removes rows older than its sample_keep_hours in bounded batches after each poll.
CREATE TABLE isp_monitor.samples (
    series_id integer NOT NULL REFERENCES isp_monitor.series (series_id),
    at        timestamptz NOT NULL,
    value     double precision NOT NULL
);
CREATE INDEX samples_at_idx ON isp_monitor.samples (at);
CREATE INDEX samples_series_at_idx ON isp_monitor.samples (series_id, at);

GRANT SELECT, INSERT ON isp_monitor.series TO monitor_writer;
GRANT SELECT, INSERT, DELETE ON isp_monitor.samples TO monitor_writer;
GRANT SELECT ON isp_monitor.series, isp_monitor.samples TO catalog_auditor;
