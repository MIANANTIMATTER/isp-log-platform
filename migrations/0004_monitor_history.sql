-- Step 1.10b3a (ADR 0022 decision 6): isp-monitor's alert history, in its own schema with its own role.
-- Metadata only: rule ids, alert names, subjects (device ids, service names, disk paths, sender addresses),
-- summaries and operator notes. Never log lines or subscriber data.
-- The migration runner applies this file in one transaction. Never edit it after release.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'monitor_writer') THEN
        CREATE ROLE monitor_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO monitor_writer', current_database());
END
$$;

CREATE SCHEMA isp_monitor;
REVOKE ALL ON SCHEMA isp_monitor FROM PUBLIC;
GRANT USAGE ON SCHEMA isp_monitor TO monitor_writer, catalog_auditor;

-- Every alert transition. Append-only, and kept with no automatic removal until the owner approves a
-- retention period (ADR 0022 decision 6).
CREATE TABLE isp_monitor.alert_events (
    event_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at    timestamptz NOT NULL,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    kind           text NOT NULL CHECK (kind IN ('fired', 'repeated', 'resolved', 'acknowledged', 'silenced')),
    announced      boolean NOT NULL,
    rule_id        text NOT NULL CHECK (rule_id ~ '^[a-z][a-z0-9_]{1,63}$'),
    alert          text NOT NULL CHECK (alert ~ '^[A-Z][A-Za-z0-9]{1,63}$'),
    subject        text NOT NULL CHECK (length(subject) BETWEEN 1 AND 512),
    severity       text NOT NULL CHECK (severity IN ('critical', 'warning')),
    summary        text NOT NULL CHECK (length(summary) <= 2000),
    inhibited_by   text CHECK (length(inhibited_by) <= 600),
    actor          text CHECK (length(actor) BETWEEN 1 AND 128),
    note           text CHECK (length(note) <= 1000),
    silenced_until timestamptz
);
CREATE INDEX alert_events_time_idx ON isp_monitor.alert_events (occurred_at);
CREATE INDEX alert_events_subject_idx ON isp_monitor.alert_events (rule_id, subject, occurred_at);

CREATE FUNCTION isp_monitor.forbid_event_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION 'alert_events is append-only';
END
$$;
REVOKE ALL ON FUNCTION isp_monitor.forbid_event_change() FROM PUBLIC;
CREATE TRIGGER alert_events_no_change BEFORE UPDATE OR DELETE ON isp_monitor.alert_events
    FOR EACH ROW EXECUTE FUNCTION isp_monitor.forbid_event_change();
CREATE TRIGGER alert_events_no_truncate BEFORE TRUNCATE ON isp_monitor.alert_events
    FOR EACH STATEMENT EXECUTE FUNCTION isp_monitor.forbid_event_change();

-- The alerts open now, so that a restarted monitor neither forgets them nor announces them again.
-- isp-monitor replaces these rows after each poll that changed them.
CREATE TABLE isp_monitor.open_alerts (
    rule_id         text NOT NULL CHECK (rule_id ~ '^[a-z][a-z0-9_]{1,63}$'),
    subject         text NOT NULL CHECK (length(subject) BETWEEN 1 AND 512),
    alert           text NOT NULL CHECK (alert ~ '^[A-Z][A-Za-z0-9]{1,63}$'),
    state           text NOT NULL CHECK (state IN ('pending', 'firing')),
    severity        text NOT NULL CHECK (severity IN ('critical', 'warning')),
    notify          text[] NOT NULL CHECK (cardinality(notify) <= 32),
    summary         text NOT NULL CHECK (length(summary) <= 2000),
    since_at        timestamptz NOT NULL,
    announced_at    timestamptz,
    ack_by          text CHECK (length(ack_by) BETWEEN 1 AND 128),
    ack_at          timestamptz,
    ack_note        text CHECK (length(ack_note) <= 1000),
    silence_by      text CHECK (length(silence_by) BETWEEN 1 AND 128),
    silenced_until  timestamptz,
    silence_note    text CHECK (length(silence_note) <= 1000),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rule_id, subject),
    CHECK ((ack_by IS NULL) = (ack_at IS NULL)),
    CHECK ((silence_by IS NULL) = (silenced_until IS NULL))
);

GRANT INSERT ON isp_monitor.alert_events TO monitor_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON isp_monitor.open_alerts TO monitor_writer;
GRANT SELECT ON isp_monitor.alert_events, isp_monitor.open_alerts TO catalog_auditor;
