-- Step 1.10b4b2 (ADR 0022 decision 7): every reload of isp-monitor's rules, applied or refused.
-- Reloads are controlled and audited, like the inventory. Append-only.
-- The migration runner applies this file in one transaction. Never edit it after release.

CREATE TABLE isp_monitor.rules_reloads (
    reload_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at    timestamptz NOT NULL,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    actor          text NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    result         text NOT NULL CHECK (result IN ('applied', 'refused')),
    rules_sha256   text CHECK (rules_sha256 ~ '^[0-9a-f]{64}$'),
    rules          integer CHECK (rules >= 0),
    alerts_kept    integer CHECK (alerts_kept >= 0),
    alerts_dropped integer CHECK (alerts_dropped >= 0),
    error          text CHECK (length(error) <= 2000),
    CHECK ((result = 'refused') = (error IS NOT NULL))
);
CREATE INDEX rules_reloads_time_idx ON isp_monitor.rules_reloads (occurred_at);

CREATE FUNCTION isp_monitor.forbid_reload_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION 'rules_reloads is append-only';
END
$$;
REVOKE ALL ON FUNCTION isp_monitor.forbid_reload_change() FROM PUBLIC;
CREATE TRIGGER rules_reloads_no_change BEFORE UPDATE OR DELETE ON isp_monitor.rules_reloads
    FOR EACH ROW EXECUTE FUNCTION isp_monitor.forbid_reload_change();
CREATE TRIGGER rules_reloads_no_truncate BEFORE TRUNCATE ON isp_monitor.rules_reloads
    FOR EACH STATEMENT EXECUTE FUNCTION isp_monitor.forbid_reload_change();

GRANT INSERT ON isp_monitor.rules_reloads TO monitor_writer;
GRANT SELECT ON isp_monitor.rules_reloads TO catalog_auditor;
