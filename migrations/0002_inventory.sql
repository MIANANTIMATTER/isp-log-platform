-- Device inventory and its audit trail (Step 1.6, ADR 0018). `devices` was empty before this.
-- Never edit this file after release; add a new numbered file instead.

ALTER TABLE isp_catalog.devices
    ALTER COLUMN parser_id DROP NOT NULL,
    ALTER COLUMN parser_version DROP NOT NULL,
    ADD COLUMN display_name text NOT NULL DEFAULT '',
    ADD COLUMN firmware text,
    ADD COLUMN tls_identity text,
    ADD COLUMN nat_pools cidr[] NOT NULL DEFAULT '{}',
    ADD COLUMN subscriber_ranges cidr[] NOT NULL DEFAULT '{}',
    ADD COLUMN clock_skew_tolerance_seconds integer NOT NULL DEFAULT 300
        CHECK (clock_skew_tolerance_seconds BETWEEN 0 AND 86400),
    ADD COLUMN expected_eps_max bigint CHECK (expected_eps_max > 0),
    ADD COLUMN shared_nat_pool_group text,
    ADD COLUMN transport_protocol text NOT NULL DEFAULT 'udp'
        CHECK (transport_protocol IN ('udp', 'tcp', 'tls')),
    ADD COLUMN transport_port integer NOT NULL DEFAULT 514 CHECK (transport_port BETWEEN 1 AND 65535),
    ADD COLUMN timezone text,
    ADD COLUMN expected_subscribers integer NOT NULL DEFAULT 0 CHECK (expected_subscribers >= 0),
    ADD COLUMN silence_alert_minutes smallint NOT NULL DEFAULT 5 CHECK (silence_alert_minutes BETWEEN 1 AND 1440),
    ADD COLUMN alert_severity text NOT NULL DEFAULT 'critical' CHECK (alert_severity IN ('critical', 'warning')),
    ADD COLUMN notify_groups text[] NOT NULL DEFAULT '{}',
    ADD COLUMN expected_min_eps double precision CHECK (expected_min_eps > 0),
    ADD COLUMN muted_until timestamptz,
    ADD COLUMN config_version integer NOT NULL DEFAULT 1 CHECK (config_version > 0),
    ADD COLUMN config jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN retired_at timestamptz,
    ADD CONSTRAINT devices_parser_pair CHECK ((parser_id IS NULL) = (parser_version IS NULL));

-- One row per inventory version that was loaded.
CREATE TABLE isp_catalog.inventory_versions (
    config_version integer PRIMARY KEY CHECK (config_version > 0),
    sha256         text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    device_count   integer NOT NULL CHECK (device_count >= 0),
    enabled_count  integer NOT NULL CHECK (enabled_count >= 0),
    loaded_by      text NOT NULL CHECK (loaded_by ~ '^[A-Za-z0-9._@-]{1,128}$'),
    loaded_at      timestamptz NOT NULL DEFAULT now()
);

-- Who changed which device, when, and which fields.
CREATE TABLE isp_catalog.device_audit (
    audit_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    config_version integer NOT NULL REFERENCES isp_catalog.inventory_versions (config_version),
    device_id      text NOT NULL,
    action         text NOT NULL CHECK (action IN ('added', 'changed', 'enabled', 'disabled', 'removed')),
    changed_fields text[] NOT NULL DEFAULT '{}',
    actor          text NOT NULL,
    occurred_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX device_audit_device_idx ON isp_catalog.device_audit (device_id, occurred_at);

CREATE FUNCTION isp_catalog.forbid_inventory_history_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION 'inventory history is append-only';
END
$$;
REVOKE ALL ON FUNCTION isp_catalog.forbid_inventory_history_change() FROM PUBLIC;
CREATE TRIGGER inventory_versions_no_change BEFORE UPDATE OR DELETE ON isp_catalog.inventory_versions
    FOR EACH ROW EXECUTE FUNCTION isp_catalog.forbid_inventory_history_change();
CREATE TRIGGER inventory_versions_no_truncate BEFORE TRUNCATE ON isp_catalog.inventory_versions
    FOR EACH STATEMENT EXECUTE FUNCTION isp_catalog.forbid_inventory_history_change();
CREATE TRIGGER device_audit_no_change BEFORE UPDATE OR DELETE ON isp_catalog.device_audit
    FOR EACH ROW EXECUTE FUNCTION isp_catalog.forbid_inventory_history_change();
CREATE TRIGGER device_audit_no_truncate BEFORE TRUNCATE ON isp_catalog.device_audit
    FOR EACH STATEMENT EXECUTE FUNCTION isp_catalog.forbid_inventory_history_change();

GRANT SELECT, INSERT ON isp_catalog.inventory_versions, isp_catalog.device_audit TO catalog_admin;
GRANT SELECT ON isp_catalog.inventory_versions, isp_catalog.device_audit, isp_catalog.devices TO catalog_auditor;
