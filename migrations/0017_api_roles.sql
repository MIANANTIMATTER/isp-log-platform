-- Phase 2 part 2.4a2a (ADR 0031, decision 11): the two group roles of `isp-api`. `isp-api` logs in as its own role,
-- `isp_api` (`api.user` in platform.yaml), a member of both; the deploy creates that login in part 2.10.
-- Neither role may change the catalog's segments, the inventory or the monitor's history, and neither may read
-- segment rows, quarantine contents, checkpoints, search_audit or the migrations table.
-- api_reader: read-only, for the pages. What is searchable, the inventory and its history, and isp_monitor's
--   history and alerts.
-- api_identity: the accounts. Read, create and enable or disable users (status is the only column it may change),
--   and read the roles and role assignments. Credentials and sessions are granted by the migration that creates
--   them (part 2.4b); the audit function by part 2.5.
-- The migration runner applies this file in one transaction. Never edit it after release.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'api_reader') THEN
        CREATE ROLE api_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'api_identity') THEN
        CREATE ROLE api_identity NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO api_reader, api_identity', current_database());
END $$;

GRANT USAGE ON SCHEMA isp_catalog TO api_reader, api_identity;
GRANT USAGE ON SCHEMA isp_monitor TO api_reader;

GRANT SELECT ON isp_catalog.searchable_segments, isp_catalog.searchable_segment_ip_ranges TO api_reader;
GRANT SELECT ON isp_catalog.tenants, isp_catalog.devices, isp_catalog.inventory_versions, isp_catalog.device_audit
    TO api_reader;
GRANT SELECT ON isp_monitor.alert_events, isp_monitor.open_alerts, isp_monitor.series, isp_monitor.samples,
    isp_monitor.minute_summaries, isp_monitor.rules_reloads TO api_reader;

GRANT SELECT, INSERT ON isp_catalog.users TO api_identity;
GRANT UPDATE (status) ON isp_catalog.users TO api_identity;
GRANT SELECT ON isp_catalog.roles, isp_catalog.user_roles TO api_identity;
