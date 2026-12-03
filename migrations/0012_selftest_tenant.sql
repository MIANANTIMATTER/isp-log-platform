-- Step 1.12c3b (owner, 3 Dec 2026): the deployment self-test. The reserved id _selftest is allowed as a tenant and
-- a device id, and its segments never reach the search views. Only the deploy-owned selftest.yaml can bring it in:
-- the inventory loader refuses any id starting with "_" in an operator's devices.yaml.
ALTER TABLE isp_catalog.tenants DROP CONSTRAINT tenants_tenant_id_check;
ALTER TABLE isp_catalog.tenants ADD CONSTRAINT tenants_tenant_id_check
    CHECK (tenant_id ~ '^[a-z0-9][a-z0-9._-]{0,62}$' OR tenant_id = '_selftest');

ALTER TABLE isp_catalog.devices DROP CONSTRAINT devices_device_id_check;
ALTER TABLE isp_catalog.devices ADD CONSTRAINT devices_device_id_check
    CHECK (device_id ~ '^[a-z0-9][a-z0-9._-]{0,62}$' OR device_id = '_selftest');

-- Search never returns the self-test's rows: normal search reads only these views (catalog_reader).
CREATE OR REPLACE VIEW isp_catalog.searchable_segments WITH (security_barrier) AS
    SELECT segment_id, tenant_id, event_type, schema_version, segment_format_version, window_start,
           window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path, size_bytes,
           row_count, row_groups, sha256, codec
    FROM isp_catalog.segments
    WHERE status = 'published' AND tenant_id <> '_selftest';

CREATE OR REPLACE VIEW isp_catalog.searchable_segment_ip_ranges WITH (security_barrier) AS
    SELECT r.segment_id, s.tenant_id, r.ip_column, r.min_ip, r.max_ip
    FROM isp_catalog.segment_ip_ranges AS r
    JOIN isp_catalog.segments AS s USING (segment_id)
    WHERE s.status = 'published' AND s.tenant_id <> '_selftest';
