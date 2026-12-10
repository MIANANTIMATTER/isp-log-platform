-- Phase 2 part 2.2b2a (ADR 0012, step 5): search reads each segment's page-index region from the catalog, so the
-- searchable view gains the three columns of migration 14. Everything else is as in migration 12: the same columns
-- in the same order (CREATE OR REPLACE VIEW may only add columns at the end), the same filter, and the grants stay.
-- A segment written before part 2.2b has all three NULL; search then reads it with row-group statistics only
-- (owner, 10 Dec 2026, decision B).
-- The migration runner applies this file in one transaction. Never edit it after release.

CREATE OR REPLACE VIEW isp_catalog.searchable_segments WITH (security_barrier) AS
    SELECT segment_id, tenant_id, event_type, schema_version, segment_format_version, window_start,
           window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path, size_bytes,
           row_count, row_groups, sha256, codec, page_index_offset, page_index_length, page_index_sha256
    FROM isp_catalog.segments
    WHERE status = 'published' AND tenant_id <> '_selftest';
