-- Phase 2 part 2.3a2 (ADR 0030, decision 5): the group role of `isp-search`. It may read the two searchable views and
-- nothing else: no table, no audit, no write. `isp-search` logs in as its own role, a member of this one
-- (`search.user` in platform.yaml).
-- `catalog_reader` keeps its grants for now, including INSERT on search_audit: audit moves to `isp-api` in part 2.5,
-- which removes that grant.
-- The migration runner applies this file in one transaction. Never edit it after release.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'search_reader') THEN
        CREATE ROLE search_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO search_reader', current_database());
END $$;

GRANT USAGE ON SCHEMA isp_catalog TO search_reader;
GRANT SELECT ON isp_catalog.searchable_segments, isp_catalog.searchable_segment_ip_ranges TO search_reader;
