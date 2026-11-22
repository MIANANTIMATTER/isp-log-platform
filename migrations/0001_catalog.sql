-- Catalog v1 (spec section 8, ADR 0006, ADR 0017). Metadata only: no NAT event ever goes in here.
-- The migration runner applies this file in one transaction. Never edit it after release; add a
-- new numbered file instead (the runner verifies checksums).

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['catalog_writer', 'catalog_reader', 'catalog_admin', 'catalog_auditor'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', role_name);
        END IF;
    END LOOP;
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO catalog_writer, catalog_reader, catalog_admin, catalog_auditor',
        current_database()
    );
END
$$;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA isp_catalog FROM PUBLIC;
GRANT USAGE ON SCHEMA isp_catalog TO catalog_writer, catalog_reader, catalog_admin, catalog_auditor;
REVOKE ALL ON TABLE isp_catalog.schema_migrations FROM PUBLIC;

CREATE TABLE isp_catalog.tenants (
    tenant_id      text PRIMARY KEY CHECK (tenant_id ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    status         text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    retention_days integer CHECK (retention_days > 0),
    config_version integer NOT NULL DEFAULT 1 CHECK (config_version > 0),
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE isp_catalog.parser_versions (
    parser_id        text NOT NULL CHECK (parser_id ~ '^[a-z][a-z0-9-]{1,62}$'),
    parser_version   text NOT NULL CHECK (parser_version ~ '^[0-9]+\.[0-9]+\.[0-9]+$'),
    vendor           text,
    activation_state text NOT NULL DEFAULT 'observed' CHECK (activation_state IN ('observed', 'active', 'retired')),
    released_at      timestamptz,
    first_seen_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (parser_id, parser_version)
);

CREATE TABLE isp_catalog.devices (
    device_id        text PRIMARY KEY CHECK (device_id ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    tenant_id        text NOT NULL REFERENCES isp_catalog.tenants (tenant_id),
    hostname         text NOT NULL,
    vendor           text NOT NULL,
    model            text,
    source_addresses inet[] NOT NULL CHECK (cardinality(source_addresses) > 0),
    reported_name    text,
    parser_id        text NOT NULL,
    parser_version   text NOT NULL,
    enabled          boolean NOT NULL DEFAULT true,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (parser_id, parser_version) REFERENCES isp_catalog.parser_versions (parser_id, parser_version)
);
CREATE INDEX devices_tenant_idx ON isp_catalog.devices (tenant_id);

CREATE TABLE isp_catalog.segments (
    segment_id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id              text NOT NULL REFERENCES isp_catalog.tenants (tenant_id),
    event_type             text NOT NULL CHECK (event_type ~ '^[a-z0-9_]{1,64}$'),
    schema_version         integer NOT NULL CHECK (schema_version > 0),
    segment_format_version integer NOT NULL CHECK (segment_format_version > 0),
    window_start           timestamptz NOT NULL,
    window_minutes         smallint NOT NULL CHECK (window_minutes IN (1, 5, 15)),
    is_late                boolean NOT NULL,
    event_time_min_ns      bigint NOT NULL,
    event_time_max_ns      bigint NOT NULL,
    relative_path          text COLLATE "C" NOT NULL UNIQUE
                           CHECK (relative_path !~ '^/' AND relative_path !~ '\.\.' AND relative_path ~ '\.parquet$'),
    size_bytes             bigint NOT NULL CHECK (size_bytes > 0),
    row_count              bigint NOT NULL CHECK (row_count > 0),
    row_groups             integer NOT NULL CHECK (row_groups > 0),
    raw_log_bytes          bigint NOT NULL CHECK (raw_log_bytes >= 0),
    sha256                 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    codec                  text NOT NULL,
    zstd_level             integer NOT NULL,
    writer_id              text NOT NULL,
    writer_sequence        bigint NOT NULL CHECK (writer_sequence >= 0),
    parser_versions        text[] NOT NULL,
    idempotency_key        text NOT NULL UNIQUE CHECK (idempotency_key ~ '^[0-9a-f]{64}$'),
    status                 text NOT NULL DEFAULT 'published' CHECK (status IN ('published', 'quarantined')),
    status_reason          text,
    status_changed_at      timestamptz NOT NULL DEFAULT now(),
    registered_at          timestamptz NOT NULL DEFAULT now(),
    CHECK (event_time_min_ns <= event_time_max_ns),
    CHECK (
        (status = 'published' AND status_reason IS NULL)
        OR (status = 'quarantined'
            AND status_reason IN ('missing_file', 'size_mismatch', 'manifest_mismatch', 'checksum_mismatch'))
    )
);
CREATE INDEX segments_search_idx ON isp_catalog.segments (tenant_id, event_type, event_time_min_ns, event_time_max_ns)
    WHERE status = 'published';
CREATE INDEX segments_status_idx ON isp_catalog.segments (status) WHERE status <> 'published';

-- A missing row means "cannot prune by this column", never "this segment has no such address".
CREATE TABLE isp_catalog.segment_ip_ranges (
    segment_id uuid NOT NULL REFERENCES isp_catalog.segments (segment_id),
    ip_column  text NOT NULL CHECK (ip_column IN ('public_ip', 'private_ip', 'source_ip', 'destination_ip')),
    min_ip     bytea NOT NULL CHECK (octet_length(min_ip) = 16),
    max_ip     bytea NOT NULL CHECK (octet_length(max_ip) = 16),
    PRIMARY KEY (segment_id, ip_column),
    CHECK (min_ip <= max_ip)
);
CREATE INDEX segment_ip_ranges_lookup_idx ON isp_catalog.segment_ip_ranges (ip_column, min_ip, max_ip);

CREATE TABLE isp_catalog.segment_input_ranges (
    segment_id     uuid NOT NULL REFERENCES isp_catalog.segments (segment_id),
    stream         text NOT NULL,
    first_position bigint NOT NULL CHECK (first_position >= 0),
    last_position  bigint NOT NULL,
    row_count      bigint NOT NULL CHECK (row_count > 0),
    PRIMARY KEY (segment_id, stream),
    CHECK (first_position <= last_position)
);
CREATE INDEX segment_input_ranges_stream_idx ON isp_catalog.segment_input_ranges (stream, first_position, last_position);

-- Identity only for now. Credentials and sessions arrive with the API in Phase 2.
CREATE TABLE isp_catalog.users (
    user_id     uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    username    text NOT NULL UNIQUE CHECK (username ~ '^[A-Za-z0-9._@-]{1,128}$'),
    status      text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE isp_catalog.roles (
    role_name   text PRIMARY KEY,
    description text NOT NULL
);
INSERT INTO isp_catalog.roles (role_name, description) VALUES
    ('viewer', 'Read-only access with masked subscriber data'),
    ('investigator', 'Search and export within assigned tenants'),
    ('device_admin', 'Manage devices, thresholds and mutes'),
    ('platform_admin', 'Administer the platform'),
    ('auditor', 'Read audit records');

CREATE TABLE isp_catalog.user_roles (
    assignment_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id       uuid NOT NULL REFERENCES isp_catalog.users (user_id),
    role_name     text NOT NULL REFERENCES isp_catalog.roles (role_name),
    tenant_id     text REFERENCES isp_catalog.tenants (tenant_id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE NULLS NOT DISTINCT (user_id, role_name, tenant_id)
);

CREATE TABLE isp_catalog.search_audit (
    audit_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at   timestamptz NOT NULL DEFAULT now(),
    actor_user_id uuid NOT NULL REFERENCES isp_catalog.users (user_id),
    tenant_id     text NOT NULL REFERENCES isp_catalog.tenants (tenant_id),
    request_id    uuid NOT NULL,
    export_id     uuid,
    criteria      jsonb NOT NULL,
    result_count  bigint CHECK (result_count >= 0),
    outcome       text NOT NULL CHECK (outcome IN ('success', 'denied', 'failed', 'timeout'))
);
CREATE INDEX search_audit_tenant_time_idx ON isp_catalog.search_audit (tenant_id, occurred_at);

CREATE FUNCTION isp_catalog.forbid_audit_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION 'search_audit is append-only';
END
$$;
REVOKE ALL ON FUNCTION isp_catalog.forbid_audit_change() FROM PUBLIC;
CREATE TRIGGER search_audit_no_change BEFORE UPDATE OR DELETE ON isp_catalog.search_audit
    FOR EACH ROW EXECUTE FUNCTION isp_catalog.forbid_audit_change();
CREATE TRIGGER search_audit_no_truncate BEFORE TRUNCATE ON isp_catalog.search_audit
    FOR EACH STATEMENT EXECUTE FUNCTION isp_catalog.forbid_audit_change();

-- Search only ever sees finished, unquarantined segments.
CREATE VIEW isp_catalog.searchable_segments WITH (security_barrier) AS
    SELECT segment_id, tenant_id, event_type, schema_version, segment_format_version, window_start,
           window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path, size_bytes,
           row_count, row_groups, sha256, codec
    FROM isp_catalog.segments
    WHERE status = 'published';

CREATE VIEW isp_catalog.searchable_segment_ip_ranges WITH (security_barrier) AS
    SELECT r.segment_id, s.tenant_id, r.ip_column, r.min_ip, r.max_ip
    FROM isp_catalog.segment_ip_ranges AS r
    JOIN isp_catalog.segments AS s USING (segment_id)
    WHERE s.status = 'published';

-- Writer: registers segments and marks them quarantined. It can never delete or rewrite them.
GRANT SELECT ON isp_catalog.tenants TO catalog_writer;
GRANT SELECT, INSERT ON isp_catalog.parser_versions TO catalog_writer;
GRANT SELECT, INSERT ON isp_catalog.segments, isp_catalog.segment_ip_ranges, isp_catalog.segment_input_ranges
    TO catalog_writer;
GRANT UPDATE (status, status_reason, status_changed_at) ON isp_catalog.segments TO catalog_writer;

-- Reader (search): only finished segments, and it must be able to write its audit row.
GRANT SELECT ON isp_catalog.searchable_segments, isp_catalog.searchable_segment_ip_ranges TO catalog_reader;
GRANT INSERT ON isp_catalog.search_audit TO catalog_reader;

-- Admin (inventory and identity): no delete, and no access to the audit trail.
GRANT SELECT, INSERT, UPDATE ON isp_catalog.tenants, isp_catalog.parser_versions, isp_catalog.devices,
    isp_catalog.users, isp_catalog.user_roles TO catalog_admin;
GRANT SELECT ON isp_catalog.roles, isp_catalog.segments TO catalog_admin;

-- Auditor: read-only.
GRANT SELECT ON isp_catalog.search_audit, isp_catalog.users, isp_catalog.roles, isp_catalog.user_roles,
    isp_catalog.tenants TO catalog_auditor;
