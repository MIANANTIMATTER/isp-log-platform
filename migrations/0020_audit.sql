-- Phase 2 part 2.5a (ADR 0031, decisions 11 and 12): the audit. One append-only table, isp_audit.events, whose rows
-- form a SHA-256 hash chain, so that a row changed or removed afterwards is found by isp-api audit verify, as long
-- as the rows after it were left as they were (below).
-- events: one row per audited action, from a fixed list. Who: the account's id and username, or for a failed login
--   the name that was tried (isp-api clips it). The tenant, the request and the export; a search's or an export's
--   case reason and reference; criteria, the query's values (sensitive: only an auditor reads them, and they never
--   go to the journal); the outcome; the result count; the client's address.
-- hash = SHA-256(prev_hash || the row's encoding), and prev_hash is the hash of the row before (32 zero bytes before
--   the first). The encoding (isp_audit.encode) is the tag isp-audit-v1 and then every column but the two hashes, in
--   table order, each as its text and each after the text's length in bytes (4 bytes, big-endian; -1 for NULL).
--   isp-api builds the same bytes from the row's columns and checks every hash and every link
--   (services/api-go/internal/audit).
-- The only way in is isp_audit.append, which runs with its owner's rights: it takes the chain's advisory lock, reads
--   the newest row's hash and inserts the next row. prev_hash is unique, so the chain cannot fork: an append whose
--   snapshot predates the newest row fails instead.
-- Triggers refuse UPDATE, DELETE and TRUNCATE for everyone, the owner included while they are on, and nothing
--   removes rows (retention, owner, 4 Dec 2026). The chain has no key: whoever can write the table directly (its
--   owner, with the triggers off, or a superuser) can cut off the newest rows, or change a row and recompute every
--   later hash, and the chain still verifies. The chain head in the journal every hour (part 2.5b) and in the backup
--   report shows both.
-- api_identity may only call isp_audit.append. audit_reader, a new group role, may only read the table: the
--   auditor's pages, isp-api audit verify and the hourly chain head. isp_catalog.search_audit, never written to,
--   stays, but loses its grants.
-- The advisory lock keys in use: 7464321001 to 7464321003 the catalog's, 7464321004 the first admin's, 7464321005
-- the sessions'; this chain's is 7464321006.
-- The migration runner applies this file in one transaction. Never edit it after release.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'audit_reader') THEN
        CREATE ROLE audit_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO audit_reader', current_database());
END $$;

CREATE SCHEMA isp_audit;
REVOKE ALL ON SCHEMA isp_audit FROM PUBLIC;

CREATE TABLE isp_audit.events (
    seq            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at    timestamptz NOT NULL,
    user_id        uuid REFERENCES isp_catalog.users (user_id),
    username       text CHECK (char_length(username) BETWEEN 1 AND 128),
    action         text NOT NULL CHECK (action IN ('login', 'login_failed', 'logout', 'session_expired',
                       'password_changed', 'search', 'search_refused', 'export', 'export_downloaded',
                       'export_expired', 'user_changed', 'role_changed', 'device_changed', 'alert_acknowledged',
                       'alert_silenced', 'live_started', 'live_stopped', 'csrf_failed', 'bootstrap',
                       'audit_verified')),
    tenant_id      text CHECK (tenant_id ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    request_id     text CHECK (request_id ~ '^[A-Za-z0-9._:-]{1,64}$'),
    export_id      text CHECK (export_id ~ '^[A-Za-z0-9._:-]{1,64}$'),
    case_reason    text CHECK (char_length(case_reason) BETWEEN 1 AND 1000),
    case_reference text CHECK (char_length(case_reference) BETWEEN 1 AND 200),
    criteria       jsonb CHECK (octet_length(criteria::text) <= 16384),
    outcome        text NOT NULL CHECK (outcome ~ '^[a-z][a-z0-9_]{0,62}$'),
    result_count   bigint CHECK (result_count >= 0),
    client_addr    inet CHECK (masklen(client_addr) = CASE family(client_addr) WHEN 4 THEN 32 ELSE 128 END),
    prev_hash      bytea NOT NULL UNIQUE CHECK (octet_length(prev_hash) = 32),
    hash           bytea NOT NULL UNIQUE CHECK (octet_length(hash) = 32)
);
-- The auditor's filters (part 2.5c), each newest first.
CREATE INDEX events_by_time ON isp_audit.events (occurred_at);
CREATE INDEX events_by_user ON isp_audit.events (user_id, seq);
CREATE INDEX events_by_action ON isp_audit.events (action, seq);
CREATE INDEX events_by_tenant ON isp_audit.events (tenant_id, seq);

CREATE FUNCTION isp_audit.refuse_change() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION 'isp_audit.events is append-only' USING ERRCODE = 'ISA02';
END
$$;
CREATE TRIGGER events_no_change BEFORE UPDATE OR DELETE ON isp_audit.events
    FOR EACH ROW EXECUTE FUNCTION isp_audit.refuse_change();
CREATE TRIGGER events_no_truncate BEFORE TRUNCATE ON isp_audit.events
    FOR EACH STATEMENT EXECUTE FUNCTION isp_audit.refuse_change();

-- One field of the encoding: its length in bytes (4 bytes, big-endian; -1 for NULL), then its UTF-8 text.
CREATE FUNCTION isp_audit.field(v text) RETURNS bytea
    LANGUAGE sql STABLE PARALLEL SAFE
    SET search_path = pg_catalog, pg_temp
    RETURN CASE WHEN v IS NULL THEN '\xffffffff'::bytea
                ELSE int4send(octet_length(convert_to(v, 'UTF8'))) || convert_to(v, 'UTF8') END;

-- A row's encoding. occurred_at is microseconds since 1970 (UTC); every other column is its cast to text, so the
-- address keeps its mask (always /32 or /128) and criteria is jsonb's own normalised text.
CREATE FUNCTION isp_audit.encode(e isp_audit.events) RETURNS bytea
    LANGUAGE sql STABLE PARALLEL SAFE
    SET search_path = pg_catalog, pg_temp
    RETURN isp_audit.field('isp-audit-v1')
        || isp_audit.field(e.seq::text)
        || isp_audit.field((extract(epoch FROM e.occurred_at) * 1000000)::bigint::text)
        || isp_audit.field(e.user_id::text)
        || isp_audit.field(e.username)
        || isp_audit.field(e.action)
        || isp_audit.field(e.tenant_id)
        || isp_audit.field(e.request_id)
        || isp_audit.field(e.export_id)
        || isp_audit.field(e.case_reason)
        || isp_audit.field(e.case_reference)
        || isp_audit.field(e.criteria::text)
        || isp_audit.field(e.outcome)
        || isp_audit.field(e.result_count::text)
        || isp_audit.field(e.client_addr::text);

-- Appends one row and returns its seq. Only the chain's lock holder reads the newest hash, so the rows' order is
-- the chain's; a rolled-back append leaves a gap in seq and no gap in the chain.
CREATE FUNCTION isp_audit.append(p_action text, p_outcome text, p_user_id uuid, p_username text, p_tenant_id text,
                                 p_request_id text, p_export_id text, p_case_reason text, p_case_reference text,
                                 p_criteria jsonb, p_result_count bigint, p_client_addr inet) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    e isp_audit.events;
BEGIN
    PERFORM pg_advisory_xact_lock(7464321006);
    SELECT hash INTO e.prev_hash FROM isp_audit.events ORDER BY seq DESC LIMIT 1;
    e.prev_hash := coalesce(e.prev_hash, '\x0000000000000000000000000000000000000000000000000000000000000000');
    e.seq := nextval(pg_get_serial_sequence('isp_audit.events', 'seq'));
    e.occurred_at := clock_timestamp();
    e.user_id := p_user_id;
    e.username := p_username;
    e.action := p_action;
    e.tenant_id := p_tenant_id;
    e.request_id := p_request_id;
    e.export_id := p_export_id;
    e.case_reason := p_case_reason;
    e.case_reference := p_case_reference;
    e.criteria := p_criteria;
    e.outcome := p_outcome;
    e.result_count := p_result_count;
    e.client_addr := p_client_addr;
    e.hash := sha256(e.prev_hash || isp_audit.encode(e));
    INSERT INTO isp_audit.events OVERRIDING SYSTEM VALUE SELECT (e).*;
    RETURN e.seq;
END
$$;

REVOKE ALL ON FUNCTION isp_audit.refuse_change() FROM PUBLIC;
REVOKE ALL ON FUNCTION isp_audit.field(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION isp_audit.encode(isp_audit.events) FROM PUBLIC;
REVOKE ALL ON FUNCTION isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)
    FROM PUBLIC;

GRANT USAGE ON SCHEMA isp_audit TO api_identity, audit_reader;
GRANT EXECUTE ON FUNCTION isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)
    TO api_identity;
GRANT SELECT ON isp_audit.events TO audit_reader;

-- The old search-only table (migration 1) is never written to: nobody may use it any more.
REVOKE ALL ON isp_catalog.search_audit FROM catalog_reader, catalog_auditor;
