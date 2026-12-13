-- Phase 2 part 2.4b2 (ADR 0031, decisions 1, 3, 4, 6 and 11): isp-api's credentials and one-time tokens, and the
-- only way to the first platform_admin.
-- credentials: one row per account that has, or is about to set, a password. password_hash is an Argon2id PHC
--   string (services/api-go/internal/password), NULL until the first password is set and after a recovery.
--   totp_secret waits for MFA (decision 6) and stays NULL until that is built.
-- one_time_tokens: the first admin's, a recovery's and, later, an admin's password reset. Only the token's
--   SHA-256 is kept; the token itself is shown once. A token is good for 30 minutes and ends when it is used or
--   replaced (ended_at).
-- api_identity reads, adds and changes these rows (only the columns listed), deletes none, and may not assign
-- roles. The first platform_admin comes only from isp_auth.bootstrap_admin, while no active one exists.
-- The migration runner applies this file in one transaction. Never edit it after release.

CREATE SCHEMA isp_auth;
REVOKE ALL ON SCHEMA isp_auth FROM PUBLIC;

CREATE TABLE isp_auth.credentials (
    user_id              uuid PRIMARY KEY REFERENCES isp_catalog.users (user_id),
    password_hash        text CHECK (password_hash ~
        '^\$argon2id\$v=19\$m=[0-9]{1,6},t=[0-9]{1,2},p=[0-9]{1,2}\$[A-Za-z0-9+/]{22,86}\$[A-Za-z0-9+/]{43,86}$'),
    must_change_password boolean NOT NULL DEFAULT true,
    password_changed_at  timestamptz,
    totp_secret          bytea CHECK (totp_secret IS NULL),
    updated_at           timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE isp_auth.one_time_tokens (
    token_sha256 bytea PRIMARY KEY CHECK (octet_length(token_sha256) = 32),
    user_id      uuid NOT NULL REFERENCES isp_catalog.users (user_id),
    purpose      text NOT NULL CHECK (purpose IN ('bootstrap', 'recover', 'reset')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    ended_at     timestamptz,
    CHECK (expires_at > created_at AND expires_at <= created_at + interval '30 minutes'),
    CHECK (ended_at IS NULL OR ended_at >= created_at)
);
CREATE INDEX one_time_tokens_by_user ON isp_auth.one_time_tokens (user_id);

-- The first platform_admin: an active account with the role for every tenant, no password yet, and a one-time
-- token whose SHA-256 the caller gives. Refused while any active platform_admin exists (SQLSTATE ISA01); a lost
-- admin is recovered instead (isp-api bootstrap-admin --recover). It runs with its owner's rights, so its search
-- path is fixed and only api_identity may call it. The advisory lock makes two calls at once take turns (the
-- catalog's own keys are 7464321001 to 7464321003).
CREATE FUNCTION isp_auth.bootstrap_admin(p_username text, p_token_sha256 bytea) RETURNS uuid
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    new_user uuid;
BEGIN
    PERFORM pg_advisory_xact_lock(7464321004);
    IF EXISTS (SELECT 1 FROM isp_catalog.user_roles r JOIN isp_catalog.users u ON u.user_id = r.user_id
               WHERE r.role_name = 'platform_admin' AND u.status = 'active') THEN
        RAISE EXCEPTION 'an active platform_admin already exists' USING ERRCODE = 'ISA01';
    END IF;
    INSERT INTO isp_catalog.users (username) VALUES (p_username) RETURNING user_id INTO new_user;
    INSERT INTO isp_catalog.user_roles (user_id, role_name, tenant_id) VALUES (new_user, 'platform_admin', NULL);
    INSERT INTO isp_auth.credentials (user_id) VALUES (new_user);
    INSERT INTO isp_auth.one_time_tokens (token_sha256, user_id, purpose, expires_at)
        VALUES (p_token_sha256, new_user, 'bootstrap', now() + interval '30 minutes');
    RETURN new_user;
END
$$;
REVOKE ALL ON FUNCTION isp_auth.bootstrap_admin(text, bytea) FROM PUBLIC;

GRANT USAGE ON SCHEMA isp_auth TO api_identity;
GRANT SELECT, INSERT ON isp_auth.credentials, isp_auth.one_time_tokens TO api_identity;
GRANT UPDATE (password_hash, must_change_password, password_changed_at, updated_at) ON isp_auth.credentials
    TO api_identity;
GRANT UPDATE (ended_at) ON isp_auth.one_time_tokens TO api_identity;
GRANT EXECUTE ON FUNCTION isp_auth.bootstrap_admin(text, bytea) TO api_identity;
