-- Phase 2 part 2.4b3a (ADR 0031, decisions 6, 7 and 11): isp-api's server-side sessions.
-- sessions: one row per login. Only the SHA-256 of the cookie's token is kept, so a read of this table yields no
--   live session. state is active; password_change (after a login with a one-time token or with a password that
--   must be changed, when only the password change and logout are allowed); or pending_second_factor (decision 6,
--   kept for MFA and not used yet). csrf_secret is the session's own secret for the CSRF token (decision 9).
-- A session ends (ended_at and end_reason) at logout, when a new id replaces it, when the user's per-user limit ends
--   their oldest, at a password change, a recovery or a disable. It expires at idle_expires_at, which moves forward
--   while it is used but never past absolute_expires_at, and at absolute_expires_at. Nothing changes the user,
--   the state or the absolute expiry of a session: a new state is a new session with a new id.
-- api_identity reads, adds and deletes sessions (old rows are removed), and changes only when one was last seen, its
--   idle expiry and its end.
-- The migration runner applies this file in one transaction. Never edit it after release.

CREATE TABLE isp_auth.sessions (
    session_sha256      bytea PRIMARY KEY CHECK (octet_length(session_sha256) = 32),
    user_id             uuid NOT NULL REFERENCES isp_catalog.users (user_id),
    state               text NOT NULL CHECK (state IN ('active', 'password_change', 'pending_second_factor')),
    csrf_secret         bytea NOT NULL CHECK (octet_length(csrf_secret) = 32),
    client_address      inet,
    created_at          timestamptz NOT NULL DEFAULT now(),
    last_seen_at        timestamptz NOT NULL DEFAULT now(),
    idle_expires_at     timestamptz NOT NULL,
    absolute_expires_at timestamptz NOT NULL,
    ended_at            timestamptz,
    end_reason          text CHECK (end_reason IN ('logout', 'replaced', 'limit', 'password_changed', 'recovered',
                                                   'disabled')),
    CHECK (last_seen_at >= created_at),
    CHECK (idle_expires_at > created_at AND idle_expires_at <= absolute_expires_at),
    CHECK (absolute_expires_at <= created_at + interval '24 hours'),
    CHECK ((ended_at IS NULL) = (end_reason IS NULL)),
    CHECK (ended_at IS NULL OR ended_at >= created_at)
);
CREATE INDEX sessions_by_user ON isp_auth.sessions (user_id);

GRANT SELECT, INSERT, DELETE ON isp_auth.sessions TO api_identity;
GRANT UPDATE (last_seen_at, idle_expires_at, ended_at, end_reason) ON isp_auth.sessions TO api_identity;
