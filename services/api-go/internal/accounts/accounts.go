// Package accounts makes the first platform_admin and recovers a lost one (ADR 0031, decision 3), for
// isp-api bootstrap-admin. Each gives a one-time token (internal/token): shown once, good for 30 minutes, and kept
// in the database only as its SHA-256 (migration 18). From part 2.4b3b1 it also reads what a login needs, uses up
// a token at a login, and stores a stronger hash of a password (internal/auth); from part 2.4c1, an account's role
// assignments (internal/roles decides what they grant). Nothing here logs, and no error holds a token or a password.
package accounts

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/token"
)

// usernames is migration 1's rule for isp_catalog.users.username, checked here first for a clear refusal.
var usernames = regexp.MustCompile(`^[A-Za-z0-9._@-]{1,128}$`)

// The refusals. Each is a fixed text: no username, token or server message.
var (
	ErrBadUsername   = errors.New("the username must be 1 to 128 characters of A-Z a-z 0-9 . _ @ -")
	ErrAdminExists   = errors.New("an active platform_admin already exists; a lost one is recovered with --recover")
	ErrUsernameTaken = errors.New("an account with this username already exists")
	ErrNoSuchUser    = errors.New("no account has this username")
	ErrNotAdmin      = errors.New("this account is not a platform_admin")
	// ErrTokenNotValid is a one-time token that is not a live token of the account: unknown, used, ended or past
	// its 30 minutes.
	ErrTokenNotValid = errors.New("the one-time token is not valid")
)

// Token is a new one-time token for an account.
type Token struct {
	Text      string
	UserID    string
	ExpiresAt time.Time
}

// DB is what the functions need: a pool or one connection, logged in as a member of api_identity.
type DB interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Querier runs one statement: a pool, a connection or a transaction, logged in as a member of api_identity.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Login is what a login needs to know about an account.
type Login struct {
	UserID, Username string
	Active           bool
	// PasswordHash is the account's Argon2id PHC string, or "" when it has none (after a bootstrap or a recovery,
	// when only a one-time token logs in).
	PasswordHash string
	// MustChange says the password must be changed before anything else. An account without credentials must.
	MustChange bool
}

// FindLogin reads the account with this username; ErrNoSuchUser when there is none, also for a username no
// account could have (it is then not looked up).
func FindLogin(ctx context.Context, db Querier, username string) (Login, error) {
	if CheckUsername(username) != nil {
		return Login{}, ErrNoSuchUser
	}
	var l Login
	var hash *string
	err := db.QueryRow(ctx, `SELECT u.user_id::text, u.username, u.status = 'active', c.password_hash,
			coalesce(c.must_change_password, true)
		FROM isp_catalog.users u LEFT JOIN isp_auth.credentials c USING (user_id) WHERE u.username = $1`, username).
		Scan(&l.UserID, &l.Username, &l.Active, &hash, &l.MustChange)
	if errors.Is(err, pgx.ErrNoRows) {
		return Login{}, ErrNoSuchUser
	} else if err != nil {
		return Login{}, refusal(err)
	}
	if hash != nil {
		l.PasswordHash = *hash
	}
	return l, nil
}

// Assignments are an account's role assignments (isp_catalog.user_roles), oldest first; a row without a tenant is
// one for every tenant. An unknown account has none.
func Assignments(ctx context.Context, db Querier, userID string) ([]roles.Assignment, error) {
	var names []string
	var tenants []*string
	err := db.QueryRow(ctx, `SELECT coalesce(array_agg(role_name ORDER BY assignment_id), '{}'),
			coalesce(array_agg(tenant_id ORDER BY assignment_id), '{}')
		FROM isp_catalog.user_roles WHERE user_id = $1`, userID).Scan(&names, &tenants)
	if err != nil {
		return nil, refusal(err)
	}
	// array_agg keeps NULLs, so both arrays have one element per row.
	list := make([]roles.Assignment, len(names))
	for i, name := range names {
		list[i] = roles.Assignment{Role: name, EveryTenant: tenants[i] == nil}
		if tenants[i] != nil {
			list[i].Tenant = *tenants[i]
		}
	}
	return list, nil
}

// TokenOwner answers the account of the live one-time token whose SHA-256 is sum, or "" when there is none. A
// login asks it for every secret in a token's form, whatever the account, so its time tells nothing about one.
func TokenOwner(ctx context.Context, db Querier, sum []byte) (string, error) {
	var userID string
	err := db.QueryRow(ctx, `SELECT user_id::text FROM isp_auth.one_time_tokens
		WHERE token_sha256 = $1 AND ended_at IS NULL AND expires_at > now()`, sum).Scan(&userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return userID, refusal(err)
}

// UseToken ends the one-time token whose SHA-256 is sum, if it is a live token of userID, in tx: a login with it
// then goes on, and another login with the same token is refused, also when both come at once. Otherwise it
// answers ErrTokenNotValid and changes nothing.
func UseToken(ctx context.Context, tx pgx.Tx, userID string, sum []byte) error {
	tag, err := tx.Exec(ctx, `UPDATE isp_auth.one_time_tokens SET ended_at = now()
		WHERE token_sha256 = $1 AND user_id = $2 AND ended_at IS NULL AND expires_at > now()`, sum, userID)
	if err != nil {
		return refusal(err)
	}
	if tag.RowsAffected() != 1 {
		return ErrTokenNotValid
	}
	return nil
}

// Rehash replaces the account's password hash old with stronger, a hash of the same password with the current
// parameters, in tx. It changes nothing if the password was changed meanwhile.
func Rehash(ctx context.Context, tx pgx.Tx, userID, old, stronger string) error {
	_, err := tx.Exec(ctx, `UPDATE isp_auth.credentials SET password_hash = $3, updated_at = now()
		WHERE user_id = $1 AND password_hash = $2`, userID, old, stronger)
	return refusal(err)
}

// SetPassword stores hash, an Argon2id PHC string of a new password, as the account's password, in tx: the password
// need not be changed any more, and every one-time token of the account not yet used ends. An account without
// credentials gets them. The caller checks the new password's rules and, for an active session, the current
// password first; internal/sessions' Replace, in whose transaction it runs, checks that the session asking is
// still live.
func SetPassword(ctx context.Context, tx pgx.Tx, userID, hash string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO isp_auth.credentials (user_id, password_hash, must_change_password,
			password_changed_at) VALUES ($1, $2, false, now())
		ON CONFLICT (user_id) DO UPDATE SET password_hash = excluded.password_hash, must_change_password = false,
			password_changed_at = now(), updated_at = now()`, userID, hash); err != nil {
		return refusal(err)
	}
	_, err := tx.Exec(ctx, "UPDATE isp_auth.one_time_tokens SET ended_at = now() WHERE user_id = $1 AND ended_at IS NULL",
		userID)
	return refusal(err)
}

// CheckUsername refuses a username that migration 1 would refuse, before anything is changed.
func CheckUsername(username string) error {
	if !usernames.MatchString(username) {
		return ErrBadUsername
	}
	return nil
}

// Refused says whether err is one of the fixed refusals above, rather than a failure to use the database.
func Refused(err error) bool {
	for _, r := range []error{ErrBadUsername, ErrAdminExists, ErrUsernameTaken, ErrNoSuchUser, ErrNotAdmin,
		ErrTokenNotValid} {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}

// Bootstrap creates the first platform_admin through isp_auth.bootstrap_admin: an active account with the role for
// every tenant, no password, and a one-time token. It is refused while an active platform_admin exists.
func Bootstrap(ctx context.Context, db DB, username string) (Token, error) {
	return BootstrapWith(ctx, db, username, nil)
}

// BootstrapWith is Bootstrap that, once the account is made, runs also (nil for none) last in the same transaction
// with the account's id, such as writing its audit row: if also fails, nothing is made.
func BootstrapWith(ctx context.Context, db DB, username string, also func(pgx.Tx, string) error) (Token, error) {
	if err := CheckUsername(username); err != nil {
		return Token{}, err
	}
	text, sum, err := token.New()
	if err != nil {
		return Token{}, err
	}
	tok := Token{Text: text}
	err = inTx(ctx, db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT isp_auth.bootstrap_admin($1, $2)::text", username, sum).Scan(&tok.UserID); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, "SELECT expires_at FROM isp_auth.one_time_tokens WHERE token_sha256 = $1", sum).
			Scan(&tok.ExpiresAt); err != nil {
			return err
		}
		if also != nil {
			return also(tx, tok.UserID)
		}
		return nil
	})
	if err != nil {
		return Token{}, refusal(err)
	}
	return tok, nil
}

// Recover gives a platform_admin who cannot log in a way back: the account is made active, its password is
// cleared (so the old one no longer works), every earlier token and every live session of it end (an expired one
// ended when it expired), and a new one-time token is made.
func Recover(ctx context.Context, db DB, username string) (Token, error) {
	return RecoverWith(ctx, db, username, nil)
}

// RecoverWith is Recover that, once the new token is made, runs also (nil for none) last in the same transaction
// with the account's id, such as writing its audit row: if also fails, nothing is changed.
func RecoverWith(ctx context.Context, db DB, username string, also func(pgx.Tx, string) error) (Token, error) {
	if err := CheckUsername(username); err != nil {
		return Token{}, err
	}
	text, sum, err := token.New()
	if err != nil {
		return Token{}, err
	}
	tok := Token{Text: text}
	err = inTx(ctx, db, func(tx pgx.Tx) error {
		// It ends sessions, so it takes their lock first, as every such transaction does (internal/sessions).
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(sessions.LockKey)); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, "SELECT user_id::text FROM isp_catalog.users WHERE username = $1 FOR UPDATE",
			username).Scan(&tok.UserID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoSuchUser
		} else if err != nil {
			return err
		}
		var admin bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM isp_catalog.user_roles
			WHERE user_id = $1 AND role_name = 'platform_admin')`, tok.UserID).Scan(&admin); err != nil {
			return err
		}
		if !admin {
			return ErrNotAdmin
		}
		for _, sql := range []string{
			"UPDATE isp_catalog.users SET status = 'active' WHERE user_id = $1",
			`INSERT INTO isp_auth.credentials (user_id) VALUES ($1)
				ON CONFLICT (user_id) DO UPDATE SET password_hash = NULL, must_change_password = true,
					password_changed_at = NULL, updated_at = now()`,
			"UPDATE isp_auth.one_time_tokens SET ended_at = now() WHERE user_id = $1 AND ended_at IS NULL",
			`UPDATE isp_auth.sessions SET ended_at = now(), end_reason = 'recovered'
				WHERE user_id = $1 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()`,
		} {
			if _, err := tx.Exec(ctx, sql, tok.UserID); err != nil {
				return err
			}
		}
		if err := tx.QueryRow(ctx, `INSERT INTO isp_auth.one_time_tokens (token_sha256, user_id, purpose, expires_at)
			VALUES ($1, $2, 'recover', now() + interval '30 minutes') RETURNING expires_at`, sum, tok.UserID).
			Scan(&tok.ExpiresAt); err != nil {
			return err
		}
		if also != nil {
			return also(tx, tok.UserID)
		}
		return nil
	})
	if err != nil {
		return Token{}, refusal(err)
	}
	return tok, nil
}

// inTx runs f in one transaction, committed only if f succeeds.
func inTx(ctx context.Context, db DB, f func(pgx.Tx) error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

// refusal turns what the database answered into one of the fixed refusals, or keeps the error for the caller to
// describe (a connection or login failure).
func refusal(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "ISA01":
			return ErrAdminExists
		case pgErr.Code == "23505" && pgErr.ConstraintName == "users_username_key": // unique_violation
			return ErrUsernameTaken
		case pgErr.Code == "23514" && pgErr.ConstraintName == "users_username_check": // check_violation
			return ErrBadUsername
		}
		return &dbError{code: pgErr.Code, err: err}
	}
	return err
}

// dbError is any other refusal by the database: its text is the SQLSTATE only, and the server's error stays
// reachable for errors.As.
type dbError struct {
	code string
	err  error
}

func (e *dbError) Error() string {
	return fmt.Sprintf("the database refused the change (SQLSTATE %s)", e.code)
}
func (e *dbError) Unwrap() error { return e.err }
