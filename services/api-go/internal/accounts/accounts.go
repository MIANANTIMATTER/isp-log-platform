// Package accounts makes the first platform_admin and recovers a lost one (ADR 0031, decision 3), for
// isp-api bootstrap-admin. Each gives a one-time token: shown once, good for 30 minutes, and kept in the database
// only as its SHA-256 (migration 18). Nothing here logs, and no error holds a token.
package accounts

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TokenBytes is a token's randomness; its text is these bytes in URL-safe Base64, 43 characters.
const TokenBytes = 32

// usernames is migration 1's rule for isp_catalog.users.username, checked here first for a clear refusal.
var usernames = regexp.MustCompile(`^[A-Za-z0-9._@-]{1,128}$`)

// The refusals. Each is a fixed text: no username, token or server message.
var (
	ErrBadUsername   = errors.New("the username must be 1 to 128 characters of A-Z a-z 0-9 . _ @ -")
	ErrAdminExists   = errors.New("an active platform_admin already exists; a lost one is recovered with --recover")
	ErrUsernameTaken = errors.New("an account with this username already exists")
	ErrNoSuchUser    = errors.New("no account has this username")
	ErrNotAdmin      = errors.New("this account is not a platform_admin")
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

// newToken makes a token's text and the SHA-256 the database keeps.
func newToken() (string, []byte, error) {
	b := make([]byte, TokenBytes)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", nil, errors.New("no random token could be read")
	}
	text := base64.RawURLEncoding.EncodeToString(b)
	sum := sha256.Sum256([]byte(text))
	return text, sum[:], nil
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
	for _, r := range []error{ErrBadUsername, ErrAdminExists, ErrUsernameTaken, ErrNoSuchUser, ErrNotAdmin} {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}

// Bootstrap creates the first platform_admin through isp_auth.bootstrap_admin: an active account with the role for
// every tenant, no password, and a one-time token. It is refused while an active platform_admin exists.
func Bootstrap(ctx context.Context, db DB, username string) (Token, error) {
	if err := CheckUsername(username); err != nil {
		return Token{}, err
	}
	text, sum, err := newToken()
	if err != nil {
		return Token{}, err
	}
	tok := Token{Text: text}
	err = inTx(ctx, db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT isp_auth.bootstrap_admin($1, $2)::text", username, sum).Scan(&tok.UserID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, "SELECT expires_at FROM isp_auth.one_time_tokens WHERE token_sha256 = $1", sum).
			Scan(&tok.ExpiresAt)
	})
	if err != nil {
		return Token{}, refusal(err)
	}
	return tok, nil
}

// Recover gives a platform_admin who cannot log in a way back: the account is made active, its password is
// cleared (so the old one no longer works), every earlier token of it ends, and a new one-time token is made.
func Recover(ctx context.Context, db DB, username string) (Token, error) {
	if err := CheckUsername(username); err != nil {
		return Token{}, err
	}
	text, sum, err := newToken()
	if err != nil {
		return Token{}, err
	}
	tok := Token{Text: text}
	err = inTx(ctx, db, func(tx pgx.Tx) error {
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
			// Part 2.4b3 ends the account's sessions here as well.
		} {
			if _, err := tx.Exec(ctx, sql, tok.UserID); err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, `INSERT INTO isp_auth.one_time_tokens (token_sha256, user_id, purpose, expires_at)
			VALUES ($1, $2, 'recover', now() + interval '30 minutes') RETURNING expires_at`, sum, tok.UserID).
			Scan(&tok.ExpiresAt)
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
