// Package sessions is isp-api's server-side sessions (ADR 0031, decisions 7 and 8; migration 19).
//
// A session's cookie holds a token (internal/token); the database keeps only its SHA-256. A session expires when
// it has not been used for Limits.Idle, and at the latest Limits.Absolute after it started: each use moves the
// idle expiry forward, never past the absolute one. A user has at most Limits.PerUser sessions, and a new one ends
// their oldest; the platform has at most Limits.Total, and beyond that a new session is refused, never someone
// else's ended. Every transaction that starts or ends several sessions first takes the advisory lock LockKey, so
// the limits hold when logins come at once. Nothing here logs, and no error holds a token.
package sessions

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/token"
)

// LockKey is the sessions' advisory lock (the catalog's keys are 7464321001 to 7464321003, the first admin's
// 7464321004).
const LockKey = 7464321005

// MaxAbsolute is migration 19's ceiling on a session's life.
const MaxAbsolute = 24 * time.Hour

// touchEvery is how stale a session's last use may get before a check writes it again: a check within it reads
// only.
const touchEvery = 30 * time.Second

// CSRFBytes is a session's CSRF secret (decision 9, part 2.4b4).
const CSRFBytes = 32

// State is what a session allows.
type State string

const (
	// Active is a full session.
	Active State = "active"
	// PasswordChange allows only the password change and logout: after a login with a one-time token, or with a
	// password that must be changed.
	PasswordChange State = "password_change"
)

// EndReason is why a session ended, as migration 19 names it.
type EndReason int

// The reasons this package ends a session for. A recovery (internal/accounts) ends them as "recovered".
const (
	Logout EndReason = iota
	Replaced
	Limit
	PasswordChanged
	Disabled
	numEndReasons
)

var endReasons = [numEndReasons]string{"logout", "replaced", "limit", "password_changed", "disabled"}

func (r EndReason) String() string { return endReasons[r] }

// The answers of a check, each a fixed text without the token.
var (
	ErrNone    = errors.New("no session")
	ErrEnded   = errors.New("the session has ended")
	ErrExpired = errors.New("the session has expired")
)

// The refusals of a new session.
var (
	ErrFull      = errors.New("the platform has as many sessions as it allows; try again later")
	ErrNotActive = errors.New("the account is not active")
)

// The results of checks, for /metrics.
const (
	checkOK = iota
	checkNone
	checkEnded
	checkExpired
	numChecks
)

var checkResults = [numChecks]string{"ok", "none", "ended", "expired"}

// Limits are a session's timeouts and the number of sessions.
type Limits struct {
	Idle     time.Duration
	Absolute time.Duration
	PerUser  int
	Total    int
}

// Default is ADR 0031's: idle 30 minutes, absolute 8 hours, 3 per user, and 30 in all (10 accounts).
var Default = Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 3, Total: 30}

func (l Limits) check() error {
	switch {
	case l.Idle < time.Minute || l.Idle > l.Absolute:
		return errors.New("sessions: the idle timeout must be at least a minute and at most the absolute one")
	case l.Absolute > MaxAbsolute:
		return fmt.Errorf("sessions: the absolute timeout must be at most %s", MaxAbsolute)
	case l.PerUser < 1 || l.Total < l.PerUser:
		return errors.New("sessions: at least one per user, and no fewer in all than per user")
	}
	return nil
}

// Session is one session as a check finds it. Token is set only when the session is new: it goes in the cookie and
// is never read back.
type Session struct {
	Token             string
	UserID            string
	Username          string
	State             State
	CSRFSecret        []byte
	CreatedAt         time.Time
	IdleExpiresAt     time.Time
	AbsoluteExpiresAt time.Time
}

// DB is a pool, logged in as a member of api_identity.
type DB interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Store is the sessions and what this process did with them.
type Store struct {
	db      DB
	limits  Limits
	started atomic.Uint64
	full    atomic.Uint64
	ended   [numEndReasons]atomic.Uint64
	checks  [numChecks]atomic.Uint64
	removed atomic.Uint64
}

// New is a store with the given limits, which it checks.
func New(db DB, limits Limits) (*Store, error) {
	if err := limits.check(); err != nil {
		return nil, err
	}
	return &Store{db: db, limits: limits}, nil
}

// Limits are the store's limits.
func (s *Store) Limits() Limits { return s.limits }

// Start starts a session for an active account: a login. In one transaction it ends the session of old, the token
// of the browser's current session if it sent one ("" for none), whosever it is, as replaced; ends the account's
// oldest when it already has PerUser; and, once the new session is in, runs also (nil for none), such as using up a
// one-time token and writing the login's audit row, last, so that a lock also takes is held only until the commit.
// It is refused with ErrFull when the platform has Total, and then nothing is changed.
func (s *Store) Start(ctx context.Context, userID string, state State, client netip.Addr, old string,
	also func(pgx.Tx) error) (Session, error) {
	return s.start(ctx, userID, -1, state, client, old, "", also)
}

// Replace is how an account gets a new session id from one of its sessions, such as at a password change: in one
// transaction it checks that current, the token of the session asking, is still a live session of userID (otherwise
// ErrEnded, and nothing is changed: another change may have ended it meanwhile), ends every live session of the
// account for why (an expired one ended when it expired, and CleanupWith records it), starts a new one, and runs
// also (nil for none) last, as Start does.
func (s *Store) Replace(ctx context.Context, current, userID string, why EndReason, state State, client netip.Addr,
	also func(pgx.Tx) error) (Session, error) {
	if !token.Valid(current) {
		return Session{}, ErrEnded
	}
	return s.start(ctx, userID, why, state, client, "", current, also)
}

// start is Start (why -1, which ends none of the account's sessions, and no current session) and Replace.
func (s *Store) start(ctx context.Context, userID string, why EndReason, state State, client netip.Addr, old,
	current string, also func(pgx.Tx) error) (Session, error) {
	var sess Session
	var replaced, replacedOld, limited int64
	err := inTx(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(LockKey)); err != nil {
			return err
		}
		if current != "" {
			var live bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM isp_auth.sessions WHERE session_sha256 = $1
				AND user_id = $2 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now())`,
				token.Sum(current), userID).Scan(&live); err != nil {
				return err
			}
			if !live {
				return ErrEnded
			}
		}
		var status string
		err := tx.QueryRow(ctx, "SELECT username, status FROM isp_catalog.users WHERE user_id = $1", userID).
			Scan(&sess.Username, &status)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != "active") {
			return ErrNotActive
		} else if err != nil {
			return err
		}
		if why >= 0 {
			tag, err := tx.Exec(ctx, `UPDATE isp_auth.sessions SET ended_at = now(), end_reason = $2
				WHERE user_id = $1 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()`,
				userID, why.String())
			if err != nil {
				return err
			}
			replaced = tag.RowsAffected()
		}
		if token.Valid(old) {
			tag, err := tx.Exec(ctx, `UPDATE isp_auth.sessions SET ended_at = now(), end_reason = 'replaced'
				WHERE session_sha256 = $1 AND ended_at IS NULL`, token.Sum(old))
			if err != nil {
				return err
			}
			replacedOld = tag.RowsAffected()
		}
		// The account's newest PerUser-1 live sessions stay; any older ones end.
		tag, err := tx.Exec(ctx, `UPDATE isp_auth.sessions SET ended_at = now(), end_reason = 'limit'
			WHERE session_sha256 IN (SELECT session_sha256 FROM isp_auth.sessions
				WHERE user_id = $1 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()
				ORDER BY created_at DESC, session_sha256 OFFSET $2)`, userID, s.limits.PerUser-1)
		if err != nil {
			return err
		}
		limited = tag.RowsAffected()
		var live int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM isp_auth.sessions
			WHERE ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()`).Scan(&live); err != nil {
			return err
		}
		if live >= s.limits.Total {
			return ErrFull
		}
		text, sum, err := token.New()
		if err != nil {
			return err
		}
		csrf, err := token.Random(CSRFBytes)
		if err != nil {
			return err
		}
		var address any
		if client.IsValid() {
			address = client.Unmap().String()
		}
		sess.Token, sess.UserID, sess.State, sess.CSRFSecret = text, userID, state, csrf
		if err := tx.QueryRow(ctx, `INSERT INTO isp_auth.sessions (session_sha256, user_id, state, csrf_secret,
				client_address, idle_expires_at, absolute_expires_at)
			VALUES ($1, $2, $3, $4, $5::inet, now() + $6 * interval '1 millisecond', now() + $7 * interval '1 millisecond')
			RETURNING created_at, idle_expires_at, absolute_expires_at`,
			sum, userID, string(state), csrf, address, s.limits.Idle.Milliseconds(), s.limits.Absolute.Milliseconds()).
			Scan(&sess.CreatedAt, &sess.IdleExpiresAt, &sess.AbsoluteExpiresAt); err != nil {
			return err
		}
		if also != nil {
			return also(tx)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrFull) {
			s.full.Add(1)
		}
		return Session{}, err
	}
	s.started.Add(1)
	if why >= 0 {
		s.ended[why].Add(uint64(replaced))
	}
	s.ended[Replaced].Add(uint64(replacedOld))
	s.ended[Limit].Add(uint64(limited))
	return sess, nil
}

// Check finds the session of a cookie's token: ErrNone if there is none, ErrEnded or ErrExpired if it is over. An
// account that is no longer active ends its session (ErrEnded). A session in use for more than touchEvery has its
// last use written, and its idle expiry moved forward, never past the absolute one.
func (s *Store) Check(ctx context.Context, text string) (Session, error) {
	sess, err := s.check(ctx, text)
	switch {
	case err == nil:
		s.checks[checkOK].Add(1)
	case errors.Is(err, ErrNone):
		s.checks[checkNone].Add(1)
	case errors.Is(err, ErrEnded):
		s.checks[checkEnded].Add(1)
	case errors.Is(err, ErrExpired):
		s.checks[checkExpired].Add(1)
	}
	return sess, err
}

func (s *Store) check(ctx context.Context, text string) (Session, error) {
	if !token.Valid(text) {
		return Session{}, ErrNone
	}
	sum := token.Sum(text)
	var sess Session
	var state, status string
	var ended, expired, stale bool
	err := s.db.QueryRow(ctx, `SELECT s.user_id::text, u.username, u.status, s.state, s.csrf_secret, s.created_at,
			s.idle_expires_at, s.absolute_expires_at, s.ended_at IS NOT NULL,
			now() >= least(s.idle_expires_at, s.absolute_expires_at), s.last_seen_at < now() - $2 * interval '1 millisecond'
		FROM isp_auth.sessions s JOIN isp_catalog.users u USING (user_id) WHERE s.session_sha256 = $1`,
		sum, touchEvery.Milliseconds()).Scan(&sess.UserID, &sess.Username, &status, &state, &sess.CSRFSecret,
		&sess.CreatedAt, &sess.IdleExpiresAt, &sess.AbsoluteExpiresAt, &ended, &expired, &stale)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Session{}, ErrNone
	case err != nil:
		return Session{}, err
	case ended:
		return Session{}, ErrEnded
	case expired:
		return Session{}, ErrExpired
	case status != "active":
		if _, err := s.end(ctx, sum, Disabled); err != nil {
			return Session{}, err
		}
		return Session{}, ErrEnded
	}
	sess.State = State(state)
	if stale {
		err := s.db.QueryRow(ctx, `UPDATE isp_auth.sessions
			SET last_seen_at = now(), idle_expires_at = least(now() + $2 * interval '1 millisecond', absolute_expires_at)
			WHERE session_sha256 = $1 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()
			RETURNING idle_expires_at`, sum, s.limits.Idle.Milliseconds()).Scan(&sess.IdleExpiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			// It ended or expired since it was read.
			return Session{}, ErrExpired
		} else if err != nil {
			return Session{}, err
		}
	}
	return sess, nil
}

// End ends the live session of a cookie's token for why, and answers its account, or "" if there was none to end.
func (s *Store) End(ctx context.Context, text string, why EndReason) (string, error) {
	return s.EndWith(ctx, text, why, nil)
}

// EndWith is End that, when it ends a session, runs also (nil for none) in the same transaction with the session's
// account, such as writing a logout's audit row; if also fails, the session is not ended.
func (s *Store) EndWith(ctx context.Context, text string, why EndReason, also func(pgx.Tx, string) error) (string,
	error) {
	if !token.Valid(text) {
		return "", nil
	}
	if also == nil {
		return s.end(ctx, token.Sum(text), why)
	}
	var userID string
	err := inTx(ctx, s.db, func(tx pgx.Tx) error {
		ended, err := endIn(ctx, tx, token.Sum(text), why)
		if err != nil || ended == "" {
			return err
		}
		userID = ended
		return also(tx, ended)
	})
	if err != nil {
		return "", err
	}
	if userID != "" {
		s.ended[why].Add(1)
	}
	return userID, nil
}

func (s *Store) end(ctx context.Context, sum []byte, why EndReason) (string, error) {
	userID, err := endIn(ctx, s.db, sum, why)
	if err != nil || userID == "" {
		return "", err
	}
	s.ended[why].Add(1)
	return userID, nil
}

// querier runs one statement: the store's database or a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// endIn ends the live session of sum for why through q, and answers its account, or "" if there was none to end.
// An expired session stays as it is: it ended when it expired, not now (part 2.5b3 records it).
func endIn(ctx context.Context, q querier, sum []byte, why EndReason) (string, error) {
	var userID string
	err := q.QueryRow(ctx, `UPDATE isp_auth.sessions SET ended_at = now(), end_reason = $2
		WHERE session_sha256 = $1 AND ended_at IS NULL AND idle_expires_at > now() AND absolute_expires_at > now()
		RETURNING user_id::text`, sum, why.String()).Scan(&userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return userID, err
}

// cleanupBatch is the most session rows one of CleanupWith's transactions removes: each expired session's audit row
// holds the audit chain's lock until its transaction ends, so a backlog goes in short transactions.
const cleanupBatch = 500

// Expired is a session that expired without being ended, as CleanupWith removes it.
type Expired struct {
	UserID, Username string
	State            State
	// Client is the address the session was started from; not valid when none was known.
	Client netip.Addr
	// Started, LastSeen and At are when the session started, was last used and expired.
	Started, LastSeen, At time.Time
	// Absolute is true when the session reached its absolute limit, false when it was idle for too long.
	Absolute bool
}

// Cleanup deletes the sessions that ended or expired more than keep ago, and answers how many.
func (s *Store) Cleanup(ctx context.Context, keep time.Duration) (int64, error) {
	return s.CleanupWith(ctx, keep, nil)
}

// CleanupWith is Cleanup that runs expired (nil for none) for each session it removes that expired without being
// ended, in the transaction that removes it, such as writing its session_expired audit row: a session's row goes
// once, so each such session gets exactly one, and if expired fails, that transaction's sessions stay for the next
// round. The rows go oldest first, at most cleanupBatch a transaction; within one, expired runs in the order the
// sessions expired. It answers how many rows were removed, those of the transactions before a failure included.
func (s *Store) CleanupWith(ctx context.Context, keep time.Duration, expired func(pgx.Tx, Expired) error) (int64,
	error) {
	var total int64
	for {
		var n int64
		err := inTx(ctx, s.db, func(tx pgx.Tx) error {
			var err error
			n, err = cleanupIn(ctx, tx, keep, expired)
			return err
		})
		if err != nil {
			return total, err
		}
		total += n
		s.removed.Add(uint64(n))
		if n < cleanupBatch {
			return total, nil
		}
	}
}

// cleanupIn removes at most cleanupBatch of the rows that ended or expired more than keep ago, then runs expired
// for each one that expired without being ended, and answers how many rows it removed.
func cleanupIn(ctx context.Context, tx pgx.Tx, keep time.Duration, expired func(pgx.Tx, Expired) error) (int64,
	error) {
	rows, err := tx.Query(ctx, `WITH gone AS (
			DELETE FROM isp_auth.sessions WHERE session_sha256 IN (
				SELECT session_sha256 FROM isp_auth.sessions
				WHERE coalesce(ended_at, least(idle_expires_at, absolute_expires_at))
					< now() - $1 * interval '1 millisecond'
				ORDER BY coalesce(ended_at, least(idle_expires_at, absolute_expires_at)), session_sha256 LIMIT $2)
			RETURNING user_id, state, client_address, created_at, last_seen_at, idle_expires_at, absolute_expires_at,
				ended_at)
		SELECT g.user_id::text, coalesce(u.username, ''), g.state, coalesce(host(g.client_address), ''), g.created_at,
			g.last_seen_at, least(g.idle_expires_at, g.absolute_expires_at), g.absolute_expires_at <= g.idle_expires_at,
			g.ended_at IS NULL
		FROM gone g LEFT JOIN isp_catalog.users u USING (user_id)
		ORDER BY least(g.idle_expires_at, g.absolute_expires_at), g.created_at`, keep.Milliseconds(), cleanupBatch)
	if err != nil {
		return 0, err
	}
	var n int64
	var ends []Expired
	for rows.Next() {
		var e Expired
		var state, client string
		var notEnded bool
		if err := rows.Scan(&e.UserID, &e.Username, &state, &client, &e.Started, &e.LastSeen, &e.At, &e.Absolute,
			&notEnded); err != nil {
			rows.Close()
			return 0, err
		}
		n++
		if !notEnded {
			continue
		}
		e.State = State(state)
		if client != "" {
			if e.Client, err = netip.ParseAddr(client); err != nil {
				rows.Close()
				return 0, err
			}
		}
		ends = append(ends, e)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if expired != nil {
		for _, e := range ends {
			if err := expired(tx, e); err != nil {
				return 0, err
			}
		}
	}
	return n, nil
}

// WriteMetrics writes what this process did with sessions; every label value comes from a fixed list.
func (s *Store) WriteMetrics(w io.Writer) {
	fmt.Fprintf(w, "isp_api_sessions_started_total %d\n", s.started.Load())
	fmt.Fprintf(w, "isp_api_sessions_refused_total{reason=\"full\"} %d\n", s.full.Load())
	for r := EndReason(0); r < numEndReasons; r++ {
		fmt.Fprintf(w, "isp_api_sessions_ended_total{reason=%q} %d\n", r.String(), s.ended[r].Load())
	}
	for c := 0; c < numChecks; c++ {
		fmt.Fprintf(w, "isp_api_session_checks_total{result=%q} %d\n", checkResults[c], s.checks[c].Load())
	}
	fmt.Fprintf(w, "isp_api_sessions_removed_total %d\n", s.removed.Load())
	fmt.Fprintf(w, "isp_api_sessions_limit{per=\"user\"} %d\n", s.limits.PerUser)
	fmt.Fprintf(w, "isp_api_sessions_limit{per=\"platform\"} %d\n", s.limits.Total)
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
