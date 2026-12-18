package sessions

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg). Each test has a database of its own with every migration applied, and
// isp-api's own pool, logged in as a member of api_identity only.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/testpg"
)

const login = "it_go_sessions"

var client = netip.MustParseAddr("192.0.2.10")

func open(t *testing.T, limits Limits) (*testpg.DB, *pgxpool.Pool, *Store) {
	t.Helper()
	db := testpg.New(t, true)
	file := db.Login(login, "api_identity")
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 8}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	store, err := New(c.Pool(), limits)
	if err != nil {
		t.Fatal(err)
	}
	return db, c.Pool(), store
}

// users adds active accounts named fictional.user.0, 1, ... and answers their ids.
func users(t *testing.T, db *testpg.DB, n int) []string {
	t.Helper()
	var ids []string
	for i := range n {
		id := fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1)
		db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.users (user_id, username) VALUES ('%s', 'fictional.user.%d')", id, i))
		ids = append(ids, id)
	}
	return ids
}

// row is a session's row as the superuser reads it.
func row(t *testing.T, db *testpg.DB, sess Session, columns string, dest ...any) {
	t.Helper()
	db.Scan("SELECT "+columns+" FROM isp_auth.sessions WHERE session_sha256 = sha256(convert_to($1, 'UTF8'))",
		[]any{sess.Token}, dest...)
}

// live counts the sessions not ended and not expired, and those ended for each reason.
func live(t *testing.T, db *testpg.DB) string {
	t.Helper()
	var n int
	var ends string
	db.Scan(`SELECT (SELECT count(*) FROM isp_auth.sessions WHERE ended_at IS NULL AND idle_expires_at > now()
			AND absolute_expires_at > now()),
		coalesce((SELECT string_agg(end_reason || ' ' || n, ', ' ORDER BY end_reason) FROM (SELECT end_reason, count(*) AS n
			FROM isp_auth.sessions WHERE ended_at IS NOT NULL GROUP BY end_reason) AS e), '')`, nil, &n, &ends)
	return fmt.Sprintf("live %d; ended: %s", n, ends)
}

// TestIntegrationASessionIsStartedAndChecked: the row a session makes, with only the token's SHA-256 kept, and a
// check of a session just started writes nothing.
func TestIntegrationASessionIsStartedAndChecked(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	sess, err := store.Start(ctx, user, Active, client, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(sess.Token) != 43 || sess.Username != "fictional.user.0" || sess.State != Active || len(sess.CSRFSecret) != 32 ||
		sess.IdleExpiresAt.Sub(sess.CreatedAt) != 30*time.Minute || sess.AbsoluteExpiresAt.Sub(sess.CreatedAt) != 8*time.Hour {
		t.Fatalf("the session: %+v", sess)
	}
	var state, address string
	var csrf []byte
	var unseen, open bool
	row(t, db, sess, "state, host(client_address), csrf_secret, last_seen_at = created_at, ended_at IS NULL",
		&state, &address, &csrf, &unseen, &open)
	if state != "active" || address != "192.0.2.10" || !bytes.Equal(csrf, sess.CSRFSecret) || !unseen || !open {
		t.Errorf("the row: %s %s %t %t", state, address, unseen, open)
	}
	got, err := store.Check(ctx, sess.Token)
	if err != nil {
		t.Fatal(err)
	}
	if got.UserID != user || got.Username != sess.Username || got.State != Active || !bytes.Equal(got.CSRFSecret, csrf) ||
		!got.IdleExpiresAt.Equal(sess.IdleExpiresAt) || got.Token != "" {
		t.Errorf("the check: %+v", got)
	}
	row(t, db, sess, "last_seen_at = created_at", &unseen)
	if !unseen {
		t.Error("a check within 30 s of the last use wrote it")
	}
	if !db.Holds("fictional.user.0") {
		t.Fatal("the search finds nothing, so it proves nothing")
	}
	if db.Holds(sess.Token) {
		t.Error("the token itself is in the database")
	}
	// An IPv4 address seen as IPv6 is kept as IPv4, and no address is kept as none.
	mapped, err := store.Start(ctx, user, PasswordChange, netip.MustParseAddr("::ffff:198.51.100.7"), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	none, err := store.Start(ctx, user, Active, netip.Addr{}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	var noAddress bool
	row(t, db, mapped, "host(client_address), state", &address, &state)
	row(t, db, none, "client_address IS NULL", &noAddress)
	if address != "198.51.100.7" || state != "password_change" || !noAddress {
		t.Errorf("the addresses: %s %s %t", address, state, noAddress)
	}
}

// TestIntegrationSessionsExpire: idle and absolute expiry, the idle expiry moved forward by use and never past the
// absolute one. The rows are moved back in time as the superuser.
func TestIntegrationSessionsExpire(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	var s [3]Session
	for i := range s {
		var err error
		if s[i], err = store.Start(ctx, user, Active, client, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	set := func(sess Session, values string) {
		db.Exec("UPDATE isp_auth.sessions SET " + values + " WHERE session_sha256 = sha256(convert_to('" + sess.Token + "', 'UTF8'))")
	}
	set(s[0], `created_at = now() - interval '31 minutes', last_seen_at = now() - interval '31 minutes',
		idle_expires_at = now() - interval '1 minute', absolute_expires_at = now() + interval '7 hours'`)
	if _, err := store.Check(ctx, s[0].Token); !errors.Is(err, ErrExpired) {
		t.Errorf("unused for 31 minutes: %v", err)
	}
	// In use 10 seconds ago, so a check would not write it: the absolute expiry still ends it.
	set(s[1], `created_at = now() - interval '8 hours 1 minute', last_seen_at = now() - interval '10 seconds',
		idle_expires_at = now() - interval '1 minute', absolute_expires_at = now() - interval '1 minute'`)
	if _, err := store.Check(ctx, s[1].Token); !errors.Is(err, ErrExpired) {
		t.Errorf("started 8 hours ago and in use: %v", err)
	}
	// Last used 5 minutes ago: a check moves the idle expiry to 30 minutes from now.
	set(s[2], `created_at = now() - interval '1 hour', last_seen_at = now() - interval '5 minutes',
		idle_expires_at = now() + interval '25 minutes', absolute_expires_at = now() + interval '7 hours'`)
	got, err := store.Check(ctx, s[2].Token)
	if err != nil {
		t.Fatal(err)
	}
	var seenNow, thirtyMinutes bool
	row(t, db, s[2], `last_seen_at > now() - interval '5 seconds',
		idle_expires_at BETWEEN now() + interval '29 minutes 50 seconds' AND now() + interval '30 minutes'`,
		&seenNow, &thirtyMinutes)
	if !seenNow || !thirtyMinutes || got.IdleExpiresAt.Before(time.Now().Add(29*time.Minute)) {
		t.Errorf("after a use: seen now %t, idle in 30 minutes %t, %s", seenNow, thirtyMinutes, got.IdleExpiresAt)
	}
	// 10 minutes before the absolute expiry, use moves the idle one only up to it.
	set(s[2], `created_at = now() - interval '7 hours 50 minutes', last_seen_at = now() - interval '1 minute',
		idle_expires_at = now() + interval '5 minutes', absolute_expires_at = now() + interval '10 minutes'`)
	got, err = store.Check(ctx, s[2].Token)
	if err != nil {
		t.Fatal(err)
	}
	if !got.IdleExpiresAt.Equal(got.AbsoluteExpiresAt) {
		t.Errorf("idle %s, absolute %s", got.IdleExpiresAt, got.AbsoluteExpiresAt)
	}
}

// TestIntegrationAUserHasAtMostThreeSessions: a fourth ends the oldest, and an expired one does not count.
func TestIntegrationAUserHasAtMostThreeSessions(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	var s []Session
	for range 4 {
		sess, err := store.Start(ctx, user, Active, client, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		s = append(s, sess)
	}
	if _, err := store.Check(ctx, s[0].Token); !errors.Is(err, ErrEnded) {
		t.Errorf("the oldest: %v", err)
	}
	for _, sess := range s[1:] {
		if _, err := store.Check(ctx, sess.Token); err != nil {
			t.Errorf("a newer one: %v", err)
		}
	}
	if got := live(t, db); got != "live 3; ended: limit 1" {
		t.Errorf("after four: %s", got)
	}
	db.Exec(`UPDATE isp_auth.sessions SET created_at = now() - interval '31 minutes',
		last_seen_at = now() - interval '31 minutes', idle_expires_at = now() - interval '1 minute'
		WHERE session_sha256 = sha256(convert_to('` + s[1].Token + `', 'UTF8'))`)
	if _, err := store.Start(ctx, user, Active, client, "", nil); err != nil {
		t.Fatal(err)
	}
	if got := live(t, db); got != "live 3; ended: limit 1" {
		t.Errorf("with one expired: %s", got)
	}
}

// TestIntegrationThePlatformCapRefusesANewSession: at the cap a new account's session is refused and nothing
// changes, while an account at its own limit may still replace its oldest.
func TestIntegrationThePlatformCapRefusesANewSession(t *testing.T) {
	db, _, store := open(t, Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 3, Total: 4})
	ctx := context.Background()
	ids := users(t, db, 2)
	for _, user := range []string{ids[0], ids[0], ids[0], ids[1]} {
		if _, err := store.Start(ctx, user, Active, client, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Start(ctx, ids[1], Active, client, "", nil); !errors.Is(err, ErrFull) {
		t.Errorf("a fifth session: %v", err)
	}
	if got := live(t, db); got != "live 4; ended: " {
		t.Errorf("after the refusal: %s", got)
	}
	if _, err := store.Start(ctx, ids[0], Active, client, "", nil); err != nil {
		t.Errorf("a fourth for the first account: %v", err)
	}
	if got := live(t, db); got != "live 4; ended: limit 1" {
		t.Errorf("after it: %s", got)
	}
	var out bytes.Buffer
	store.WriteMetrics(&out)
	for _, want := range []string{"isp_api_sessions_started_total 5\n", "isp_api_sessions_refused_total{reason=\"full\"} 1\n",
		"isp_api_sessions_ended_total{reason=\"limit\"} 1\n", "isp_api_sessions_limit{per=\"platform\"} 4\n"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
}

// TestIntegrationLoginsAtOnceKeepTheCap: ten accounts start a session at once under a cap of five.
func TestIntegrationLoginsAtOnceKeepTheCap(t *testing.T) {
	db, pool, store := open(t, Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 3, Total: 5})
	ctx := context.Background()
	ids := users(t, db, 10)
	var conns []*pgxpool.Conn
	for range 8 {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Release()
	}
	start := make(chan struct{})
	results := make(chan error, len(ids))
	var wg sync.WaitGroup
	for _, user := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := store.Start(ctx, user, Active, client, "", nil)
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	made, full := 0, 0
	for err := range results {
		switch {
		case err == nil:
			made++
		case errors.Is(err, ErrFull):
			full++
		default:
			t.Error(err)
		}
	}
	if made != 5 || full != 5 {
		t.Errorf("%d made, %d refused", made, full)
	}
	if got := live(t, db); got != "live 5; ended: " {
		t.Errorf("rows: %s", got)
	}
}

// TestIntegrationEndedSessionsAndAccounts: logout, an unknown token, a disabled account and a session for an
// account that is not active.
func TestIntegrationEndedSessionsAndAccounts(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	ids := users(t, db, 2)
	sess, err := store.Start(ctx, ids[0], Active, client, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if ended, err := store.End(ctx, sess.Token, Logout); ended != sess.UserID || err != nil {
		t.Fatalf("logout: %q, %v", ended, err)
	}
	if ended, err := store.End(ctx, sess.Token, Logout); ended != "" || err != nil {
		t.Errorf("a second logout: %q, %v", ended, err)
	}
	if _, err := store.Check(ctx, sess.Token); !errors.Is(err, ErrEnded) {
		t.Errorf("after logout: %v", err)
	}
	unknown := strings.Repeat("A", 43)
	if _, err := store.Check(ctx, unknown); !errors.Is(err, ErrNone) {
		t.Errorf("an unknown token: %v", err)
	}
	other, err := store.Start(ctx, ids[1], Active, client, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	db.Exec("UPDATE isp_catalog.users SET status = 'disabled' WHERE user_id = '" + ids[1] + "'")
	if _, err := store.Check(ctx, other.Token); !errors.Is(err, ErrEnded) {
		t.Errorf("a disabled account's session: %v", err)
	}
	if _, err := store.Start(ctx, ids[1], Active, client, "", nil); !errors.Is(err, ErrNotActive) {
		t.Errorf("a session for a disabled account: %v", err)
	}
	if _, err := store.Start(ctx, "00000000-0000-4000-8000-999999999999", Active, client, "", nil); !errors.Is(err, ErrNotActive) {
		t.Errorf("a session for no account: %v", err)
	}
	if got := live(t, db); got != "live 0; ended: disabled 1, logout 1" {
		t.Errorf("rows: %s", got)
	}
}

// TestIntegrationEndWith: also runs in the transaction that ends a live session, with its account, and when also
// fails the session is not ended and not counted. An ended, an expired or an unknown session calls nothing, and an
// expired one is left as it is (part 2.5b3 records it).
func TestIntegrationEndWith(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	start := func() Session {
		t.Helper()
		sess, err := store.Start(ctx, user, Active, client, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		return sess
	}
	ended := func() string {
		t.Helper()
		var b bytes.Buffer
		store.WriteMetrics(&b)
		for _, line := range strings.Split(b.String(), "\n") {
			if strings.HasPrefix(line, `isp_api_sessions_ended_total{reason="logout"} `) {
				return line
			}
		}
		t.Fatal("no logout metric")
		return ""
	}

	sess := start()
	var got string
	var endedFirst bool
	userID, err := store.EndWith(ctx, sess.Token, Logout, func(tx pgx.Tx, userID string) error {
		got = userID
		return tx.QueryRow(ctx, `SELECT ended_at IS NOT NULL AND end_reason = 'logout' FROM isp_auth.sessions
			WHERE session_sha256 = sha256(convert_to($1, 'UTF8'))`, sess.Token).Scan(&endedFirst)
	})
	if userID != user || err != nil || got != user || !endedFirst {
		t.Errorf("EndWith: %q, %v; also had %q and saw the session ended: %t", userID, err, got, endedFirst)
	}
	if m := ended(); !strings.HasSuffix(m, " 1") {
		t.Errorf("after one logout: %s", m)
	}

	failure := errors.New("fictional failure")
	sess = start()
	failing := func(pgx.Tx, string) error { return failure }
	if userID, err := store.EndWith(ctx, sess.Token, Logout, failing); userID != "" || !errors.Is(err, failure) {
		t.Errorf("when also fails: %q, %v", userID, err)
	}
	if _, err := store.Check(ctx, sess.Token); err != nil {
		t.Errorf("the session after also failed: %v", err)
	}
	if m := ended(); !strings.HasSuffix(m, " 1") {
		t.Errorf("after also failed: %s", m)
	}

	calls := 0
	never := func(pgx.Tx, string) error { calls++; return nil }
	expired := start()
	db.Exec(`UPDATE isp_auth.sessions SET last_seen_at = now() - interval '31 minutes',
		created_at = now() - interval '31 minutes', idle_expires_at = now() - interval '1 minute'
		WHERE session_sha256 = sha256(convert_to('` + expired.Token + `', 'UTF8'))`)
	logout := start()
	if _, err := store.End(ctx, logout.Token, Logout); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"ended": logout.Token, "expired": expired.Token,
		"unknown": strings.Repeat("A", 43), "malformed": "not a token", "none": ""} {
		if userID, err := store.EndWith(ctx, text, Logout, never); userID != "" || err != nil {
			t.Errorf("%s: %q, %v", name, userID, err)
		}
	}
	if calls != 0 {
		t.Errorf("also was called %d times", calls)
	}
	var stillOpen bool
	row(t, db, expired, "ended_at IS NULL AND end_reason IS NULL", &stillOpen)
	if !stillOpen {
		t.Error("an expired session was ended by a logout")
	}
	if m := ended(); !strings.HasSuffix(m, " 2") {
		t.Errorf("after one more logout: %s", m)
	}
}

// TestIntegrationALoginEndsTheBrowsersSession: Start ends the session the browser sent, whosever it is, before it
// counts the account's sessions, so a login from a browser that already had one does not also end an older one;
// and nothing ends when the login's own change fails.
func TestIntegrationALoginEndsTheBrowsersSession(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	ids := users(t, db, 2)
	var s []Session
	for range 3 {
		sess, err := store.Start(ctx, ids[0], Active, client, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		s = append(s, sess)
	}
	failing := func(pgx.Tx) error { return errors.New("fictional: the token was used meanwhile") }
	if _, err := store.Start(ctx, ids[0], Active, client, s[2].Token, failing); err == nil {
		t.Fatal("a login whose change failed was committed")
	}
	if got := live(t, db); got != "live 3; ended: " {
		t.Errorf("after the failed login: %s", got)
	}
	again, err := store.Start(ctx, ids[0], Active, client, s[2].Token, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := live(t, db); got != "live 3; ended: replaced 1" {
		t.Errorf("after a login from the third session's browser: %s", got)
	}
	for i, want := range []error{nil, nil, ErrEnded} {
		if _, err := store.Check(ctx, s[i].Token); !errors.Is(err, want) {
			t.Errorf("session %d: %v, want %v", i, err, want)
		}
	}
	// Another account's login in the same browser ends that session too.
	if _, err := store.Start(ctx, ids[1], Active, client, again.Token, nil); err != nil {
		t.Fatal(err)
	}
	if got := live(t, db); got != "live 3; ended: replaced 2" {
		t.Errorf("after the other account's login: %s", got)
	}
	var b strings.Builder
	store.WriteMetrics(&b)
	if !strings.Contains(b.String(), `isp_api_sessions_ended_total{reason="replaced"} 2`+"\n") {
		t.Errorf("metrics:\n%s", b.String())
	}
}

// TestIntegrationReplaceGivesANewID: every session of the account ends and one new one starts, in one transaction
// with the caller's own change; if that fails, or the asking session is not a live one of the account, nothing
// changes.
func TestIntegrationReplaceGivesANewID(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	var old []Session
	for range 2 {
		sess, err := store.Start(ctx, user, PasswordChange, client, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		old = append(old, sess)
	}
	addCredentials := func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO isp_auth.credentials (user_id, must_change_password) VALUES ($1, false)", user)
		return err
	}
	failing := func(tx pgx.Tx) error {
		if err := addCredentials(tx); err != nil {
			return err
		}
		return errors.New("fictional: the caller's change failed")
	}
	if _, err := store.Replace(ctx, old[0].Token, user, PasswordChanged, Active, client, failing); err == nil {
		t.Fatal("a failed change was committed")
	}
	const other = "00000000-0000-4000-8000-000000000099"
	db.Exec("INSERT INTO isp_catalog.users (user_id, username) VALUES ('" + other + "', 'fictional.user.99')")
	theirs, err := store.Start(ctx, other, Active, client, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	ended, err := store.Start(ctx, user, Active, client, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.End(ctx, ended.Token, Logout); err != nil {
		t.Fatal(err)
	}
	for name, current := range map[string]string{"another account's session": theirs.Token,
		"an ended session": ended.Token, "no session": "", "a malformed token": "x"} {
		if _, err := store.Replace(ctx, current, user, PasswordChanged, Active, client, addCredentials); !errors.Is(err, ErrEnded) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := store.End(ctx, theirs.Token, Logout); err != nil {
		t.Fatal(err)
	}
	var credentials int
	db.Scan("SELECT count(*) FROM isp_auth.credentials", nil, &credentials)
	if got := live(t, db); got != "live 2; ended: logout 2" || credentials != 0 {
		t.Errorf("after the failed changes: %s, %d credentials", got, credentials)
	}
	fresh, err := store.Replace(ctx, old[1].Token, user, PasswordChanged, Active, client, addCredentials)
	if err != nil {
		t.Fatal(err)
	}
	db.Scan("SELECT count(*) FROM isp_auth.credentials", nil, &credentials)
	if got := live(t, db); got != "live 1; ended: logout 2, password_changed 2" || credentials != 1 {
		t.Errorf("after the change: %s, %d credentials", got, credentials)
	}
	for _, sess := range old {
		if _, err := store.Check(ctx, sess.Token); !errors.Is(err, ErrEnded) {
			t.Errorf("an old session: %v", err)
		}
	}
	if got, err := store.Check(ctx, fresh.Token); err != nil || got.State != Active || fresh.Token == old[0].Token {
		t.Errorf("the new session: %+v, %v", got, err)
	}
}

// TestIntegrationCleanupRemovesOnlyOldSessions: sessions that ended or expired more than a day ago go; the rest
// stay.
func TestIntegrationCleanupRemovesOnlyOldSessions(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	var s [4]Session
	for i := range s {
		var err error
		if s[i], err = store.Start(ctx, user, Active, client, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	back := func(sess Session, started, ended, reason string) {
		db.Exec(`UPDATE isp_auth.sessions SET created_at = now() - interval '` + started + `',
			last_seen_at = now() - interval '` + started + `',
			idle_expires_at = now() - interval '` + started + `' + interval '30 minutes',
			absolute_expires_at = now() - interval '` + started + `' + interval '8 hours',
			ended_at = ` + ended + `, end_reason = ` + reason + `
			WHERE session_sha256 = sha256(convert_to('` + sess.Token + `', 'UTF8'))`)
	}
	back(s[0], "3 days", "now() - interval '2 days'", "'logout'")  // ended two days ago
	back(s[1], "3 days", "NULL", "NULL")                           // expired almost three days ago
	back(s[2], "2 hours", "now() - interval '1 hour'", "'logout'") // ended an hour ago
	n, err := store.Cleanup(ctx, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var left string
	db.Scan(`SELECT string_agg(CASE WHEN ended_at IS NULL THEN 'live' ELSE 'ended' END, ' ' ORDER BY created_at)
		FROM isp_auth.sessions`, nil, &left)
	if n != 2 || left != "ended live" {
		t.Errorf("%d removed, left: %s", n, left)
	}
}

// sessionSet changes a session's columns as the superuser.
func sessionSet(db *testpg.DB, sess Session, columns string) {
	db.Exec(`UPDATE isp_auth.sessions SET ` + columns + ` WHERE session_sha256 = sha256(convert_to('` + sess.Token +
		`', 'UTF8'))`)
}

// briefExpired is an expired session as the tests compare it.
func briefExpired(e Expired) string {
	return fmt.Sprintf("%s %s %s %s %s %s %s %t", e.UserID, e.Username, e.State, e.Client,
		e.Started.UTC().Format(time.RFC3339), e.LastSeen.UTC().Format(time.RFC3339), e.At.UTC().Format(time.RFC3339),
		e.Absolute)
}

// TestIntegrationCleanupWithGivesEachExpiredSessionOnce: of the sessions it removes, only those that expired without
// being ended reach expired, the first to expire first, idle or absolute, with their account, state, address and
// times; a second round removes and gives nothing (part 2.5b3).
func TestIntegrationCleanupWithGivesEachExpiredSessionOnce(t *testing.T) {
	db, _, store := open(t, Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 10, Total: 10})
	ctx := context.Background()
	ids := users(t, db, 2)
	var s [5]Session
	for i := range s {
		var err error
		if s[i], err = store.Start(ctx, ids[i%2], Active, client, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	// Idle for too long.
	sessionSet(db, s[0], `created_at = '2026-01-10 08:00:00+00', last_seen_at = '2026-01-10 08:05:00+00',
		idle_expires_at = '2026-01-10 08:35:00+00', absolute_expires_at = '2026-01-10 16:00:00+00'`)
	// At its absolute limit, still in the password change, from an address not known: it expired first.
	sessionSet(db, s[1], `state = 'password_change', client_address = NULL, created_at = '2026-01-09 09:00:00+00',
		last_seen_at = '2026-01-09 16:30:00+00', idle_expires_at = '2026-01-09 17:00:00+00',
		absolute_expires_at = '2026-01-09 17:00:00+00'`)
	// Ended by a logout, which recorded it: removed, and not given.
	sessionSet(db, s[2], `created_at = '2026-01-08 08:00:00+00', last_seen_at = '2026-01-08 08:00:00+00',
		idle_expires_at = '2026-01-08 08:30:00+00', absolute_expires_at = '2026-01-08 16:00:00+00',
		ended_at = '2026-01-08 08:10:00+00', end_reason = 'logout'`)
	// Expired an hour ago: kept for a day. s[4] is live.
	sessionSet(db, s[3], `created_at = now() - interval '3 hours', last_seen_at = now() - interval '3 hours',
		idle_expires_at = now() - interval '1 hour', absolute_expires_at = now() - interval '1 hour'`)
	var got []string
	expired := func(_ pgx.Tx, e Expired) error {
		got = append(got, briefExpired(e))
		return nil
	}
	n, err := store.CleanupWith(ctx, 24*time.Hour, expired)
	want := []string{
		ids[1] + " fictional.user.1 password_change invalid IP 2026-01-09T09:00:00Z 2026-01-09T16:30:00Z " +
			"2026-01-09T17:00:00Z true",
		ids[0] + " fictional.user.0 active 192.0.2.10 2026-01-10T08:00:00Z 2026-01-10T08:05:00Z " +
			"2026-01-10T08:35:00Z false",
	}
	if err != nil || n != 3 || !slices.Equal(got, want) {
		t.Errorf("%d removed, %v; given:\n%s\nwant:\n%s", n, err, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	var metrics bytes.Buffer
	store.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), "\nisp_api_sessions_removed_total 3\n") {
		t.Errorf("the series:\n%s", metrics.String())
	}
	got = nil
	if n, err := store.CleanupWith(ctx, 24*time.Hour, expired); err != nil || n != 0 || len(got) != 0 {
		t.Errorf("a second round: %d removed, %v, %d given", n, err, len(got))
	}
	var left int
	db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &left)
	if left != 2 {
		t.Errorf("%d sessions left", left)
	}
}

// TestIntegrationCleanupWithKeepsTheSessionsWhenExpiredFails: when expired fails, its transaction's sessions stay,
// the ended one too, and the next round gives them again.
func TestIntegrationCleanupWithKeepsTheSessionsWhenExpiredFails(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	for i := range 3 {
		sess, err := store.Start(ctx, user, Active, client, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		day := fmt.Sprintf("timestamptz '2026-01-1%d 08:00:00+00'", i)
		sessionSet(db, sess, "created_at = "+day+", last_seen_at = "+day+", idle_expires_at = "+day+
			" + interval '30 minutes', absolute_expires_at = "+day+" + interval '8 hours'")
		if i == 0 {
			sessionSet(db, sess, "ended_at = "+day+" + interval '1 minute', end_reason = 'logout'")
		}
	}
	boom := errors.New("the row could not be written")
	calls := 0
	n, err := store.CleanupWith(ctx, 24*time.Hour, func(pgx.Tx, Expired) error {
		calls++
		if calls == 2 {
			return boom
		}
		return nil
	})
	var left int
	db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &left)
	if !errors.Is(err, boom) || n != 0 || calls != 2 || left != 3 {
		t.Errorf("a failed round: %d removed, %v, %d calls, %d left", n, err, calls, left)
	}
	calls = 0
	n, err = store.CleanupWith(ctx, 24*time.Hour, func(pgx.Tx, Expired) error {
		calls++
		return nil
	})
	db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &left)
	if err != nil || n != 3 || calls != 2 || left != 0 {
		t.Errorf("the next round: %d removed, %v, %d calls, %d left", n, err, calls, left)
	}
}

// TestIntegrationCleanupWithGoesInBatches: a backlog goes in transactions of at most cleanupBatch rows, the first to
// expire first, all of it in one call.
func TestIntegrationCleanupWithGoesInBatches(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	const backlog = 2*cleanupBatch + 201
	// 7919 and the backlog are prime, so the expiry times are a shuffle of one a minute.
	db.Exec(fmt.Sprintf(`INSERT INTO isp_auth.sessions (session_sha256, user_id, state, csrf_secret, client_address,
			created_at, last_seen_at, idle_expires_at, absolute_expires_at)
		SELECT sha256(convert_to('s' || i, 'UTF8')), '%s', 'active', sha256(convert_to('c' || i, 'UTF8')),
			'192.0.2.10', t, t, t + interval '30 minutes', t + interval '8 hours'
		FROM generate_series(1, %d) AS i,
			LATERAL (SELECT timestamptz '2026-01-01 00:00:00+00' + (i * 7919 %% %d) * interval '1 minute' AS t) AS m`,
		user, backlog, backlog))
	batches := map[pgx.Tx]int{}
	var order []time.Time
	n, err := store.CleanupWith(ctx, 24*time.Hour, func(tx pgx.Tx, e Expired) error {
		batches[tx]++
		order = append(order, e.At)
		return nil
	})
	var sizes []int
	for _, size := range batches {
		sizes = append(sizes, size)
	}
	slices.Sort(sizes)
	if err != nil || n != backlog || !slices.Equal(sizes, []int{201, cleanupBatch, cleanupBatch}) {
		t.Errorf("%d removed, %v, in transactions of %v", n, err, sizes)
	}
	if len(order) != backlog || !slices.IsSortedFunc(order, func(a, b time.Time) int { return a.Compare(b) }) {
		t.Errorf("%d given, not the first to expire first", len(order))
	}
}

// TestIntegrationAChangeEndsOnlyLiveSessions: a password change ends the account's live sessions; one that expired
// ended then, and stays for the cleanup to record.
func TestIntegrationAChangeEndsOnlyLiveSessions(t *testing.T) {
	db, _, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	var s [3]Session
	for i := range s {
		var err error
		if s[i], err = store.Start(ctx, user, Active, client, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	sessionSet(db, s[2], `created_at = now() - interval '3 hours', last_seen_at = now() - interval '3 hours',
		idle_expires_at = now() - interval '1 hour', absolute_expires_at = now() - interval '1 hour'`)
	if _, err := store.Replace(ctx, s[0].Token, user, PasswordChanged, Active, client, nil); err != nil {
		t.Fatal(err)
	}
	var ends string
	db.Scan(`SELECT string_agg(coalesce(end_reason, 'not ended'), ', ' ORDER BY created_at) FROM isp_auth.sessions`,
		nil, &ends)
	if ends != "not ended, password_changed, password_changed, not ended" {
		t.Errorf("the sessions after the change, oldest first: %s", ends)
	}
}

// TestIntegrationTheLoginCannotRewriteASession: api_identity changes only a session's last use, idle expiry and end.
func TestIntegrationTheLoginCannotRewriteASession(t *testing.T) {
	db, pool, store := open(t, Default)
	ctx := context.Background()
	user := users(t, db, 1)[0]
	if _, err := store.Start(ctx, user, PasswordChange, client, "", nil); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"UPDATE isp_auth.sessions SET state = 'active'",
		"UPDATE isp_auth.sessions SET user_id = user_id",
		"UPDATE isp_auth.sessions SET absolute_expires_at = absolute_expires_at + interval '1 hour'",
		"UPDATE isp_auth.sessions SET created_at = now()",
		"UPDATE isp_auth.sessions SET csrf_secret = csrf_secret",
		"UPDATE isp_auth.sessions SET session_sha256 = sha256('fictional')",
		"UPDATE isp_auth.sessions SET client_address = '192.0.2.99'",
		"TRUNCATE isp_auth.sessions",
	} {
		_, err := pool.Exec(ctx, sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("%.60s: %v", sql, err)
		}
	}
	if got := live(t, db); got != "live 1; ended: " {
		t.Errorf("rows changed: %s", got)
	}
}

// TestIntegrationTheTableRefusesMalformedRows: migration 19's checks, as the superuser, so no privilege is involved.
func TestIntegrationTheTableRefusesMalformedRows(t *testing.T) {
	db := testpg.New(t, true)
	user := users(t, db, 1)[0]
	n := 0
	session := func(change func(map[string]string)) string {
		n++
		v := map[string]string{
			"session_sha256": fmt.Sprintf("sha256('fictional-%d')", n), "user_id": "'" + user + "'", "state": "'active'",
			"csrf_secret": "sha256('fictional-csrf')", "client_address": "'2001:db8::1'",
			"created_at": "'2026-12-16 12:00:00+00'", "last_seen_at": "'2026-12-16 12:00:00+00'",
			"idle_expires_at": "'2026-12-16 12:30:00+00'", "absolute_expires_at": "'2026-12-16 20:00:00+00'",
			"ended_at": "NULL", "end_reason": "NULL",
		}
		change(v)
		var columns, values []string
		for _, c := range []string{"session_sha256", "user_id", "state", "csrf_secret", "client_address", "created_at",
			"last_seen_at", "idle_expires_at", "absolute_expires_at", "ended_at", "end_reason"} {
			columns, values = append(columns, c), append(values, v[c])
		}
		return "INSERT INTO isp_auth.sessions (" + strings.Join(columns, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
	}
	with := func(pairs ...string) func(map[string]string) {
		return func(v map[string]string) {
			for i := 0; i < len(pairs); i += 2 {
				v[pairs[i]] = pairs[i+1]
			}
		}
	}
	for _, c := range []struct {
		name, sql, code string
	}{
		{"a session", session(with()), ""},
		{"an ended session", session(with("ended_at", "'2026-12-16 12:10:00+00'", "end_reason", "'logout'")), ""},
		{"a session for 24 hours", session(with("absolute_expires_at", "'2026-12-17 12:00:00+00'")), ""},
		{"no address", session(with("client_address", "NULL")), ""},
		{"a 31-byte hash", session(with("session_sha256", "substring(sha256('x') from 2)")), "23514"},
		{"a 31-byte CSRF secret", session(with("csrf_secret", "substring(sha256('x') from 2)")), "23514"},
		{"another state", session(with("state", "'admin'")), "23514"},
		{"another reason", session(with("ended_at", "'2026-12-16 12:10:00+00'", "end_reason", "'other'")), "23514"},
		{"ended without a reason", session(with("ended_at", "'2026-12-16 12:10:00+00'")), "23514"},
		{"a reason without an end", session(with("end_reason", "'logout'")), "23514"},
		{"ended before it started", session(with("ended_at", "'2026-12-16 11:59:00+00'", "end_reason", "'logout'")), "23514"},
		{"idle past absolute", session(with("idle_expires_at", "'2026-12-16 20:01:00+00'")), "23514"},
		{"idle when it started", session(with("idle_expires_at", "'2026-12-16 12:00:00+00'")), "23514"},
		{"absolute past 24 hours", session(with("absolute_expires_at", "'2026-12-17 12:00:01+00'")), "23514"},
		{"seen before it started", session(with("last_seen_at", "'2026-12-16 11:59:00+00'")), "23514"},
		{"no account", session(with("user_id", "gen_random_uuid()")), "23503"},
	} {
		err := db.Try(c.sql)
		var pgErr *pgconn.PgError
		switch {
		case c.code == "" && err != nil:
			t.Errorf("%s: refused: %v", c.name, err)
		case c.code != "" && (!errors.As(err, &pgErr) || pgErr.Code != c.code):
			t.Errorf("%s: %v, want SQLSTATE %s", c.name, err, c.code)
		}
	}
}
