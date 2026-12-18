package accounts

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg). Each test has a database of its own with every migration applied, and
// isp-api's own pool, logged in as a member of api_identity only.

import (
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
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/testpg"
	"isp-log-platform/services/api-go/internal/token"
)

const login = "it_go_accounts"

// storedHash is internal/password's first known answer: a well-formed Argon2id PHC string.
const storedHash = "$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMQ$FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z38"

func open(t *testing.T) (*testpg.DB, *pgxpool.Pool) {
	t.Helper()
	db := testpg.New(t, true)
	file := db.Login(login, "api_identity")
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 4}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return db, c.Pool()
}

// counts are the rows of the accounts' tables, and the tokens not yet ended.
func counts(t *testing.T, db *testpg.DB) string {
	t.Helper()
	var users, roles, credentials, tokens, live int64
	db.Scan(`SELECT (SELECT count(*) FROM isp_catalog.users), (SELECT count(*) FROM isp_catalog.user_roles),
		(SELECT count(*) FROM isp_auth.credentials), (SELECT count(*) FROM isp_auth.one_time_tokens),
		(SELECT count(*) FROM isp_auth.one_time_tokens WHERE ended_at IS NULL)`, nil,
		&users, &roles, &credentials, &tokens, &live)
	return fmt.Sprintf("users %d, roles %d, credentials %d, tokens %d, live %d", users, roles, credentials, tokens, live)
}

// tokens are an account's tokens, oldest first: purpose and whether each has ended.
func tokens(t *testing.T, db *testpg.DB, userID string) string {
	t.Helper()
	var list string
	db.Scan(`SELECT coalesce(string_agg(purpose || CASE WHEN ended_at IS NULL THEN ' live' ELSE ' ended' END, ', '
		ORDER BY created_at), '') FROM isp_auth.one_time_tokens WHERE user_id = $1`, []any{userID}, &list)
	return list
}

// TestIntegrationBootstrapMakesTheFirstAdmin: an active platform_admin for every tenant, no password yet, and one
// token good for 30 minutes, kept only as the SHA-256 of what was printed.
func TestIntegrationBootstrapMakesTheFirstAdmin(t *testing.T) {
	db, pool := open(t)
	before := time.Now()
	tok, err := Bootstrap(context.Background(), pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	if len(tok.Text) != 43 || tok.UserID == "" {
		t.Fatalf("the token: %d characters, user %q", len(tok.Text), tok.UserID)
	}
	if d := tok.ExpiresAt.Sub(before); d < 29*time.Minute || d > 31*time.Minute {
		t.Errorf("good for %s", d)
	}
	var username, status, role, purpose string
	var everyTenant, noPassword, mustChange, neverChanged, noTOTP, live, hashed, sameExpiry bool
	var seconds int
	db.Scan(`SELECT u.username, u.status, r.role_name, r.tenant_id IS NULL, c.password_hash IS NULL,
			c.must_change_password, c.password_changed_at IS NULL, c.totp_secret IS NULL, t.purpose,
			t.ended_at IS NULL, t.token_sha256 = sha256(convert_to($2, 'UTF8')),
			extract(epoch FROM t.expires_at - t.created_at)::int, t.expires_at = $3
		FROM isp_catalog.users u JOIN isp_catalog.user_roles r USING (user_id)
		JOIN isp_auth.credentials c USING (user_id) JOIN isp_auth.one_time_tokens t USING (user_id)
		WHERE u.user_id = $1`, []any{tok.UserID, tok.Text, tok.ExpiresAt},
		&username, &status, &role, &everyTenant, &noPassword, &mustChange, &neverChanged, &noTOTP, &purpose, &live,
		&hashed, &seconds, &sameExpiry)
	got := fmt.Sprint(username, status, role, everyTenant, noPassword, mustChange, neverChanged, noTOTP, purpose,
		live, hashed, seconds, sameExpiry)
	if want := fmt.Sprint("fictional.admin", "active", "platform_admin", true, true, true, true, true, "bootstrap",
		true, true, 1800, true); got != want {
		t.Errorf("the rows: %s, want %s", got, want)
	}
	if got := counts(t, db); got != "users 1, roles 1, credentials 1, tokens 1, live 1" {
		t.Errorf("rows: %s", got)
	}
	if !db.Holds("fictional.admin") {
		t.Fatal("the search finds nothing, so it proves nothing")
	}
	if db.Holds(tok.Text) {
		t.Error("the token itself is in the database")
	}
}

// TestIntegrationBootstrapIsOnlyForAPlatformWithoutAnActiveAdmin: refused while an active platform_admin exists,
// whatever the username; a disabled admin or another role does not count; a taken username is refused. A refusal
// writes nothing.
func TestIntegrationBootstrapIsOnlyForAPlatformWithoutAnActiveAdmin(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	if _, err := Bootstrap(ctx, pool, "fictional.admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := Bootstrap(ctx, pool, "second.admin"); !errors.Is(err, ErrAdminExists) {
		t.Errorf("a second admin: %v", err)
	}
	if got := counts(t, db); got != "users 1, roles 1, credentials 1, tokens 1, live 1" {
		t.Errorf("after the refusal: %s", got)
	}
	db.Exec("UPDATE isp_catalog.users SET status = 'disabled'")
	if _, err := Bootstrap(ctx, pool, "second.admin"); err != nil {
		t.Errorf("with the only admin disabled: %v", err)
	}
	if _, err := Bootstrap(ctx, pool, "third.admin"); !errors.Is(err, ErrAdminExists) {
		t.Errorf("a third admin: %v", err)
	}
	db.Exec("UPDATE isp_catalog.users SET status = 'disabled'")
	if _, err := Bootstrap(ctx, pool, "fictional.admin"); !errors.Is(err, ErrUsernameTaken) {
		t.Errorf("a taken username: %v", err)
	}
	if got := counts(t, db); got != "users 2, roles 2, credentials 2, tokens 2, live 2" {
		t.Errorf("after the taken username: %s", got)
	}
	db.Exec("INSERT INTO isp_catalog.users (username) VALUES ('plain.viewer')",
		"INSERT INTO isp_catalog.user_roles (user_id, role_name) SELECT user_id, 'viewer' FROM isp_catalog.users WHERE username = 'plain.viewer'")
	if _, err := Bootstrap(ctx, pool, "third.admin"); err != nil {
		t.Errorf("with only a viewer active: %v", err)
	}
}

// TestIntegrationFourBootstrapsAtOnceMakeOneAdmin: the function's advisory lock makes calls take turns, so only
// the first makes an admin.
func TestIntegrationFourBootstrapsAtOnceMakeOneAdmin(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	// Four connections are open first, so the four calls start together.
	var conns []*pgxpool.Conn
	for range 4 {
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
	results := make(chan error, 4)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := Bootstrap(ctx, pool, fmt.Sprintf("admin.%d", i))
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	made, refused := 0, 0
	for err := range results {
		switch {
		case err == nil:
			made++
		case errors.Is(err, ErrAdminExists):
			refused++
		default:
			t.Error(err)
		}
	}
	if made != 1 || refused != 3 {
		t.Errorf("%d made, %d refused", made, refused)
	}
	if got := counts(t, db); got != "users 1, roles 1, credentials 1, tokens 1, live 1" {
		t.Errorf("rows: %s", got)
	}
}

// TestIntegrationRecoverGivesALostAdminAWayBack: active again, the password cleared, every earlier token and live
// session ended, and one new token; a second recovery ends the first one's token. A session that had expired ended
// then, and stays for the cleanup to record.
func TestIntegrationRecoverGivesALostAdminAWayBack(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	first, err := Bootstrap(ctx, pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	// The admin had two sessions open.
	store, err := sessions.New(pool, sessions.Default)
	if err != nil {
		t.Fatal(err)
	}
	var open []sessions.Session
	for range 2 {
		sess, err := store.Start(ctx, first.UserID, sessions.Active, netip.MustParseAddr("192.0.2.10"), "", nil)
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, sess)
	}
	// ... and one that expired an hour ago.
	expired, err := store.Start(ctx, first.UserID, sessions.Active, netip.MustParseAddr("192.0.2.10"), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	db.Exec(`UPDATE isp_auth.sessions SET created_at = now() - interval '3 hours',
			last_seen_at = now() - interval '3 hours', idle_expires_at = now() - interval '1 hour',
			absolute_expires_at = now() - interval '1 hour'
		WHERE session_sha256 = sha256(convert_to('` + expired.Token + `', 'UTF8'))`)
	// The admin set a password a day ago, then lost it, and the account was disabled.
	db.Exec(`UPDATE isp_auth.credentials SET password_hash = '`+storedHash+`', must_change_password = false,
			password_changed_at = now() - interval '1 day', updated_at = now() - interval '1 day'`,
		"UPDATE isp_catalog.users SET status = 'disabled'")
	second, err := Recover(ctx, pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	if second.UserID != first.UserID || second.Text == first.Text || len(second.Text) != 43 {
		t.Errorf("the recovery's token: user %s, %d characters", second.UserID, len(second.Text))
	}
	var status string
	var noPassword, mustChange, neverChanged, updatedNow bool
	db.Scan(`SELECT u.status, c.password_hash IS NULL, c.must_change_password, c.password_changed_at IS NULL,
			c.updated_at > now() - interval '1 minute'
		FROM isp_catalog.users u JOIN isp_auth.credentials c USING (user_id) WHERE u.user_id = $1`,
		[]any{first.UserID}, &status, &noPassword, &mustChange, &neverChanged, &updatedNow)
	if got := fmt.Sprintf("%s %t %t %t %t", status, noPassword, mustChange, neverChanged, updatedNow); got != "active true true true true" {
		t.Errorf("the account after recovery: %s", got)
	}
	if got := tokens(t, db, first.UserID); got != "bootstrap ended, recover live" {
		t.Errorf("tokens after one recovery: %s", got)
	}
	var recovered, notEnded int
	db.Scan(`SELECT count(*) FILTER (WHERE end_reason = 'recovered'), count(*) FILTER (WHERE ended_at IS NULL)
		FROM isp_auth.sessions WHERE user_id = $1`, []any{first.UserID}, &recovered, &notEnded)
	if recovered != 2 || notEnded != 1 {
		t.Errorf("%d sessions ended by the recovery, %d not ended", recovered, notEnded)
	}
	for _, sess := range open {
		if _, err := store.Check(ctx, sess.Token); !errors.Is(err, sessions.ErrEnded) {
			t.Errorf("a session from before the recovery: %v", err)
		}
	}
	third, err := Recover(ctx, pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	if got := tokens(t, db, first.UserID); got != "bootstrap ended, recover ended, recover live" {
		t.Errorf("tokens after two: %s", got)
	}
	var latest bool
	db.Scan(`SELECT token_sha256 = sha256(convert_to($2, 'UTF8')) FROM isp_auth.one_time_tokens
		WHERE user_id = $1 AND ended_at IS NULL`, []any{first.UserID, third.Text}, &latest)
	if !latest {
		t.Error("the live token is not the last one printed")
	}
	for _, tok := range []Token{first, second, third} {
		if db.Holds(tok.Text) {
			t.Error("a token itself is in the database")
		}
	}
	if _, err := Bootstrap(ctx, pool, "other.admin"); !errors.Is(err, ErrAdminExists) {
		t.Errorf("a bootstrap after the recovery: %v", err)
	}
}

// TestIntegrationAlsoIsPartOfTheChange: BootstrapWith and RecoverWith run also last, in the change's transaction,
// with the account's id: when it fails, nothing is made or changed, and its error is the answer.
func TestIntegrationAlsoIsPartOfTheChange(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	boom := errors.New("the audit row could not be written")
	var seen []string
	fail := func(tx pgx.Tx, userID string) error {
		var name, purposes string
		err := tx.QueryRow(ctx, `SELECT u.username, string_agg(t.purpose, ' ' ORDER BY t.created_at)
			FROM isp_catalog.users u JOIN isp_auth.one_time_tokens t USING (user_id)
			WHERE u.user_id = $1 AND t.ended_at IS NULL GROUP BY u.username`, userID).Scan(&name, &purposes)
		if err != nil {
			return err
		}
		seen = append(seen, name+" "+purposes)
		return boom
	}
	if _, err := BootstrapWith(ctx, pool, "fictional.admin", fail); !errors.Is(err, boom) {
		t.Errorf("a bootstrap whose also fails: %v", err)
	}
	if got := counts(t, db); got != "users 0, roles 0, credentials 0, tokens 0, live 0" {
		t.Errorf("after it: %s", got)
	}
	var id string
	tok, err := BootstrapWith(ctx, pool, "fictional.admin", func(_ pgx.Tx, userID string) error {
		id = userID
		return nil
	})
	if err != nil || id != tok.UserID {
		t.Fatalf("a bootstrap: %v, also had %q for %q", err, id, tok.UserID)
	}
	if _, err := RecoverWith(ctx, pool, "fictional.admin", fail); !errors.Is(err, boom) {
		t.Errorf("a recovery whose also fails: %v", err)
	}
	if got := tokens(t, db, tok.UserID); got != "bootstrap live" {
		t.Errorf("tokens after it: %s", got)
	}
	// Each time, also saw its change: the account with its new token alone live.
	if want := []string{"fictional.admin bootstrap", "fictional.admin recover"}; !slices.Equal(seen, want) {
		t.Errorf("also saw %q", seen)
	}
}

// TestIntegrationRecoverIsOnlyForAdmins: an account without platform_admin, and an unknown name, are refused with
// nothing written; an admin made before migration 18 gets its credentials row.
func TestIntegrationRecoverIsOnlyForAdmins(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	db.Exec("INSERT INTO isp_catalog.users (username) VALUES ('plain.viewer')",
		"INSERT INTO isp_catalog.user_roles (user_id, role_name) SELECT user_id, 'viewer' FROM isp_catalog.users")
	if _, err := Recover(ctx, pool, "plain.viewer"); !errors.Is(err, ErrNotAdmin) {
		t.Errorf("a viewer: %v", err)
	}
	if _, err := Recover(ctx, pool, "nobody.here"); !errors.Is(err, ErrNoSuchUser) {
		t.Errorf("an unknown name: %v", err)
	}
	if got := counts(t, db); got != "users 1, roles 1, credentials 0, tokens 0, live 0" {
		t.Errorf("after the refusals: %s", got)
	}
	db.Exec("INSERT INTO isp_catalog.users (username, status) VALUES ('older.admin', 'disabled')",
		"INSERT INTO isp_catalog.user_roles (user_id, role_name) SELECT user_id, 'platform_admin' FROM isp_catalog.users WHERE username = 'older.admin'")
	tok, err := Recover(ctx, pool, "older.admin")
	if err != nil {
		t.Fatal(err)
	}
	if got := counts(t, db); got != "users 2, roles 2, credentials 1, tokens 1, live 1" {
		t.Errorf("after recovering an admin without credentials: %s", got)
	}
	if got := tokens(t, db, tok.UserID); got != "recover live" {
		t.Errorf("its tokens: %s", got)
	}
}

// TestIntegrationTheLoginCannotGiveRolesOrRewriteTheRecord: api_identity assigns no role, and changes no row of
// isp_auth beyond the columns the accounts need; the first admin comes only from the function.
func TestIntegrationTheLoginCannotGiveRolesOrRewriteTheRecord(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	if _, err := Bootstrap(ctx, pool, "fictional.admin"); err != nil {
		t.Fatal(err)
	}
	db.Exec("INSERT INTO isp_catalog.users (username) VALUES ('plain.viewer')")
	before := counts(t, db)
	for _, sql := range []string{
		"INSERT INTO isp_catalog.user_roles (user_id, role_name) SELECT user_id, 'platform_admin' FROM isp_catalog.users WHERE username = 'plain.viewer'",
		"UPDATE isp_catalog.user_roles SET tenant_id = NULL",
		"DELETE FROM isp_catalog.user_roles",
		"UPDATE isp_catalog.users SET username = 'renamed'",
		"DELETE FROM isp_auth.credentials",
		"DELETE FROM isp_auth.one_time_tokens",
		"TRUNCATE isp_auth.one_time_tokens",
		"UPDATE isp_auth.one_time_tokens SET expires_at = expires_at + interval '1 day'",
		"UPDATE isp_auth.one_time_tokens SET token_sha256 = sha256('fictional')",
		"UPDATE isp_auth.credentials SET totp_secret = NULL",
		"UPDATE isp_auth.credentials SET user_id = user_id",
		"CREATE TABLE isp_auth.extra (id int)",
		"ALTER FUNCTION isp_auth.bootstrap_admin(text, bytea) SECURITY INVOKER",
	} {
		_, err := pool.Exec(ctx, sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("%.60s: %v", sql, err)
		}
	}
	if got := counts(t, db); got != before {
		t.Errorf("rows changed: %s, were %s", got, before)
	}
}

// TestIntegrationTheTablesRefuseMalformedRows: migration 18's checks, as the superuser, so no privilege is involved.
func TestIntegrationTheTablesRefuseMalformedRows(t *testing.T) {
	db := testpg.New(t, true)
	const user = "'00000000-0000-4000-8000-000000000001'"
	db.Exec("INSERT INTO isp_catalog.users (user_id, username) VALUES (" + user + ", 'fictional.user')")
	n := 0
	token := func(hash, purpose, expires, ended string) string {
		n++
		if hash == "" {
			hash = fmt.Sprintf("sha256('fictional-%d')", n)
		}
		return fmt.Sprintf(`INSERT INTO isp_auth.one_time_tokens (token_sha256, user_id, purpose, created_at, expires_at,
			ended_at) VALUES (%s, %s, '%s', '2026-12-13 12:00:00+00', %s, %s)`, hash, user, purpose, expires, ended)
	}
	hash := func(h string) string { return "UPDATE isp_auth.credentials SET password_hash = '" + h + "'" }
	made, err := password.New(1).Hash(context.Background(), "fictional passphrase for the check")
	if err != nil {
		t.Fatal(err)
	}
	largest := "$argon2id$v=19$m=262144,t=10,p=16$" + strings.Repeat("A", 86) + "$" + strings.Repeat("A", 86)
	const in30 = "'2026-12-13 12:30:00+00'"
	for _, c := range []struct{ name, sql, code string }{
		{"a token", token("", "bootstrap", in30, "NULL"), ""},
		{"an ended token", token("", "reset", in30, "'2026-12-13 12:01:00+00'"), ""},
		{"a 31-byte hash", token("substring(sha256('x') from 2)", "recover", in30, "NULL"), "23514"},
		{"another purpose", token("", "login", in30, "NULL"), "23514"},
		{"good for 31 minutes", token("", "reset", "'2026-12-13 12:31:00+00'", "NULL"), "23514"},
		{"expired when made", token("", "reset", "'2026-12-13 12:00:00+00'", "NULL"), "23514"},
		{"ended before it was made", token("", "recover", in30, "'2026-12-13 11:59:59+00'"), "23514"},
		{"an unknown account's token", strings.Replace(token("", "bootstrap", in30, "NULL"), user, "gen_random_uuid()", 1), "23503"},
		{"credentials without a password", "INSERT INTO isp_auth.credentials (user_id) VALUES (" + user + ")", ""},
		{"an unknown account's credentials", "INSERT INTO isp_auth.credentials (user_id) VALUES (gen_random_uuid())", "23503"},
		{"a hash made by internal/password", hash(made), ""},
		{"a 32-byte salt and a 64-byte output", hash("$argon2id$v=19$m=19456,t=2,p=2$ZmljdGlvbmFsLXNhbHQtZm9yLWEtbG9uZ2VyLXJ1biE$lR2/XDj2jMR1h8uw6HffCbWBIIg9LzdCzG9TKrP0mSSdP9lv8jffUlsA6heauIPIVMYdqwBieSNBIlAIVhbf0A"), ""},
		{"the largest hash internal/password reads", hash(largest), ""},
		{"a password in place of a hash", hash("fictional plain password"), "23514"},
		{"an Argon2i hash", hash(strings.Replace(storedHash, "argon2id", "argon2i", 1)), "23514"},
		{"version 16", hash(strings.Replace(storedHash, "v=19", "v=16", 1)), "23514"},
		{"seven digits of memory", hash(strings.Replace(largest, "m=262144", "m=1048576", 1)), "23514"},
		{"a longer salt", hash(strings.Replace(largest, "$"+strings.Repeat("A", 86)+"$", "$"+strings.Repeat("A", 87)+"$", 1)), "23514"},
		{"a line after it", hash(storedHash + "\n"), "23514"},
		{"an empty hash", hash(""), "23514"},
		{"a TOTP secret", `UPDATE isp_auth.credentials SET totp_secret = '\x00'::bytea`, "23514"},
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

// TestIntegrationWhatALoginReads: FindLogin, TokenOwner, UseToken and Rehash. A token is used once, also by two
// transactions at once: the second waits for the first and then finds it used.
func TestIntegrationWhatALoginReads(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	tok, err := Bootstrap(ctx, pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	db.Exec(`INSERT INTO isp_catalog.users (user_id, username, status) VALUES
			('00000000-0000-4000-8000-000000000001', 'fictional.user.1', 'disabled'),
			('00000000-0000-4000-8000-000000000002', 'fictional.user.2', 'active')`,
		`INSERT INTO isp_auth.credentials (user_id, password_hash, must_change_password)
			VALUES ('00000000-0000-4000-8000-000000000001', '`+storedHash+`', false)`)
	for username, want := range map[string]Login{
		"fictional.admin":  {UserID: tok.UserID, Username: "fictional.admin", Active: true, MustChange: true},
		"fictional.user.1": {UserID: "00000000-0000-4000-8000-000000000001", Username: "fictional.user.1", PasswordHash: storedHash},
		// No credentials row at all: no password, and it must be changed.
		"fictional.user.2": {UserID: "00000000-0000-4000-8000-000000000002", Username: "fictional.user.2", Active: true, MustChange: true},
	} {
		if got, err := FindLogin(ctx, pool, username); err != nil || got != want {
			t.Errorf("%s: %+v, %v", username, got, err)
		}
	}
	for _, username := range []string{"fictional.nobody", "FICTIONAL.ADMIN", "a b", "", strings.Repeat("a", 129)} {
		if _, err := FindLogin(ctx, pool, username); !errors.Is(err, ErrNoSuchUser) {
			t.Errorf("%q: %v", username, err)
		}
	}
	sum := token.Sum(tok.Text)
	if owner, err := TokenOwner(ctx, pool, sum); owner != tok.UserID || err != nil {
		t.Errorf("owner %q, %v", owner, err)
	}
	if err := inTx(ctx, pool, func(tx pgx.Tx) error {
		return UseToken(ctx, tx, "00000000-0000-4000-8000-000000000002", sum)
	}); !errors.Is(err, ErrTokenNotValid) {
		t.Errorf("another account's use: %v", err)
	}
	first, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := UseToken(ctx, first, tok.UserID, sum); err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	go func() {
		second <- inTx(ctx, pool, func(tx pgx.Tx) error { return UseToken(ctx, tx, tok.UserID, sum) })
	}()
	time.Sleep(300 * time.Millisecond) // the second waits on the token's row
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-second; !errors.Is(err, ErrTokenNotValid) {
		t.Errorf("the second use at once: %v", err)
	}
	if owner, err := TokenOwner(ctx, pool, sum); owner != "" || err != nil {
		t.Errorf("a used token's owner %q, %v", owner, err)
	}
	// Past its 30 minutes, a token has no owner and cannot be used.
	rec, err := Recover(ctx, pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	db.Exec(`UPDATE isp_auth.one_time_tokens SET created_at = now() - interval '31 minutes',
		expires_at = now() - interval '1 minute' WHERE purpose = 'recover'`)
	if owner, _ := TokenOwner(ctx, pool, token.Sum(rec.Text)); owner != "" {
		t.Error("an expired token has an owner")
	}
	if err := inTx(ctx, pool, func(tx pgx.Tx) error {
		return UseToken(ctx, tx, rec.UserID, token.Sum(rec.Text))
	}); !errors.Is(err, ErrTokenNotValid) {
		t.Errorf("an expired token used: %v", err)
	}
	// Rehash replaces only the hash it was given.
	const newer = "$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMg$FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z38"
	for _, old := range []string{"$argon2id$v=19$m=65536,t=3,p=4$b3RoZXItc2FsdC0xMjM$FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z38", storedHash} {
		if err := inTx(ctx, pool, func(tx pgx.Tx) error {
			return Rehash(ctx, tx, "00000000-0000-4000-8000-000000000001", old, newer)
		}); err != nil {
			t.Fatal(err)
		}
		var stored string
		db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = '00000000-0000-4000-8000-000000000001'", nil, &stored)
		if want := map[bool]string{true: newer, false: storedHash}[old == storedHash]; stored != want {
			t.Errorf("after Rehash from %.40s: %.40s", old, stored)
		}
	}
}

// TestIntegrationAnAccountsRoleAssignments (part 2.4c1): read as api_identity, oldest first, a row without a tenant
// as one for every tenant; none for an account without a row, an unknown account, or another account's rows; a
// user id that is not one is refused by the database.
func TestIntegrationAnAccountsRoleAssignments(t *testing.T) {
	db, pool := open(t)
	ctx := context.Background()
	const (
		first  = "00000000-0000-4000-8000-000000000001"
		second = "00000000-0000-4000-8000-000000000002"
		third  = "00000000-0000-4000-8000-000000000003"
	)
	db.Exec(`INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('tenant-a'), ('tenant-b')`,
		`INSERT INTO isp_catalog.users (user_id, username) VALUES ('`+first+`', 'fictional.user.1'),
			('`+second+`', 'fictional.user.2'), ('`+third+`', 'fictional.user.3')`,
		`INSERT INTO isp_catalog.user_roles (user_id, role_name, tenant_id) VALUES
			('`+first+`', 'viewer', 'tenant-b'), ('`+third+`', 'auditor', NULL), ('`+first+`', 'investigator', 'tenant-a'),
			('`+first+`', 'platform_admin', NULL), ('`+first+`', 'viewer', 'tenant-a')`)
	got, err := Assignments(ctx, pool, first)
	want := []roles.Assignment{{Role: "viewer", Tenant: "tenant-b"}, {Role: "investigator", Tenant: "tenant-a"},
		{Role: "platform_admin", EveryTenant: true}, {Role: "viewer", Tenant: "tenant-a"}}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("%+v, %v", got, err)
	}
	if got, err := Assignments(ctx, pool, third); err != nil || !slices.Equal(got, []roles.Assignment{{Role: "auditor", EveryTenant: true}}) {
		t.Errorf("the third: %+v, %v", got, err)
	}
	for _, id := range []string{second, "00000000-0000-4000-8000-000000000009"} {
		if got, err := Assignments(ctx, pool, id); err != nil || len(got) != 0 {
			t.Errorf("%s: %+v, %v", id, got, err)
		}
	}
	var pgErr *pgconn.PgError
	if _, err := Assignments(ctx, pool, "not-a-user-id"); !errors.As(err, &pgErr) || pgErr.Code != "22P02" ||
		strings.Contains(err.Error(), "not-a-user-id") {
		t.Errorf("a malformed id: %v", err)
	}
}
