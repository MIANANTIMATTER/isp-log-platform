package auth

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg). Each test has a database of its own with every migration applied, and
// isp-api's own server, pool (logged in as a member of api_identity only), session store and hasher.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/argon2"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/testpg"
)

const login = "it_go_auth"

// Fictional passwords and the address nginx would pass on (RFC 5737).
const (
	goodPassword  = "fictional correct horse battery 41"
	otherPassword = "fictional wrong staple orbit 77"
	browser       = "198.51.100.7"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type env struct {
	db     *testpg.DB
	pool   *pgxpool.Pool
	store  *sessions.Store
	hasher *password.Hasher
	h      *Handler
	host   string // the server's address: the Host of every request
	url    string
	logs   *syncBuffer
	users  atomic.Int64
	mu     sync.Mutex
	// secrets must never be in a log line or in /metrics; checked when the test ends.
	secrets []string
	// tokens holds each cookie's CSRF token, from its session's answer.
	tokens map[string]string
	// clock is the throttle's, moved by later.
	clock *testClock
	// reached counts the requests Allow's test routes let through.
	reached atomic.Int64
}

// later moves the throttle's clock forward.
func (e *env) later(d time.Duration) { e.clock.add(d) }

// held is how many failures the throttle holds for a username, and for the browser's address.
func (e *env) held(username string) (user, addr int) {
	th := e.h.throttle
	th.mu.Lock()
	defer th.mu.Unlock()
	if u := th.users[th.userKey(username)]; u != nil {
		user = u.n
	}
	if a := th.addrs[addrKey(netip.MustParseAddr(browser))]; a != nil {
		addr = a.n
	}
	return user, addr
}

func (e *env) secret(s ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.secrets = append(e.secrets, s...)
}

// serve starts isp-api's server with the auth endpoints, and a route any active session may use, whatever its
// roles (require alone, for the sessions' tests).
func serve(t *testing.T, limits sessions.Limits) *env {
	t.Helper()
	db := testpg.New(t, true)
	file := db.Login(login, "api_identity")
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 8}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	store, err := sessions.New(c.Pool(), limits)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{db: db, pool: c.Pool(), store: store, hasher: password.New(4), logs: &syncBuffer{},
		tokens: map[string]string{}}
	logger := slog.New(slog.NewJSONHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if e.h, err = New(context.Background(), c.Pool(), store, e.hasher, logger); err != nil {
		t.Fatal(err)
	}
	e.clock = &testClock{t: time.Now()}
	e.h.throttle = newThrottle(e.clock.now)
	full := e.h.require(false, func(w http.ResponseWriter, _ *http.Request, s sessions.Session) {
		server.WriteJSON(w, 200, view(s))
	})
	// Allow's test routes answer the scope they were given, and the scope of full usernames.
	allowed := func(w http.ResponseWriter, _ *http.Request, c Caller) {
		e.reached.Add(1)
		server.WriteJSON(w, 200, map[string]string{"user_id": c.Session.UserID, "scope": c.Scope.String(),
			"names": c.Rights.Scope(roles.SubscriberData).String()})
	}
	loop := netip.MustParseAddrPort("127.0.0.1:0")
	srv, err := server.New(config.Settings{Listen: loop, MetricsListen: loop, MaxConnections: 32,
		MaxRequestBytes: 65536, MaxHeaderBytes: 8192, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second, ShutdownTimeout: 5 * time.Second, LogLevel: "debug"},
		logger, server.BuildInfo{}, append(Routes(e.h),
			server.Route{Method: "GET", Path: "/full", Permission: "test", Handler: full},
			e.h.Allow(roles.ViewOperations, "GET", "/ops", allowed),
			e.h.Allow(roles.ManageDevices, "POST", "/devices", allowed),
			e.h.Allow(roles.ManageUsers, "GET", "/users", allowed),
			e.h.Allow(roles.ViewAudit, "GET", "/audit", allowed)))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	api, _ := srv.Addrs()
	e.host = api.String()
	e.url = "http://" + e.host
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		var m strings.Builder
		e.hasher.WriteMetrics(&m)
		e.store.WriteMetrics(&m)
		e.h.WriteMetrics(&m)
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, s := range append(e.secrets, goodPassword, otherPassword) {
			if strings.Contains(e.logs.String(), s) || strings.Contains(m.String(), s) {
				t.Errorf("a log line or /metrics holds %q", s)
			}
		}
	})
	return e
}

// account adds an account with a password (none when pw is ""), and answers its id.
func (e *env) account(t *testing.T, username, pw string, mustChange, active bool) string {
	t.Helper()
	id := fmt.Sprintf("00000000-0000-4000-8000-%012d", e.users.Add(1))
	status := map[bool]string{true: "active", false: "disabled"}[active]
	hash := "NULL"
	if pw != "" {
		h, err := e.hasher.Hash(context.Background(), pw)
		if err != nil {
			t.Fatal(err)
		}
		hash = "'" + h + "'"
	}
	e.db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.users (user_id, username, status) VALUES ('%s', '%s', '%s')",
		id, username, status),
		fmt.Sprintf("INSERT INTO isp_auth.credentials (user_id, password_hash, must_change_password) VALUES ('%s', %s, %t)",
			id, hash, mustChange))
	return id
}

type answer struct {
	status int
	header http.Header
	body   []byte
}

func (a answer) cookie(t *testing.T) string {
	t.Helper()
	values := a.header.Values("Set-Cookie")
	if len(values) != 1 {
		t.Fatalf("Set-Cookie %q", values)
	}
	value, ok := strings.CutPrefix(values[0], CookieName+"=")
	if !ok {
		t.Fatalf("Set-Cookie %q", values[0])
	}
	value, _, _ = strings.Cut(value, ";")
	return value
}

func (a answer) code() string {
	var body struct {
		Error struct{ Code string } `json:"error"`
	}
	_ = json.Unmarshal(a.body, &body)
	return body.Error.Code
}

func (a answer) session(t *testing.T) sessionView {
	t.Helper()
	if a.status != 200 {
		t.Fatalf("status %d: %s", a.status, a.body)
	}
	var v sessionView
	dec := json.NewDecoder(bytes.NewReader(a.body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("%v: %s", err, a.body)
	}
	return v
}

// do sends a request as the platform's own pages do: from the same origin and, when it may change state, with the
// CSRF token of the cookie's session, once an answer has given one.
func (e *env) do(t *testing.T, method, path, cookie string, form url.Values) answer {
	t.Helper()
	header := e.ownPage()
	e.mu.Lock()
	text := e.tokens[cookie]
	e.mu.Unlock()
	if changesState(method) && cookie != "" && text != "" {
		header.Set(CSRFHeader, text)
	}
	return e.send(t, method, path, cookie, form, header)
}

// ownPage is what a browser sends with a request from the platform's own pages.
func (e *env) ownPage() http.Header {
	return http.Header{"Sec-Fetch-Site": {"same-origin"}, "Origin": {"https://" + e.host}}
}

// send sends a request with these headers, its cookie, its form's type and the client's address, and nothing more.
// An answer with a new session keeps its CSRF token for do.
func (e *env) send(t *testing.T, method, path, cookie string, form url.Values, header http.Header) answer {
	t.Helper()
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequest(method, e.url+path, body)
	if err != nil {
		t.Fatal(err)
	}
	if form != nil {
		req.Header.Set("Content-Type", server.FormType)
	}
	if cookie != "" {
		req.Header.Set("Cookie", CookieName+"="+cookie)
	}
	req.Header.Set("X-Real-IP", browser)
	for name, values := range header {
		req.Header[name] = values
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	a := answer{status: resp.StatusCode, header: resp.Header, body: data}
	if set := a.header.Values("Set-Cookie"); a.status == 200 && len(set) == 1 {
		value, _ := strings.CutPrefix(set[0], CookieName+"=")
		value, _, _ = strings.Cut(value, ";")
		var v struct {
			CSRFToken string `json:"csrf_token"`
		}
		if value != "" && json.Unmarshal(data, &v) == nil && v.CSRFToken != "" {
			e.secret(v.CSRFToken)
			e.mu.Lock()
			e.tokens[value] = v.CSRFToken
			e.mu.Unlock()
		}
	}
	return a
}

func (e *env) login(t *testing.T, username, secret, cookie string) answer {
	t.Helper()
	return e.do(t, "POST", LoginPath, cookie, url.Values{"username": {username}, "password": {secret}})
}

// lines are the journal's lines with this message, as their fields.
func (e *env) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	var found []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(e.logs.String()), "\n") {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatalf("not a JSON line: %s", line)
		}
		if fields["msg"] == msg {
			delete(fields, "time")
			found = append(found, fields)
		}
	}
	return found
}

func (e *env) hashes() string {
	var b strings.Builder
	e.hasher.WriteMetrics(&b)
	for _, line := range strings.Split(b.String(), "\n") {
		if n, ok := strings.CutPrefix(line, "isp_api_password_hashes_total "); ok {
			return n
		}
	}
	return ""
}

func (e *env) metrics() string {
	var b strings.Builder
	e.store.WriteMetrics(&b)
	e.h.WriteMetrics(&b)
	return b.String()
}

// TestIntegrationALoginWithAPassword: the session, its cookie and row, its answer, logout, and their journal lines.
func TestIntegrationALoginWithAPassword(t *testing.T) {
	e := serve(t, sessions.Default)
	id := e.account(t, "fictional.user.1", goodPassword, false, true)
	before := time.Now()
	a := e.login(t, "fictional.user.1", goodPassword, "")
	got := a.session(t)
	cookie := a.cookie(t)
	e.secret(cookie)
	if a.header.Get("Set-Cookie") != CookieName+"="+cookie+"; Path=/; HttpOnly; Secure; SameSite=Strict" || len(cookie) != 43 {
		t.Errorf("Set-Cookie %q", a.header.Get("Set-Cookie"))
	}
	if got.UserID != id || got.Username != "fictional.user.1" || got.State != "active" {
		t.Errorf("session %+v", got)
	}
	if d := got.IdleExpiresAt.Sub(before); d < 29*time.Minute || d > 31*time.Minute {
		t.Errorf("idle expiry in %v", d)
	}
	if d := got.AbsoluteExpiresAt.Sub(before); d < 8*time.Hour-time.Minute || d > 8*time.Hour+time.Minute {
		t.Errorf("absolute expiry in %v", d)
	}
	if got.IdleExpiresAt.Location() != time.UTC {
		t.Errorf("not UTC: %v", got.IdleExpiresAt)
	}
	var address string
	var n int
	e.db.Scan(`SELECT host(client_address), (SELECT count(*) FROM isp_auth.sessions) FROM isp_auth.sessions
		WHERE session_sha256 = sha256(convert_to($1, 'UTF8')) AND user_id = $2 AND state = 'active'`,
		[]any{cookie, id}, &address, &n)
	if address != browser || n != 1 {
		t.Errorf("row: address %s, %d sessions", address, n)
	}
	if e.db.Holds(cookie) || e.db.Holds(goodPassword) {
		t.Error("the token or the password is in the database")
	}
	if again := e.do(t, "GET", SessionPath, cookie, nil).session(t); again.UserID != id || again.State != "active" {
		t.Errorf("the session's answer %+v", again)
	}
	if full := e.do(t, "GET", "/full", cookie, nil); full.status != 200 {
		t.Errorf("an active session on a full route: %d", full.status)
	}
	out := e.do(t, "POST", LogoutPath, cookie, nil)
	if out.status != 204 || out.header.Get("Set-Cookie") != CookieName+"=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Strict" {
		t.Errorf("logout: %d %q", out.status, out.header.Get("Set-Cookie"))
	}
	after := e.do(t, "GET", SessionPath, cookie, nil)
	if after.status != 401 || after.code() != "session_expired" || !strings.Contains(after.header.Get("Set-Cookie"), "Max-Age=0") {
		t.Errorf("after logout: %d %s %v", after.status, after.body, after.header)
	}
	if again := e.do(t, "POST", LogoutPath, cookie, nil); again.status != 204 {
		t.Errorf("a second logout: %d", again.status)
	}
	logins, logouts := e.lines(t, "login"), e.lines(t, "logout")
	if len(logins) != 1 || logins[0]["user_id"] != id || logins[0]["with"] != "password" ||
		logins[0]["state"] != "active" || logins[0]["client"] != browser || len(logouts) != 1 || logouts[0]["user_id"] != id {
		t.Errorf("journal: %v %v", logins, logouts)
	}
	if strings.Contains(e.logs.String(), "fictional.user.1") {
		t.Error("a journal line names the account by its username")
	}
	for _, want := range []string{`isp_api_logins_total{result="ok"} 1`, "isp_api_logouts_total 1",
		`isp_api_sessions_ended_total{reason="logout"} 1`, "isp_api_sessions_started_total 1"} {
		if !strings.Contains(e.metrics(), want+"\n") {
			t.Errorf("/metrics has no %s", want)
		}
	}
}

// TestIntegrationEveryFailedLoginHasOneAnswer: an unknown account, a wrong password, a disabled account, an
// account without a password and the rest each get the same answer, cost the same one hash, start no session, and
// leave a journal line without what was typed.
func TestIntegrationEveryFailedLoginHasOneAnswer(t *testing.T) {
	e := serve(t, sessions.Default)
	known := e.account(t, "fictional.user.1", goodPassword, false, true)
	disabled := e.account(t, "fictional.user.2", goodPassword, false, false)
	bare := e.account(t, "fictional.user.3", "", true, true)
	tokenShaped := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	cases := []struct {
		name, username, secret, reason, userID string
		hashes                                 int
	}{
		{"an unknown account", "fictional.nobody", goodPassword, "unknown_account", "", 1},
		{"a wrong password", "fictional.user.1", otherPassword, "wrong_password", known, 1},
		{"the username in another case", "FICTIONAL.USER.1", goodPassword, "unknown_account", "", 1},
		{"a disabled account", "fictional.user.2", goodPassword, "not_active", disabled, 1},
		{"no password yet", "fictional.user.3", goodPassword, "wrong_password", bare, 1},
		{"an empty password", "fictional.user.1", "", "wrong_password", known, 1},
		{"a secret in a token's form", "fictional.user.1", tokenShaped, "wrong_password", known, 1},
		{"a token's form, no account", "fictional.nobody", tokenShaped, "unknown_account", "", 1},
		{"a password in the username field", otherPassword, goodPassword, "unknown_account", "", 1},
		{"a username no account could have", "a b'c", goodPassword, "unknown_account", "", 1},
		{"a password longer than any", "fictional.user.1", strings.Repeat("p", 600), "wrong_password", known, 0},
	}
	var first string
	for i, c := range cases {
		e.later(throttleWindow) // each case in a new window of the throttle, which has its own test
		before := e.hashes()
		a := e.login(t, c.username, c.secret, "")
		if a.status != 401 || a.code() != "login_failed" || a.header.Get("Set-Cookie") != "" {
			t.Errorf("%s: %d %s %v", c.name, a.status, a.body, a.header)
		}
		var body struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		_ = json.Unmarshal(a.body, &body)
		if i == 0 {
			first = body.Error.Message
		} else if body.Error.Message != first {
			t.Errorf("%s: answer %q, the first was %q", c.name, body.Error.Message, first)
		}
		var b, n int
		fmt.Sscan(before, &b)
		fmt.Sscan(e.hashes(), &n)
		if n-b != c.hashes {
			t.Errorf("%s: %d hashes, want %d", c.name, n-b, c.hashes)
		}
		lines := e.lines(t, "login failed")
		if len(lines) != i+1 {
			t.Fatalf("%s: %d journal lines", c.name, len(lines))
		}
		line := lines[i]
		uid, hasID := line["user_id"]
		if line["reason"] != c.reason || line["client"] != browser || (c.userID == "") == hasID || (hasID && uid != c.userID) {
			t.Errorf("%s: journal %v", c.name, line)
		}
	}
	for _, s := range []string{"fictional.nobody", "FICTIONAL", "fictional.user", tokenShaped, "a b'c"} {
		if strings.Contains(e.logs.String(), s) {
			t.Errorf("the journal holds %q", s)
		}
	}
	var sessionsMade int
	e.db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &sessionsMade)
	if sessionsMade != 0 || !strings.Contains(e.metrics(), fmt.Sprintf(`isp_api_logins_total{result="failed"} %d`, len(cases))) {
		t.Errorf("%d sessions; metrics %s", sessionsMade, e.metrics())
	}
}

// TestIntegrationAOneTimeTokenLogsInOnce: the bootstrap's token logs in once, in place of a password, to a session
// that must change its password first; an expired one and another account's do not.
func TestIntegrationAOneTimeTokenLogsInOnce(t *testing.T) {
	e := serve(t, sessions.Default)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(tok.Text)
	e.account(t, "fictional.user.1", goodPassword, false, true)
	if a := e.login(t, "fictional.user.1", tok.Text, ""); a.status != 401 || a.code() != "login_failed" {
		t.Errorf("another account's token: %d %s", a.status, a.body)
	}
	a := e.login(t, "fictional.admin", tok.Text, "")
	got := a.session(t)
	cookie := a.cookie(t)
	e.secret(cookie)
	if got.UserID != tok.UserID || got.State != "password_change" {
		t.Errorf("session %+v", got)
	}
	var ended bool
	e.db.Scan("SELECT ended_at IS NOT NULL FROM isp_auth.one_time_tokens WHERE user_id = $1", []any{tok.UserID}, &ended)
	if !ended {
		t.Error("the token was not used up")
	}
	if again := e.login(t, "fictional.admin", tok.Text, ""); again.status != 401 || again.code() != "login_failed" {
		t.Errorf("the token a second time: %d %s", again.status, again.body)
	}
	if s := e.do(t, "GET", SessionPath, cookie, nil).session(t); s.State != "password_change" {
		t.Errorf("the session's answer %+v", s)
	}
	if full := e.do(t, "GET", "/full", cookie, nil); full.status != 403 || full.code() != "password_change_required" {
		t.Errorf("a full route: %d %s", full.status, full.body)
	}
	// A recovery's token, past its 30 minutes, does not log in.
	rec, err := accounts.Recover(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(rec.Text)
	e.db.Exec(`UPDATE isp_auth.one_time_tokens SET created_at = now() - interval '31 minutes',
		expires_at = now() - interval '1 minute' WHERE purpose = 'recover'`)
	if late := e.login(t, "fictional.admin", rec.Text, ""); late.status != 401 {
		t.Errorf("an expired token: %d %s", late.status, late.body)
	}
	if line := e.lines(t, "login"); len(line) != 1 || line[0]["with"] != "one_time_token" || line[0]["state"] != "password_change" {
		t.Errorf("journal %v", line)
	}
}

// TestIntegrationLoginsAtOnceWithOneToken: eight logins with the same token at once make one session.
func TestIntegrationLoginsAtOnceWithOneToken(t *testing.T) {
	e := serve(t, sessions.Default)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(tok.Text)
	var wg sync.WaitGroup
	statuses := make([]int, 8)
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i] = e.login(t, "fictional.admin", tok.Text, "").status
		}()
	}
	wg.Wait()
	// The throttle lets at least 5 at once in (part 2.4b4b); the others wait, or fail when the token is used up.
	ok, waited := 0, 0
	for _, s := range statuses {
		switch s {
		case 200:
			ok++
		case 401:
		case 429:
			waited++
		default:
			t.Errorf("status %d", s)
		}
	}
	var n int
	e.db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &n)
	if ok != 1 || n != 1 || waited > len(statuses)-backoffAfter {
		t.Errorf("%d logins succeeded, %d waited, %d sessions: %v", ok, waited, n, statuses)
	}
}

// TestIntegrationAPasswordThatMustChangeAndAnOlderHash: a password that must be changed logs in to a
// password_change session; a hash with older parameters is replaced by a current one at the login.
func TestIntegrationAPasswordThatMustChangeAndAnOlderHash(t *testing.T) {
	e := serve(t, sessions.Default)
	e.account(t, "fictional.user.1", goodPassword, true, true)
	if s := e.login(t, "fictional.user.1", goodPassword, "").session(t); s.State != "password_change" {
		t.Errorf("must change: %+v", s)
	}
	old := e.account(t, "fictional.user.2", "", false, true)
	salt := make([]byte, 16)
	_, _ = rand.Read(salt)
	weak := fmt.Sprintf("$argon2id$v=19$m=8192,t=1,p=1$%s$%s", base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(argon2.IDKey([]byte(otherPassword), salt, 1, 8192, 1, 32)))
	e.db.Exec(fmt.Sprintf("UPDATE isp_auth.credentials SET password_hash = '%s' WHERE user_id = '%s'", weak, old))
	if s := e.login(t, "fictional.user.2", otherPassword, "").session(t); s.State != "active" {
		t.Errorf("an older hash: %+v", s)
	}
	var stored string
	e.db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = $1", []any{old}, &stored)
	if !strings.HasPrefix(stored, "$argon2id$v=19$m=65536,t=3,p=4$") {
		t.Errorf("the hash was not replaced: %.40s", stored)
	}
	if s := e.login(t, "fictional.user.2", otherPassword, "").session(t); s.State != "active" {
		t.Errorf("with the new hash: %+v", s)
	}
}

// TestIntegrationALoginNeverKeepsTheBrowsersSession (fixation): a login ends the session the browser sent and gives
// a new token; a token the browser made up never becomes a session; a failed login ends nothing.
func TestIntegrationALoginNeverKeepsTheBrowsersSession(t *testing.T) {
	e := serve(t, sessions.Default)
	e.account(t, "fictional.user.1", goodPassword, false, true)
	e.account(t, "fictional.user.2", otherPassword, false, true)
	first := e.login(t, "fictional.user.1", goodPassword, "").cookie(t)
	if failed := e.login(t, "fictional.user.1", otherPassword, first); failed.status != 401 {
		t.Fatalf("a wrong password: %d", failed.status)
	}
	if s := e.do(t, "GET", SessionPath, first, nil); s.status != 200 {
		t.Errorf("a failed login ended the browser's session: %d", s.status)
	}
	second := e.login(t, "fictional.user.2", otherPassword, first).cookie(t)
	if second == first {
		t.Fatal("the same token again")
	}
	if s := e.do(t, "GET", SessionPath, first, nil); s.status != 401 || s.code() != "session_expired" {
		t.Errorf("the browser's earlier session: %d %s", s.status, s.body)
	}
	var reason string
	e.db.Scan("SELECT end_reason FROM isp_auth.sessions WHERE session_sha256 = sha256(convert_to($1, 'UTF8'))",
		[]any{first}, &reason)
	if reason != "replaced" {
		t.Errorf("ended as %q", reason)
	}
	chosen := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	third := e.login(t, "fictional.user.1", goodPassword, chosen).cookie(t)
	if third == chosen {
		t.Fatal("the browser's own token became the session's")
	}
	if s := e.do(t, "GET", SessionPath, chosen, nil); s.status != 401 || s.code() != "unauthenticated" {
		t.Errorf("a made-up token: %d %s", s.status, s.body)
	}
	e.secret(first, second, third)
	if !strings.Contains(e.metrics(), `isp_api_sessions_ended_total{reason="replaced"} 1`+"\n") {
		t.Errorf("metrics %s", e.metrics())
	}
}

// TestIntegrationTheSessionLimits: a user's further login ends their oldest session; the platform's cap refuses a
// login with its own answer and journal line.
func TestIntegrationTheSessionLimits(t *testing.T) {
	e := serve(t, sessions.Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 2, Total: 3})
	one := e.account(t, "fictional.user.1", goodPassword, false, true)
	e.account(t, "fictional.user.2", otherPassword, false, true)
	var cookies []string
	for range 3 {
		cookies = append(cookies, e.login(t, "fictional.user.1", goodPassword, "").cookie(t))
	}
	e.secret(cookies...)
	if s := e.do(t, "GET", SessionPath, cookies[0], nil); s.status != 401 || s.code() != "session_expired" {
		t.Errorf("the oldest of three: %d %s", s.status, s.body)
	}
	if s := e.do(t, "GET", SessionPath, cookies[2], nil); s.status != 200 {
		t.Errorf("the newest: %d", s.status)
	}
	e.secret(e.login(t, "fictional.user.2", otherPassword, "").cookie(t))
	full := e.login(t, "fictional.user.2", otherPassword, "")
	if full.status != 503 || full.code() != "sessions_full" || full.header.Get("Set-Cookie") != "" {
		t.Errorf("past the cap: %d %s", full.status, full.body)
	}
	if user, addr := e.held("fictional.user.2"); user != 0 || addr != 0 {
		t.Errorf("a login refused at the cap counts as a failure: %d, %d", user, addr)
	}
	lines := e.lines(t, "login refused: the platform has as many sessions as it allows")
	if len(lines) != 1 || lines[0]["level"] != "WARN" || lines[0]["user_id"] == one {
		t.Errorf("journal %v", lines)
	}
	if !strings.Contains(e.metrics(), `isp_api_logins_total{result="full"} 1`+"\n") {
		t.Errorf("metrics %s", e.metrics())
	}
}

// TestIntegrationSessionsThatAreOver: an expired session, one whose account was disabled, and one in a state not
// yet built are refused.
func TestIntegrationSessionsThatAreOver(t *testing.T) {
	e := serve(t, sessions.Default)
	ids := []string{
		e.account(t, "fictional.user.1", goodPassword, false, true),
		e.account(t, "fictional.user.2", otherPassword, false, true),
	}
	expired := e.login(t, "fictional.user.1", goodPassword, "").cookie(t)
	e.db.Exec(fmt.Sprintf(`UPDATE isp_auth.sessions SET created_at = now() - interval '2 hours',
		last_seen_at = now() - interval '1 hour', idle_expires_at = now() - interval '1 minute'
		WHERE user_id = '%s'`, ids[0]))
	if s := e.do(t, "GET", SessionPath, expired, nil); s.status != 401 || s.code() != "session_expired" ||
		!strings.Contains(s.header.Get("Set-Cookie"), "Max-Age=0") {
		t.Errorf("expired: %d %s %v", s.status, s.body, s.header)
	}
	disabled := e.login(t, "fictional.user.2", otherPassword, "").cookie(t)
	e.db.Exec(fmt.Sprintf("UPDATE isp_catalog.users SET status = 'disabled' WHERE user_id = '%s'", ids[1]))
	if s := e.do(t, "GET", SessionPath, disabled, nil); s.status != 401 || s.code() != "session_expired" {
		t.Errorf("a disabled account: %d %s", s.status, s.body)
	}
	e.db.Exec(fmt.Sprintf("UPDATE isp_catalog.users SET status = 'active' WHERE user_id = '%s'", ids[1]))
	pending := e.login(t, "fictional.user.2", otherPassword, "").cookie(t)
	e.db.Exec(`UPDATE isp_auth.sessions SET state = 'pending_second_factor'
		WHERE session_sha256 = sha256(convert_to('` + pending + `', 'UTF8'))`)
	for _, path := range []string{SessionPath, "/full"} {
		if s := e.do(t, "GET", path, pending, nil); s.status != 401 || s.code() != "unauthenticated" {
			t.Errorf("pending_second_factor on %s: %d %s", path, s.status, s.body)
		}
	}
	e.secret(expired, disabled, pending)
}

// TestIntegrationWithoutTheAccountTables: a login that cannot read the credentials answers 503 unavailable, with a
// journal line naming the class of the failure only.
func TestIntegrationWithoutTheAccountTables(t *testing.T) {
	e := serve(t, sessions.Default)
	e.account(t, "fictional.user.1", goodPassword, false, true)
	e.db.Exec("REVOKE SELECT ON isp_auth.credentials FROM api_identity")
	a := e.login(t, "fictional.user.1", goodPassword, "")
	if a.status != 503 || a.code() != "unavailable" {
		t.Errorf("%d %s", a.status, a.body)
	}
	if user, addr := e.held("fictional.user.1"); user != 0 || addr != 0 {
		t.Errorf("a login the database could not answer counts as a failure: %d, %d", user, addr)
	}
	lines := e.lines(t, "login: the account database cannot be used")
	if len(lines) != 1 || lines[0]["reason"] != "missing_privileges" || len(lines[0]) != 4 {
		t.Errorf("journal %v", lines)
	}
	if !strings.Contains(e.metrics(), `isp_api_logins_total{result="error"} 1`+"\n") {
		t.Errorf("metrics %s", e.metrics())
	}
}

// newPassword passes the rules for a new password (internal/password).
const newPassword = "amber kettle drifts past nine owls"

func (e *env) change(t *testing.T, cookie string, form url.Values) answer {
	t.Helper()
	return e.do(t, "POST", PasswordPath, cookie, form)
}

// TestIntegrationTheForcedPasswordChange: after a one-time token, the new password alone is enough; it must pass
// the rules; then the session is a new, active one, every unused token of the account has ended, and the new
// password logs in.
func TestIntegrationTheForcedPasswordChange(t *testing.T) {
	e := serve(t, sessions.Default)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(tok.Text, newPassword)
	// Another token of the account, not yet used: it must end with the change.
	e.db.Exec(`INSERT INTO isp_auth.one_time_tokens (token_sha256, user_id, purpose, expires_at)
		VALUES (sha256('fictional other token'), '` + tok.UserID + `', 'reset', now() + interval '10 minutes')`)
	first := e.login(t, "fictional.admin", tok.Text, "").cookie(t)
	e.secret(first)
	if a := e.change(t, first, url.Values{"current_password": {"x"}}); a.status != 400 || a.code() != "invalid_request" {
		t.Errorf("no new password: %d %s", a.status, a.body)
	}
	a := e.change(t, first, url.Values{"new_password": {"too short"}})
	if a.status != 400 || a.code() != "password_rejected" || !strings.Contains(string(a.body), "at least 15 characters") ||
		strings.Contains(string(a.body), "too short") || a.header.Get("Set-Cookie") != "" {
		t.Errorf("a short password: %d %s", a.status, a.body)
	}
	if s := e.do(t, "GET", SessionPath, first, nil).session(t); s.State != "password_change" {
		t.Errorf("after a refused change: %+v", s)
	}
	changed := e.change(t, first, url.Values{"new_password": {newPassword}})
	got := changed.session(t)
	second := changed.cookie(t)
	e.secret(second)
	if second == first || got.State != "active" || got.UserID != tok.UserID {
		t.Errorf("after the change: %+v", got)
	}
	if s := e.do(t, "GET", SessionPath, first, nil); s.status != 401 || s.code() != "session_expired" {
		t.Errorf("the session that asked: %d %s", s.status, s.body)
	}
	if full := e.do(t, "GET", "/full", second, nil); full.status != 200 {
		t.Errorf("the new session on a full route: %d", full.status)
	}
	var stored string
	var must, changedAt bool
	var live int
	e.db.Scan(`SELECT password_hash, must_change_password, password_changed_at IS NOT NULL,
			(SELECT count(*) FROM isp_auth.one_time_tokens WHERE ended_at IS NULL)
		FROM isp_auth.credentials WHERE user_id = $1`, []any{tok.UserID}, &stored, &must, &changedAt, &live)
	if ok, _, err := e.hasher.Verify(context.Background(), newPassword, stored); !ok || err != nil || must || !changedAt || live != 0 {
		t.Errorf("credentials: match %t %v, must change %t, changed at %t, %d live tokens", ok, err, must, changedAt, live)
	}
	if s := e.login(t, "fictional.admin", newPassword, "").session(t); s.State != "active" {
		t.Errorf("a login with the new password: %+v", s)
	}
	lines := e.lines(t, "password changed")
	if len(lines) != 1 || lines[0]["user_id"] != tok.UserID || lines[0]["forced"] != true || lines[0]["client"] != browser {
		t.Errorf("journal %v", lines)
	}
	refused := e.lines(t, "password change refused")
	if len(refused) != 1 || refused[0]["rule"] != "too_short" || refused[0]["reason"] != "rule" {
		t.Errorf("journal %v", refused)
	}
	if strings.Contains(e.logs.String(), "too short") {
		t.Error("the refused password is in the journal")
	}
}

// TestIntegrationAChosenPasswordChange: an active session needs the current password; a wrong one changes
// nothing; afterwards every session of the account has ended, another account's has not, and only the new password
// logs in.
func TestIntegrationAChosenPasswordChange(t *testing.T) {
	e := serve(t, sessions.Default)
	id := e.account(t, "fictional.user.1", goodPassword, false, true)
	e.account(t, "fictional.user.2", otherPassword, false, true)
	e.secret(newPassword)
	mine := []string{e.login(t, "fictional.user.1", goodPassword, "").cookie(t), e.login(t, "fictional.user.1", goodPassword, "").cookie(t)}
	theirs := e.login(t, "fictional.user.2", otherPassword, "").cookie(t)
	e.secret(append(mine, theirs)...)
	if a := e.change(t, mine[0], url.Values{"new_password": {newPassword}}); a.status != 400 || a.code() != "invalid_request" {
		t.Errorf("no current password: %d %s", a.status, a.body)
	}
	before := e.hashes()
	wrong := e.change(t, mine[0], url.Values{"current_password": {otherPassword}, "new_password": {newPassword}})
	if wrong.status != 403 || wrong.code() != "wrong_password" || wrong.header.Get("Set-Cookie") != "" {
		t.Errorf("a wrong current password: %d %s", wrong.status, wrong.body)
	}
	var b, n int
	fmt.Sscan(before, &b)
	fmt.Sscan(e.hashes(), &n)
	if n-b != 1 {
		t.Errorf("a wrong current password cost %d hashes", n-b)
	}
	for _, c := range []struct{ name, password, want string }{
		{"the username in it", "my fictional.user.1 is long enough", "must not contain the username"},
		{"too common", "password1234567890", "too common"},
	} {
		a := e.change(t, mine[0], url.Values{"current_password": {goodPassword}, "new_password": {c.password}})
		if a.status != 400 || a.code() != "password_rejected" || !strings.Contains(string(a.body), c.want) {
			t.Errorf("%s: %d %s", c.name, a.status, a.body)
		}
	}
	for _, c := range mine {
		if s := e.do(t, "GET", SessionPath, c, nil); s.status != 200 {
			t.Errorf("a refused change ended a session: %d", s.status)
		}
	}
	changed := e.change(t, mine[0], url.Values{"current_password": {goodPassword}, "new_password": {newPassword}})
	fresh := changed.cookie(t)
	e.secret(fresh)
	if s := changed.session(t); s.State != "active" || s.UserID != id {
		t.Errorf("after the change: %+v", s)
	}
	for i, c := range mine {
		if s := e.do(t, "GET", SessionPath, c, nil); s.status != 401 || s.code() != "session_expired" {
			t.Errorf("the account's session %d: %d %s", i, s.status, s.body)
		}
	}
	if s := e.do(t, "GET", SessionPath, theirs, nil); s.status != 200 {
		t.Errorf("another account's session: %d", s.status)
	}
	if s := e.do(t, "GET", SessionPath, fresh, nil); s.status != 200 {
		t.Errorf("the new session: %d", s.status)
	}
	if a := e.login(t, "fictional.user.1", goodPassword, ""); a.status != 401 {
		t.Errorf("the old password: %d", a.status)
	}
	if s := e.login(t, "fictional.user.1", newPassword, "").session(t); s.State != "active" {
		t.Errorf("the new password: %+v", s)
	}
	var ended int
	e.db.Scan("SELECT count(*) FROM isp_auth.sessions WHERE end_reason = 'password_changed'", nil, &ended)
	if ended != 2 {
		t.Errorf("%d sessions ended as password_changed", ended)
	}
	for _, want := range []string{`isp_api_password_changes_total{result="ok"} 1`,
		`isp_api_password_changes_total{result="wrong_password"} 1`, `isp_api_password_changes_total{result="rejected"} 2`,
		`isp_api_sessions_ended_total{reason="password_changed"} 2`} {
		if !strings.Contains(e.metrics(), want+"\n") {
			t.Errorf("/metrics has no %s", want)
		}
	}
	lines := e.lines(t, "password changed")
	if len(lines) != 1 || lines[0]["forced"] != false {
		t.Errorf("journal %v", lines)
	}
	if refused := e.lines(t, "password change refused"); len(refused) != 3 || refused[0]["reason"] != "wrong_current_password" ||
		refused[1]["rule"] != "contains_username" || refused[2]["rule"] != "too_common" {
		t.Errorf("journal %v", refused)
	}
	for _, s := range []string{"fictional.user.1 is long", "password1234567890"} {
		if strings.Contains(e.logs.String(), s) {
			t.Errorf("the journal holds %q", s)
		}
	}
}

// TestIntegrationCSRF (decision 9): a request that may change state must come from this platform's own pages, by
// Sec-Fetch-Site and Origin, a login too; with a session it must also send the session's CSRF token, in
// X-CSRF-Token or a csrf_token form field. A refusal is 403 csrf_failed and changes nothing; each is a journal line
// and a metric. A safe method is not checked.
func TestIntegrationCSRF(t *testing.T) {
	e := serve(t, sessions.Default)
	id := e.account(t, "fictional.user.1", goodPassword, false, true)
	creds := url.Values{"username": {"fictional.user.1"}, "password": {goodPassword}}
	elsewhere := http.Header{"Sec-Fetch-Site": {"cross-site"}, "Origin": {"https://elsewhere.example"}}
	refused := func(name string, a answer) {
		t.Helper()
		if a.status != 403 || a.code() != "csrf_failed" || len(a.header.Values("Set-Cookie")) != 0 {
			t.Errorf("%s: %d %v %s", name, a.status, a.header, a.body)
		}
	}
	with := func(base http.Header, tokens ...string) http.Header {
		h := base.Clone()
		for _, v := range tokens {
			h.Add(CSRFHeader, v)
		}
		return h
	}

	// A login from elsewhere, or without the browser's headers, is refused before the account is read: no hash, no
	// session, no login line.
	hashes := e.hashes()
	for _, c := range []struct {
		name   string
		header http.Header
	}{
		{"from another site", elsewhere},
		{"without the browser's headers", http.Header{}},
		{"from the same site", http.Header{"Sec-Fetch-Site": {"same-site"}, "Origin": {"https://" + e.host}}},
		{"from another origin", http.Header{"Sec-Fetch-Site": {"same-origin"}, "Origin": {"https://elsewhere.example"}}},
		{"over plain HTTP", http.Header{"Sec-Fetch-Site": {"same-origin"}, "Origin": {"http://" + e.host}}},
		{"without Origin", http.Header{"Sec-Fetch-Site": {"same-origin"}}},
	} {
		refused("a login "+c.name, e.send(t, "POST", LoginPath, "", creds, c.header))
	}
	var rows int
	e.db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &rows)
	if e.hashes() != hashes || rows != 0 || len(e.lines(t, "login")) != 0 || len(e.lines(t, "login failed")) != 0 {
		t.Errorf("a refused login went on: hashes %s then %s, %d sessions", hashes, e.hashes(), rows)
	}

	// Each answer masks the session's token anew, and every one is the session's.
	in := e.login(t, "fictional.user.1", goodPassword, "")
	cookie := in.cookie(t)
	first := in.session(t).CSRFToken
	again := e.do(t, "GET", SessionPath, cookie, nil).session(t).CSRFToken
	e.secret(again)
	if len(first) != csrfLength || len(again) != csrfLength || first == again {
		t.Errorf("tokens %q and %q", first, again)
	}
	other := e.login(t, "fictional.user.1", goodPassword, "").session(t).CSRFToken
	if a := e.send(t, "GET", "/full", cookie, nil, elsewhere); a.status != 200 {
		t.Errorf("a GET from elsewhere is checked: %d %s", a.status, a.body)
	}

	// A password change without the session's own token changes nothing, and the session goes on.
	var hash, after string
	e.db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = $1", []any{id}, &hash)
	change := url.Values{"current_password": {goodPassword}, "new_password": {newPassword}}
	altered := []byte(again)
	altered[10] = map[bool]byte{true: 'B', false: 'A'}[altered[10] == 'A']
	for _, c := range []struct {
		name   string
		header http.Header
	}{
		{"from another site, with the token", with(elsewhere, again)},
		{"without a token", e.ownPage()},
		{"with another session's token", with(e.ownPage(), other)},
		{"with the token altered", with(e.ownPage(), string(altered))},
		{"with the token twice", with(e.ownPage(), again, again)},
		{"with an empty token", with(e.ownPage(), "")},
	} {
		refused("a password change "+c.name, e.send(t, "POST", PasswordPath, cookie, change, c.header))
	}
	e.db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = $1", []any{id}, &after)
	if after != hash {
		t.Error("a refused change changed the password")
	}
	if a := e.do(t, "GET", SessionPath, cookie, nil); a.status != 200 {
		t.Errorf("the session after the refusals: %d %s", a.status, a.body)
	}

	// The token in a form field, as a plain HTML form sends it.
	field := url.Values{"current_password": {goodPassword}, "new_password": {newPassword}, "csrf_token": {first}}
	changed := e.send(t, "POST", PasswordPath, cookie, field, e.ownPage())
	fresh := changed.cookie(t)
	token := changed.session(t).CSRFToken

	// The new session has a new secret, so the old session's token does not fit it; a live session's logout needs
	// its token, from this platform's own pages.
	refused("a logout with the old session's token", e.send(t, "POST", LogoutPath, fresh, nil, with(e.ownPage(), first)))
	refused("a logout without a token", e.send(t, "POST", LogoutPath, fresh, nil, e.ownPage()))
	refused("a logout from another site", e.send(t, "POST", LogoutPath, fresh, nil, with(elsewhere, token)))
	if a := e.do(t, "GET", SessionPath, fresh, nil); a.status != 200 {
		t.Errorf("the session after the refused logouts: %d %s", a.status, a.body)
	}
	if out := e.send(t, "POST", LogoutPath, fresh, nil, with(e.ownPage(), token)); out.status != 204 ||
		!strings.Contains(out.header.Get("Set-Cookie"), "Max-Age=0") {
		t.Errorf("a logout with the token: %d %v", out.status, out.header)
	}
	// Once the session has ended there is nothing to protect: a logout without a token only clears the cookie. It
	// must still come from this platform's own pages.
	if out := e.send(t, "POST", LogoutPath, fresh, nil, e.ownPage()); out.status != 204 ||
		!strings.Contains(out.header.Get("Set-Cookie"), "Max-Age=0") {
		t.Errorf("a logout of an ended session: %d %v", out.status, out.header)
	}
	refused("a logout of an ended session from another site", e.send(t, "POST", LogoutPath, fresh, nil, elsewhere))

	// Each refusal is a journal line, naming the account when it had a session, and a metric.
	lines := e.lines(t, "csrf check failed")
	count := map[string]int{}
	for _, line := range lines {
		reason, _ := line["reason"].(string)
		count[reason]++
		user, named := line["user_id"]
		if line["level"] != "WARN" || line["client"] != browser || line["request_id"] == "" ||
			named != (reason == "token") || (named && user != id) {
			t.Errorf("journal line %v", line)
		}
	}
	if len(lines) != 16 || count["fetch_site"] != 6 || count["origin"] != 3 || count["token"] != 7 {
		t.Errorf("%d journal lines: %v", len(lines), count)
	}
	m := e.metrics()
	for _, want := range []string{`isp_api_csrf_failures_total{reason="fetch_site"} 6`,
		`isp_api_csrf_failures_total{reason="origin"} 3`, `isp_api_csrf_failures_total{reason="token"} 7`,
		`isp_api_logins_total{result="ok"} 2`, `isp_api_logins_total{result="failed"} 0`,
		`isp_api_password_changes_total{result="ok"} 1`, `isp_api_password_changes_total{result="wrong_password"} 0`,
		`isp_api_logouts_total 1`} {
		if !strings.Contains(m, want+"\n") {
			t.Errorf("/metrics has no %s", want)
		}
	}
}

// loginFrom logs in as login does, from another client address.
func (e *env) loginFrom(t *testing.T, client, username, secret string) answer {
	t.Helper()
	header := e.ownPage()
	header.Set("X-Real-IP", client)
	return e.send(t, "POST", LoginPath, "", url.Values{"username": {username}, "password": {secret}}, header)
}

// count is a number from /metrics or e.hashes, as an int.
func count(t *testing.T, s string) int {
	t.Helper()
	var n int
	if _, err := fmt.Sscan(s, &n); err != nil {
		t.Fatalf("not a number: %q", s)
	}
	return n
}

// TestIntegrationTheThrottle (decision 5): after 5 failures a username waits 1, 2, 4, 8 and 16 s, and its 10th
// failure locks it for 15 minutes, from any address, each refusal answered at once with 429 too_many_attempts and
// Retry-After, without a hash; a one-time token still logs in while its username is locked, and clears it, not the
// address; an unknown username is counted the same way.
func TestIntegrationTheThrottle(t *testing.T) {
	e := serve(t, sessions.Default)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(tok.Text)
	failed := func(name string, a answer) {
		t.Helper()
		if a.status != 401 || a.code() != "login_failed" {
			t.Errorf("%s: %d %s", name, a.status, a.body)
		}
	}
	waited := func(name string, a answer, retry string) {
		t.Helper()
		if a.status != 429 || a.code() != "too_many_attempts" || a.header.Get("Retry-After") != retry ||
			len(a.header.Values("Set-Cookie")) != 0 {
			t.Errorf("%s: %d Retry-After %q %s", name, a.status, a.header.Get("Retry-After"), a.body)
		}
	}
	for i := range 5 {
		failed(fmt.Sprintf("failure %d", i+1), e.login(t, "fictional.admin", otherPassword, ""))
	}
	hashes := count(t, e.hashes())
	waited("after 5 failures", e.login(t, "fictional.admin", otherPassword, ""), "1")
	for i, seconds := range []time.Duration{1, 2, 4, 8, 16} {
		e.later(seconds*time.Second - time.Millisecond)
		waited(fmt.Sprintf("a moment before the wait after failure %d ends", 5+i),
			e.login(t, "fictional.admin", otherPassword, ""), "1")
		e.later(time.Millisecond)
		failed(fmt.Sprintf("failure %d", 6+i), e.login(t, "fictional.admin", otherPassword, ""))
	}
	waited("locked", e.login(t, "fictional.admin", otherPassword, ""), "900")
	waited("locked, from another address", e.loginFrom(t, "198.51.100.8", "fictional.admin", otherPassword), "900")
	if n := count(t, e.hashes()); n != hashes+5 {
		t.Errorf("%d hashes after the 5th failure, want 5", n-hashes)
	}
	lines := e.lines(t, "login locked")
	if len(lines) != 1 || lines[0]["user_id"] != tok.UserID || lines[0]["client"] != browser ||
		lines[0]["minutes"] != float64(15) || lines[0]["level"] != "WARN" {
		t.Errorf("journal %v", lines)
	}

	// The token logs in while its username is locked, with no hash; that clears the username, not the address,
	// which still waits 32 s after its 10th failure.
	hashes = count(t, e.hashes())
	in := e.loginFrom(t, "198.51.100.8", "fictional.admin", tok.Text)
	if v := in.session(t); v.State != "password_change" || count(t, e.hashes()) != hashes {
		t.Errorf("the token's login: %v, %s hashes", v, e.hashes())
	}
	failed("after the token's login", e.loginFrom(t, "198.51.100.8", "fictional.admin", otherPassword))
	waited("the first address", e.login(t, "fictional.nobody", otherPassword, ""), "32")

	// An unknown username: the same answers.
	e.later(lockFor)
	for i := range 5 {
		failed(fmt.Sprintf("an unknown username, failure %d", i+1),
			e.loginFrom(t, fmt.Sprintf("198.51.100.%d", 10+i), "fictional.nobody", otherPassword))
	}
	waited("an unknown username", e.loginFrom(t, "198.51.100.20", "fictional.nobody", otherPassword), "1")

	if n := len(e.lines(t, "login failed")); n != 16 {
		t.Errorf("%d login failed lines, want 16", n)
	}
	m := e.metrics()
	for _, want := range []string{`isp_api_logins_total{result="ok"} 1`, `isp_api_logins_total{result="failed"} 16`,
		`isp_api_logins_total{result="throttled"} 10`, "isp_api_login_locks_total 1",
		"isp_api_login_throttle_evictions_total 0"} {
		if !strings.Contains(m, want+"\n") {
			t.Errorf("/metrics has no %s", want)
		}
	}
	for _, s := range []string{"fictional.nobody", "fictional.admin"} {
		if strings.Contains(e.logs.String(), s) {
			t.Errorf("the journal holds %q", s)
		}
	}
}

// TestIntegrationAChosenChangeIsThrottled: a session's wrong current passwords count for its username, so a stolen
// session cannot guess the password faster than a login; the username's logins wait with it.
func TestIntegrationAChosenChangeIsThrottled(t *testing.T) {
	e := serve(t, sessions.Default)
	id := e.account(t, "fictional.user.1", goodPassword, false, true)
	cookie := e.login(t, "fictional.user.1", goodPassword, "").cookie(t)
	var hash, after string
	e.db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = $1", []any{id}, &hash)
	wrong := url.Values{"current_password": {otherPassword}, "new_password": {newPassword}}
	for i := range 5 {
		if a := e.change(t, cookie, wrong); a.status != 403 || a.code() != "wrong_password" {
			t.Errorf("wrong current password %d: %d %s", i+1, a.status, a.body)
		}
	}
	right := url.Values{"current_password": {goodPassword}, "new_password": {newPassword}}
	for name, a := range map[string]answer{"the change": e.change(t, cookie, right),
		"a login": e.login(t, "fictional.user.1", goodPassword, "")} {
		if a.status != 429 || a.code() != "too_many_attempts" || a.header.Get("Retry-After") != "1" {
			t.Errorf("%s after 5 wrong current passwords: %d %s", name, a.status, a.body)
		}
	}
	e.db.Scan("SELECT password_hash FROM isp_auth.credentials WHERE user_id = $1", []any{id}, &after)
	if after != hash {
		t.Error("a refused change changed the password")
	}
	e.later(time.Second)
	if a := e.change(t, cookie, right); a.status != 200 {
		t.Errorf("the change after the wait: %d %s", a.status, a.body)
	}
	m := e.metrics()
	for _, want := range []string{`isp_api_password_changes_total{result="wrong_password"} 5`,
		`isp_api_password_changes_total{result="throttled"} 1`, `isp_api_password_changes_total{result="ok"} 1`,
		`isp_api_logins_total{result="throttled"} 1`} {
		if !strings.Contains(m, want+"\n") {
			t.Errorf("/metrics has no %s", want)
		}
	}
}

// assign gives an account a role for a tenant, or for every tenant when tenant is "", as the superuser: api_identity
// cannot.
func (e *env) assign(t *testing.T, userID, role, tenant string) {
	t.Helper()
	value := "NULL"
	if tenant != "" {
		value = "'" + tenant + "'"
	}
	e.db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.user_roles (user_id, role_name, tenant_id) VALUES ('%s', '%s', %s)",
		userID, role, value))
}

// sessionOf starts a session of the account in this state without a login (no hash), and keeps its CSRF token
// from its answer for do.
func (e *env) sessionOf(t *testing.T, userID string, state sessions.State) string {
	t.Helper()
	s, err := e.store.Start(context.Background(), userID, state, netip.MustParseAddr(browser), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	v := e.do(t, "GET", SessionPath, s.Token, nil).session(t)
	e.secret(s.Token, v.CSRFToken)
	e.mu.Lock()
	e.tokens[s.Token] = v.CSRFToken
	e.mu.Unlock()
	return s.Token
}

// TestIntegrationAllow (part 2.4c2): each account gets the tenants its assignments grant the route's permission
// for, a platform-wide permission only from an assignment for every tenant, and 403 forbidden otherwise, the handler
// never reached; an assignment that grants nothing is logged with its reason; a session, its state and the CSRF
// checks come first; a change of roles counts at the next request; assignments that cannot be read give 503.
func TestIntegrationAllow(t *testing.T) {
	e := serve(t, sessions.Default)
	e.db.Exec(`INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('tenant-a'), ('tenant-b')`,
		`INSERT INTO isp_catalog.roles (role_name, description) VALUES ('noc', 'fictional: not in the role table')`)
	ids := map[string]string{}
	for _, name := range []string{"viewer", "investigator", "device", "platform", "local", "auditor", "none", "wrong"} {
		ids[name] = e.account(t, "fictional."+name, "", true, true)
	}
	e.assign(t, ids["viewer"], "viewer", "tenant-b")
	e.assign(t, ids["viewer"], "viewer", "tenant-a")
	e.assign(t, ids["investigator"], "investigator", "tenant-a")
	e.assign(t, ids["device"], "device_admin", "tenant-b")
	e.assign(t, ids["platform"], "platform_admin", "")
	e.assign(t, ids["local"], "platform_admin", "tenant-a")
	e.assign(t, ids["auditor"], "auditor", "")
	e.assign(t, ids["wrong"], "viewer", "")
	e.assign(t, ids["wrong"], "noc", "tenant-a")
	cookies := map[string]string{}
	for name, id := range ids {
		cookies[name] = e.sessionOf(t, id, sessions.Active)
	}
	// Each answer: the scope given to the handler, or "-" for 403 forbidden.
	for _, c := range []struct{ name, ops, devices, users, audit, names string }{
		{"viewer", "tenant-a,tenant-b", "-", "-", "-", "none"},
		{"investigator", "tenant-a", "-", "-", "-", "tenant-a"},
		{"device", "tenant-b", "tenant-b", "-", "-", "none"},
		{"platform", "every", "every", "every", "-", "none"},
		{"local", "tenant-a", "tenant-a", "-", "-", "none"},
		{"auditor", "every", "-", "-", "every", "none"},
		{"none", "-", "-", "-", "-", ""},
		{"wrong", "-", "-", "-", "-", ""},
	} {
		for _, route := range []struct{ method, path, want string }{
			{"GET", "/ops", c.ops}, {"POST", "/devices", c.devices}, {"GET", "/users", c.users}, {"GET", "/audit", c.audit},
		} {
			before := e.reached.Load()
			a := e.do(t, route.method, route.path, cookies[c.name], url.Values{})
			if route.want == "-" {
				if a.status != 403 || a.code() != "forbidden" || e.reached.Load() != before ||
					!strings.Contains(string(a.body), `"message":"your role does not allow this"`) {
					t.Errorf("%s, %s %s: %d %s", c.name, route.method, route.path, a.status, a.body)
				}
				continue
			}
			var got map[string]string
			if err := json.Unmarshal(a.body, &got); a.status != 200 || err != nil || got["scope"] != route.want ||
				got["names"] != c.names || got["user_id"] != ids[c.name] {
				t.Errorf("%s, %s %s: %d %s, want scope %s", c.name, route.method, route.path, a.status, a.body, route.want)
			}
		}
	}
	if m := e.metrics(); count(t, metric(m, `isp_api_forbidden_total{permission="operations.view"}`)) != 2 ||
		count(t, metric(m, `isp_api_forbidden_total{permission="devices.manage"}`)) != 5 ||
		count(t, metric(m, `isp_api_forbidden_total{permission="users.manage"}`)) != 7 ||
		count(t, metric(m, `isp_api_forbidden_total{permission="audit.view"}`)) != 7 ||
		count(t, metric(m, `isp_api_role_assignments_ignored_total{reason="no_tenant"}`)) != 4 ||
		count(t, metric(m, `isp_api_role_assignments_ignored_total{reason="unknown_role"}`)) != 4 {
		t.Errorf("metrics:\n%s", m)
	}
	forbidden := e.lines(t, "request forbidden")
	if len(forbidden) != 21 || forbidden[0]["level"] != "WARN" || forbidden[0]["permission"] != "devices.manage" ||
		forbidden[0]["user_id"] != ids["viewer"] || forbidden[0]["request_id"] == "" || len(forbidden[0]) != 5 {
		t.Errorf("%d lines, the first %v", len(forbidden), forbidden[0])
	}
	ignored := e.lines(t, "role assignment ignored")
	if len(ignored) != 8 || ignored[0]["level"] != "WARN" || ignored[0]["user_id"] != ids["wrong"] ||
		ignored[0]["role"] != "viewer" || ignored[0]["reason"] != "no_tenant" || ignored[1]["role"] != "noc" ||
		ignored[1]["reason"] != "unknown_role" || ignored[0]["request_id"] == "" || len(ignored[0]) != 6 {
		t.Errorf("%d lines: %v", len(ignored), ignored)
	}

	// The session and the CSRF checks come first: no assignment is read, and nothing is counted as forbidden.
	before := authzSeries(e.metrics())
	elsewhere := http.Header{"Sec-Fetch-Site": {"cross-site"}, "Origin": {"https://elsewhere.example"}}
	changing := e.sessionOf(t, ids["viewer"], sessions.PasswordChange)
	for _, c := range []struct {
		name, method, path, cookie string
		header                     http.Header
		status                     int
		code                       string
	}{
		{"no session", "GET", "/ops", "", e.ownPage(), 401, "unauthenticated"},
		{"a password to change", "GET", "/ops", changing, e.ownPage(), 403, "password_change_required"},
		{"from elsewhere", "POST", "/devices", cookies["none"], elsewhere, 403, "csrf_failed"},
		{"without the token", "POST", "/devices", cookies["none"], e.ownPage(), 403, "csrf_failed"},
	} {
		if a := e.send(t, c.method, c.path, c.cookie, url.Values{}, c.header); a.status != c.status || a.code() != c.code {
			t.Errorf("%s: %d %s", c.name, a.status, a.body)
		}
	}
	if after := authzSeries(e.metrics()); after != before {
		t.Errorf("counted:\n%s", after)
	}

	// A change of roles counts at the next request of the same session.
	e.assign(t, ids["none"], "viewer", "tenant-b")
	if a := e.do(t, "GET", "/ops", cookies["none"], nil); a.status != 200 ||
		!strings.Contains(string(a.body), `"scope":"tenant-b"`) {
		t.Errorf("after a role was given: %d %s", a.status, a.body)
	}
	e.db.Exec("DELETE FROM isp_catalog.user_roles WHERE user_id = '" + ids["none"] + "'")
	if a := e.do(t, "GET", "/ops", cookies["none"], nil); a.status != 403 || a.code() != "forbidden" {
		t.Errorf("after the role was taken: %d %s", a.status, a.body)
	}

	// Assignments that cannot be read: 503, a journal line with the failure's class only, and nothing let through.
	e.db.Exec("REVOKE SELECT ON isp_catalog.user_roles FROM api_identity")
	reached := e.reached.Load()
	if a := e.do(t, "GET", "/ops", cookies["platform"], nil); a.status != 503 || a.code() != "unavailable" ||
		e.reached.Load() != reached {
		t.Errorf("without user_roles: %d %s", a.status, a.body)
	}
	if l := e.lines(t, "authorization: the account database cannot be used"); len(l) != 1 || l[0]["level"] != "ERROR" ||
		l[0]["reason"] != "missing_privileges" || len(l[0]) != 4 {
		t.Errorf("lines %v", l)
	}
}

// metric is the value of one series in /metrics' text, or "" when there is none.
func metric(text, series string) string {
	for _, line := range strings.Split(text, "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			return v
		}
	}
	return ""
}

// authzSeries are Allow's series in /metrics' text.
func authzSeries(text string) string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "isp_api_forbidden_total") ||
			strings.HasPrefix(line, "isp_api_role_assignments_ignored_total") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}
