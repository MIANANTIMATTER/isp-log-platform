package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

// unusedDB fails the test if anything reaches the database.
type unusedDB struct{ t *testing.T }

func (d unusedDB) Begin(context.Context) (pgx.Tx, error) {
	d.t.Error("the database was used")
	return nil, context.Canceled
}

func (d unusedDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.t.Error("the database was used")
	return pgconn.CommandTag{}, context.Canceled
}

func (d unusedDB) QueryRow(context.Context, string, ...any) pgx.Row {
	d.t.Error("the database was used")
	return errRow{}
}

type errRow struct{}

func (errRow) Scan(...any) error { return context.Canceled }

func offline(t *testing.T) *Handler {
	t.Helper()
	h, _ := offlineLogged(t)
	return h
}

// offlineLogged is offline, with the journal it writes.
func offlineLogged(t *testing.T) (*Handler, *bytes.Buffer) {
	t.Helper()
	store, err := sessions.New(unusedDB{t}, sessions.Default)
	if err != nil {
		t.Fatal(err)
	}
	journal := &bytes.Buffer{}
	return &Handler{db: unusedDB{t}, store: store, logger: slog.New(slog.NewJSONHandler(journal, nil)),
		throttle: newThrottle(time.Now), refused: newRefusals(time.Now)}, journal
}

// fromHere marks a request as a browser marks one from this platform's own pages.
func fromHere(r *http.Request) *http.Request {
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	r.Header.Set("Origin", "https://"+r.Host)
	return r
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Error struct{ Code, Message string } `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("not the error format: %s", rec.Body)
	}
	return body.Error.Code
}

// TestTheCookieHasItsFlags: exactly the flags ADR 0031 decision 8 names, and a clearing cookie with the same.
func TestTheCookieHasItsFlags(t *testing.T) {
	rec := httptest.NewRecorder()
	setCookie(rec, "abc")
	clearCookie(rec)
	got := rec.Result().Header.Values("Set-Cookie")
	want := []string{
		"__Host-isp_session=abc; Path=/; HttpOnly; Secure; SameSite=Strict",
		"__Host-isp_session=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Strict",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("Set-Cookie:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestOnlyOneCookieIsASession: none, or several of the name, is no session.
func TestOnlyOneCookieIsASession(t *testing.T) {
	for header, want := range map[string]string{
		"":                                      "",
		"other=1":                               "",
		CookieName + "=a":                       "a",
		"x=1; " + CookieName + "=b":             "b",
		CookieName + "=a; " + CookieName + "=b": "",
		"isp_session=a":                         "",
	} {
		r := httptest.NewRequest("GET", "/", nil)
		if header != "" {
			r.Header.Set("Cookie", header)
		}
		if got := cookieToken(r); got != want {
			t.Errorf("Cookie %q: %q, want %q", header, got, want)
		}
	}
}

// TestTheClientAddress: nginx's X-Real-IP when there is exactly one valid address, else the connection's.
func TestTheClientAddress(t *testing.T) {
	cases := []struct{ remote, real, want string }{
		{"127.0.0.1:40000", "198.51.100.7", "198.51.100.7"},
		{"127.0.0.1:40000", " 2001:db8::7 ", "2001:db8::7"},
		{"127.0.0.1:40000", "::ffff:192.0.2.9", "192.0.2.9"},
		{"127.0.0.1:40000", "", "127.0.0.1"},
		{"127.0.0.1:40000", "not an address", "127.0.0.1"},
		{"127.0.0.1:40000", "198.51.100.7, 192.0.2.1", "127.0.0.1"},
		{"127.0.0.1:40000", "fe80::1%eth0", "127.0.0.1"},
		{"[::1]:40000", "", "::1"},
		{"garbage", "", "invalid IP"},
	}
	for _, c := range cases {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = c.remote
		if c.real != "" {
			r.Header.Set("X-Real-IP", c.real)
		}
		if got := clientAddress(r).String(); got != c.want {
			t.Errorf("%s %q: %s, want %s", c.remote, c.real, got, c.want)
		}
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "127.0.0.1:1"
	r.Header.Add("X-Real-IP", "198.51.100.7")
	r.Header.Add("X-Real-IP", "192.0.2.1")
	if got := clientAddress(r); got != netip.MustParseAddr("127.0.0.1") {
		t.Errorf("two X-Real-IP headers: %s", got)
	}
	if addressText(netip.Addr{}) != "unknown" {
		t.Error("no address")
	}
}

// TestALoginIsOneForm: anything but one username and one password in a UTF-8 form is refused before the database.
func TestALoginIsOneForm(t *testing.T) {
	h := offline(t)
	cases := []struct{ name, contentType, body string }{
		{"no type", "", "username=a&password=b"},
		{"JSON", "application/json", `{"username":"a","password":"b"}`},
		{"a form sent as text", "text/plain", "username=a&password=b"},
		{"multipart", "multipart/form-data; boundary=x", "--x--"},
		{"another charset", server.FormType + "; charset=iso-8859-1", "username=a&password=b"},
		{"a malformed type", server.FormType + "; charset", "username=a&password=b"},
		{"a malformed form", server.FormType, "username=%zz&password=b"},
		{"no password", server.FormType, "username=a"},
		{"no username", server.FormType, "password=b"},
		{"two usernames", server.FormType, "username=a&username=c&password=b"},
		{"two passwords", server.FormType, "username=a&password=b&password=c"},
		{"empty", server.FormType, ""},
	}
	for _, c := range cases {
		r := fromHere(httptest.NewRequest("POST", LoginPath, strings.NewReader(c.body)))
		if c.contentType != "" {
			r.Header.Set("Content-Type", c.contentType)
		}
		rec := httptest.NewRecorder()
		h.login(rec, r)
		if rec.Code != 400 || errorCode(t, rec) != "invalid_request" {
			t.Errorf("%s: %d %s", c.name, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "password=") || rec.Header().Get("Set-Cookie") != "" {
			t.Errorf("%s: %s %v", c.name, rec.Body, rec.Header())
		}
	}
	// A charset that is UTF-8, in any case, is a form.
	if _, ok := server.ReadForm(httptest.NewRecorder(), formRequest(server.FormType+"; charset=UTF-8", "a=1")); !ok {
		t.Error("charset=UTF-8 refused")
	}
}

func formRequest(contentType, body string) *http.Request {
	r := httptest.NewRequest("POST", LoginPath, strings.NewReader(body))
	r.Header.Set("Content-Type", contentType)
	return r
}

// TestRequireWithoutASession: no cookie, a malformed one or two of them never reach the database and are answered
// 401 unauthenticated; a cookie that names no session is cleared.
func TestRequireWithoutASession(t *testing.T) {
	h := offline(t)
	served := false
	handler := h.require(true, func(http.ResponseWriter, *http.Request, sessions.Session) { served = true })
	for _, c := range []struct {
		cookie  string
		cleared bool
	}{
		{"", false},
		{CookieName + "=not-a-token", true},
		{CookieName + "=" + strings.Repeat("A", 43) + "; " + CookieName + "=x", false},
	} {
		r := httptest.NewRequest("GET", SessionPath, nil)
		if c.cookie != "" {
			r.Header.Set("Cookie", c.cookie)
		}
		rec := httptest.NewRecorder()
		handler(rec, r)
		if rec.Code != 401 || errorCode(t, rec) != "unauthenticated" {
			t.Errorf("%q: %d %s", c.cookie, rec.Code, rec.Body)
		}
		if cleared := strings.Contains(rec.Header().Get("Set-Cookie"), "Max-Age=0"); cleared != c.cleared {
			t.Errorf("%q: cookie cleared %t", c.cookie, cleared)
		}
	}
	if served {
		t.Error("served without a session")
	}
}

// TestLogoutWithoutASession: no cookie, or one that names no session: nothing to end, so no CSRF token is needed;
// the cookie cleared, 204, and no database.
func TestLogoutWithoutASession(t *testing.T) {
	h := offline(t)
	for _, cookie := range []string{"", CookieName + "=not-a-token"} {
		r := fromHere(httptest.NewRequest("POST", LogoutPath, nil))
		if cookie != "" {
			r.Header.Set("Cookie", cookie)
		}
		rec := httptest.NewRecorder()
		h.logout(rec, r)
		if rec.Code != 204 || !strings.Contains(rec.Header().Get("Set-Cookie"), "Max-Age=0") || rec.Body.Len() != 0 {
			t.Errorf("%q: %d %v %q", cookie, rec.Code, rec.Header(), rec.Body)
		}
	}
}

// TestTheRoutes: the table can be built without a handler (for the OpenAPI test), with each route's method and
// permission.
func TestTheRoutes(t *testing.T) {
	var got []string
	for _, r := range Routes(nil) {
		got = append(got, r.Method+" "+r.Path+" "+r.Permission)
	}
	want := "POST /api/v1/auth/login public, POST /api/v1/auth/logout public, GET /api/v1/auth/session session, " +
		"POST /api/v1/auth/password session"
	if strings.Join(got, ", ") != want {
		t.Errorf("routes %v", got)
	}
}

// TestAllowTakesOnlyAPermission: Allow declares its permission, and anything not in the role table, the
// permissions no role grants included, panics when the route is made.
func TestAllowTakesOnlyAPermission(t *testing.T) {
	h := offline(t)
	next := func(http.ResponseWriter, *http.Request, Caller) {}
	for _, p := range roles.Permissions() {
		if r := h.Allow(p, "GET", "/x", next); r.Permission != string(p) || r.Method != "GET" || r.Path != "/x" {
			t.Errorf("%s: %+v", p, r)
		}
	}
	for _, p := range []roles.Permission{"", PermissionPublic, PermissionSession, "Search", "search ", "audit"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%q: no panic", p)
				}
			}()
			h.Allow(p, "GET", "/x", next)
		}()
	}
}

// TestTheSeriesAreAFixedList: the logins', logouts', password changes', CSRF failures' and the throttle's series,
// whatever happened; and a journal name for every rule of a new password.
func TestTheSeriesAreAFixedList(t *testing.T) {
	h := &Handler{throttle: newThrottle(time.Now), refused: newRefusals(time.Now)}
	h.refused.add(refusalKey{action: "csrf_failed", outcome: "origin"}, "", netip.Addr{})
	h.refused.folded.Add(6)
	h.refused.lost.Add(7)
	h.logins[loginOK].Add(2)
	h.logins[loginFailedResult].Add(3)
	h.logouts.Add(1)
	h.changes[changeRejected].Add(4)
	h.csrf[csrfToken].Add(5)
	add(&h.authz.forbidden, "search")
	add(&h.authz.forbidden, "search")
	add(&h.authz.ignored, "no_tenant")
	var b strings.Builder
	h.WriteMetrics(&b)
	want := `isp_api_logins_total{result="ok"} 2
isp_api_logins_total{result="failed"} 3
isp_api_logins_total{result="throttled"} 0
isp_api_logins_total{result="full"} 0
isp_api_logins_total{result="error"} 0
isp_api_logouts_total 1
isp_api_password_changes_total{result="ok"} 0
isp_api_password_changes_total{result="wrong_password"} 0
isp_api_password_changes_total{result="rejected"} 4
isp_api_password_changes_total{result="throttled"} 0
isp_api_password_changes_total{result="error"} 0
isp_api_csrf_failures_total{reason="fetch_site"} 0
isp_api_csrf_failures_total{reason="origin"} 0
isp_api_csrf_failures_total{reason="token"} 5
isp_api_login_throttle_keys{kind="username"} 0
isp_api_login_throttle_keys{kind="address"} 0
isp_api_login_throttle_evictions_total 0
isp_api_login_locks_total 0
isp_api_forbidden_total{permission="operations.view"} 0
isp_api_forbidden_total{permission="alerts.act"} 0
isp_api_forbidden_total{permission="live.view"} 0
isp_api_forbidden_total{permission="live.quarantine"} 0
isp_api_forbidden_total{permission="search"} 2
isp_api_forbidden_total{permission="export"} 0
isp_api_forbidden_total{permission="subscriber.data"} 0
isp_api_forbidden_total{permission="subscriber.masked"} 0
isp_api_forbidden_total{permission="raw_lines"} 0
isp_api_forbidden_total{permission="devices.manage"} 0
isp_api_forbidden_total{permission="quarantine.view"} 0
isp_api_forbidden_total{permission="users.manage"} 0
isp_api_forbidden_total{permission="settings.manage"} 0
isp_api_forbidden_total{permission="server.view"} 0
isp_api_forbidden_total{permission="audit.view"} 0
isp_api_forbidden_total{permission="exports.history"} 0
isp_api_role_assignments_ignored_total{reason="unknown_role"} 0
isp_api_role_assignments_ignored_total{reason="no_tenant"} 1
isp_api_role_assignments_ignored_total{reason="malformed"} 0
isp_api_refusals_pending 1
isp_api_refusal_rows_total{result="written"} 0
isp_api_refusal_rows_total{result="failed"} 0
isp_api_refusals_folded_total 6
isp_api_refusals_lost_total 7
`
	if b.String() != want {
		t.Errorf("metrics:\n%s", b.String())
	}
	for _, err := range []error{password.ErrTooShort, password.ErrLong, password.ErrNotText, password.ErrIsUsername,
		password.ErrCommon} {
		if rules[err] == "" {
			t.Errorf("no name for %v", err)
		}
	}
}
