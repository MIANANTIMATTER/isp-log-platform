package main

// The authorization matrix (ADR 0031 decision 10, the prompt's 2.4c; part 2.4c2): every endpoint isp-api serves,
// against every kind of caller.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auditlog"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/testpg"
)

// callers are the matrix's columns: who sends the request. changing is a session that must change its password
// first (of a platform_admin, so its role is not why it is refused); no_role an active session of an account
// without a role assignment; each role an account with that role alone, for one tenant (viewer, investigator,
// device_admin) or for every tenant (platform_admin, auditor).
var callers = []string{"anonymous", "changing", "no_role", "viewer", "investigator", "device_admin", "platform_admin",
	"auditor"}

// row is one endpoint of the matrix: "METHOD path", the permission it declares, and whether each caller may use
// it, Y or -, in the order of callers.
type row struct{ endpoint, permission, allowed string }

// matrix is every endpoint isp-api serves. An endpoint without a row fails TestEveryEndpointHasAMatrixRow, and a
// cell the server does not keep to fails TestIntegrationTheAuthorizationMatrix.
//
//	anonymous changing no_role viewer investigator device_admin platform_admin auditor
var matrix = []row{
	{"POST /api/v1/auth/login", "public", "Y Y Y Y Y Y Y Y"},
	{"POST /api/v1/auth/logout", "public", "Y Y Y Y Y Y Y Y"},
	{"GET /api/v1/auth/session", "session", "- Y Y Y Y Y Y Y"},
	{"POST /api/v1/auth/password", "session", "- Y Y Y Y Y Y Y"},
	{"POST /api/v1/audit/events", "audit.view", "- - - - - - - Y"},
	{"POST /api/v1/audit/verify", "audit.view", "- - - - - - - Y"},
}

// gaps are what keeps rows from being exactly the routes: a route without a row, a row without a route or with a
// permission other than its route's, two rows for one endpoint, and a malformed row.
func gaps(routes []server.Route, rows []row) []string {
	declared := map[string]string{}
	for _, r := range routes {
		declared[r.Method+" "+r.Path] = r.Permission
	}
	var found []string
	seen := map[string]bool{}
	for _, x := range rows {
		cells := strings.Fields(x.allowed)
		if len(cells) != len(callers) || strings.Trim(strings.Join(cells, ""), "Y-") != "" {
			found = append(found, "a malformed row: "+x.endpoint)
		}
		if seen[x.endpoint] {
			found = append(found, "two rows: "+x.endpoint)
		}
		seen[x.endpoint] = true
		switch p, served := declared[x.endpoint]; {
		case !served:
			found = append(found, "a row without an endpoint: "+x.endpoint)
		case p != x.permission:
			found = append(found, fmt.Sprintf("%s declares %q, its row %q", x.endpoint, p, x.permission))
		}
	}
	for _, r := range routes {
		if !seen[r.Method+" "+r.Path] {
			found = append(found, "an endpoint without a row: "+r.Method+" "+r.Path)
		}
	}
	return found
}

// TestEveryEndpointHasAMatrixRow: the matrix has a row for every route main serves, with its permission, and none
// for anything else; and gaps finds each thing it is for.
func TestEveryEndpointHasAMatrixRow(t *testing.T) {
	if found := gaps(apiRoutes(nil, nil), matrix); len(found) != 0 {
		t.Errorf("the matrix is not the routes:\n%s", strings.Join(found, "\n"))
	}
	ok := func(http.ResponseWriter, *http.Request) {}
	routes := append(apiRoutes(nil, nil), server.Route{Method: "GET", Path: "/api/v1/new", Permission: "search", Handler: ok})
	rows := append(slices.Clone(matrix[1:]),
		row{"POST /api/v1/auth/login", "session", "Y Y Y Y Y Y Y Y"},
		row{"GET /api/v1/gone", "search", "- - - - Y - - -"},
		row{"GET /api/v1/auth/session", "session", "- Y Y Y Y Y Y"},
		row{"POST /api/v1/auth/password", "session", "- Y Y y Y Y Y Y"})
	want := []string{
		`POST /api/v1/auth/login declares "public", its row "session"`,
		"a row without an endpoint: GET /api/v1/gone",
		"a malformed row: GET /api/v1/auth/session",
		"two rows: GET /api/v1/auth/session",
		"a malformed row: POST /api/v1/auth/password",
		"two rows: POST /api/v1/auth/password",
		"an endpoint without a row: GET /api/v1/new",
	}
	if found := gaps(routes, rows); !slices.Equal(found, want) {
		t.Errorf("gaps found:\n%s", strings.Join(found, "\n"))
	}
}

// matrixEnv is isp-api's server as main builds it, on a database of its own, with an account for each caller.
type matrixEnv struct {
	store *sessions.Store
	host  string
	users map[string]string // caller to user id
}

// the matrix's fictional tenant and client address (RFC 5737).
const (
	matrixTenant = "matrix-a"
	matrixClient = "198.51.100.30"
)

func newMatrixEnv(t *testing.T, extra func(*auth.Handler) []server.Route) *matrixEnv {
	t.Helper()
	db := testpg.New(t, true)
	file := db.Login("it_go_cmd_matrix", "api_reader", "api_identity", "audit_reader")
	logger := slog.New(slog.DiscardHandler)
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: "it_go_cmd_matrix",
		PasswordFile: file, MaxConnections: 8}, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	store, err := sessions.New(c.Pool(), sessions.Default)
	if err != nil {
		t.Fatal(err)
	}
	h, err := auth.New(context.Background(), c.Pool(), store, password.New(2), logger)
	if err != nil {
		t.Fatal(err)
	}
	auditor := auditlog.New(c.Pool(), logger, func() (auditlog.SystemLog, error) { return &fakeJournal{}, nil },
		func() []audit.Head { return nil })
	loop := netip.MustParseAddrPort("127.0.0.1:0")
	srv, err := server.New(config.Settings{Listen: loop, MetricsListen: loop, MaxConnections: 32,
		MaxRequestBytes: 65536, MaxHeaderBytes: 8192, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second, ShutdownTimeout: 5 * time.Second, LogLevel: "info"},
		logger, build(), append(apiRoutes(h, auditor), extra(h)...))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	api, _ := srv.Addrs()
	m := &matrixEnv{store: store, host: api.String(), users: map[string]string{}}
	db.Exec(`INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('` + matrixTenant + `')`)
	for i, caller := range callers[1:] {
		id := fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1)
		m.users[caller] = id
		db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.users (user_id, username) VALUES ('%s', 'fictional.%s')", id, caller))
		switch caller {
		case "changing", "platform_admin", "auditor":
			role := map[string]string{"changing": "platform_admin"}[caller]
			if role == "" {
				role = caller
			}
			db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.user_roles (user_id, role_name) VALUES ('%s', '%s')", id, role))
		case "viewer", "investigator", "device_admin":
			db.Exec(fmt.Sprintf("INSERT INTO isp_catalog.user_roles (user_id, role_name, tenant_id) VALUES ('%s', '%s', '%s')",
				id, caller, matrixTenant))
		}
	}
	return m
}

// send sends one request as the platform's own pages do, with the caller's cookie and CSRF token if it has a
// session, and an empty form when the method may change state; it answers the status and the error code, if any.
func (m *matrixEnv) send(t *testing.T, method, path, cookie, csrf string) (int, string) {
	t.Helper()
	var body io.Reader
	if method != "GET" {
		body = strings.NewReader("")
	}
	req, err := http.NewRequest(method, "http://"+m.host+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Origin", "https://"+m.host)
	req.Header.Set("X-Real-IP", matrixClient)
	if body != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if cookie != "" {
		req.Header.Set("Cookie", auth.CookieName+"="+cookie)
		if csrf != "" && method != "GET" {
			req.Header.Set(auth.CSRFHeader, csrf)
		}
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
	var answer struct {
		Error struct{ Code string } `json:"error"`
		CSRF  string                `json:"csrf_token"`
	}
	_ = json.Unmarshal(data, &answer)
	if answer.CSRF != "" {
		return resp.StatusCode, "csrf:" + answer.CSRF
	}
	return resp.StatusCode, answer.Error.Code
}

// as is a new session of the caller (none for anonymous), with its CSRF token from its own answer.
func (m *matrixEnv) as(t *testing.T, caller string) (cookie, csrf string) {
	t.Helper()
	if caller == "anonymous" {
		return "", ""
	}
	state := sessions.Active
	if caller == "changing" {
		state = sessions.PasswordChange
	}
	s, err := m.store.Start(context.Background(), m.users[caller], state, netip.MustParseAddr(matrixClient), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	status, code := m.send(t, "GET", auth.SessionPath, s.Token, "")
	csrf, ok := strings.CutPrefix(code, "csrf:")
	if status != 200 || !ok {
		t.Fatalf("%s's session answer: %d %s", caller, status, code)
	}
	return s.Token, csrf
}

// refusals are the codes with which isp-api refuses a caller before an endpoint's handler runs.
var refusals = []string{"unauthenticated", "session_expired", "password_change_required", "forbidden"}

// check sends each row's request as each caller, each with a new session, and answers every cell the server did
// not keep to. A request is refused when its answer has one of refusals; any other answer is the handler's. A
// csrf_failed means the request was not sent as the platform's own pages send it, which this test must not do.
func (m *matrixEnv) check(t *testing.T, rows []row) []string {
	t.Helper()
	var wrong []string
	for _, x := range rows {
		method, path, _ := strings.Cut(x.endpoint, " ")
		for i, cell := range strings.Fields(x.allowed) {
			cookie, csrf := m.as(t, callers[i])
			status, code := m.send(t, method, path, cookie, csrf)
			if code == "csrf_failed" {
				t.Fatalf("%s as %s: csrf_failed", x.endpoint, callers[i])
			}
			allowed := !slices.Contains(refusals, code)
			if allowed != (cell == "Y") {
				answer := strings.TrimSpace(fmt.Sprint(status, " ", code))
				wrong = append(wrong, fmt.Sprintf("%s as %s: %s, the matrix says %s", x.endpoint, callers[i], answer,
					map[bool]string{true: "allowed", false: "refused"}[cell == "Y"]))
			}
		}
	}
	return wrong
}

// TestIntegrationTheAuthorizationMatrix: every cell of the matrix holds against the server main builds, each
// request with a session of its own on PostgreSQL. And the check finds what it is for, on three routes added for
// it: a cell that allows a role the permission refuses, and a route that declares a permission it never checks.
func TestIntegrationTheAuthorizationMatrix(t *testing.T) {
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	allowed := func(w http.ResponseWriter, _ *http.Request, _ auth.Caller) { w.WriteHeader(http.StatusNoContent) }
	m := newMatrixEnv(t, func(h *auth.Handler) []server.Route {
		return []server.Route{
			h.Allow(roles.ViewAudit, "GET", "/matrix-test/audit", allowed),
			h.Allow(roles.ManageDevices, "POST", "/matrix-test/devices", allowed),
			{Method: "GET", Path: "/matrix-test/unchecked", Permission: string(roles.ViewOperations), Handler: ok},
		}
	})
	for _, wrong := range m.check(t, matrix) {
		t.Error(wrong)
	}
	want := []string{
		"GET /matrix-test/audit as viewer: 403 forbidden, the matrix says allowed",
		"GET /matrix-test/unchecked as anonymous: 204, the matrix says refused",
		"GET /matrix-test/unchecked as changing: 204, the matrix says refused",
		"GET /matrix-test/unchecked as no_role: 204, the matrix says refused",
	}
	if got := m.check(t, []row{
		{"GET /matrix-test/audit", "audit.view", "- - - Y - - - Y"},
		{"POST /matrix-test/devices", "devices.manage", "- - - - - Y Y -"},
		{"GET /matrix-test/unchecked", "operations.view", "- - - Y Y Y Y Y"},
	}); !slices.Equal(got, want) {
		t.Errorf("the check found:\n%s", strings.Join(got, "\n"))
	}
}
