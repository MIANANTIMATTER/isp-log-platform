package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/testpg"
)

// TestIntegrationTheBinaryIsReadyWithTheCatalog runs isp-api on the example config against a migrated database
// (make test-integration): ready once its login holds both roles; a bootstrap admin's token logs in, sets a new
// password, which then logs in, and the session answers and logs out (parts 2.4b3b1 and 2.4b3b2), each request from
// the same origin and with the session's CSRF token, and a logout without it refused (2.4b4a); a clean stop on
// SIGTERM; and the audit's rows, the refusal's written at the stop (parts 2.5b1 and 2.5b2).
func TestIntegrationTheBinaryIsReadyWithTheCatalog(t *testing.T) {
	db := testpg.New(t, true)
	const login = "it_go_cmd_api"
	file := db.Login(login, "api_reader", "api_identity", "audit_reader")
	dir := t.TempDir()
	bin := buildBinary(t, dir)
	apiPort, monPort := freePort(t), freePort(t)
	s := start(t, bin, exampleConfig(t, dir, apiPort, monPort, map[string]string{
		examplePasswordFile:           "password_file: " + file,
		"  user: isp_api ":            "  user: " + login + " ",
		exampleCatalogPort:            fmt.Sprintf("  port: %d\n", db.Port),
		"  database: isp_log_catalog": "  database: " + db.Name,
	}))

	s.waitFor(t, fmt.Sprintf("http://127.0.0.1:%d/ready", monPort), 200, "ready\n")
	_, text := get(t, fmt.Sprintf("http://127.0.0.1:%d/metrics", monPort))
	for _, want := range []string{"\nisp_api_ready 1\n", "\nisp_api_catalog_up 1\n", `isp_api_catalog_checks_total{result="ok"} `} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 2}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tok, err := accounts.Bootstrap(context.Background(), c.Pool(), "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	host := fmt.Sprintf("127.0.0.1:%d", apiPort)
	// answer is what step got back: the cookie and CSRF token of the session it sets, if any, and the body.
	type answer struct{ setCookie, cookie, csrf, body string }
	// step sends a request as the platform's own pages do (part 2.4b4a): from the same origin, with the session's
	// cookie and, when it may change state, its CSRF token.
	step := func(method, path string, s answer, form url.Values, want int) answer {
		t.Helper()
		var body io.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		}
		req, _ := http.NewRequest(method, "http://"+host+path, body)
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.Header.Set("Origin", "https://"+host)
		if s.cookie != "" {
			req.Header.Set("Cookie", s.cookie)
		}
		if s.csrf != "" && method != "GET" {
			req.Header.Set("X-CSRF-Token", s.csrf)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s %s: %d, want %d: %s", method, path, resp.StatusCode, want, data)
		}
		var v struct {
			CSRFToken string `json:"csrf_token"`
		}
		_ = json.Unmarshal(data, &v)
		set := resp.Header.Get("Set-Cookie")
		return answer{setCookie: set, cookie: strings.SplitN(set, ";", 2)[0], csrf: v.CSRFToken, body: string(data)}
	}
	first := step("POST", "/api/v1/auth/login", answer{}, url.Values{"username": {"fictional.admin"}, "password": {tok.Text}}, 200)
	if !strings.Contains(first.body, `"state":"password_change"`) || !strings.HasPrefix(first.setCookie, "__Host-isp_session=") ||
		!strings.HasSuffix(first.setCookie, "; Path=/; HttpOnly; Secure; SameSite=Strict") || len(first.csrf) != 86 {
		t.Fatalf("login: %s %q", first.body, first.setCookie)
	}
	const newPassword = "amber kettle drifts past nine owls"
	step("GET", "/api/v1/auth/session", first, nil, 200)
	second := step("POST", "/api/v1/auth/password", first, url.Values{"new_password": {newPassword}}, 200)
	step("GET", "/api/v1/auth/session", first, nil, 401)
	step("POST", "/api/v1/auth/logout", answer{cookie: second.cookie}, nil, 403) // without its CSRF token
	step("POST", "/api/v1/auth/logout", second, nil, 204)
	step("GET", "/api/v1/auth/session", second, nil, 401)
	third := step("POST", "/api/v1/auth/login", answer{}, url.Values{"username": {"fictional.admin"}, "password": {newPassword}}, 200)
	_, text = get(t, fmt.Sprintf("http://127.0.0.1:%d/metrics", monPort))
	for _, want := range []string{"\nisp_api_logins_total{result=\"ok\"} 2\n", "\nisp_api_logouts_total 1\n",
		"\nisp_api_password_changes_total{result=\"ok\"} 1\n", "\nisp_api_sessions_started_total 3\n",
		"\nisp_api_session_checks_total{result=\"ended\"} 2\n", "\nisp_api_csrf_failures_total{reason=\"token\"} 1\n", "\nisp_api_login_locks_total 0\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
	if got := s.stop(t); got != "isp-api started, catalog available, login, request, request, password changed, request, "+
		"request, csrf check failed, request, logout, request, request, login, request, isp-api stopping, isp-api stopped" {
		t.Errorf("log lines: %s", got)
	}
	for _, secret := range []string{tok.Text, newPassword, first.cookie[len("__Host-isp_session="):],
		second.cookie[len("__Host-isp_session="):], third.cookie[len("__Host-isp_session="):], first.csrf, second.csrf,
		third.csrf} {
		if strings.Contains(s.logs.String(), secret) || strings.Contains(text, secret) {
			t.Error("a token reached the log or /metrics")
		}
	}
	var rows string
	db.Scan(`SELECT string_agg(action || ' ' || outcome || coalesce(' ' || (criteria->>'count'), ''), ', ' ORDER BY seq)
		FROM isp_audit.events`, nil, &rows)
	if rows != "login ok, password_changed ok, logout ok, login ok, csrf_failed token 1" {
		t.Errorf("audit rows: %s", rows)
	}
	password, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if secret := strings.TrimSpace(string(password)); strings.Contains(s.logs.String(), secret) || strings.Contains(text, secret) {
		t.Error("the password reached the log or /metrics")
	}
}

// TestIntegrationTheCleanupRecordsExpiredSessions: isp-api's cleanup rounds remove a session that expired more than
// a day ago with its session_expired row; a round that cannot write the row logs its class, keeps the session, and
// a later round writes it; the rounds stop with their context (part 2.5b3).
func TestIntegrationTheCleanupRecordsExpiredSessions(t *testing.T) {
	db := testpg.New(t, true)
	const login = "it_go_cmd_cleanup"
	file := db.Login(login, "api_identity")
	cat, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 4}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cat.Close)
	store, err := sessions.New(cat.Pool(), sessions.Default)
	if err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	handler, err := auth.New(context.Background(), cat.Pool(), store, password.New(1), logger)
	if err != nil {
		t.Fatal(err)
	}
	const appendFunction = `isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)`
	db.Exec("INSERT INTO isp_catalog.users (user_id, username) "+
		"VALUES ('00000000-0000-4000-8000-000000000001', 'fictional.ada')",
		`INSERT INTO isp_auth.sessions (session_sha256, user_id, state, csrf_secret, created_at, last_seen_at,
			idle_expires_at, absolute_expires_at)
		VALUES (sha256('\x01'), '00000000-0000-4000-8000-000000000001', 'active', sha256('\x02'),
			'2026-01-10 08:00:00+00', '2026-01-10 08:00:00+00', '2026-01-10 08:30:00+00', '2026-01-10 16:00:00+00')`,
		"REVOKE EXECUTE ON FUNCTION "+appendFunction+" FROM api_identity")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		removeOldSessions(ctx, handler, 20*time.Millisecond, logger)
	}()
	defer func() {
		cancel()
		<-done
	}()
	state := func() string {
		var s string
		db.Scan(`SELECT concat_ws(' ', (SELECT count(*) FROM isp_auth.sessions),
			(SELECT coalesce(string_agg(action || ' ' || outcome || ' ' || username, ', ' ORDER BY seq), 'no rows')
				FROM isp_audit.events))`, nil, &s)
		return s
	}
	const warning = `"msg":"old sessions could not be removed","reason":"missing_privileges"`
	waitUntil := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("no %s: %s; the log:\n%s", what, state(), logs.String())
			}
		}
	}
	waitUntil("warning", func() bool { return strings.Contains(logs.String(), warning) })
	if got := state(); got != "1 no rows" {
		t.Errorf("after a round without the audit: %s", got)
	}
	db.Exec("GRANT EXECUTE ON FUNCTION " + appendFunction + " TO api_identity")
	waitUntil("row", func() bool { return state() != "1 no rows" })
	if got := state(); got != "0 session_expired idle fictional.ada" {
		t.Errorf("after a round with the audit: %s", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the rounds did not stop with their context")
	}
}
