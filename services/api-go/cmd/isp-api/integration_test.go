package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/testpg"
)

// TestIntegrationTheBinaryIsReadyWithTheCatalog runs isp-api on the example config against a migrated database
// (make test-integration): ready once its login holds both roles; a bootstrap admin's token logs in, sets a new
// password, which then logs in, and the session answers and logs out (parts 2.4b3b1 and 2.4b3b2); and a clean stop
// on SIGTERM.
func TestIntegrationTheBinaryIsReadyWithTheCatalog(t *testing.T) {
	db := testpg.New(t, true)
	const login = "it_go_cmd_api"
	file := db.Login(login, "api_reader", "api_identity")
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
	api := fmt.Sprintf("http://127.0.0.1:%d", apiPort)
	resp, err := http.PostForm(api+"/api/v1/auth/login", url.Values{"username": {"fictional.admin"}, "password": {tok.Text}})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	cookie := resp.Header.Get("Set-Cookie")
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"state":"password_change"`) ||
		!strings.HasPrefix(cookie, "__Host-isp_session=") || !strings.HasSuffix(cookie, "; Path=/; HttpOnly; Secure; SameSite=Strict") {
		t.Fatalf("login: %d %s %q", resp.StatusCode, body, cookie)
	}
	const newPassword = "amber kettle drifts past nine owls"
	step := func(method, path, session string, form url.Values, want int) string {
		t.Helper()
		var body io.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		}
		req, _ := http.NewRequest(method, api+path, body)
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		if session != "" {
			req.Header.Set("Cookie", session)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s %s: %d, want %d", method, path, resp.StatusCode, want)
		}
		return strings.SplitN(resp.Header.Get("Set-Cookie"), ";", 2)[0]
	}
	first := strings.SplitN(cookie, ";", 2)[0]
	step("GET", "/api/v1/auth/session", first, nil, 200)
	second := step("POST", "/api/v1/auth/password", first, url.Values{"new_password": {newPassword}}, 200)
	step("GET", "/api/v1/auth/session", first, nil, 401)
	step("POST", "/api/v1/auth/logout", second, nil, 204)
	step("GET", "/api/v1/auth/session", second, nil, 401)
	third := step("POST", "/api/v1/auth/login", "", url.Values{"username": {"fictional.admin"}, "password": {newPassword}}, 200)
	_, text = get(t, fmt.Sprintf("http://127.0.0.1:%d/metrics", monPort))
	for _, want := range []string{"\nisp_api_logins_total{result=\"ok\"} 2\n", "\nisp_api_logouts_total 1\n",
		"\nisp_api_password_changes_total{result=\"ok\"} 1\n", "\nisp_api_sessions_started_total 3\n",
		"\nisp_api_session_checks_total{result=\"ended\"} 2\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
	if got := s.stop(t); got != "isp-api started, catalog available, login, request, request, password changed, request, "+
		"request, logout, request, request, login, request, isp-api stopping, isp-api stopped" {
		t.Errorf("log lines: %s", got)
	}
	for _, secret := range []string{tok.Text, newPassword, first[len("__Host-isp_session="):],
		second[len("__Host-isp_session="):], third[len("__Host-isp_session="):]} {
		if strings.Contains(s.logs.String(), secret) || strings.Contains(text, secret) {
			t.Error("a token reached the log or /metrics")
		}
	}
	password, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if secret := strings.TrimSpace(string(password)); strings.Contains(s.logs.String(), secret) || strings.Contains(text, secret) {
		t.Error("the password reached the log or /metrics")
	}
}
