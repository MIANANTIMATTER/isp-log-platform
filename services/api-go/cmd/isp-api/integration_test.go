package main

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"isp-log-platform/services/api-go/internal/testpg"
)

// TestIntegrationTheBinaryIsReadyWithTheCatalog runs isp-api on the example config against a migrated database
// (make test-integration): ready once its login holds both roles, and a clean stop on SIGTERM.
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
	if got := s.stop(t); got != "isp-api started, catalog available, isp-api stopping, isp-api stopped" {
		t.Errorf("log lines: %s", got)
	}
	password, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if secret := strings.TrimSpace(string(password)); strings.Contains(s.logs.String(), secret) || strings.Contains(text, secret) {
		t.Error("the password reached the log or /metrics")
	}
}
