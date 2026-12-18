package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const example = "../../../../configs/platform.example.yaml"

func TestUsageAndConfigErrorsExit2(t *testing.T) {
	for _, args := range [][]string{{}, {"serve"}, {"run"}, {"run", "--config"}, {"run", "--config", example, "extra"}} {
		var out, errs bytes.Buffer
		if code := run(args, &out, &errs); code != 2 || !strings.Contains(errs.String(), "usage:") {
			t.Errorf("%v: exit %d, stderr %q", args, code, errs.String())
		}
	}
	var out, errs bytes.Buffer
	if code := run([]string{"check-config", "--config", "missing.yaml"}, &out, &errs); code != 2 {
		t.Errorf("a missing config: exit %d", code)
	}
}

func TestCheckConfigAndVersion(t *testing.T) {
	var out, errs bytes.Buffer
	if code := run([]string{"check-config", "--config", example}, &out, &errs); code != 0 {
		t.Fatalf("check-config on the example: exit %d: %s", code, errs.String())
	}
	out.Reset()
	if code := run([]string{"version"}, &out, &errs); code != 0 || !strings.HasPrefix(out.String(), "isp-api 0.1.0 (go1.") {
		t.Errorf("version: exit %d, %q", code, out.String())
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// buildBinary builds isp-api into dir.
func buildBinary(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "isp-api")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v: %s", err, out)
	}
	return bin
}

// fictionalPassword is a made-up secret that must never appear in a log line, /ready or /metrics.
const fictionalPassword = "fictional-api-secret-7f3a"

// The example config's lines that the tests replace.
const (
	examplePasswordFile = "password_file: /etc/isp-log-platform/secrets/api-password"
	exampleCatalogPort  = "  port: 5432\n"
)

// fictionalSecret writes fictionalPassword to a file in dir with the given mode.
func fictionalSecret(t *testing.T, dir string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, "api-password")
	if err := os.WriteFile(path, []byte(fictionalPassword+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

// exampleConfig writes the example config with the given listener ports and each replacement made once.
func exampleConfig(t *testing.T, dir string, apiPort, monPort int, replace map[string]string) string {
	t.Helper()
	text, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	replace["listen: 127.0.0.1:9660"] = fmt.Sprintf("listen: 127.0.0.1:%d", apiPort)
	replace["metrics_listen: 127.0.0.1:9650"] = fmt.Sprintf("metrics_listen: 127.0.0.1:%d", monPort)
	cfg := string(text)
	for old, replacement := range replace {
		if !strings.Contains(cfg, old) {
			t.Fatalf("the example config has no %q", old)
		}
		cfg = strings.Replace(cfg, old, replacement, 1)
	}
	path := filepath.Join(dir, "platform.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// noCatalog points the example config at a fictional password file with the given mode and a catalog port where
// nothing listens.
func noCatalog(t *testing.T, dir string, mode os.FileMode) map[string]string {
	t.Helper()
	return map[string]string{
		examplePasswordFile: "password_file: " + fictionalSecret(t, dir, mode),
		exampleCatalogPort:  fmt.Sprintf("  port: %d\n", freePort(t)),
	}
}

// lockedBuffer collects a child's stderr; the test reads it while the child still writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// started is isp-api running as a child process, killed when the test ends if it is still running.
type started struct {
	cmd    *exec.Cmd
	logs   *lockedBuffer
	exited chan error
}

func start(t *testing.T, bin, config string) *started {
	t.Helper()
	s := &started{cmd: exec.Command(bin, "run", "--config", config), logs: &lockedBuffer{}, exited: make(chan error, 1)}
	s.cmd.Stderr = s.logs
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { s.exited <- s.cmd.Wait() }()
	t.Cleanup(func() { _ = s.cmd.Process.Kill() })
	return s
}

// get answers a GET's status and body.
func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// waitFor polls url until it answers status with body, for up to 10 s.
func (s *started) waitFor(t *testing.T, url string, status int, body string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if resp, err := http.Get(url); err == nil {
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == status && string(got) == body {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %d %q from %s in 10 s: %s", status, body, url, s.logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// stop sends SIGTERM and answers the messages of the JSON log lines once isp-api has exited 0.
func (s *started) stop(t *testing.T) string {
	t.Helper()
	if err := s.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-s.exited:
		if err != nil {
			t.Errorf("exit after SIGTERM: %v: %s", err, s.logs.String())
		}
	case <-time.After(25 * time.Second):
		t.Fatal("no exit within api.shutdown_seconds")
	}
	var messages []string
	for _, line := range strings.Split(strings.TrimSpace(s.logs.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not a JSON log line: %q", line)
		}
		messages = append(messages, fmt.Sprint(m["msg"]))
	}
	return strings.Join(messages, ", ")
}

// TestAnUnsafePasswordFileStopsTheStart: a password file other users can read is a config error, exit 2, named
// in the log without its content.
func TestAnUnsafePasswordFileStopsTheStart(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	dir := t.TempDir()
	bin := buildBinary(t, dir)
	path := exampleConfig(t, dir, freePort(t), freePort(t), noCatalog(t, dir, 0o644))
	var logs bytes.Buffer
	cmd := exec.Command(bin, "run", "--config", path)
	cmd.Stderr = &logs
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("exit: %v: %s", err, logs.String())
	}
	if !strings.Contains(logs.String(), "must not be accessible to other users") ||
		strings.Contains(logs.String(), fictionalPassword) {
		t.Errorf("the log: %s", logs.String())
	}
}

// TestTheBinaryStopsCleanlyOnSIGTERM builds isp-api and runs it on the example config with free ports and no
// PostgreSQL. It serves, says why it is not ready, logs JSON lines, and exits 0 on SIGTERM. The catalog itself is
// tested against PostgreSQL in the integration tests (make test-integration).
func TestTheBinaryStopsCleanlyOnSIGTERM(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	dir := t.TempDir()
	bin := buildBinary(t, dir)
	apiPort, monPort := freePort(t), freePort(t)
	s := start(t, bin, exampleConfig(t, dir, apiPort, monPort, noCatalog(t, dir, 0o600)))

	// Started, and the first check found nothing listening where the catalog should be.
	s.waitFor(t, fmt.Sprintf("http://127.0.0.1:%d/ready", monPort), 503, "catalog unavailable: PostgreSQL does not answer\n")
	_, text := get(t, fmt.Sprintf("http://127.0.0.1:%d/metrics", monPort))
	for _, want := range []string{
		"\nisp_api_ready 0\n", "\nisp_api_catalog_up 0\n", "\nisp_api_catalog_connections_limit 8\n",
		// One hash at the start: the one an unknown account's login is checked against (internal/auth).
		"\nisp_api_password_hashes_limit 4\n", "\nisp_api_password_hashes_total 1\n",
		"\nisp_api_sessions_limit{per=\"user\"} 3\n", "\nisp_api_sessions_limit{per=\"platform\"} 30\n",
		"\nisp_api_logins_total{result=\"ok\"} 0\n", "\nisp_api_audit_heads_total{result=\"written\"} 0\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
	if !strings.Contains(text, `isp_api_catalog_checks_total{result="unreachable"} `) ||
		strings.Contains(text, `isp_api_catalog_checks_total{result="unreachable"} 0`) {
		t.Error("/metrics does not count the unreachable checks")
	}
	status, body := get(t, fmt.Sprintf("http://127.0.0.1:%d/anything", apiPort))
	if status != 404 || !strings.Contains(body, `"code":"not_found"`) {
		t.Errorf("the API listener: %d %s", status, body)
	}
	// A login without the catalog, from the platform's own page: 503, with the class of the failure in the journal.
	host := fmt.Sprintf("127.0.0.1:%d", apiPort)
	req, _ := http.NewRequest("POST", "http://"+host+"/api/v1/auth/login",
		strings.NewReader("username=fictional.user&password="+fictionalPassword))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Origin", "https://"+host)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	login, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 503 || !strings.Contains(string(login), `"code":"unavailable"`) {
		t.Errorf("a login without the catalog: %d %s", resp.StatusCode, login)
	}

	// The audit head's first read runs beside the catalog's first check, in either order, and fails as it does.
	got := s.stop(t)
	const head = "audit head not written: the audit could not be read, "
	if rest := strings.Replace(got, head, "", 1); rest == got || rest != "isp-api started, catalog unavailable, "+
		"request, login: the account database cannot be used, request, isp-api stopping, isp-api stopped" {
		t.Errorf("log lines: %s", got)
	}
	if strings.Contains(s.logs.String(), fictionalPassword) || strings.Contains(text, fictionalPassword) {
		t.Error("the password reached the log or /metrics")
	}
}
