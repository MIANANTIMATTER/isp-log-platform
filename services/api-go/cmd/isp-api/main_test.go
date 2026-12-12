package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

// TestTheBinaryStopsCleanlyOnSIGTERM builds isp-api, runs it on the example config with free ports, and checks
// that it serves, logs JSON lines, and exits 0 on SIGTERM with /ready turned off.
func TestTheBinaryStopsCleanlyOnSIGTERM(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "isp-api")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v: %s", err, out)
	}
	text, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	apiPort, monPort := freePort(t), freePort(t)
	cfg := strings.Replace(string(text), "listen: 127.0.0.1:9660", fmt.Sprintf("listen: 127.0.0.1:%d", apiPort), 1)
	cfg = strings.Replace(cfg, "metrics_listen: 127.0.0.1:9650", fmt.Sprintf("metrics_listen: 127.0.0.1:%d", monPort), 1)
	path := filepath.Join(dir, "platform.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	cmd := exec.Command(bin, "run", "--config", path)
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	defer func() { _ = cmd.Process.Kill() }()

	ready := fmt.Sprintf("http://127.0.0.1:%d/ready", monPort)
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get(ready)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("not ready in 10 s: %s", logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/anything", apiPort))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 404 || !strings.Contains(string(body), `"code":"not_found"`) {
		t.Errorf("the API listener: %d %s", resp.StatusCode, body)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("exit after SIGTERM: %v: %s", err, logs.String())
		}
	case <-time.After(25 * time.Second):
		t.Fatal("no exit within api.shutdown_seconds")
	}
	var messages []string
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not a JSON log line: %q", line)
		}
		messages = append(messages, fmt.Sprint(m["msg"]))
	}
	if got := strings.Join(messages, ", "); got != "isp-api started, request, isp-api stopping, isp-api stopped" {
		t.Errorf("log lines: %s", got)
	}
}
