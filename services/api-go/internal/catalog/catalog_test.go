package catalog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.yaml.in/yaml/v3"

	"isp-log-platform/services/api-go/internal/config"
)

// secret is a made-up password that must never appear in an error, a log line, /ready or /metrics.
const secret = "fictional-catalog-secret-91c2"

func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func TestReadPasswordFollowsTheServicesRules(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "pw")
	for _, c := range []struct {
		content string
		mode    os.FileMode
		want    string
	}{
		{secret + "\n", 0o600, secret},
		{secret + "\r\n", 0o640, secret},
		{secret, 0o400, secret},
		{" spaces kept \n\n", 0o600, " spaces kept "},
		{strings.Repeat("x", MaxPasswordBytes), 0o600, strings.Repeat("x", MaxPasswordBytes)},
	} {
		writeFile(t, file, c.content, c.mode)
		got, err := ReadPassword(file)
		if err != nil || got != c.want {
			t.Errorf("mode %o: %q, %v", c.mode, got, err)
		}
	}
	for _, c := range []struct {
		name, content string
		mode          os.FileMode
		want          string
	}{
		{"readable by others", secret, 0o644, "must not be accessible to other users"},
		{"writable by others", secret, 0o602, "must not be accessible to other users"},
		{"executable by others", secret, 0o601, "must not be accessible to other users"},
		{"too large", strings.Repeat("x", MaxPasswordBytes+1), 0o600, "larger than 1024 bytes"},
		{"empty", "", 0o600, "is empty"},
		{"only line ends", "\r\n\n", 0o600, "is empty"},
	} {
		writeFile(t, file, c.content, c.mode)
		_, err := ReadPassword(file)
		if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), secret) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	if _, err := ReadPassword(dir); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("a directory: %v", err)
	}
	if _, err := ReadPassword(filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing file was read")
	}
	// A FIFO with no writer would block a plain open; it is refused at once.
	fifo := filepath.Join(dir, "fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := ReadPassword(fifo); done <- err }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Errorf("a FIFO: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reading a FIFO blocked")
	}
	// A link to a good file is followed, as by the Rust services.
	writeFile(t, file, secret+"\n", 0o600)
	link := filepath.Join(dir, "link")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadPassword(link); err != nil || got != secret {
		t.Errorf("a link: %q, %v", got, err)
	}
}

func TestEveryErrorHasOneReason(t *testing.T) {
	pg := func(code string) error { return &pgconn.PgError{Code: code, Message: "server text " + secret} }
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	for _, c := range []struct {
		err  error
		want Reason
	}{
		{nil, OK},
		{pg("28P01"), LoginRefused},
		{fmt.Errorf("wrapped: %w", pg("28000")), LoginRefused},
		{pg("42501"), MissingPrivileges},
		{pg("3D000"), SchemaNotReady},
		{pg("3F000"), SchemaNotReady},
		{pg("42P01"), SchemaNotReady},
		{pg("42883"), SchemaNotReady},
		{pg("57014"), TimedOut},
		{pg("53300"), Unreachable},
		{pg("57P03"), Unreachable},
		{pg("08006"), Unreachable},
		{pg("XX000"), Failed},
		{context.DeadlineExceeded, TimedOut},
		{fmt.Errorf("query: %w", context.DeadlineExceeded), TimedOut},
		{refused, Unreachable},
		{&passwordFileError{err: errors.New("the password file /x is empty")}, PasswordFile},
		{errors.New("something else"), Failed},
	} {
		if got := classify(c.err); got != c.want {
			t.Errorf("%v: %s, want %s", c.err, got.Label(), c.want.Label())
		}
	}
	labels := map[string]bool{}
	for r := NotChecked; r < numReasons; r++ {
		if !regexp.MustCompile(`^[a-z_]+$`).MatchString(r.Label()) || labels[r.Label()] || r.Text() == "" {
			t.Errorf("reason %d: label %q, text %q", r, r.Label(), r.Text())
		}
		labels[r.Label()] = true
	}
}

// TestThePoolIgnoresTheEnvironment: no PG* variable or ~/.pgpass entry changes where, as whom or how isp-api
// connects, and the password comes only from api.password_file, for each new connection.
func TestThePoolIgnoresTheEnvironment(t *testing.T) {
	dir := t.TempDir()
	passfile := filepath.Join(dir, "pgpass")
	writeFile(t, passfile, "127.0.0.1:5432:isp_log_catalog:isp_api:from-pgpass\n", 0o600)
	for k, v := range map[string]string{
		"PGHOST": "192.0.2.10", "PGPORT": "6543", "PGDATABASE": "other", "PGUSER": "postgres",
		"PGPASSWORD": "from-env", "PGPASSFILE": passfile, "PGSSLMODE": "prefer", "PGAPPNAME": "other-app",
		"PGOPTIONS": "-c statement_timeout=0", "PGCONNECT_TIMEOUT": "60", "PGTARGETSESSIONATTRS": "read-write",
	} {
		t.Setenv(k, v)
	}
	file := filepath.Join(dir, "api-password")
	writeFile(t, file, secret+"\n", 0o600)
	cfg, err := poolConfig(config.Catalog{Host: "127.0.0.1", Port: 5432, Database: "isp_log_catalog", User: "isp_api",
		PasswordFile: file, MaxConnections: 8})
	if err != nil {
		t.Fatal(err)
	}
	cc := cfg.ConnConfig
	if cc.Host != "127.0.0.1" || cc.Port != 5432 || cc.Database != "isp_log_catalog" || cc.User != "isp_api" {
		t.Errorf("connects to %s:%d/%s as %s", cc.Host, cc.Port, cc.Database, cc.User)
	}
	if cc.Password != "" || cc.TLSConfig != nil || len(cc.Fallbacks) != 0 || cc.ValidateConnect != nil {
		t.Errorf("password set %v, TLS %v, fallbacks %d, validation %v", cc.Password != "", cc.TLSConfig != nil,
			len(cc.Fallbacks), cc.ValidateConnect != nil)
	}
	want := map[string]string{"application_name": "isp-api", "statement_timeout": "15000", "lock_timeout": "5000",
		"idle_in_transaction_session_timeout": "30000"}
	if fmt.Sprint(cc.RuntimeParams) != fmt.Sprint(want) {
		t.Errorf("runtime parameters %v", cc.RuntimeParams)
	}
	if cc.ConnectTimeout != ConnectTimeout || cfg.MaxConns != 8 || cfg.MinConns != 0 {
		t.Errorf("connect timeout %v, pool %d to %d", cc.ConnectTimeout, cfg.MinConns, cfg.MaxConns)
	}
	conn := cc.Copy()
	if err := cfg.BeforeConnect(context.Background(), conn); err != nil || conn.Password != secret {
		t.Errorf("the password from the file: %v", err)
	}
	writeFile(t, file, "rotated\n", 0o600)
	if err := cfg.BeforeConnect(context.Background(), conn); err != nil || conn.Password != "rotated" {
		t.Errorf("a changed password is read for the next connection: %v", err)
	}
}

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

func freePort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

// TestChecksWithoutPostgreSQL: the reasons, the log on each change only, and the metrics, with nothing listening
// where the catalog should be. The checks against PostgreSQL itself are in the integration tests.
func TestChecksWithoutPostgreSQL(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "api-password")
	writeFile(t, file, secret+"\n", 0o600)
	logs := &syncBuffer{}
	c, err := Open(config.Catalog{Host: "127.0.0.1", Port: freePort(t), Database: "isp_log_catalog", User: "isp_api",
		PasswordFile: file, MaxConnections: 4}, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if ok, why := c.Ready(); ok || why != "catalog unavailable: not checked yet" {
		t.Errorf("before the first check: %v %q", ok, why)
	}
	for i := 0; i < 2; i++ {
		if r := c.Check(context.Background()); r != Unreachable {
			t.Fatalf("check %d: %s", i, r.Label())
		}
	}
	if ok, why := c.Ready(); ok || why != "catalog unavailable: PostgreSQL does not answer" {
		t.Errorf("unreachable: %v %q", ok, why)
	}
	// The password file turned unsafe: the next connection does not use it, and says why.
	writeFile(t, file, secret+"\n", 0o644)
	if r := c.Check(context.Background()); r != PasswordFile {
		t.Errorf("an unsafe password file: %s", r.Label())
	}
	// A check cut short because isp-api is stopping records nothing.
	stopped, cancel := context.WithCancel(context.Background())
	cancel()
	if r := c.Check(stopped); r != NotChecked {
		t.Errorf("a cancelled check: %s", r.Label())
	}
	var metrics bytes.Buffer
	c.WriteMetrics(&metrics)
	for _, want := range []string{
		"isp_api_catalog_up 0", `isp_api_catalog_checks_total{result="unreachable"} 2`,
		`isp_api_catalog_checks_total{result="password_file"} 1`, `isp_api_catalog_checks_total{result="ok"} 0`,
		"isp_api_catalog_connections_limit 4", "isp_api_catalog_connections_in_use 0",
	} {
		if !strings.Contains(metrics.String(), want+"\n") {
			t.Errorf("/metrics has no %q", want)
		}
	}
	line := regexp.MustCompile(`^[a-z_]+(\{result="[a-z_]+"\})? [0-9.]+$`)
	for _, l := range strings.Split(strings.TrimSpace(metrics.String()), "\n") {
		if !line.MatchString(l) {
			t.Errorf("not the Step 1.10a format: %q", l)
		}
	}
	text := logs.String()
	if n := strings.Count(text, `"msg":"catalog unavailable"`); n != 2 {
		t.Errorf("%d warnings for two changes: %s", n, text)
	}
	if !strings.Contains(text, `"reason":"unreachable"`) || !strings.Contains(text, `"reason":"password_file"`) ||
		!strings.Contains(text, "must not be accessible to other users") {
		t.Errorf("the log: %s", text)
	}
	if strings.Contains(text, secret) || strings.Contains(metrics.String(), secret) {
		t.Error("the password reached the log or /metrics")
	}
}

// TestOpenAPIListsEveryReason: /ready's 503 answers in openapi.yaml are exactly the server's own two and one for
// each catalog reason other than OK, as Ready words them.
func TestOpenAPIListsEveryReason(t *testing.T) {
	data, err := os.ReadFile("../../openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]struct {
			Get struct {
				Responses map[string]struct {
					Content map[string]struct {
						Schema struct {
							Enum []string `yaml:"enum"`
						} `yaml:"schema"`
					} `yaml:"content"`
				} `yaml:"responses"`
			} `yaml:"get"`
		} `yaml:"paths"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	listed := doc.Paths["/ready"].Get.Responses["503"].Content["text/plain"].Schema.Enum
	want := []string{"starting\n", "shutting down\n"} // internal/server's own
	for r := NotChecked; r < numReasons; r++ {
		if r == OK {
			continue
		}
		c := &Catalog{}
		c.reason.Store(int32(r))
		if ok, why := c.Ready(); !ok {
			want = append(want, why+"\n")
		}
	}
	if !slices.Equal(slices.Sorted(slices.Values(listed)), slices.Sorted(slices.Values(want))) {
		t.Errorf("openapi.yaml lists %q,\nthe service answers %q", listed, want)
	}
}
