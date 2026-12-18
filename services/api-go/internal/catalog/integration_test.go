package catalog

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg). Each test has a database of its own with every migration applied.

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"

	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/testpg"
)

func open(t *testing.T, db *testpg.DB, user, passwordFile string) (*Catalog, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	c, err := Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: user,
		PasswordFile: passwordFile, MaxConnections: 4}, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, logs
}

// TestIntegrationReadyAsALoginHoldingItsRoles: isp_api's login, a member of api_reader, api_identity and
// audit_reader, is ready, and its connections carry isp-api's own settings whatever the environment says.
func TestIntegrationReadyAsALoginHoldingItsRoles(t *testing.T) {
	db := testpg.New(t, true)
	file := db.Login("it_go_api_both", "api_reader", "api_identity", "audit_reader")
	t.Setenv("PGAPPNAME", "other-app")
	t.Setenv("PGOPTIONS", "-c statement_timeout=0")
	c, logs := open(t, db, "it_go_api_both", file)
	if r := c.Check(context.Background()); r != OK {
		t.Fatalf("the check: %s (%s)", r.Label(), logs.String())
	}
	if ok, why := c.Ready(); !ok {
		t.Errorf("not ready: %s", why)
	}
	var user, app, statement, lock, idle string
	err := c.Pool().QueryRow(context.Background(), `SELECT current_user, current_setting('application_name'),
		current_setting('statement_timeout'), current_setting('lock_timeout'),
		current_setting('idle_in_transaction_session_timeout')`).Scan(&user, &app, &statement, &lock, &idle)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join([]string{user, app, statement, lock, idle}, " "); got != "it_go_api_both isp-api 15s 5s 30s" {
		t.Errorf("the session: %s", got)
	}
	var metrics bytes.Buffer
	c.WriteMetrics(&metrics)
	for _, want := range []string{"isp_api_catalog_up 1\n", `isp_api_catalog_checks_total{result="ok"} 1` + "\n"} {
		if !strings.Contains(metrics.String(), want) {
			t.Errorf("/metrics has no %q", strings.TrimSpace(want))
		}
	}
	if !strings.Contains(logs.String(), `"msg":"catalog available"`) {
		t.Errorf("the log: %s", logs.String())
	}
}

// TestIntegrationEachFailureHasItsReason: what an operator can get wrong, each with its own reason, and never the
// password in a reason, a log line or a metric.
func TestIntegrationEachFailureHasItsReason(t *testing.T) {
	db := testpg.New(t, true)
	empty := testpg.New(t, false)
	// The alert pages read isp_monitor: a database where api_reader cannot is not ready either.
	noMonitor := testpg.New(t, true)
	noMonitor.Exec("REVOKE USAGE ON SCHEMA isp_monitor FROM api_reader")
	// The logins need isp_auth: without migration 19's table, or without the schema's grant, it is not ready.
	noSessions := testpg.New(t, true)
	noSessions.Exec("DROP TABLE isp_auth.sessions")
	noAuth := testpg.New(t, true)
	noAuth.Exec("REVOKE USAGE ON SCHEMA isp_auth FROM api_identity")
	// Every login and logout writes its audit row: without migration 20's function, or without its grant, it is not
	// ready either.
	noAppend := testpg.New(t, true)
	noAppend.Exec(`REVOKE EXECUTE ON FUNCTION isp_audit.append(text, text, uuid, text, text, text, text, text, text,
		jsonb, bigint, inet) FROM api_identity`)
	noAuditFunction := testpg.New(t, true)
	noAuditFunction.Exec(`DROP FUNCTION isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb,
		bigint, inet)`)
	noAudit := testpg.New(t, true)
	noAudit.Exec("DROP SCHEMA isp_audit CASCADE")
	readerOnly := db.Login("it_go_api_reader_only", "api_reader")
	identityOnly := db.Login("it_go_api_identity_only", "api_identity")
	both := db.Login("it_go_api_both_wrong", "api_reader", "api_identity", "audit_reader")
	noReader := db.Login("it_go_api_no_audit_reader", "api_reader", "api_identity")
	wrong := db.PasswordFile("wrong", "not-the-password-5d1e")
	for _, c := range []struct {
		name, user, file, database string
		want                       Reason
	}{
		{"api_reader only", "it_go_api_reader_only", readerOnly, db.Name, MissingPrivileges},
		{"api_identity only", "it_go_api_identity_only", identityOnly, db.Name, MissingPrivileges},
		{"without audit_reader", "it_go_api_no_audit_reader", noReader, db.Name, MissingPrivileges},
		{"api_reader without isp_monitor", "it_go_api_both_wrong", both, noMonitor.Name, MissingPrivileges},
		{"api_identity without isp_auth", "it_go_api_both_wrong", both, noAuth.Name, MissingPrivileges},
		{"a catalog without migration 19", "it_go_api_both_wrong", both, noSessions.Name, SchemaNotReady},
		{"api_identity without the audit's append", "it_go_api_both_wrong", both, noAppend.Name, MissingPrivileges},
		{"a catalog without the audit's append", "it_go_api_both_wrong", both, noAuditFunction.Name, SchemaNotReady},
		{"a catalog without migration 20", "it_go_api_both_wrong", both, noAudit.Name, SchemaNotReady},
		{"a wrong password", "it_go_api_both_wrong", wrong, db.Name, LoginRefused},
		{"no such login", "it_go_api_nobody", wrong, db.Name, LoginRefused},
		{"a database without the migrations", "it_go_api_both_wrong", both, empty.Name, SchemaNotReady},
		{"no such database", "it_go_api_both_wrong", both, "it_go_no_such_database", SchemaNotReady},
	} {
		logs := &syncBuffer{}
		cat, err := Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: c.database, User: c.user,
			PasswordFile: c.file, MaxConnections: 2}, slog.New(slog.NewJSONHandler(logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		r := cat.Check(context.Background())
		_, why := cat.Ready()
		var metrics bytes.Buffer
		cat.WriteMetrics(&metrics)
		cat.Close()
		if r != c.want {
			t.Errorf("%s: %s, want %s (%s)", c.name, r.Label(), c.want.Label(), logs.String())
		}
		password, _ := os.ReadFile(c.file)
		for _, text := range []string{why, logs.String(), metrics.String()} {
			if strings.Contains(text, strings.TrimSpace(string(password))) {
				t.Errorf("%s: the password is in %q", c.name, text)
			}
		}
	}
}

// TestIntegrationRecoversWithoutARestart: a missing role granted, and a changed password written to the file,
// are both picked up by the next check.
func TestIntegrationRecoversWithoutARestart(t *testing.T) {
	db := testpg.New(t, true)
	file := db.Login("it_go_api_recovers", "api_reader")
	c, logs := open(t, db, "it_go_api_recovers", file)
	if r := c.Check(context.Background()); r != MissingPrivileges {
		t.Fatalf("api_identity missing: %s", r.Label())
	}
	db.Exec("GRANT api_identity, audit_reader TO it_go_api_recovers")
	if r := c.Check(context.Background()); r != OK {
		t.Fatalf("after the grant: %s", r.Label())
	}
	// The password changes in PostgreSQL first: new connections are refused until the file has it too.
	db.Exec("ALTER ROLE it_go_api_recovers PASSWORD 'rotated-fictional-4b7c'")
	c.Pool().Reset()
	if r := c.Check(context.Background()); r != LoginRefused {
		t.Fatalf("before the file changed: %s", r.Label())
	}
	if err := os.WriteFile(file, []byte("rotated-fictional-4b7c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if r := c.Check(context.Background()); r != OK {
		t.Fatalf("after the file changed: %s", r.Label())
	}
	var events []string
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		for _, msg := range []string{"catalog unavailable", "catalog available"} {
			if strings.Contains(line, `"msg":"`+msg+`"`) {
				events = append(events, msg)
			}
		}
	}
	want := "catalog unavailable, catalog available, catalog unavailable, catalog available"
	if got := strings.Join(events, ", "); got != want {
		t.Errorf("the log: %s", got)
	}
	if strings.Contains(logs.String(), "rotated-fictional-4b7c") {
		t.Error("the password reached the log")
	}
}
