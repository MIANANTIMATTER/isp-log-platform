package main

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/testpg"
)

// fakeJournal records the lines bootstrap-admin writes to the system log.
type fakeJournal struct {
	lines  []string
	opened int
	fail   bool // every line is refused
}

func (j *fakeJournal) write(level, line string) error {
	if j.fail {
		return errors.New("fictional: the system log refused the line")
	}
	j.lines = append(j.lines, level+": "+line)
	return nil
}

func (j *fakeJournal) Notice(line string) error  { return j.write("notice", line) }
func (j *fakeJournal) Warning(line string) error { return j.write("warning", line) }
func (j *fakeJournal) Err(line string) error     { return j.write("err", line) }
func (j *fakeJournal) Close() error              { return nil }

// useJournal makes bootstrap-admin write to j until the test ends; with unavailable, opening it fails.
func useJournal(t *testing.T, j *fakeJournal, unavailable bool) {
	t.Helper()
	old := openJournal
	openJournal = func() (journal, error) {
		j.opened++
		if unavailable {
			return nil, errors.New("fictional: no system log")
		}
		return j, nil
	}
	t.Cleanup(func() { openJournal = old })
}

// TestTheRecordIsForFacilityAuth: the real syslog writer sends notice, warning and error at facility auth.
func TestTheRecordIsForFacilityAuth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	listener, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	j, err := dialJournal("unixgram", path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	for _, write := range []func(string) error{j.Notice, j.Warning, j.Err} {
		if err := write("bootstrap-admin: fictional line"); err != nil {
			t.Fatal(err)
		}
	}
	// auth is facility 4: priority 4*8 + 5 (notice), 4 (warning), 3 (err).
	for _, priority := range []string{"<37>", "<36>", "<35>"} {
		buf := make([]byte, 1024)
		_ = listener.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, err := listener.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		line := string(buf[:n])
		if !strings.HasPrefix(line, priority) || !strings.Contains(line, " isp-api[") ||
			!strings.HasSuffix(strings.TrimSpace(line), ": bootstrap-admin: fictional line") {
			t.Errorf("want %s: %q", priority, line)
		}
	}
}

// admin runs isp-api bootstrap-admin in this process: its exit code, stdout and stderr.
func admin(config string, args ...string) (int, string, string) {
	var out, errs bytes.Buffer
	code := run(append([]string{"bootstrap-admin", "--config", config}, args...), &out, &errs)
	return code, out.String(), errs.String()
}

// TestBootstrapAdminChecksItsArgumentsFirst: usage, a bad username, the config and the password file all exit 2
// before the system log or the catalog is opened.
func TestBootstrapAdminChecksItsArgumentsFirst(t *testing.T) {
	j := &fakeJournal{}
	useJournal(t, j, false)
	for _, args := range [][]string{
		{"bootstrap-admin"},
		{"bootstrap-admin", "--config", example},
		{"bootstrap-admin", "--username", "fictional.admin"},
		{"bootstrap-admin", "--config", example, "--username", "fictional.admin", "extra"},
		{"bootstrap-admin", "--config", example, "--username", "fictional.admin", "--recover=maybe"},
		{"bootstrap-admin", "--config", example, "--username", "fictional.admin", "--token", "fictional"},
	} {
		var out, errs bytes.Buffer
		if code := run(args, &out, &errs); code != 2 || !strings.Contains(errs.String(), "usage:") || out.Len() != 0 {
			t.Errorf("%v: exit %d, stderr %q", args, code, errs.String())
		}
	}
	dir := t.TempDir()
	unsafe := exampleConfig(t, dir, freePort(t), freePort(t), noCatalog(t, dir, 0o644))
	for _, c := range []struct {
		name, config, username, want string
	}{
		{"a bad username", example, "two words", "isp-api: the username must be 1 to 128 characters of A-Z a-z 0-9 . _ @ -\n"},
		{"a missing config", "missing.yaml", "fictional.admin", "isp-api: "},
		{"an unsafe password file", unsafe, "fictional.admin", "must not be accessible to other users\n"},
	} {
		for _, recovering := range []bool{false, true} {
			args := []string{"--username", c.username}
			if recovering {
				args = append(args, "--recover")
			}
			code, out, errs := admin(c.config, args...)
			if code != 2 || out != "" || !strings.Contains(errs, c.want) {
				t.Errorf("%s, --recover %t: exit %d, stdout %q, stderr %q", c.name, recovering, code, out, errs)
			}
		}
	}
	if j.opened != 0 {
		t.Errorf("the system log was opened %d times", j.opened)
	}
}

// TestBootstrapAdminWithoutPostgreSQL: a catalog that does not answer is a failure, in fixed words, and recorded.
func TestBootstrapAdminWithoutPostgreSQL(t *testing.T) {
	j := &fakeJournal{}
	useJournal(t, j, false)
	dir := t.TempDir()
	config := exampleConfig(t, dir, freePort(t), freePort(t), noCatalog(t, dir, 0o600))
	for _, args := range [][]string{{"--username", "fictional.admin"}, {"--username", "fictional.admin", "--recover"}} {
		code, out, errs := admin(config, args...)
		if code != 1 || out != "" || errs != "isp-api: the catalog cannot be used: PostgreSQL does not answer\n" {
			t.Errorf("%v: exit %d, stdout %q, stderr %q", args, code, out, errs)
		}
	}
	want := []string{"err: bootstrap-admin: failed: PostgreSQL does not answer",
		"err: bootstrap-admin --recover: failed: PostgreSQL does not answer"}
	if got := strings.Join(j.lines, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("the system log:\n%s", got)
	}
}

// adminConfig is the example config, logged in to db as login, a member of groups.
func adminConfig(t *testing.T, db *testpg.DB, login string, groups ...string) string {
	t.Helper()
	file := db.Login(login, groups...)
	return exampleConfig(t, t.TempDir(), freePort(t), freePort(t), map[string]string{
		examplePasswordFile:           "password_file: " + file,
		"  user: isp_api ":            "  user: " + login + " ",
		exampleCatalogPort:            fmt.Sprintf("  port: %d\n", db.Port),
		"  database: isp_log_catalog": "  database: " + db.Name,
	})
}

var (
	tokenLine = regexp.MustCompile(`(?m)^    ([A-Za-z0-9_-]{43})$`)
	userID    = `[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`
	utc       = `2[0-9]{3}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z`
)

// printedToken is the one token in a run's stdout.
func printedToken(t *testing.T, out string) string {
	t.Helper()
	m := tokenLine.FindAllStringSubmatch(out, -1)
	if len(m) != 1 {
		t.Fatalf("no single token in stdout:\n%s", out)
	}
	return m[0][1]
}

// TestIntegrationBootstrapAdminPrintsATokenOnceAndRecordsEachRun: the bootstrap, a refused second one, a recovery
// and a refused recovery, with their exit codes, output and system log lines; a token only ever on stdout.
func TestIntegrationBootstrapAdminPrintsATokenOnceAndRecordsEachRun(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_admin", "api_reader", "api_identity")
	j := &fakeJournal{}
	useJournal(t, j, false)
	live := func(token, purpose string) bool {
		var ok bool
		db.Scan(`SELECT EXISTS (SELECT 1 FROM isp_auth.one_time_tokens
			WHERE token_sha256 = sha256(convert_to($1, 'UTF8')) AND purpose = $2 AND ended_at IS NULL)`,
			[]any{token, purpose}, &ok)
		return ok
	}
	var stderr strings.Builder

	code, out, errs := admin(config, "--username", "fictional.admin")
	stderr.WriteString(errs)
	if code != 0 || errs != "" {
		t.Fatalf("the bootstrap: exit %d, stderr %q", code, errs)
	}
	first := printedToken(t, out)
	if !regexp.MustCompile(`^isp-api: created platform_admin "fictional.admin" \(user ` + userID + `\)\.\n\n` +
		`One-time token, shown only now and valid until ` + utc + `:\n\n    ` + first + `\n\n` +
		`Log in once as "fictional.admin" with this token`).MatchString(out) {
		t.Errorf("stdout:\n%s", out)
	}
	if !live(first, "bootstrap") {
		t.Error("the printed token is not the one kept")
	}

	code, out, errs = admin(config, "--username", "second.admin")
	stderr.WriteString(errs)
	if code != 1 || out != "" ||
		errs != "isp-api: refused: an active platform_admin already exists; a lost one is recovered with --recover\n" {
		t.Errorf("a second bootstrap: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	code, out, errs = admin(config, "--username", "fictional.admin", "--recover")
	stderr.WriteString(errs)
	if code != 0 || errs != "" {
		t.Fatalf("the recovery: exit %d, stderr %q", code, errs)
	}
	second := printedToken(t, out)
	if !strings.HasPrefix(out, `isp-api: recovered platform_admin "fictional.admin" (user `) || second == first {
		t.Errorf("stdout:\n%s", out)
	}
	if live(first, "bootstrap") || !live(second, "recover") {
		t.Error("the recovery did not end the first token, or did not keep its own")
	}

	code, out, errs = admin(config, "--username", "nobody.here", "--recover")
	stderr.WriteString(errs)
	if code != 1 || out != "" || errs != "isp-api: refused: no account has this username\n" {
		t.Errorf("recovering an unknown name: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	want := []string{
		`notice: bootstrap-admin: created platform_admin "fictional.admin" \(user ` + userID +
			`\); a one-time token is valid until ` + utc,
		`notice: bootstrap-admin: refused: an active platform_admin already exists; a lost one is recovered with --recover`,
		`warning: bootstrap-admin --recover: recovered platform_admin "fictional.admin" \(user ` + userID +
			`\): the account is active, its password is cleared and its earlier one-time tokens have ended; ` +
			`a one-time token is valid until ` + utc,
		`warning: bootstrap-admin --recover: refused: no account has this username`,
	}
	if len(j.lines) != len(want) {
		t.Fatalf("the system log:\n%s", strings.Join(j.lines, "\n"))
	}
	for i, line := range j.lines {
		if !regexp.MustCompile("^" + want[i] + "$").MatchString(line) {
			t.Errorf("system log line %d: %s", i+1, line)
		}
	}
	for _, token := range []string{first, second} {
		if strings.Contains(stderr.String(), token) || strings.Contains(strings.Join(j.lines, "\n"), token) {
			t.Error("a token reached stderr or the system log")
		}
	}
}

// TestIntegrationBootstrapAdminFailures: a login without api_identity, no system log, a system log that takes no
// line, and a catalog without migration 18.
func TestIntegrationBootstrapAdminFailures(t *testing.T) {
	db := testpg.New(t, true)
	reader := adminConfig(t, db, "it_go_cmd_admin_reader", "api_reader")
	config := adminConfig(t, db, "it_go_cmd_admin", "api_reader", "api_identity")
	users := func() int {
		var n int
		db.Scan("SELECT count(*) FROM isp_catalog.users", nil, &n)
		return n
	}

	j := &fakeJournal{}
	useJournal(t, j, false)
	const privilege = "the login lacks a privilege of api_identity (SQLSTATE 42501)"
	if code, out, errs := admin(reader, "--username", "fictional.admin"); code != 1 || out != "" ||
		errs != "isp-api: the catalog cannot be used: "+privilege+"\n" {
		t.Errorf("without api_identity: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	if got := strings.Join(j.lines, "\n"); got != "err: bootstrap-admin: failed: "+privilege {
		t.Errorf("the system log: %s", got)
	}

	useJournal(t, &fakeJournal{}, true)
	if code, out, errs := admin(config, "--username", "fictional.admin"); code != 1 || out != "" ||
		errs != "isp-api: the system log cannot be opened, so nothing was changed\n" || users() != 0 {
		t.Errorf("without the system log: exit %d, stdout %q, stderr %q, %d users", code, out, errs, users())
	}

	// The change is made and the token shown, but the run fails, so that a script notices.
	useJournal(t, &fakeJournal{fail: true}, false)
	code, out, errs := admin(config, "--username", "fictional.admin")
	if code != 1 || errs != "isp-api: the system log did not take the record of this run\n" || users() != 1 {
		t.Errorf("a system log that takes no line: exit %d, stderr %q, %d users", code, errs, users())
	}
	printedToken(t, out)

	db.Exec("DROP SCHEMA isp_auth CASCADE")
	j = &fakeJournal{}
	useJournal(t, j, false)
	for _, c := range []struct {
		args  []string
		state string
	}{
		{[]string{"--username", "other.admin"}, "3F000"},
		{[]string{"--username", "fictional.admin", "--recover"}, "42P01"},
	} {
		want := "the database, schema or function is missing (migration 18 is needed) (SQLSTATE " + c.state + ")"
		if code, out, errs := admin(config, c.args...); code != 1 || out != "" ||
			errs != "isp-api: the catalog cannot be used: "+want+"\n" {
			t.Errorf("%v without migration 18: exit %d, stdout %q, stderr %q", c.args, code, out, errs)
		}
	}
	if len(j.lines) != 2 || !strings.HasPrefix(j.lines[0], "err: bootstrap-admin: failed: the database") ||
		!strings.HasPrefix(j.lines[1], "err: bootstrap-admin --recover: failed: the database") {
		t.Errorf("the system log:\n%s", strings.Join(j.lines, "\n"))
	}
}
