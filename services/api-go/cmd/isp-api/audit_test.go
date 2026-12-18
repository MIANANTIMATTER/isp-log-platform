package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/testpg"
)

// auditVerifyRun runs isp-api audit verify in this process: its exit code, stdout and stderr.
func auditVerifyRun(config string) (int, string, string) {
	var out, errs bytes.Buffer
	code := run([]string{"audit", "verify", "--config", config}, &out, &errs)
	return code, out.String(), errs.String()
}

// TestAuditVerifyChecksItsArgumentsFirst: usage, the config and the password file all exit 2 before the system log
// or the catalog is opened.
func TestAuditVerifyChecksItsArgumentsFirst(t *testing.T) {
	j := &fakeJournal{}
	useJournal(t, j, false)
	for _, args := range [][]string{
		{"audit"},
		{"audit", "check"},
		{"audit", "--config", example, "verify"},
		{"audit", "verify"},
		{"audit", "verify", "--config"},
		{"audit", "verify", "--config", example, "extra"},
		{"audit", "verify", "--config", example, "--username", "fictional.admin"},
	} {
		var out, errs bytes.Buffer
		code := run(args, &out, &errs)
		if code != 2 || out.Len() != 0 || !strings.Contains(errs.String(), "usage:") ||
			!strings.Contains(errs.String(), "isp-api audit verify --config PATH\n") {
			t.Errorf("%v: exit %d, stderr %q", args, code, errs.String())
		}
	}
	dir := t.TempDir()
	unsafe := exampleConfig(t, dir, freePort(t), freePort(t), noCatalog(t, dir, 0o644))
	for _, c := range []struct{ name, config, want string }{
		{"a missing config", "missing.yaml", "isp-api: "},
		{"an unsafe password file", unsafe, "must not be accessible to other users\n"},
	} {
		if code, out, errs := auditVerifyRun(c.config); code != 2 || out != "" || !strings.Contains(errs, c.want) {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", c.name, code, out, errs)
		}
	}
	if j.opened != 0 {
		t.Errorf("the system log was opened %d times", j.opened)
	}
}

// TestAuditVerifyWithoutPostgreSQL: a catalog that does not answer is a failure, in fixed words, and recorded; without
// the system log nothing is tried.
func TestAuditVerifyWithoutPostgreSQL(t *testing.T) {
	j := &fakeJournal{}
	useJournal(t, j, false)
	dir := t.TempDir()
	config := exampleConfig(t, dir, freePort(t), freePort(t), noCatalog(t, dir, 0o600))
	if code, out, errs := auditVerifyRun(config); code != 1 || out != "" ||
		errs != "isp-api: the chain could not be checked: PostgreSQL does not answer\n" {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errs)
	}
	if got := strings.Join(j.lines, "\n"); got != "err: audit verify: failed: PostgreSQL does not answer" {
		t.Errorf("the system log: %s", got)
	}
	useJournal(t, &fakeJournal{}, true)
	if code, out, errs := auditVerifyRun(config); code != 1 || out != "" ||
		errs != "isp-api: the system log cannot be opened, so the chain was not checked\n" {
		t.Errorf("without the system log: exit %d, stdout %q, stderr %q", code, out, errs)
	}
}

// appendRows appends n login rows, as the database's owner, and returns the newest's seq.
func appendRows(db *testpg.DB, n int) int64 {
	var seq int64
	for range n {
		db.Scan(`SELECT isp_audit.append('login', 'ok', NULL, 'fictional.user', NULL, NULL, NULL, NULL, NULL, NULL,
			NULL, '192.0.2.10')`, nil, &seq)
	}
	return seq
}

// hashOf is row seq's hash, in hex.
func hashOf(db *testpg.DB, seq int64) string {
	var hash string
	db.Scan("SELECT encode(hash, 'hex') FROM isp_audit.events WHERE seq = $1", []any{seq}, &hash)
	return hash
}

// verifiedRow is row seq as text: what it records, who asked, and the hash it links to.
func verifiedRow(db *testpg.DB, seq int64) string {
	var row string
	db.Scan(`SELECT concat_ws(' | ', action, outcome, result_count, criteria::text, coalesce(user_id::text, 'no user'),
		coalesce(username, 'no name'), coalesce(tenant_id, 'no tenant'), coalesce(request_id, 'no request'),
		coalesce(host(client_addr), 'no address'), encode(prev_hash, 'hex'))
		FROM isp_audit.events WHERE seq = $1`, []any{seq}, &row)
	return row
}

// eventCount is the number of rows in the chain.
func eventCount(db *testpg.DB) int {
	var n int
	db.Scan("SELECT count(*) FROM isp_audit.events", nil, &n)
	return n
}

// tamper runs a change as the table's owner, with its triggers off: what a superuser could do.
func tamper(db *testpg.DB, change string) {
	db.Exec("ALTER TABLE isp_audit.events DISABLE TRIGGER events_no_change", change,
		"ALTER TABLE isp_audit.events ENABLE TRIGGER events_no_change")
}

// checkLines compares the system log with want, line by line.
func checkLines(t *testing.T, j *fakeJournal, want ...string) {
	t.Helper()
	if strings.Join(j.lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("the system log:\n%s\nwant:\n%s", strings.Join(j.lines, "\n"), strings.Join(want, "\n"))
	}
}

// TestIntegrationAuditVerifyRecordsEachCheck: an empty chain, then one with rows: each check printed, recorded as an
// audit_verified row without an account, and written with the head to the system log; the read in a read-only
// transaction whose statement may run for an hour.
func TestIntegrationAuditVerifyRecordsEachCheck(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_audit", "api_identity", "audit_reader")
	j := &fakeJournal{}
	useJournal(t, j, false)
	var inside []string
	real := verifyChain
	verifyChain = func(ctx context.Context, r audit.Reader) (audit.Report, error) {
		rows, err := r.Query(ctx, `SELECT current_setting('statement_timeout') || ' '
			|| current_setting('transaction_read_only')`)
		if err != nil {
			return audit.Report{}, err
		}
		setting, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[string])
		if err != nil {
			return audit.Report{}, err
		}
		inside = append(inside, setting)
		return real(ctx, r)
	}
	t.Cleanup(func() { verifyChain = real })
	const nobody = " | no user | no name | no tenant | no request | no address | "

	code, out, errs := auditVerifyRun(config)
	if code != 0 || errs != "" ||
		out != "isp-api: the audit chain is intact: 0 rows.\nThis check is audit row seq 1.\n" {
		t.Errorf("an empty chain: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	want := `audit_verified | intact | 0 | {"breaks": 0, "head_seq": null, "head_hash": null, ` +
		`"first_break_seq": null, "first_break_reason": null}` + nobody + strings.Repeat("0", 64)
	if got := verifiedRow(db, 1); got != want {
		t.Errorf("the first check's row:\n%s\nwant:\n%s", got, want)
	}

	appendRows(db, 3)
	head := hashOf(db, 4)
	code, out, errs = auditVerifyRun(config)
	if code != 0 || errs != "" || out != "isp-api: the audit chain is intact: 4 rows.\nThe newest is seq 4, hash "+head+
		".\nThis check is audit row seq 5.\n" {
		t.Errorf("four rows: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	want = `audit_verified | intact | 4 | {"breaks": 0, "head_seq": 4, "head_hash": "` + head +
		`", "first_break_seq": null, "first_break_reason": null}` + nobody + head
	if got := verifiedRow(db, 5); got != want {
		t.Errorf("the second check's row:\n%s\nwant:\n%s", got, want)
	}
	checkLines(t, j, "notice: audit verify: intact: 0 rows; head none; recorded as seq 1",
		"notice: audit verify: intact: 4 rows; head seq 4 hash "+head+"; recorded as seq 5")
	if strings.Join(inside, ", ") != "1h on, 1h on" {
		t.Errorf("the read's statement_timeout and read-only setting: %v", inside)
	}

	// One row is the singular.
	db2 := testpg.New(t, true)
	appendRows(db2, 1)
	one := adminConfig(t, db2, "it_go_cmd_audit", "api_identity", "audit_reader")
	if code, out, _ := auditVerifyRun(one); code != 0 ||
		!strings.HasPrefix(out, "isp-api: the audit chain is intact: 1 row.\n") {
		t.Errorf("one row: exit %d, stdout %q", code, out)
	}
}

// TestIntegrationAuditVerifyFindsABreak: a changed row, then a removed one: exit 3, the first break named in words,
// and each check recorded and written to the system log as an error.
func TestIntegrationAuditVerifyFindsABreak(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_audit", "api_identity", "audit_reader")
	j := &fakeJournal{}
	useJournal(t, j, false)
	appendRows(db, 5)
	const change = " Change nothing in the database: docs/runbooks/audit.md says what to do.\n"

	tamper(db, "UPDATE isp_audit.events SET outcome = 'wrong_password' WHERE seq = 3")
	five := hashOf(db, 5)
	code, out, errs := auditVerifyRun(config)
	if code != 3 || errs != "" || out != "isp-api: the audit chain is broken at 1 of 5 rows.\n"+
		"The first is seq 3: its hash does not match its contents, so the row or its hash was changed.\n"+
		"The newest is seq 5, hash "+five+".\nThis check is audit row seq 6."+change {
		t.Errorf("a changed row: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	want := `audit_verified | broken | 5 | {"breaks": 1, "head_seq": 5, "head_hash": "` + five +
		`", "first_break_seq": 3, "first_break_reason": "hash"} | no user | no name | no tenant | no request | ` +
		`no address | ` + five
	if got := verifiedRow(db, 6); got != want {
		t.Errorf("the check's row:\n%s\nwant:\n%s", got, want)
	}

	tamper(db, "DELETE FROM isp_audit.events WHERE seq = 2")
	six := hashOf(db, 6)
	code, out, errs = auditVerifyRun(config)
	if code != 3 || errs != "" || out != "isp-api: the audit chain is broken at 1 of 5 rows.\n"+
		"The first is seq 3: its prev_hash is not the hash of the row before it, so a row before it was removed or "+
		"added, or its prev_hash was changed.\nThe newest is seq 6, hash "+six+".\n"+
		"This check is audit row seq 7."+change {
		t.Errorf("a removed row: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	checkLines(t, j,
		"err: audit verify: broken at 1 of 5 rows, the first seq 3 (hash); head seq 5 hash "+five+"; recorded as seq 6",
		"err: audit verify: broken at 1 of 5 rows, the first seq 3 (link); head seq 6 hash "+six+"; recorded as seq 7")
}

// TestIntegrationAuditVerifyFailures: a login without audit_reader, or without api_identity; no system log, or one that
// takes no line; a run interrupted by a signal; and a catalog without migration 20.
func TestIntegrationAuditVerifyFailures(t *testing.T) {
	db := testpg.New(t, true)
	writer := adminConfig(t, db, "it_go_cmd_audit_writer", "api_reader", "api_identity")
	reader := adminConfig(t, db, "it_go_cmd_audit_reader", "audit_reader")
	config := adminConfig(t, db, "it_go_cmd_audit", "api_identity", "audit_reader")
	j := &fakeJournal{}
	useJournal(t, j, false)
	reads, real := 0, verifyChain
	verifyChain = func(ctx context.Context, r audit.Reader) (audit.Report, error) {
		reads++
		return real(ctx, r)
	}
	t.Cleanup(func() { verifyChain = real })

	const notReader = "the login is not a member of audit_reader (SQLSTATE 42501)"
	if code, out, errs := auditVerifyRun(writer); code != 1 || out != "" ||
		errs != "isp-api: the chain could not be checked: "+notReader+"\n" || eventCount(db) != 0 {
		t.Errorf("without audit_reader: exit %d, stdout %q, stderr %q, %d rows", code, out, errs, eventCount(db))
	}
	// The check is made and printed, but not recorded, so the run fails.
	const notIdentity = "the login lacks a privilege of api_identity (SQLSTATE 42501)"
	if code, out, errs := auditVerifyRun(reader); code != 1 ||
		out != "isp-api: the audit chain is intact: 0 rows.\nThis check could not be recorded in the audit.\n" ||
		errs != "isp-api: the check could not be recorded in the audit: "+notIdentity+"\n" || eventCount(db) != 0 {
		t.Errorf("without api_identity: exit %d, stdout %q, stderr %q, %d rows", code, out, errs, eventCount(db))
	}

	// Without the system log the chain is not even read.
	useJournal(t, &fakeJournal{}, true)
	before := reads
	if code, out, errs := auditVerifyRun(config); code != 1 || out != "" ||
		errs != "isp-api: the system log cannot be opened, so the chain was not checked\n" || reads != before ||
		eventCount(db) != 0 {
		t.Errorf("without the system log: exit %d, stdout %q, stderr %q, %d reads, %d rows", code, out, errs,
			reads-before, eventCount(db))
	}
	// The check is made and recorded, but the run fails, so that a script notices.
	useJournal(t, &fakeJournal{fail: true}, false)
	if code, out, errs := auditVerifyRun(config); code != 1 ||
		out != "isp-api: the audit chain is intact: 0 rows.\nThis check is audit row seq 1.\n" ||
		errs != "isp-api: the system log did not take the record of this run\n" || eventCount(db) != 1 {
		t.Errorf("a system log that takes no line: exit %d, stdout %q, stderr %q, %d rows", code, out, errs,
			eventCount(db))
	}

	// A broken chain exits 3, even when the check cannot be recorded.
	useJournal(t, j, false)
	appendRows(db, 2)
	tamper(db, "UPDATE isp_audit.events SET result_count = 1 WHERE seq = 2")
	three := hashOf(db, 3)
	if code, out, errs := auditVerifyRun(reader); code != 3 || !strings.HasSuffix(out, "\nThis check could not be "+
		"recorded in the audit. Change nothing in the database: docs/runbooks/audit.md says what to do.\n") ||
		errs != "isp-api: the check could not be recorded in the audit: "+notIdentity+"\n" || eventCount(db) != 3 {
		t.Errorf("broken, without api_identity: exit %d, stdout %q, stderr %q, %d rows", code, out, errs,
			eventCount(db))
	}

	// A signal stops the read: interrupted, and nothing recorded.
	verifyChain = func(ctx context.Context, _ audit.Reader) (audit.Report, error) {
		if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
			return audit.Report{}, err
		}
		<-ctx.Done()
		return audit.Report{}, ctx.Err()
	}
	code, out, errs := auditVerifyRun(config)
	verifyChain = real
	if code != 1 || out != "" || errs != "isp-api: the chain could not be checked: interrupted\n" ||
		eventCount(db) != 3 {
		t.Errorf("a signal: exit %d, stdout %q, stderr %q, %d rows", code, out, errs, eventCount(db))
	}

	db.Exec("DROP SCHEMA isp_audit CASCADE")
	const missing = "the audit table is missing (migration 20 is needed) (SQLSTATE 42P01)"
	if code, out, errs := auditVerifyRun(config); code != 1 || out != "" ||
		errs != "isp-api: the chain could not be checked: "+missing+"\n" {
		t.Errorf("without migration 20: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	checkLines(t, j, "err: audit verify: failed: "+notReader,
		"notice: audit verify: intact: 0 rows; head none; not recorded: "+notIdentity,
		fmt.Sprintf("err: audit verify: broken at 1 of 3 rows, the first seq 2 (hash); head seq 3 hash %s; "+
			"not recorded: %s", three, notIdentity),
		"err: audit verify: failed: interrupted",
		"err: audit verify: failed: "+missing)
}
