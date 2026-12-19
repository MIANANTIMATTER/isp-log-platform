package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/testpg"
)

// auditVerifyRun runs isp-api audit verify in this process, with any more arguments: its exit code, stdout and
// stderr.
func auditVerifyRun(config string, more ...string) (int, string, string) {
	var out, errs bytes.Buffer
	code := run(append([]string{"audit", "verify", "--config", config}, more...), &out, &errs)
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
		{"audit", "verify", "--config", example, "--heads"},
		{"audit", "verify", "--config", example, "--heads", ""},
	} {
		var out, errs bytes.Buffer
		code := run(args, &out, &errs)
		if code != 2 || out.Len() != 0 || !strings.Contains(errs.String(), "usage:") ||
			!strings.Contains(errs.String(), "isp-api audit verify --config PATH [--heads FILE]\n") {
			t.Errorf("%v: exit %d, stderr %q", args, code, errs.String())
		}
		if args[len(args)-1] == "" && !strings.Contains(errs.String(), "--heads needs a file, or - for stdin") {
			t.Errorf("an empty --heads: stderr %q", errs.String())
		}
	}
	// Heads that cannot be read, or none, are refused before anything opens.
	dir := t.TempDir()
	hash := strings.Repeat("0a", 32)
	many := &strings.Builder{}
	for seq := range maxHeads + 1 {
		fmt.Fprintf(many, "audit head: seq %d hash %s\n", seq+1, hash)
	}
	for _, c := range []struct{ name, heads, want string }{
		{"an empty file", "", "no head in it: give lines that hold one, such as the system log's audit head lines " +
			"(seq <n> hash <64 hex digits>)"},
		{"no head", "audit head: none\n-- No entries --\nseq 3 hash " + hash[:63] + "\nseq 3 hash " + hash + "0\n" +
			"seq 3 hash " + hash[:63] + "g\nseq -3 hash " + hash + "x\n3:" + hash + "\nsubseq 3 hash " + hash + "\n",
			"no head in it"},
		{"seq 0", "audit head: seq 0 hash " + hash + "\n", "line 1: seq 0 is not a seq of 1 or more"},
		{"a seq too big", "audit head: seq 2 hash " + hash + "\naudit head: seq 99999999999999999999 hash " + hash,
			"line 2: seq 99999999999999999999 is not a seq of 1 or more"},
		{"a line too long", "audit head: seq 2 hash " + hash + "\n" + strings.Repeat("x", maxHeadLine) + "\n",
			"a line is longer than 1048576 bytes"},
		{"too many heads", many.String(), "more than 100000 different heads: give fewer, such as those of a shorter " +
			"time"},
	} {
		heads := dir + "/heads"
		if err := os.WriteFile(heads, []byte(c.heads), 0o600); err != nil {
			t.Fatal(err)
		}
		code, out, errs := auditVerifyRun(example, "--heads", heads)
		if code != 2 || out != "" || errs != "isp-api: --heads "+heads+": "+c.want+"\n" &&
			!(c.want == "no head in it" && strings.HasPrefix(errs, "isp-api: --heads "+heads+": no head in it: ")) {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", c.name, code, out, errs)
		}
	}
	if code, out, errs := auditVerifyRun(example, "--heads", dir+"/missing"); code != 2 || out != "" ||
		errs != "isp-api: --heads "+dir+"/missing: open "+dir+"/missing: no such file or directory\n" {
		t.Errorf("a missing file: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	useStdin(t, "audit head: none\n")
	if code, out, errs := auditVerifyRun(example, "--heads", "-"); code != 2 || out != "" ||
		!strings.HasPrefix(errs, "isp-api: --heads -: no head in it: ") {
		t.Errorf("no head on stdin: exit %d, stdout %q, stderr %q", code, out, errs)
	}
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

// useStdin gives text to --heads - for the test.
func useStdin(t *testing.T, text string) {
	t.Helper()
	real := stdin
	stdin = strings.NewReader(text)
	t.Cleanup(func() { stdin = real })
}

// TestReadHeads: the heads in the lines isp-api writes, each different one once, in the order first seen; the rest
// of each line skipped.
func TestReadHeads(t *testing.T) {
	hash := func(b byte) string { return strings.Repeat(fmt.Sprintf("%02x", b), 32) }
	useStdin(t, strings.Join([]string{
		"Dec 18 10:00:00 server isp-api[812]: audit head: seq 5 hash " + hash(0x5a),
		"audit verify: intact: 4 rows; heads given 1, not held 0; head seq 4 hash " + hash(4) + "; recorded as seq 6",
		"The newest is seq 7, hash " + strings.ToUpper(hash(0x7c)) + ".",
		"The newest is seq 6, hash " + hash(6) + ".",
		"audit verify: broken at 1 of 5 rows, the first seq 3 (hash); head seq 5 hash " + hash(0x5a) + "; recorded " +
			"as seq 9",
		"audit head: none",
		"audit head: seq 007 hash " + hash(0x7c),
		"audit head: seq 5 hash " + hash(0x5b) + " and seq 8 hash " + hash(8),
		"\r",
	}, "\r\n"))
	heads, err := readHeads("-")
	var got []string
	for _, h := range heads {
		got = append(got, fmt.Sprintf("%d:%x", h.Seq, h.Hash))
	}
	want := []string{"5:" + hash(0x5a), "4:" + hash(4), "7:" + hash(0x7c), "6:" + hash(6), "5:" + hash(0x5b),
		"8:" + hash(8)}
	if err != nil || strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("%v, %v; want %v", got, err, want)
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
	verifyChain = func(ctx context.Context, r audit.Reader, given []audit.Head) (audit.Report, error) {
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
		return real(ctx, r, given)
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

// TestIntegrationAuditVerifyChecksTheHeadsGiven: heads kept elsewhere, from a file or piped in, that the chain holds;
// then the newest rows cut off, a head's row removed, and another hash at a head's seq: exit 0 only while the chain
// holds every head, which is said in words, in the recorded row and in the system log; and a break with the heads
// held still exits 3.
func TestIntegrationAuditVerifyChecksTheHeadsGiven(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_audit", "api_identity", "audit_reader")
	j := &fakeJournal{}
	useJournal(t, j, false)
	appendRows(db, 5)
	two, three, four, five := hashOf(db, 2), hashOf(db, 3), hashOf(db, 4), hashOf(db, 5)
	heads := t.TempDir() + "/heads"
	give := func(lines ...string) {
		if err := os.WriteFile(heads, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const change = " Change nothing in the database: docs/runbooks/audit.md says what to do.\n"
	const nobody = " | no user | no name | no tenant | no request | no address | "

	give("Dec 18 10:00:00 server isp-api[812]: audit head: seq 5 hash " + strings.ToUpper(five))
	code, out, errs := auditVerifyRun(config, "--heads", heads)
	if code != 0 || errs != "" || out != "isp-api: the audit chain is intact: 5 rows.\n"+
		"The head given, seq 5, is in the chain, with the same hash.\nThe newest is seq 5, hash "+five+".\n"+
		"This check is audit row seq 6.\n" {
		t.Errorf("one head held: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	want := `audit_verified | intact | 5 | {"heads": {"given": 1, "newest": 5, "not_held": 0, ` +
		`"first_not_held": null, "first_not_held_seq": null, "first_not_held_hash": null}, "breaks": 0, ` +
		`"head_seq": 5, "head_hash": "` + five + `", "first_break_seq": null, "first_break_reason": null}` + nobody +
		five
	if got := verifiedRow(db, 6); got != want {
		t.Errorf("the check's row:\n%s\nwant:\n%s", got, want)
	}

	// The system log's lines piped in, that check's among them: each head once.
	six := hashOf(db, 6)
	useStdin(t, strings.Join(append(slices.Clone(j.got()), "audit head: seq 2 hash "+two, "audit head: seq 3 hash "+
		three, "audit head: none", "audit head: seq 4 hash "+four, "audit head: seq 5 hash "+five), "\n"))
	code, out, errs = auditVerifyRun(config, "--heads", "-")
	if code != 0 || errs != "" || out != "isp-api: the audit chain is intact: 6 rows.\n"+
		"All 4 heads given, the newest seq 5, are in the chain, with the same hash.\n"+
		"The newest is seq 6, hash "+six+".\nThis check is audit row seq 7.\n" {
		t.Errorf("heads held: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	// The newest rows cut off: the chain alone verifies, the heads show the cut.
	tamper(db, "DELETE FROM isp_audit.events WHERE seq >= 5")
	give("audit head: seq 4 hash "+four, "audit head: seq 5 hash "+five)
	code, out, errs = auditVerifyRun(config, "--heads", heads)
	if code != 3 || errs != "" || out != "isp-api: the audit chain does not hold every head given: 4 rows.\n"+
		"1 of the 2 heads given is not in the chain as given. The first, seq 5, is past the chain's newest row, so "+
		"the newest rows were cut off.\nThe newest is seq 4, hash "+four+".\nThis check is audit row seq 8."+change {
		t.Errorf("cut off: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	want = `audit_verified | broken | 4 | {"heads": {"given": 2, "newest": 5, "not_held": 1, "first_not_held": ` +
		`"missing", "first_not_held_seq": 5, "first_not_held_hash": "` + five + `"}, "breaks": 0, "head_seq": 4, ` +
		`"head_hash": "` + four + `", "first_break_seq": null, "first_break_reason": null}` + nobody + four
	if got := verifiedRow(db, 8); got != want {
		t.Errorf("the check's row:\n%s\nwant:\n%s", got, want)
	}

	// Rows added after the cut, here that check's: the head's seq is inside the chain, with no row.
	eight := hashOf(db, 8)
	code, out, errs = auditVerifyRun(config, "--heads", heads)
	if code != 3 || errs != "" || out != "isp-api: the audit chain does not hold every head given: 5 rows.\n"+
		"1 of the 2 heads given is not in the chain as given. The first, seq 5, is not in the chain, so its row was "+
		"removed.\nThe newest is seq 8, hash "+eight+".\nThis check is audit row seq 9."+change {
		t.Errorf("removed: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	// Another hash at the head's seq.
	nine := hashOf(db, 9)
	give("audit head: seq 4 hash " + five)
	code, out, errs = auditVerifyRun(config, "--heads", heads)
	if code != 3 || errs != "" || out != "isp-api: the audit chain does not hold the head given: 6 rows.\n"+
		"The head given, seq 4, has another hash in the chain, so the chain was rewritten up to it.\n"+
		"The newest is seq 9, hash "+nine+".\nThis check is audit row seq 10."+change {
		t.Errorf("changed: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	// A break, with the head held: the break comes first, and the run exits 3.
	tamper(db, "UPDATE isp_audit.events SET outcome = 'wrong_password' WHERE seq = 2")
	ten := hashOf(db, 10)
	give("audit head: seq 10 hash " + ten)
	code, out, errs = auditVerifyRun(config, "--heads", heads)
	if code != 3 || errs != "" || out != "isp-api: the audit chain is broken at 1 of 7 rows.\n"+
		"The first is seq 2: its hash does not match its contents, so the row or its hash was changed.\n"+
		"The head given, seq 10, is in the chain, with the same hash.\n"+
		"The newest is seq 10, hash "+ten+".\nThis check is audit row seq 11."+change {
		t.Errorf("a break, the head held: exit %d, stdout %q, stderr %q", code, out, errs)
	}

	// A break, and heads not held: the first of them by seq, and the plural.
	eleven := hashOf(db, 11)
	give("audit head: seq 5 hash "+five, "audit head: seq 3 hash "+three, "audit head: seq 4 hash "+five)
	code, out, errs = auditVerifyRun(config, "--heads", heads)
	if code != 3 || errs != "" || out != "isp-api: the audit chain is broken at 1 of 8 rows.\n"+
		"The first is seq 2: its hash does not match its contents, so the row or its hash was changed.\n"+
		"2 of the 3 heads given are not in the chain as given. The first, seq 4, has another hash in the chain, so "+
		"the chain was rewritten up to it.\nThe newest is seq 11, hash "+eleven+".\nThis check is audit row seq 12."+
		change {
		t.Errorf("a break, heads not held: exit %d, stdout %q, stderr %q", code, out, errs)
	}
	checkLines(t, j,
		"notice: audit verify: intact: 5 rows; heads given 1, not held 0; head seq 5 hash "+five+"; recorded as seq 6",
		"notice: audit verify: intact: 6 rows; heads given 4, not held 0; head seq 6 hash "+six+"; recorded as seq 7",
		"err: audit verify: broken: 4 rows; heads given 2, not held 1, the first seq 5 (missing); head seq 4 hash "+
			four+"; recorded as seq 8",
		"err: audit verify: broken: 5 rows; heads given 2, not held 1, the first seq 5 (missing); head seq 8 hash "+
			eight+"; recorded as seq 9",
		"err: audit verify: broken: 6 rows; heads given 1, not held 1, the first seq 4 (changed); head seq 9 hash "+
			nine+"; recorded as seq 10",
		"err: audit verify: broken at 1 of 7 rows, the first seq 2 (hash); heads given 1, not held 0; head seq 10 "+
			"hash "+ten+"; recorded as seq 11",
		"err: audit verify: broken at 1 of 8 rows, the first seq 2 (hash); heads given 3, not held 2, the first seq 4 "+
			"(changed); head seq 11 hash "+eleven+"; recorded as seq 12")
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
	verifyChain = func(ctx context.Context, r audit.Reader, given []audit.Head) (audit.Report, error) {
		reads++
		return real(ctx, r, given)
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
	verifyChain = func(ctx context.Context, _ audit.Reader, _ []audit.Head) (audit.Report, error) {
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
