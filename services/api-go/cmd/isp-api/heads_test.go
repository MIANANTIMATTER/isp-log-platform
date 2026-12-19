package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/testpg"
)

// headsOn is a head writer logged in to db as login, a member of groups, with its log.
func headsOn(t *testing.T, db *testpg.DB, login string, groups ...string) (*heads, *lockedBuffer) {
	t.Helper()
	file := db.Login(login, groups...)
	cat, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: login,
		PasswordFile: file, MaxConnections: 2}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cat.Close)
	logs := &lockedBuffer{}
	return &heads{db: cat.Pool(), logger: slog.New(slog.NewJSONHandler(logs, nil))}, logs
}

// headSeries is the heads' series.
func headSeries(h *heads) string {
	var b bytes.Buffer
	h.WriteMetrics(&b)
	return b.String()
}

// TestIntegrationTheAuditHeadGoesToTheSystemLog: an empty chain's head, then two with rows, each a notice; a
// system log that cannot be opened, or takes no line, and a login without audit_reader, each a failure logged with
// its cause and counted (part 2.5b4a); and the heads written are kept (part 2.5c2).
func TestIntegrationTheAuditHeadGoesToTheSystemLog(t *testing.T) {
	db := testpg.New(t, true)
	h, logs := headsOn(t, db, "it_go_cmd_heads", "audit_reader")
	j := &fakeJournal{}
	useJournal(t, j, false)
	ctx := context.Background()
	if !h.write(ctx) {
		t.Fatalf("an empty chain's head: %s", logs.String())
	}
	seq := appendRows(db, 3)
	if !h.write(ctx) {
		t.Fatalf("a chain's head: %s", logs.String())
	}
	checkLines(t, j, "notice: audit head: none", "notice: audit head: seq 3 hash "+hashOf(db, seq))
	if appendRows(db, 1); !h.write(ctx) {
		t.Fatalf("the next head: %s", logs.String())
	}
	checkLines(t, j, "notice: audit head: none", "notice: audit head: seq 3 hash "+hashOf(db, seq),
		"notice: audit head: seq 4 hash "+hashOf(db, 4))

	useJournal(t, &fakeJournal{fail: true}, false)
	if h.write(ctx) {
		t.Error("a system log that takes no line: written")
	}
	useJournal(t, &fakeJournal{}, true)
	if h.write(ctx) {
		t.Error("no system log: written")
	}
	useJournal(t, j, false)
	other, otherLogs := headsOn(t, db, "it_go_cmd_heads_no_reader", "api_reader", "api_identity")
	if other.write(ctx) {
		t.Error("without audit_reader: written")
	}
	if len(j.lines) != 3 {
		t.Errorf("the system log:\n%s", strings.Join(j.lines, "\n"))
	}
	want := `"msg":"audit head not written: the system log did not take it"`
	if got := strings.Count(logs.String(), want); got != 2 {
		t.Errorf("%d warnings for the system log:\n%s", got, logs.String())
	}
	want = `"msg":"audit head not written: the audit could not be read","reason":"missing_privileges"`
	if !strings.Contains(otherLogs.String(), want) {
		t.Errorf("the warning without audit_reader:\n%s", otherLogs.String())
	}
	if got := headSeries(h); got != "isp_api_audit_heads_total{result=\"written\"} 3\n"+
		"isp_api_audit_heads_total{result=\"failed\"} 2\n" {
		t.Errorf("the series:\n%s", got)
	}
	// The heads written are kept for the auditor's check, an empty chain's and those that failed not among them.
	kept := func() string {
		var all []string
		for _, head := range h.all() {
			all = append(all, fmt.Sprintf("%d:%x", head.Seq, head.Hash))
		}
		return strings.Join(all, " ")
	}
	want = "3:" + hashOf(db, 3) + " 4:" + hashOf(db, 4)
	if got := kept(); got != want || other.all() != nil {
		t.Errorf("the heads kept: %s, want %s; without audit_reader: %v", got, want, other.all())
	}
	if h.all()[0] = (audit.Head{}); kept() != want {
		t.Error("the heads kept can be changed from outside")
	}
	if got := headSeries(other); !strings.Contains(got, "isp_api_audit_heads_total{result=\"failed\"} 1\n") {
		t.Errorf("the series without audit_reader:\n%s", got)
	}
}

// TestIntegrationTheAuditHeadIsTriedAgain: a failed head is tried again after the retry, and a written one waits a
// whole round; the rounds stop with their context.
func TestIntegrationTheAuditHeadIsTriedAgain(t *testing.T) {
	db := testpg.New(t, true)
	h, logs := headsOn(t, db, "it_go_cmd_heads_later", "api_reader", "api_identity")
	j := &fakeJournal{}
	useJournal(t, j, false)
	appendRows(db, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.run(ctx, time.Hour, 20*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("no %s; the system log: %q; the log:\n%s", what, j.got(), logs.String())
			}
		}
	}
	// Two failures: it was tried again.
	waitFor("second failure", func() bool { return strings.Count(logs.String(), "audit could not be read") >= 2 })
	db.Exec("GRANT audit_reader TO it_go_cmd_heads_later")
	waitFor("head", func() bool { return len(j.got()) > 0 })
	time.Sleep(200 * time.Millisecond)
	if got := j.got(); len(got) != 1 || got[0] != "notice: audit head: seq 1 hash "+hashOf(db, 1) {
		t.Errorf("within the round after a written head, the system log has: %q", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the rounds did not stop with their context")
	}
}
