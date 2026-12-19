package main

import (
	"bytes"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/mail"
	"isp-log-platform/services/api-go/internal/testpg"
	"isp-log-platform/services/api-go/internal/testsmtp"
)

// fictionalRecovery is a recovery, and theNotice how two groups are told of it through relay.
var fictionalRecovery = recovery{username: "fictional.admin", userID: "00000000-0000-4000-8000-000000000001",
	at: time.Date(2026, 12, 19, 15, 15, 3, 0, time.UTC), expires: time.Date(2026, 12, 19, 15, 45, 2, 0, time.UTC), seq: 4}

func theNotice(relay netip.AddrPort) config.Notice {
	return config.Notice{SMTP: relay, From: "isp-monitor@isp.example", Step: 15 * time.Second, Zone: "Asia/Karachi",
		Groups: []string{"noc", "management"}, To: []string{"management@isp.example", "noc@isp.example"}}
}

// TestTheRecoverysEmail: word for word, its time in the config's zone and in UTC, or in UTC alone when this machine
// does not know the zone.
func TestTheRecoverysEmail(t *testing.T) {
	want := mail.Message{From: "isp-monitor@isp.example", To: []string{"management@isp.example", "noc@isp.example"},
		Subject: "[WARNING] platform_admin fictional.admin recovered on log-server",
		Date:    fictionalRecovery.at, ID: "1797693303000.4@isp-api",
		Body: `A platform_admin account was recovered with isp-api bootstrap-admin --recover.

Account:   fictional.admin (user 00000000-0000-4000-8000-000000000001)
Time:      2026-12-19 20:15:03 PKT (2026-12-19 15:15:03 UTC)
Server:    log-server
Audit row: seq 4

The account is active, its password is cleared, and its earlier one-time
tokens and sessions have ended. Whoever ran the command gets a new one-time
token, valid until 2026-12-19 15:45:02 UTC. It is not in this email.

The command needs root on the server. If nobody on your team ran it, treat
this as a security incident. Its lines in the system log, on the server:
  journalctl -t isp-api --facility=auth --since -1h

Sent by isp-api.
`}
	n := theNotice(netip.AddrPort{})
	if got := fictionalRecovery.email(n, "log-server"); !reflect.DeepEqual(got, want) {
		t.Errorf("the email:\n%+v\nwant:\n%+v", got, want)
	}
	n.Zone = "Fictional/Nowhere"
	want.Body = strings.Replace(want.Body, "2026-12-19 20:15:03 PKT (2026-12-19 15:15:03 UTC)",
		"2026-12-19 15:15:03 UTC", 1)
	if got := fictionalRecovery.email(n, "log-server"); !reflect.DeepEqual(got, want) {
		t.Errorf("with an unknown zone:\n%+v\nwant:\n%+v", got, want)
	}
	for name, want := range map[string]string{"log-server.isp.example": "log-server.isp.example",
		"": "an unnamed server", "Zoë's server\n\x7f": "Zo?'s server??"} {
		if got := forHeader(name); got != want {
			t.Errorf("a server named %q: %q", name, got)
		}
	}
}

// answering is the usual relay, but for one line.
func answering(at, reply string) func(string) string {
	return func(line string) string {
		if line == at {
			return reply
		}
		return testsmtp.OK(line)
	}
}

// TestTellOfRecovery: what the relay did with the email, in the system log and on stderr.
func TestTellOfRecovery(t *testing.T) {
	const tell = ". Tell the NOC and the other admins yourself.\n"
	const refused = "the relay refused an address (550)"
	const partly = "handed to the relay for only 1 of 2 addresses (noc, management): " + refused
	for _, c := range []struct {
		name         string
		answer       func(string) string // nil: nothing listens
		nobody       string
		journalFails bool
		told         bool
		line, errs   string
		mails        int
	}{
		{name: "every address", answer: testsmtp.OK, told: true, mails: 1,
			line: "notice: a run: alert email handed to the relay for 2 addresses (noc, management)"},
		{name: "one address refused", answer: answering("RCPT TO:<noc@isp.example>", "550 no"), mails: 1,
			line: "err: a run: alert email " + partly,
			errs: "isp-api: the recovery was made, but its alert email was " + partly + tell},
		{name: "every address refused", answer: func(line string) string {
			if strings.HasPrefix(line, "RCPT") {
				return "550 no"
			}
			return testsmtp.OK(line)
		}, line: "err: a run: alert email not sent: " + refused,
			errs: "isp-api: the recovery was made, but its alert email was not sent: " + refused + tell},
		{name: "no relay", line: "err: a run: alert email not sent: the relay 127.0.0.1:1 does not answer",
			errs: "isp-api: the recovery was made, but its alert email was not sent: the relay 127.0.0.1:1 does not answer" +
				tell},
		{name: "nobody to tell", answer: testsmtp.OK, nobody: "monitor.email is not set",
			line: "err: a run: alert email not sent: monitor.email is not set",
			errs: "isp-api: the recovery was made, but its alert email was not sent: monitor.email is not set" + tell},
		{name: "a system log that takes no line", answer: testsmtp.OK, journalFails: true, mails: 1,
			errs: "isp-api: the system log did not take the record of this run\n"},
	} {
		relay := &testsmtp.Relay{Addr: netip.MustParseAddrPort("127.0.0.1:1")}
		if c.answer != nil {
			relay = testsmtp.New(t, c.answer)
		}
		n := theNotice(relay.Addr)
		if c.nobody != "" {
			n.Nobody, n.To = c.nobody, nil
		}
		j := &fakeJournal{fail: c.journalFails}
		var errs bytes.Buffer
		if told := tellOfRecovery(n, fictionalRecovery, "a run", j, &errs); told != c.told || errs.String() != c.errs ||
			strings.Join(j.lines, "\n") != c.line {
			t.Errorf("%s: %t, stderr %q, the system log %q", c.name, told, errs.String(), j.lines)
		}
		if got := len(relay.Mails()); got != c.mails {
			t.Errorf("%s: the relay took %d emails, want %d", c.name, got, c.mails)
		}
	}
}

// TestNoRelayKeepsTheTokenForLong: the whole email ends with mailTimeout, however long a step may take.
func TestNoRelayKeepsTheTokenForLong(t *testing.T) {
	old := mailTimeout
	mailTimeout = 100 * time.Millisecond
	t.Cleanup(func() { mailTimeout = old })
	relay := testsmtp.New(t, answering("", testsmtp.Silent))
	j := &fakeJournal{}
	var errs bytes.Buffer
	start := time.Now()
	told := tellOfRecovery(theNotice(relay.Addr), fictionalRecovery, "a run", j, &errs)
	if took := time.Since(start); told || took > 10*time.Second {
		t.Errorf("a silent relay: %t after %v", told, took)
	}
	checkLines(t, j, "err: a run: alert email not sent: the relay gave no answer to the connection in time")
}

// TestIntegrationARecoveryIsEmailedBeforeItsTokenIsShown: when the relay has the email, the recovery is committed
// with its audit row and in the system log, and its token is not shown yet; ^C then does not stop it. The email
// names the account and has no token.
func TestIntegrationARecoveryIsEmailedBeforeItsTokenIsShown(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_recovery", "api_reader", "api_identity")
	j := &fakeJournal{}
	useJournal(t, j, false)
	if code, _, errs := admin(config, "--username", "fictional.admin"); code != 0 {
		t.Fatalf("the bootstrap: exit %d, stderr %q", code, errs)
	}
	var user string
	db.Scan("SELECT user_id::text FROM isp_catalog.users WHERE username = 'fictional.admin'", nil, &user)

	var out, errs lockedBuffer
	var shown, rows string
	var logged []string
	relay := testsmtp.New(t, func(line string) string {
		if line == "" {
			shown, rows, logged = out.String(), bootstrapRows(db), j.got()
			if err := syscall.Kill(syscall.Getpid(), syscall.SIGINT); err != nil {
				t.Error(err)
			}
			time.Sleep(100 * time.Millisecond) // time for the signal to stop the email, if it could
		}
		return testsmtp.OK(line)
	})
	code := run([]string{"bootstrap-admin", "--config", emailing(t, config, relay.Addr), "--username", "fictional.admin",
		"--recover"}, &out, &errs)
	if code != 0 || errs.String() != "" {
		t.Errorf("the recovery: exit %d, stderr %q", code, errs.String())
	}
	if shown != "" {
		t.Errorf("shown before the email: %q", shown)
	}
	if !strings.HasSuffix(rows, "\n2 | bootstrap | recovered | "+user+" | fictional.admin | no criteria") {
		t.Errorf("the audit before the email:\n%s", rows)
	}
	if len(logged) != 2 || !strings.HasPrefix(logged[1], "warning: bootstrap-admin --recover: recovered platform_admin ") {
		t.Errorf("the system log before the email: %q", logged)
	}

	var expires string
	db.Scan(`SELECT to_char(expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS "UTC"') FROM isp_auth.one_time_tokens
		WHERE purpose = 'recover' AND ended_at IS NULL`, nil, &expires)
	mails := relay.Mails()
	if len(mails) != 1 || mails[0].From != "isp-monitor@isp.example" ||
		!slices.Equal(mails[0].To, []string{"management@isp.example", "noc@isp.example"}) {
		t.Fatalf("the relay took %+v", mails)
	}
	for _, want := range []string{"Subject: [WARNING] platform_admin fictional.admin recovered on " + hostname() + "\r\n",
		"\r\nAccount:   fictional.admin (user " + user + ")\r\n", "\r\nAudit row: seq 2\r\n",
		"valid until " + expires + ". It is not in this email.\r\n"} {
		if !strings.Contains(mails[0].Data, want) {
			t.Errorf("the email has no %q:\n%s", want, mails[0].Data)
		}
	}
	if strings.Contains(mails[0].Data, printedToken(t, out.String())) {
		t.Error("the token is in the email")
	}
	m := regexp.MustCompile(`\r\nTime:      .* PKT \((.*)\)\r\n`).FindStringSubmatch(mails[0].Data)
	if m == nil {
		t.Fatalf("no time in the email:\n%s", mails[0].Data)
	}
	if at, err := time.Parse("2006-01-02 15:04:05 MST", m[1]); err != nil || time.Since(at).Abs() > time.Minute {
		t.Errorf("the email's time is %s: %v", m[1], err)
	}
}

// TestIntegrationARecoveryStandsWithoutItsEmail: with a relay that does not answer, that refuses one address, or with
// no email settings, the account is recovered and its token shown, and the run exits 1.
func TestIntegrationARecoveryStandsWithoutItsEmail(t *testing.T) {
	db := testpg.New(t, true)
	config := adminConfig(t, db, "it_go_cmd_recovery_alone", "api_reader", "api_identity")
	j := &fakeJournal{}
	useJournal(t, j, false)
	if code, _, errs := admin(config, "--username", "fictional.admin"); code != 0 {
		t.Fatalf("the bootstrap: exit %d, stderr %q", code, errs)
	}
	relay := testsmtp.New(t, answering("RCPT TO:<noc@isp.example>", "550 no"))
	for _, c := range []struct{ name, config, came string }{
		{"no relay", config, "not sent: the relay 127.0.0.1:1 does not answer"},
		{"one address refused", emailing(t, config, relay.Addr),
			"handed to the relay for only 1 of 2 addresses (noc, management): the relay refused an address (550)"},
		{"no email settings", changed(t, config, t.TempDir(), map[string]string{"  email: ": "  no_email: "}),
			"not sent: monitor.email is not set"},
	} {
		code, out, errs := admin(c.config, "--username", "fictional.admin", "--recover")
		if code != 1 || errs != "isp-api: the recovery was made, but its alert email was "+c.came+
			". Tell the NOC and the other admins yourself.\n" {
			t.Errorf("%s: exit %d, stderr %q", c.name, code, errs)
		}
		var live bool
		db.Scan(`SELECT EXISTS (SELECT 1 FROM isp_auth.one_time_tokens
			WHERE token_sha256 = sha256(convert_to($1, 'UTF8')) AND purpose = 'recover' AND ended_at IS NULL)`,
			[]any{printedToken(t, out)}, &live)
		if !live {
			t.Errorf("%s: the printed token is not the one kept", c.name)
		}
		if lines := j.got(); lines[len(lines)-1] != "err: bootstrap-admin --recover: alert email "+c.came {
			t.Errorf("%s: the system log: %q", c.name, lines)
		}
	}
}
