package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/mail"
)

// mailTimeout bounds a recovery's alert email, so that no relay keeps the token from whoever recovers the admin for
// longer; tests shorten it.
var mailTimeout = 20 * time.Second

// recovery is what a recovery's alert email tells. It has no token, so the email cannot hold one.
type recovery struct {
	username, userID string
	at, expires      time.Time
	seq              int64 // its audit row
}

// tellOfRecovery sends a recovery's alert email (ADR 0031 decision 3, part 2.5b5) and writes what came of it to the
// system log and, unless the relay took it for every address, to stderr. It says whether the relay did and the system
// log has it. A signal does not stop it: whoever recovers an admin cannot keep the email back with ^C.
func tellOfRecovery(n config.Notice, r recovery, what string, sysLog journal, stderr io.Writer) bool {
	taken, err := 0, errors.New(n.Nobody)
	if n.Nobody == "" {
		ctx, cancel := context.WithTimeout(context.Background(), mailTimeout)
		defer cancel()
		taken, err = mail.Send(ctx, n.SMTP, n.Step, r.email(n, hostname()))
	}
	if err == nil {
		return note(sysLog.Notice, what+": alert email handed to the relay for "+whom(n), stderr)
	}
	came := "not sent"
	if taken > 0 {
		came = fmt.Sprintf("handed to the relay for only %d of %s", taken, whom(n))
	}
	fmt.Fprintf(stderr, "isp-api: the recovery was made, but its alert email was %s: %v. Tell the NOC and the other "+
		"admins yourself.\n", came, err)
	note(sysLog.Err, what+": alert email "+came+": "+err.Error(), stderr)
	return false
}

// whom names who gets a recovery's alert email: how many addresses, and their groups; or nobody, and why.
func whom(n config.Notice) string {
	switch {
	case n.Nobody != "":
		return "nobody: " + n.Nobody
	case len(n.To) == 1:
		return "1 address (" + strings.Join(n.Groups, ", ") + ")"
	}
	return fmt.Sprintf("%d addresses (%s)", len(n.To), strings.Join(n.Groups, ", "))
}

// email is the alert email, sent from host.
func (r recovery) email(n config.Notice, host string) mail.Message {
	const form = "2006-01-02 15:04:05 MST"
	at := r.at.UTC().Format(form)
	if zone, err := time.LoadLocation(n.Zone); err == nil {
		at = r.at.In(zone).Format(form) + " (" + at + ")"
	}
	return mail.Message{
		From: n.From, To: n.To, Date: r.at,
		ID:      fmt.Sprintf("%d.%d@isp-api", r.at.UnixMilli(), r.seq),
		Subject: fmt.Sprintf("[WARNING] platform_admin %s recovered on %s", r.username, host),
		Body: fmt.Sprintf(`A platform_admin account was recovered with isp-api bootstrap-admin --recover.

Account:   %s (user %s)
Time:      %s
Server:    %s
Audit row: seq %d

The account is active, its password is cleared, and its earlier one-time
tokens and sessions have ended. Whoever ran the command gets a new one-time
token, valid until %s. It is not in this email.

The command needs root on the server. If nobody on your team ran it, treat
this as a security incident. Its lines in the system log, on the server:
  journalctl -t isp-api --facility=auth --since -1h

Sent by isp-api.
`, r.username, r.userID, at, host, r.seq, r.expires.UTC().Format(form)),
	}
}

// hostname names the server in the email.
func hostname() string {
	name, err := os.Hostname()
	if err != nil {
		name = ""
	}
	return forHeader(name)
}

// forHeader is a server's name in characters a header may hold: mail.Send refuses others.
func forHeader(name string) string {
	if name == "" {
		return "an unnamed server"
	}
	return strings.Map(func(c rune) rune {
		if c < ' ' || c > '~' {
			return '?'
		}
		return c
	}, name)
}
