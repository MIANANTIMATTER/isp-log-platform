package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"log/syslog"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
)

// journal is the system log, where bootstrap-admin records each run's outcome: facility auth, tag isp-api, so on
// systemd the journal. No line holds a token.
type journal interface {
	Notice(line string) error
	Warning(line string) error
	Err(line string) error
	Close() error
}

// openJournal opens the system log; tests replace it.
var openJournal = func() (journal, error) { return dialJournal("", "") }

// dialJournal opens a syslog writer for facility auth; "" and "" are the local system log.
func dialJournal(network, address string) (journal, error) {
	return syslog.Dial(network, address, syslog.LOG_AUTH|syslog.LOG_NOTICE, "isp-api")
}

// adminTimeout bounds one run, connecting included.
const adminTimeout = time.Minute

// failures name what stopped a run, in fixed words: never the server's message.
var failures = map[catalog.Reason]string{
	catalog.Unreachable:       "PostgreSQL does not answer",
	catalog.LoginRefused:      "the login was refused",
	catalog.MissingPrivileges: "the login lacks a privilege of api_identity",
	catalog.SchemaNotReady:    "the database, schema or function is missing (migration 19 is needed)",
	catalog.TimedOut:          "no answer in time",
	catalog.PasswordFile:      "the password file cannot be read",
}

// bootstrapAdmin makes the first platform_admin, or with --recover gives an existing one a way back (ADR 0031,
// decision 3; internal/accounts). It logs in as api.user, as isp-api does. The one-time token is written to stdout
// only, once; every outcome is a line in the system log, and without the system log nothing is changed.
func bootstrapAdmin(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("bootstrap-admin", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "the platform config (platform.yaml)")
	username := flags.String("username", "", "the platform_admin's username")
	recovering := flags.Bool("recover", false, "give an existing platform_admin who cannot log in a new one-time token")
	if err := flags.Parse(args); err != nil || *path == "" || *username == "" || flags.NArg() != 0 {
		usage(stderr)
		return 2
	}
	if err := accounts.CheckUsername(*username); err != nil {
		fmt.Fprintf(stderr, "isp-api: %v\n", err)
		return 2
	}
	settings, err := config.Load(*path)
	if err != nil {
		fmt.Fprintf(stderr, "isp-api: %v\n", err)
		return 2
	}
	cat, err := catalog.Open(settings.Catalog, slog.New(slog.DiscardHandler))
	if err != nil {
		fmt.Fprintf(stderr, "isp-api: %v\n", err)
		return 2
	}
	defer cat.Close()
	sysLog, err := openJournal()
	if err != nil {
		fmt.Fprintln(stderr, "isp-api: the system log cannot be opened, so nothing was changed")
		return 1
	}
	defer sysLog.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	what, record, act := "bootstrap-admin", sysLog.Notice, accounts.Bootstrap
	if *recovering {
		// A recovery is meant to be noticed: a warning, and from part 2.5 an audit row and an alert email.
		what, record, act = "bootstrap-admin --recover", sysLog.Warning, accounts.Recover
	}
	tok, err := act(ctx, cat.Pool(), *username)
	if err != nil {
		// A refusal's line does not name the account, as for a failed login.
		if accounts.Refused(err) {
			fmt.Fprintf(stderr, "isp-api: refused: %v\n", err)
			note(record, what+": refused: "+err.Error(), stderr)
			return 1
		}
		failure := describe(err)
		fmt.Fprintf(stderr, "isp-api: the catalog cannot be used: %s\n", failure)
		note(sysLog.Err, what+": failed: "+failure, stderr)
		return 1
	}

	expires := tok.ExpiresAt.UTC().Format(time.RFC3339)
	done := fmt.Sprintf("created platform_admin %q (user %s)", *username, tok.UserID)
	if *recovering {
		done = fmt.Sprintf("recovered platform_admin %q (user %s): the account is active, its password is cleared "+
			"and its earlier one-time tokens have ended", *username, tok.UserID)
	}
	recorded := note(record, fmt.Sprintf("%s: %s; a one-time token is valid until %s", what, done, expires), stderr)
	_, err = fmt.Fprintf(stdout, "isp-api: %s.\n\nOne-time token, shown only now and valid until %s:\n\n    %s\n\n"+
		"Log in once as %q with this token in place of a password, then set a new password. Only the token's\n"+
		"SHA-256 is kept: if it is lost or runs out, run isp-api bootstrap-admin --recover for this account.\n",
		done, expires, tok.Text, *username)
	if err != nil {
		fmt.Fprintln(stderr, "isp-api: the token could not be written; run isp-api bootstrap-admin --recover for this account")
		return 1
	}
	if !recorded {
		return 1
	}
	return 0
}

// note writes line to the system log, and says on stderr when it could not.
func note(write func(string) error, line string, stderr io.Writer) bool {
	if err := write(line); err != nil {
		fmt.Fprintln(stderr, "isp-api: the system log did not take the record of this run")
		return false
	}
	return true
}

// describe names a failure of bootstrap-admin in fixed words, with the SQLSTATE when PostgreSQL gave one.
func describe(err error) string { return describeWith(failures, "the change failed", err) }

// describeWith names a failure by its class's words in texts, or otherwise, with the SQLSTATE when PostgreSQL gave
// one.
func describeWith(texts map[catalog.Reason]string, otherwise string, err error) string {
	text, ok := texts[catalog.Classify(err)]
	if !ok {
		text = otherwise
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		text += " (SQLSTATE " + pgErr.Code + ")"
	}
	return text
}
