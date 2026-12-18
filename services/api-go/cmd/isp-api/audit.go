package main

import (
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
)

// verifyTimeout bounds one check, the read and the row together. Nothing is removed from the audit (ADR 0031,
// decision 12), so the chain only grows; it is read in one statement, whose statement_timeout is raised to this.
const verifyTimeout = time.Hour

// exitBroken is audit verify's exit code for a broken chain: not 1, so that a timer or a script can tell a broken
// chain from a check that could not run. It wins over a failure to record the check.
const exitBroken = 3

// readFailures name what stopped the read, and recordFailures what stopped the audit_verified row, in fixed words:
// never the server's message.
var (
	readFailures = map[catalog.Reason]string{
		catalog.Unreachable:       "PostgreSQL does not answer",
		catalog.LoginRefused:      "the login was refused",
		catalog.MissingPrivileges: "the login is not a member of audit_reader",
		catalog.SchemaNotReady:    "the audit table is missing (migration 20 is needed)",
		catalog.TimedOut:          "no answer in time",
		catalog.PasswordFile:      "the password file cannot be read",
	}
	recordFailures = map[catalog.Reason]string{
		catalog.Unreachable:       "PostgreSQL does not answer",
		catalog.LoginRefused:      "the login was refused",
		catalog.MissingPrivileges: "the login lacks a privilege of api_identity",
		catalog.SchemaNotReady:    "the audit table is missing (migration 20 is needed)",
		catalog.TimedOut:          "no answer in time",
		catalog.PasswordFile:      "the password file cannot be read",
	}
)

// breakWords say what a break's reason means.
var breakWords = map[string]string{
	audit.BrokenLink: "its prev_hash is not the hash of the row before it, so a row before it was removed or added, " +
		"or its prev_hash was changed",
	audit.BrokenHash: "its hash does not match its contents, so the row or its hash was changed",
}

// liftTimeout lets the read's one statement run for verifyTimeout, past the pool's statement_timeout.
var liftTimeout = fmt.Sprintf("SET LOCAL statement_timeout = %d", verifyTimeout.Milliseconds())

// verifyChain checks the chain; tests wrap it to look inside the read's transaction.
var verifyChain = audit.Verify

// auditCommand runs isp-api audit's one subcommand, verify.
func auditCommand(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "verify" {
		usage(stderr)
		return 2
	}
	return auditVerify(args[1:], stdout, stderr)
}

// auditVerify checks the whole audit chain (ADR 0031, decision 12; docs/runbooks/audit.md). It logs in as
// api.user, as isp-api does: reading the chain needs audit_reader, and recording the check api_identity. It prints
// the result, records it as an audit_verified row, and writes it with the chain's head to the system log; the head
// kept there is what shows the newest rows cut off, which the chain itself cannot. No row's content is printed or
// logged. Without the system log nothing is checked.
func auditVerify(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("audit verify", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "the platform config (platform.yaml)")
	if err := flags.Parse(args); err != nil || *path == "" || flags.NArg() != 0 {
		usage(stderr)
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
		fmt.Fprintln(stderr, "isp-api: the system log cannot be opened, so the chain was not checked")
		return 1
	}
	defer sysLog.Close()

	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, verifyTimeout)
	defer cancel()
	explain := func(texts map[catalog.Reason]string, otherwise string, err error) string {
		if signals.Err() != nil {
			return "interrupted"
		}
		return describeWith(texts, otherwise, err)
	}

	report, err := readChain(ctx, cat.Pool())
	if err != nil {
		failure := explain(readFailures, "the read failed", err)
		fmt.Fprintf(stderr, "isp-api: the chain could not be checked: %s\n", failure)
		note(sysLog.Err, "audit verify: failed: "+failure, stderr)
		return 1
	}

	code, record := 0, sysLog.Notice
	if !report.Intact() {
		code, record = exitBroken, sysLog.Err
	}
	var recorded, last string
	if seq, err := audit.Append(ctx, cat.Pool(), audit.Verified(report)); err != nil {
		failure := explain(recordFailures, "the row was refused", err)
		fmt.Fprintf(stderr, "isp-api: the check could not be recorded in the audit: %s\n", failure)
		recorded, last = "not recorded: "+failure, "This check could not be recorded in the audit."
		if code == 0 {
			code = 1
		}
	} else {
		recorded, last = fmt.Sprintf("recorded as seq %d", seq), fmt.Sprintf("This check is audit row seq %d.", seq)
	}
	if !note(record, "audit verify: "+finding(report)+"; "+headOf(report)+"; "+recorded, stderr) && code == 0 {
		code = 1
	}

	var out strings.Builder
	if report.Intact() {
		fmt.Fprintf(&out, "isp-api: the audit chain is intact: %s.\n", rowCount(report.Rows))
	} else {
		fmt.Fprintf(&out, "isp-api: the audit chain is broken at %d of %s.\nThe first is seq %d: %s.\n",
			report.Breaks, rowCount(report.Rows), report.First.Seq, breakWords[report.First.Reason])
	}
	if report.Rows > 0 {
		fmt.Fprintf(&out, "The newest is seq %d, hash %s.\n", report.HeadSeq, hex.EncodeToString(report.HeadHash))
	}
	out.WriteString(last)
	if !report.Intact() {
		out.WriteString(" Change nothing in the database: docs/runbooks/audit.md says what to do.")
	}
	fmt.Fprintln(stdout, out.String())
	return code
}

// readChain checks the chain in a read-only transaction, whose one statement may run for verifyTimeout.
func readChain(ctx context.Context, pool *pgxpool.Pool) (audit.Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return audit.Report{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, liftTimeout); err != nil {
		return audit.Report{}, err
	}
	return verifyChain(ctx, tx)
}

// finding is the system log's words for what a check found.
func finding(r audit.Report) string {
	if r.Intact() {
		return "intact: " + rowCount(r.Rows)
	}
	return fmt.Sprintf("broken at %d of %s, the first seq %d (%s)", r.Breaks, rowCount(r.Rows), r.First.Seq,
		r.First.Reason)
}

// headOf is the system log's words for the chain's head.
func headOf(r audit.Report) string {
	if r.Rows == 0 {
		return "head none"
	}
	return fmt.Sprintf("head seq %d hash %s", r.HeadSeq, hex.EncodeToString(r.HeadHash))
}

func rowCount(n int64) string {
	if n == 1 {
		return "1 row"
	}
	return fmt.Sprintf("%d rows", n)
}
