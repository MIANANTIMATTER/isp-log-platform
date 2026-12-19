package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"regexp"
	"strconv"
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

// headPattern is a head as isp-api writes one: "seq N hash HEX" in an audit head or audit verify line of the system
// log, or "seq N, hash HEX" as audit verify prints it.
var headPattern = regexp.MustCompile(`\bseq ([0-9]+),? hash ([0-9a-fA-F]{64})\b`)

// maxHeads bounds the different heads one check takes, and so its memory: a year of hourly heads is under 9,000.
const maxHeads = 100_000

// maxHeadLine bounds a line of the heads read.
const maxHeadLine = 1 << 20

// stdin is what --heads - reads; tests replace it.
var stdin io.Reader = os.Stdin

// readHeads reads the heads kept elsewhere from path, "-" for stdin: every head in its lines, each different one
// once. Any other text is skipped, such as the rest of a system log line, so a file without a head is an error.
func readHeads(path string) ([]audit.Head, error) {
	in := stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		in = f
	}
	seen := map[string]bool{}
	var heads []audit.Head
	lines := bufio.NewScanner(in)
	lines.Buffer(make([]byte, 0, 64<<10), maxHeadLine)
	for n := 1; lines.Scan(); n++ {
		for _, m := range headPattern.FindAllStringSubmatch(lines.Text(), -1) {
			seq, err := strconv.ParseInt(m[1], 10, 64)
			if err != nil || seq < 1 {
				return nil, fmt.Errorf("line %d: seq %s is not a seq of 1 or more", n, m[1])
			}
			key := strconv.FormatInt(seq, 10) + ":" + strings.ToLower(m[2])
			if seen[key] {
				continue
			}
			if len(heads) == maxHeads {
				return nil, fmt.Errorf("more than %d different heads: give fewer, such as those of a shorter time",
					maxHeads)
			}
			seen[key] = true
			hash, _ := hex.DecodeString(m[2]) // the pattern takes 64 hex digits only
			heads = append(heads, audit.Head{Seq: seq, Hash: hash})
		}
	}
	if errors.Is(lines.Err(), bufio.ErrTooLong) {
		return nil, fmt.Errorf("a line is longer than %d bytes", maxHeadLine)
	} else if lines.Err() != nil {
		return nil, lines.Err()
	}
	if len(heads) == 0 {
		return nil, errors.New("no head in it: give lines that hold one, such as the system log's audit head lines " +
			"(seq <n> hash <64 hex digits>)")
	}
	return heads, nil
}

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
// the result, records it as an audit_verified row, and writes it with the chain's head to the system log. The heads
// kept there are what shows the newest rows cut off, or the chain rewritten, which the chain itself cannot: --heads
// gives them, and the chain must still hold each (part 2.5b4b). No row's content is printed or logged. Without the
// system log nothing is checked.
func auditVerify(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("audit verify", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "the platform config (platform.yaml)")
	// An empty --heads, such as an unset variable's, is refused, not taken as no heads.
	var headsPath string
	flags.Func("heads", "the heads kept elsewhere, such as the system log's audit head lines; - for stdin",
		func(s string) error {
			if s == "" {
				return errors.New("--heads needs a file, or - for stdin")
			}
			headsPath = s
			return nil
		})
	if err := flags.Parse(args); err != nil || *path == "" || flags.NArg() != 0 {
		usage(stderr)
		return 2
	}
	settings, err := config.Load(*path)
	if err != nil {
		fmt.Fprintf(stderr, "isp-api: %v\n", err)
		return 2
	}
	var given []audit.Head
	if headsPath != "" {
		if given, err = readHeads(headsPath); err != nil {
			fmt.Fprintf(stderr, "isp-api: --heads %s: %v\n", headsPath, err)
			return 2
		}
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

	report, err := readChain(ctx, cat.Pool(), given)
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
	switch {
	case report.Breaks > 0:
		fmt.Fprintf(&out, "isp-api: the audit chain is broken at %d of %s.\nThe first is seq %d: %s.\n",
			report.Breaks, rowCount(report.Rows), report.First.Seq, breakWords[report.First.Reason])
	case report.Intact():
		fmt.Fprintf(&out, "isp-api: the audit chain is intact: %s.\n", rowCount(report.Rows))
	case report.Heads.Given == 1:
		fmt.Fprintf(&out, "isp-api: the audit chain does not hold the head given: %s.\n", rowCount(report.Rows))
	default:
		fmt.Fprintf(&out, "isp-api: the audit chain does not hold every head given: %s.\n", rowCount(report.Rows))
	}
	if report.Heads != nil {
		out.WriteString(headsWords(report.Heads, report.HeadSeq))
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

// headsWords says what the chain, whose newest seq is newest, holds of the heads given.
func headsWords(h *audit.Heads, newest int64) string {
	if h.First == nil {
		if h.Given == 1 {
			return fmt.Sprintf("The head given, seq %d, is in the chain, with the same hash.\n", h.Newest)
		}
		return fmt.Sprintf("All %d heads given, the newest seq %d, are in the chain, with the same hash.\n", h.Given,
			h.Newest)
	}
	var why string
	switch {
	case h.First.State == audit.HeadChanged:
		why = "has another hash in the chain, so the chain was rewritten up to it"
	case h.First.Seq > newest:
		why = "is past the chain's newest row, so the newest rows were cut off"
	default:
		why = "is not in the chain, so its row was removed"
	}
	if h.Given == 1 {
		return fmt.Sprintf("The head given, seq %d, %s.\n", h.First.Seq, why)
	}
	verb := "are"
	if h.NotHeld == 1 {
		verb = "is"
	}
	return fmt.Sprintf("%d of the %d heads given %s not in the chain as given. The first, seq %d, %s.\n", h.NotHeld,
		h.Given, verb, h.First.Seq, why)
}

// readChain checks the chain, and the heads given (none for no check), in a read-only transaction whose one
// statement may run for verifyTimeout.
func readChain(ctx context.Context, pool *pgxpool.Pool, given []audit.Head) (audit.Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return audit.Report{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, liftTimeout); err != nil {
		return audit.Report{}, err
	}
	return verifyChain(ctx, tx, given)
}

// finding is the system log's words for what a check found.
func finding(r audit.Report) string {
	var s string
	switch {
	case r.Breaks > 0:
		s = fmt.Sprintf("broken at %d of %s, the first seq %d (%s)", r.Breaks, rowCount(r.Rows), r.First.Seq,
			r.First.Reason)
	case r.Intact():
		s = "intact: " + rowCount(r.Rows)
	default:
		s = "broken: " + rowCount(r.Rows)
	}
	if h := r.Heads; h != nil {
		s += fmt.Sprintf("; heads given %d, not held %d", h.Given, h.NotHeld)
		if h.First != nil {
			s += fmt.Sprintf(", the first seq %d (%s)", h.First.Seq, h.First.State)
		}
	}
	return s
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
