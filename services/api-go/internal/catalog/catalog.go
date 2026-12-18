// Package catalog is isp-api's connection to the catalog's PostgreSQL (ADR 0006, ADR 0031): one bounded pool,
// logged in as api.user (isp_api, a member of api_reader and api_identity, migration 17, and of audit_reader,
// migration 20), and the check behind /ready. Nothing here logs or returns a password, and /ready's reasons come
// from a fixed list.
package catalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"isp-log-platform/services/api-go/internal/config"
)

const (
	// MaxPasswordBytes bounds the password file, as for the Rust services (crates/catalog, config.rs).
	MaxPasswordBytes = 1024
	// CheckEvery is how often /ready's check runs. CheckTimeout bounds one check, connecting included.
	CheckEvery   = 2 * time.Second
	CheckTimeout = 2 * time.Second
	// ConnectTimeout bounds one new connection.
	ConnectTimeout = 5 * time.Second
	// The session limits of every connection, sent when it starts: no statement, lock wait or idle transaction
	// holds a connection for long.
	StatementTimeout         = 15 * time.Second
	LockTimeout              = 5 * time.Second
	IdleInTransactionTimeout = 30 * time.Second
)

// checkSQL needs all three of isp_api's group roles: api_reader for the searchable view and the monitor's alerts;
// api_identity for users, the logins' tables of isp_auth (migrations 18 and 19) and the audit's append (migration
// 20), which every login and logout writes through; and audit_reader for the audit's rows, whose head isp-api writes
// to the journal every hour (part 2.5b4a). LIMIT 0 reads no row, but every table's privileges are checked before it
// runs; a missing function is an error (42883, or 3F000 without its schema), and a function the login may not run
// is the second column, false.
const checkSQL = `SELECT
	(SELECT count(*) FROM (SELECT 1 FROM isp_catalog.searchable_segments LIMIT 0) AS reader)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_monitor.open_alerts LIMIT 0) AS monitor)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_catalog.users LIMIT 0) AS identity)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_auth.credentials LIMIT 0) AS credentials)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_auth.one_time_tokens LIMIT 0) AS tokens)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_auth.sessions LIMIT 0) AS sessions)
	+ (SELECT count(*) FROM (SELECT 1 FROM isp_audit.events LIMIT 0) AS audit),
	has_function_privilege(
		'isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)', 'EXECUTE')`

// cannotAppend is a check that found the login may not run isp_audit.append: as PostgreSQL would answer a call.
var cannotAppend = &pgconn.PgError{Code: "42501", Message: "the login may not execute isp_audit.append"}

// Reason is what the last check found.
type Reason int32

// The reasons, a fixed list: each has a metric label and the words /ready gives. None holds a secret.
const (
	NotChecked Reason = iota
	OK
	Unreachable
	LoginRefused
	MissingPrivileges
	SchemaNotReady
	TimedOut
	PasswordFile
	Failed
	numReasons
)

var reasons = [numReasons]struct{ label, text string }{
	NotChecked:   {"not_checked", "not checked yet"},
	OK:           {"ok", "ok"},
	Unreachable:  {"unreachable", "PostgreSQL does not answer"},
	LoginRefused: {"login_refused", "the login was refused"},
	MissingPrivileges: {"missing_privileges",
		"the login lacks a privilege of api_reader, api_identity or audit_reader"},
	SchemaNotReady: {"schema_not_ready",
		"the database, a schema, a table or a function is missing (migration 20 is needed)"},
	TimedOut:     {"timeout", "no answer within the check's 2 s"},
	PasswordFile: {"password_file", "the password file cannot be read"},
	Failed:       {"failed", "the check failed"},
}

// Label is the reason's metric label.
func (r Reason) Label() string { return reasons[r].label }

// Text is the reason in /ready's words.
func (r Reason) Text() string { return reasons[r].text }

// passwordFileError is a new connection's failure to read its password. Its text names the file and the rule it
// broke, never the content.
type passwordFileError struct{ err error }

func (e *passwordFileError) Error() string { return e.err.Error() }
func (e *passwordFileError) Unwrap() error { return e.err }

// classify turns a check's error into its reason. The driver's own message is never shown: it is not needed, and
// a reason must not depend on what the server or a library chooses to put in a message.
func classify(err error) Reason {
	if err == nil {
		return OK
	}
	var fileErr *passwordFileError
	if errors.As(err, &fileErr) {
		return PasswordFile
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "28P01", "28000": // invalid_password; invalid_authorization_specification (no such role, pg_hba)
			return LoginRefused
		case "42501": // insufficient_privilege, also CONNECT on the database
			return MissingPrivileges
		case "3D000", "3F000", "42P01", "42883": // no such database, schema, table or function
			return SchemaNotReady
		case "57014": // query_canceled: statement_timeout, or the check's deadline
			return TimedOut
		case "53300", "57P01", "57P02", "57P03": // too many connections; shutting down; starting up
			return Unreachable
		}
		if strings.HasPrefix(pgErr.Code, "08") { // connection_exception
			return Unreachable
		}
		return Failed
	}
	var netErr net.Error
	if pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return TimedOut
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) || errors.As(err, &netErr) {
		return Unreachable
	}
	return Failed
}

// Classify is classify for isp-api's own queries (isp-api bootstrap-admin): the reason a query failed.
func Classify(err error) Reason { return classify(err) }

// ReadPassword reads api.password_file under the Rust services' rules (crates/catalog, config.rs): a regular file
// with no access for other users, at most MaxPasswordBytes, its trailing line ends removed, and not empty. It is
// opened without blocking, so a FIFO in its place is refused at once instead of waiting for a writer. Errors name
// the file and the rule, never its content.
func ReadPassword(path string) (string, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", fmt.Errorf("cannot open the password file: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("cannot read the password file %s: %w", path, err)
	}
	switch {
	case !info.Mode().IsRegular():
		return "", fmt.Errorf("the password file %s is not a regular file", path)
	case info.Mode().Perm()&0o007 != 0:
		return "", fmt.Errorf("the password file %s must not be accessible to other users", path)
	case info.Size() > MaxPasswordBytes:
		return "", fmt.Errorf("the password file %s is larger than %d bytes", path, MaxPasswordBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, MaxPasswordBytes+1))
	if err != nil {
		return "", fmt.Errorf("cannot read the password file %s: %w", path, err)
	}
	if len(data) > MaxPasswordBytes {
		return "", fmt.Errorf("the password file %s is larger than %d bytes", path, MaxPasswordBytes)
	}
	password := strings.TrimRight(string(data), "\r\n")
	if password == "" {
		return "", fmt.Errorf("the password file %s is empty", path)
	}
	return password, nil
}

// poolConfig names every connection setting, so that no PG* environment variable, service file or ~/.pgpass
// changes where, as whom or how isp-api connects. The password is read from api.password_file for each new
// connection and is never part of a connection string.
func poolConfig(c config.Catalog) (*pgxpool.Config, error) {
	// Each value was checked against the schema's pattern (no space, quote or backslash), so none needs quoting.
	dsn := fmt.Sprintf("host=%s port=%d dbname=%s user=%s sslmode=disable connect_timeout=%d",
		c.Host, c.Port, c.Database, c.User, int(ConnectTimeout/time.Second))
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("the catalog connection settings cannot be used")
	}
	cc := cfg.ConnConfig
	cc.Password = ""
	cc.TLSConfig = nil
	cc.Fallbacks = nil
	cc.ValidateConnect = nil
	cc.KerberosSrvName, cc.KerberosSpn = "", ""
	cc.RuntimeParams = map[string]string{
		"application_name":                    "isp-api",
		"statement_timeout":                   strconv.FormatInt(StatementTimeout.Milliseconds(), 10),
		"lock_timeout":                        strconv.FormatInt(LockTimeout.Milliseconds(), 10),
		"idle_in_transaction_session_timeout": strconv.FormatInt(IdleInTransactionTimeout.Milliseconds(), 10),
	}
	cfg.MaxConns = int32(c.MaxConnections)
	cfg.MinConns = 0
	file := c.PasswordFile
	cfg.BeforeConnect = func(_ context.Context, conn *pgx.ConnConfig) error {
		password, err := ReadPassword(file)
		if err != nil {
			return &passwordFileError{err: err}
		}
		conn.Password = password
		return nil
	}
	return cfg, nil
}

// Catalog is isp-api's pool and what its last check found.
type Catalog struct {
	pool      *pgxpool.Pool
	logger    *slog.Logger
	limit     int
	reason    atomic.Int32
	checks    [numReasons]atomic.Uint64
	lastCheck atomic.Int64 // Unix milliseconds when the last check ended; 0 before the first
}

// Open checks the password file and builds the pool; nothing connects until the first check. The file is read
// again for every new connection, so a changed password needs no restart.
func Open(c config.Catalog, logger *slog.Logger) (*Catalog, error) {
	if _, err := ReadPassword(c.PasswordFile); err != nil {
		return nil, err
	}
	cfg, err := poolConfig(c)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, errors.New("the catalog pool cannot be built")
	}
	return &Catalog{pool: pool, logger: logger, limit: c.MaxConnections}, nil
}

// Pool is the pool, for the API's queries (from part 2.4b) and tests.
func (c *Catalog) Pool() *pgxpool.Pool { return c.pool }

// Close closes the pool once its connections are given back.
func (c *Catalog) Close() { c.pool.Close() }

// Run checks the catalog at once, then every CheckEvery, until ctx ends.
func (c *Catalog) Run(ctx context.Context) {
	ticker := time.NewTicker(CheckEvery)
	defer ticker.Stop()
	for {
		c.Check(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Check runs the readiness query once, within CheckTimeout, and records what it found. A check cut short because
// ctx ended (isp-api stopping) records nothing.
func (c *Catalog) Check(ctx context.Context) Reason {
	checkCtx, cancel := context.WithTimeout(ctx, CheckTimeout)
	defer cancel()
	var n int64
	var mayAppend bool
	err := c.pool.QueryRow(checkCtx, checkSQL).Scan(&n, &mayAppend)
	if err == nil && !mayAppend {
		err = cannotAppend
	}
	if ctx.Err() != nil {
		return NotChecked
	}
	r := classify(err)
	c.checks[r].Add(1)
	c.lastCheck.Store(time.Now().UnixMilli())
	if previous := Reason(c.reason.Swap(int32(r))); previous != r {
		if r == OK {
			c.logger.Info("catalog available")
		} else {
			attrs := []any{"reason", r.Label()}
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				attrs = append(attrs, "sqlstate", pgErr.Code)
			}
			var fileErr *passwordFileError
			if errors.As(err, &fileErr) {
				attrs = append(attrs, "detail", fileErr.Error())
			}
			c.logger.Warn("catalog unavailable", attrs...)
		}
	}
	return r
}

// Ready says whether the last check found the catalog usable, and if not, why.
func (c *Catalog) Ready() (bool, string) {
	r := Reason(c.reason.Load())
	if r == OK {
		return true, ""
	}
	return false, "catalog unavailable: " + r.Text()
}

// WriteMetrics writes the catalog's series; every label value comes from the fixed list of reasons.
func (c *Catalog) WriteMetrics(w io.Writer) {
	up := 0
	if Reason(c.reason.Load()) == OK {
		up = 1
	}
	fmt.Fprintf(w, "isp_api_catalog_up %d\n", up)
	for r := OK; r < numReasons; r++ {
		fmt.Fprintf(w, "isp_api_catalog_checks_total{result=%q} %d\n", r.Label(), c.checks[r].Load())
	}
	fmt.Fprintf(w, "isp_api_catalog_last_check_timestamp_seconds %.3f\n", float64(c.lastCheck.Load())/1000)
	stat := c.pool.Stat()
	fmt.Fprintf(w, "isp_api_catalog_connections_limit %d\n", c.limit)
	fmt.Fprintf(w, "isp_api_catalog_connections_open %d\n", stat.TotalConns())
	fmt.Fprintf(w, "isp_api_catalog_connections_in_use %d\n", stat.AcquiredConns())
	fmt.Fprintf(w, "isp_api_catalog_acquire_waits_total %d\n", stat.EmptyAcquireCount())
}
