// Package testpg gives isp-api's integration tests a database of their own on the development PostgreSQL
// (make test-integration, ADR 0015), as the Rust integration tests do. Only tests import it.
//
// The tests run when ISP_API_INTEGRATION=1, and then fail rather than skip when PostgreSQL cannot be used.
package testpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Admin is the development PostgreSQL's superuser (deploy/dev/compose.yaml).
const Admin = "isp_dev_admin"

var counter atomic.Int64

// DB is one test's database, dropped when the test ends.
type DB struct {
	Name string
	Port uint16
	t    *testing.T
}

// Port is the development PostgreSQL's port on 127.0.0.1.
func Port(t *testing.T) uint16 {
	t.Helper()
	text := os.Getenv("ISP_TEST_PG_PORT")
	if text == "" {
		return 55432
	}
	port, err := strconv.ParseUint(text, 10, 16)
	if err != nil {
		t.Fatalf("ISP_TEST_PG_PORT: %v", err)
	}
	return uint16(port)
}

// Required skips the test unless ISP_API_INTEGRATION=1, and then requires the development PostgreSQL's password.
func Required(t *testing.T) {
	t.Helper()
	if os.Getenv("ISP_API_INTEGRATION") != "1" {
		t.Skip("needs PostgreSQL: make test-integration")
	}
	if os.Getenv("ISP_DEV_PG_PASSWORD") == "" {
		t.Fatal("ISP_DEV_PG_PASSWORD is not set: run through make test-integration")
	}
}

// connect logs in as the development superuser.
func connect(t *testing.T, database string) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=127.0.0.1 port=%d dbname=%s user=%s sslmode=disable connect_timeout=10",
		Port(t), database, Admin))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Password = os.Getenv("ISP_DEV_PG_PASSWORD")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("the development PostgreSQL: %v", err)
	}
	return conn
}

// New creates a database for this test, with every migration applied in order in one transaction when migrated is
// true, as the catalog's migration runner applies them.
func New(t *testing.T, migrated bool) *DB {
	t.Helper()
	Required(t)
	db := &DB{Name: fmt.Sprintf("it_go_%d_%d", os.Getpid(), counter.Add(1)), Port: Port(t), t: t}
	server := connect(t, "isp_log_catalog")
	defer server.Close(context.Background())
	if _, err := server.Exec(context.Background(), "CREATE DATABASE "+db.Name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		server := connect(t, "isp_log_catalog")
		defer server.Close(context.Background())
		if _, err := server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db.Name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", db.Name, err)
		}
	})
	if migrated {
		db.Exec(migrations(t)...)
	}
	return db
}

// bootstrap is what the catalog's migration runner creates before the first migration (BOOTSTRAP in
// crates/catalog/src/migrate.rs): migration 1 refers to the migrations table.
const bootstrap = `CREATE SCHEMA IF NOT EXISTS isp_catalog;
CREATE TABLE IF NOT EXISTS isp_catalog.schema_migrations (
    version    integer PRIMARY KEY,
    name       text NOT NULL,
    sha256     text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);`

// migrations are the runner's bootstrap and the repository's migration files, in order.
func migrations(t *testing.T) []string {
	t.Helper()
	_, here, _, _ := runtime.Caller(0)
	files, err := filepath.Glob(filepath.Join(filepath.Dir(here), "../../../../migrations/[0-9][0-9][0-9][0-9]_*.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	sort.Strings(files)
	sqls := []string{bootstrap}
	for _, f := range files {
		text, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		sqls = append(sqls, string(text))
	}
	return sqls
}

// lockKey serializes Exec across test processes (go test runs packages at once): migrations and logins change
// roles, which the whole server shares, and two migrations creating the same role at once would collide. The
// catalog's own keys are 7464321001 to 7464321003.
const lockKey = 7464321090

// Exec runs statements as the superuser in this database, in one transaction, holding lockKey in isp_log_catalog
// until it ends. A failure fails the test.
func (db *DB) Exec(sqls ...string) {
	db.t.Helper()
	if err := db.Try(sqls...); err != nil {
		db.t.Fatal(err)
	}
}

// Try is Exec for statements that may fail: it answers the first error, and nothing of the transaction stays.
func (db *DB) Try(sqls ...string) error {
	t := db.t
	t.Helper()
	ctx := context.Background()
	lock := connect(t, "isp_log_catalog")
	defer lock.Close(ctx)
	if _, err := lock.Exec(ctx, "SELECT pg_advisory_lock($1)", int64(lockKey)); err != nil {
		t.Fatal(err)
	}
	conn := connect(t, db.Name)
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range sqls {
		if _, err := tx.Exec(ctx, sql); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("%.80s: %w", strings.TrimSpace(sql), err)
		}
	}
	return tx.Commit(ctx)
}

// Hold runs sql as the superuser in a transaction that stays open, with its locks, until release or the test's end.
func (db *DB) Hold(sql string) (release func()) {
	t := db.t
	t.Helper()
	conn := connect(t, db.Name)
	release = sync.OnceFunc(func() { _ = conn.Close(context.Background()) })
	t.Cleanup(release)
	if _, err := conn.Exec(context.Background(), "BEGIN; "+sql); err != nil {
		t.Fatalf("%.80s: %v", sql, err)
	}
	return release
}

// Waiting is how many of user's connections to this database wait for a lock in a statement that contains text.
func (db *DB) Waiting(user, text string) int {
	db.t.Helper()
	var n int
	db.Scan(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = $1
		AND wait_event_type = 'Lock' AND strpos(query, $2) > 0`, []any{user, text}, &n)
	return n
}

// Scan reads one row as the superuser into dest.
func (db *DB) Scan(sql string, args []any, dest ...any) {
	t := db.t
	t.Helper()
	conn := connect(t, db.Name)
	defer conn.Close(context.Background())
	if err := conn.QueryRow(context.Background(), sql, args...).Scan(dest...); err != nil {
		t.Fatalf("%.80s: %v", strings.TrimSpace(sql), err)
	}
}

// Holds says whether text is in any row of any table of this database, which it searches as the superuser: a token
// that only its SHA-256 should represent must never be found.
func (db *DB) Holds(text string) bool {
	t := db.t
	t.Helper()
	if strings.ContainsAny(text, "'\\") {
		t.Fatalf("Holds searches for plain text only")
	}
	err := db.Try(fmt.Sprintf(`DO $$
		DECLARE t record; n bigint;
		BEGIN
			FOR t IN SELECT table_schema, table_name FROM information_schema.tables
			         WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ('pg_catalog', 'information_schema') LOOP
				EXECUTE format('SELECT count(*) FROM %%I.%%I AS x WHERE strpos(row_to_json(x)::text, %%L) > 0',
					t.table_schema, t.table_name, '%s') INTO n;
				IF n > 0 THEN RAISE EXCEPTION 'found in %%.%%', t.table_schema, t.table_name; END IF;
			END LOOP;
		END $$`, text))
	if err != nil && !strings.Contains(err.Error(), "found in ") {
		t.Fatalf("the search failed: %v", err)
	}
	return err != nil
}

// Login makes user a login with a new random password and exactly the given group roles of migrations 17 and 20
// (roles are shared by the whole server, so a role left from an earlier test is taken away first). It returns a
// 0600 password file in the test's directory.
func (db *DB) Login(user string, groups ...string) string {
	t := db.t
	t.Helper()
	secret := make([]byte, 16)
	if _, err := rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	password := hex.EncodeToString(secret)
	sqls := []string{
		fmt.Sprintf(`DO $$ BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') THEN CREATE ROLE %s LOGIN; END IF;
		END $$`, user, user),
		fmt.Sprintf("ALTER ROLE %s PASSWORD '%s'", user, password),
	}
	for _, group := range []string{"api_reader", "api_identity", "audit_reader"} {
		sqls = append(sqls, fmt.Sprintf(`DO $$ BEGIN
			IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
			           JOIN pg_roles r ON r.oid = m.member WHERE g.rolname = '%s' AND r.rolname = '%s')
			THEN REVOKE %s FROM %s; END IF;
		END $$`, group, user, group, user))
	}
	if len(groups) > 0 {
		sqls = append(sqls, fmt.Sprintf("GRANT %s TO %s", strings.Join(groups, ", "), user))
	}
	db.Exec(sqls...)
	return db.PasswordFile(user, password)
}

// PasswordFile writes password to a new 0600 file in the test's directory.
func (db *DB) PasswordFile(user, password string) string {
	t := db.t
	t.Helper()
	path := filepath.Join(t.TempDir(), user+"-password")
	if err := os.WriteFile(path, []byte(password+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
