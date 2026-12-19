package audit

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg). Each test has a database of its own with every migration applied. The
// writer is a login holding api_identity only, as isp-api's half that appends; the reader holds audit_reader only.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/testpg"
)

const (
	writerLogin = "it_go_audit_writer"
	readerLogin = "it_go_audit_reader"
)

func pool(t *testing.T, db *testpg.DB, user string, groups ...string) *pgxpool.Pool {
	t.Helper()
	file := db.Login(user, groups...)
	c, err := catalog.Open(config.Catalog{Host: "127.0.0.1", Port: db.Port, Database: db.Name, User: user,
		PasswordFile: file, MaxConnections: 8}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.Pool()
}

// open is a migrated database, a writer and a reader.
func open(t *testing.T) (*testpg.DB, *pgxpool.Pool, *pgxpool.Pool) {
	t.Helper()
	db := testpg.New(t, true)
	return db, pool(t, db, writerLogin, "api_identity"), pool(t, db, readerLogin, "audit_reader")
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func verify(t *testing.T, r Reader) Report {
	t.Helper()
	report, err := Verify(context.Background(), r, nil)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

// TestIntegrationAppendWritesOneRow: one row, each column as given, the first link and a hash the database's own
// encoding confirms; Verify finds it intact and names it the head.
func TestIntegrationAppendWritesOneRow(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	var userID string
	db.Scan("INSERT INTO isp_catalog.users (username) VALUES ('fictional.user') RETURNING user_id::text", nil,
		&userID)
	count := int64(3)
	before := time.Now()
	seq, err := Append(ctx, writer, Event{Action: Search, Outcome: "ok", UserID: userID, Username: "fictional.user",
		TenantID: "tenant-a", RequestID: "api-0123456789abcdef01234567", ExportID: "export-1",
		CaseReason: "a fictional case reason", CaseReference: "CASE-1",
		Criteria: map[string]any{"ip": "192.0.2.1", "port": 1024}, ResultCount: &count,
		ClientAddr: netip.MustParseAddr("198.51.100.7")})
	after := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	var rows int64
	var columns string
	var at time.Time
	var linked, hashed bool
	db.Scan(`SELECT count(*) OVER (), concat_ws(' | ', seq, user_id, username, action, tenant_id, request_id,
			export_id, case_reason, case_reference, criteria, outcome, result_count, client_addr),
		occurred_at, prev_hash = decode(repeat('00', 32), 'hex'), hash = sha256(prev_hash || isp_audit.encode(e))
		FROM isp_audit.events AS e`, nil, &rows, &columns, &at, &linked, &hashed)
	want := fmt.Sprintf("%d | %s | fictional.user | search | tenant-a | api-0123456789abcdef01234567 | export-1 | "+
		`a fictional case reason | CASE-1 | {"ip": "192.0.2.1", "port": 1024} | ok | 3 | 198.51.100.7`, seq, userID)
	if rows != 1 || columns != want {
		t.Fatalf("%d rows: %s\nwant %s", rows, columns, want)
	}
	if at.Before(before.Truncate(time.Microsecond)) || at.After(after) {
		t.Errorf("occurred at %v, not between %v and %v", at, before, after)
	}
	if !linked || !hashed {
		t.Errorf("first link %v, hash %v", linked, hashed)
	}
	report := verify(t, reader)
	var hash []byte
	db.Scan("SELECT hash FROM isp_audit.events", nil, &hash)
	if !report.Intact() || report.Rows != 1 || report.HeadSeq != seq || !bytes.Equal(report.HeadHash, hash) ||
		report.First != nil {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationTheDatabaseKnowsEveryAction: the table's list is Actions(), each appends, and the table refuses
// any other action even from a call that skips Append's own check.
func TestIntegrationTheDatabaseKnowsEveryAction(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	var check string
	db.Scan(`SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conrelid = 'isp_audit.events'::regclass AND conname = 'events_action_check'`, nil, &check)
	var listed []Action
	for _, m := range regexp.MustCompile(`'([a-z_]+)'::text`).FindAllStringSubmatch(check, -1) {
		listed = append(listed, Action(m[1]))
	}
	if !slices.Equal(listed, Actions()) {
		t.Fatalf("the table's actions %v, want %v", listed, Actions())
	}
	for _, a := range Actions() {
		if _, err := Append(ctx, writer, Event{Action: a, Outcome: "ok"}); err != nil {
			t.Errorf("%s: %v", a, err)
		}
	}
	_, err := writer.Exec(ctx, "SELECT isp_audit.append('deleted', 'ok', NULL, NULL, NULL, NULL, NULL, NULL, NULL, "+
		"NULL, NULL, NULL)")
	if sqlState(err) != "23514" {
		t.Errorf("an unknown action: %v", err)
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != int64(len(Actions())) {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationTheTableRefusesMalformedValues: migration 20's checks, from calls that skip Append's own.
func TestIntegrationTheTableRefusesMalformedValues(t *testing.T) {
	_, writer, reader := open(t)
	ctx := context.Background()
	const call = "SELECT isp_audit.append($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12::inet)"
	good := []any{"search", "ok", nil, "fictional.user", "tenant-a", "api-1", "export-1", "a fictional case reason",
		"CASE-1", `{}`, int64(0), "192.0.2.1"}
	if _, err := writer.Exec(ctx, call, good...); err != nil {
		t.Fatalf("the good row: %v", err)
	}
	for _, c := range []struct {
		name  string
		index int
		value any
		state string
	}{
		{"an outcome in capitals", 1, "OK", "23514"},
		{"an empty outcome", 1, "", "23514"},
		{"no outcome", 1, nil, "23502"},
		{"an account that does not exist", 2, "8c6e1c9a-0f1e-4d1e-9d43-111111111111", "23503"},
		{"an empty username", 3, "", "23514"},
		{"a username of 129 characters", 3, strings.Repeat("u", 129), "23514"},
		{"a tenant id with capitals", 4, "Tenant-A", "23514"},
		{"a request id with a space", 5, "api 1", "23514"},
		{"a request id of 65 characters", 5, strings.Repeat("r", 65), "23514"},
		{"an export id with a slash", 6, "../x", "23514"},
		{"an empty case reason", 7, "", "23514"},
		{"a case reason of 1001 characters", 7, strings.Repeat("c", 1001), "23514"},
		{"a case reference of 201 characters", 8, strings.Repeat("c", 201), "23514"},
		{"criteria over 16 KiB", 9, `{"x": "` + strings.Repeat("a", 16384) + `"}`, "23514"},
		{"a negative result count", 10, int64(-1), "23514"},
		{"a network, not an address", 11, "192.0.2.0/24", "23514"},
		{"an IPv6 network", 11, "2001:db8::/64", "23514"},
	} {
		args := slices.Clone(good)
		args[c.index] = c.value
		if _, err := writer.Exec(ctx, call, args...); sqlState(err) != c.state {
			t.Errorf("%s: %v, want SQLSTATE %s", c.name, err, c.state)
		}
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != 1 {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationConcurrentAppendsMakeOneChain: 200 appends from 8 connections at once all succeed, and form one
// chain in seq order.
func TestIntegrationConcurrentAppendsMakeOneChain(t *testing.T) {
	_, writer, reader := open(t)
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 25 {
				_, err := Append(context.Background(), writer, Event{Action: Login, Outcome: "ok",
					RequestID: fmt.Sprintf("api-%d-%d", g, i)})
				if err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != 200 {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationAStaleSnapshotCannotFork: an append from a repeatable-read transaction whose snapshot predates the
// newest row would name an older row as its predecessor; the unique prev_hash refuses it, and the chain stays one.
func TestIntegrationAStaleSnapshotCannotFork(t *testing.T) {
	_, writer, reader := open(t)
	ctx := context.Background()
	if _, err := Append(ctx, writer, Event{Action: Login, Outcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	tx, err := writer.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT 1"); err != nil { // the snapshot is taken here
		t.Fatal(err)
	}
	if _, err := Append(ctx, writer, Event{Action: Logout, Outcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	_, err = Append(ctx, tx, Event{Action: Login, Outcome: "ok"})
	if state := sqlState(err); state != "23505" && state != "40001" {
		t.Fatalf("an append from the stale snapshot: %v", err)
	}
	_ = tx.Rollback(ctx)
	if report := verify(t, reader); !report.Intact() || report.Rows != 2 {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationARolledBackAppendLeavesNoRow: the row is the caller's transaction's; rolled back, it is gone, its
// seq is skipped, and the next row follows the last one kept.
func TestIntegrationARolledBackAppendLeavesNoRow(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	first, err := Append(ctx, writer, Event{Action: Login, Outcome: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Append(ctx, tx, Event{Action: Logout, Outcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	last, err := Append(ctx, writer, Event{Action: Logout, Outcome: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	var actions string
	db.Scan("SELECT string_agg(action, ' ' ORDER BY seq) FROM isp_audit.events", nil, &actions)
	if actions != "login logout" || last != first+2 {
		t.Fatalf("rows %q, seq %d then %d", actions, first, last)
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != 2 || report.HeadSeq != last {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationTheTimeIsTheAppends: a row's time is when it was appended, not when its transaction began.
func TestIntegrationTheTimeIsTheAppends(t *testing.T) {
	db, writer, _ := open(t)
	ctx := context.Background()
	tx, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_sleep(0.3)"); err != nil {
		t.Fatal(err)
	}
	mark := time.Now().Add(-50 * time.Millisecond)
	if _, err := Append(ctx, tx, Event{Action: Login, Outcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var at time.Time
	db.Scan("SELECT occurred_at FROM isp_audit.events", nil, &at)
	if at.Before(mark) {
		t.Fatalf("the row's time %v is before the append (%v)", at, mark)
	}
}

// TestIntegrationOnlyAppendWrites: the writer only appends and cannot read; the reader only reads; and the
// database refuses a change or removal to everyone, its owner included.
func TestIntegrationOnlyAppendWrites(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	if _, err := Append(ctx, writer, Event{Action: Login, Outcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	changes := []string{
		"INSERT INTO isp_audit.events (occurred_at, action, outcome, prev_hash, hash) VALUES (now(), 'login', 'ok', " +
			"sha256('a'), sha256('b'))",
		"UPDATE isp_audit.events SET outcome = 'changed'",
		"DELETE FROM isp_audit.events",
		"TRUNCATE isp_audit.events",
	}
	for _, sql := range append(slices.Clone(changes), "SELECT * FROM isp_audit.events") {
		if _, err := writer.Exec(ctx, sql); sqlState(err) != "42501" {
			t.Errorf("the writer: %s: %v", sql, err)
		}
	}
	for _, sql := range append(slices.Clone(changes), "SELECT isp_audit.append('login', 'ok', NULL, NULL, NULL, "+
		"NULL, NULL, NULL, NULL, NULL, NULL, NULL)") {
		if _, err := reader.Exec(ctx, sql); sqlState(err) != "42501" {
			t.Errorf("the reader: %s: %v", sql, err)
		}
	}
	for _, sql := range changes[1:] {
		if err := db.Try(sql); sqlState(err) != "ISA02" {
			t.Errorf("the owner: %s: %v", sql, err)
		}
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != 1 {
		t.Fatalf("report %+v", report)
	}
}

// chain appends five rows with every kind of value, so each column can be changed in a test.
func chain(t *testing.T, writer *pgxpool.Pool) {
	t.Helper()
	count := int64(12)
	for i := range 5 {
		_, err := Append(context.Background(), writer, Event{Action: Search, Outcome: "ok",
			Username: fmt.Sprintf("fictional.user%d", i), TenantID: "tenant-a", RequestID: fmt.Sprintf("api-%d", i),
			CaseReason: "a fictional case reason", Criteria: map[string]any{"ip": "192.0.2.1", "port": 1024},
			ResultCount: &count, ClientAddr: netip.MustParseAddr("192.0.2.10")})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestIntegrationVerifyFindsTheFirstBreak: rows changed or removed behind the triggers, as only a superuser or the
// owner can, each found at the right row for the right reason, and nothing else counted.
func TestIntegrationVerifyFindsTheFirstBreak(t *testing.T) {
	for _, c := range []struct {
		name   string
		tamper string
		rows   int64
		breaks int64
		first  *Break
	}{
		{"a changed outcome", "UPDATE isp_audit.events SET outcome = 'failed' WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a changed query value",
			"UPDATE isp_audit.events SET criteria = jsonb_set(criteria, '{port}', '1025') WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a time moved by a microsecond",
			"UPDATE isp_audit.events SET occurred_at = occurred_at + interval '1 microsecond' WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a changed username", "UPDATE isp_audit.events SET username = 'someone' WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a changed address", "UPDATE isp_audit.events SET client_addr = '192.0.2.11' WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a result count made NULL", "UPDATE isp_audit.events SET result_count = NULL WHERE seq = 3", 5, 1,
			&Break{3, BrokenHash}},
		{"a removed row", "DELETE FROM isp_audit.events WHERE seq = 3", 4, 1, &Break{4, BrokenLink}},
		{"the first row removed", "DELETE FROM isp_audit.events WHERE seq = 1", 4, 1, &Break{2, BrokenLink}},
		{"a changed hash, which the next row also shows",
			"UPDATE isp_audit.events SET hash = sha256('x') WHERE seq = 3", 5, 2, &Break{3, BrokenHash}},
		{"a changed link", "UPDATE isp_audit.events SET prev_hash = sha256('x') WHERE seq = 3", 5, 1,
			&Break{3, BrokenLink}},
		{"a change hashed again, which the next row shows",
			`UPDATE isp_audit.events SET outcome = 'failed' WHERE seq = 3;
			 UPDATE isp_audit.events AS e SET hash = sha256(e.prev_hash || isp_audit.encode(e)) WHERE seq = 3`,
			5, 1, &Break{4, BrokenLink}},
		{"two rows' content swapped",
			`UPDATE isp_audit.events SET username = CASE seq WHEN 2 THEN 'fictional.user2' ELSE 'fictional.user1' END
			 WHERE seq IN (2, 3)`, 5, 2, &Break{2, BrokenHash}},
		// ADR 0031's stated limit: the newest rows cut off leave a shorter chain that verifies. The chain head kept
		// elsewhere (the journal, the backup report) shows the cut.
		{"the newest row removed, which the chain cannot show", "DELETE FROM isp_audit.events WHERE seq = 5", 4, 0,
			nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, writer, reader := open(t)
			chain(t, writer)
			db.Exec("ALTER TABLE isp_audit.events DISABLE TRIGGER USER", c.tamper,
				"ALTER TABLE isp_audit.events ENABLE TRIGGER USER")
			report := verify(t, reader)
			if report.Rows != c.rows || report.Breaks != c.breaks || !equalBreak(report.First, c.first) {
				t.Fatalf("rows %d, breaks %d, first %+v; want %d, %d, %+v", report.Rows, report.Breaks,
					report.First, c.rows, c.breaks, c.first)
			}
			if report.Intact() != (c.breaks == 0) {
				t.Fatalf("intact %v with %d breaks", report.Intact(), report.Breaks)
			}
		})
	}
}

func equalBreak(a, b *Break) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// rewrite changes row 3 and hashes it and every row after it again, each linked to the new hash before it: what
// only a superuser or the owner could do, and a chain that verifies.
const rewrite = `UPDATE isp_audit.events SET outcome = 'failed' WHERE seq = 3;
	DO $$ BEGIN FOR s IN 3..5 LOOP
		UPDATE isp_audit.events SET prev_hash = (SELECT p.hash FROM isp_audit.events AS p WHERE p.seq = s - 1)
		WHERE seq = s;
		UPDATE isp_audit.events AS e SET hash = sha256(e.prev_hash || isp_audit.encode(e)) WHERE seq = s;
	END LOOP; END $$`

// TestIntegrationVerifyChecksTheHeadsGiven: each head kept elsewhere is held while the chain has its seq with the
// same hash; missing when the newest rows were cut off or its row removed; changed when the chain was rewritten up
// to it, which the chain alone cannot show. A head covers the rows up to it only: one from before a rewrite of later
// rows is still held. The heads are counted once each, and the first not held is the lowest seq.
func TestIntegrationVerifyChecksTheHeadsGiven(t *testing.T) {
	type head struct{ seq, of int64 } // a head given: its seq, with the hash row "of" had before the tamper
	const cut = "DELETE FROM isp_audit.events WHERE seq >= 4"
	for _, c := range []struct {
		name    string
		tamper  string
		given   []head
		rows    int64
		breaks  int64
		count   int64 // the different heads given
		notHeld int64
		first   head // the first not held, the zero head for none
		state   string
	}{
		{"the newest row's", "", []head{{5, 5}}, 5, 0, 1, 0, head{}, ""},
		{"every row's, twice", "", []head{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}, {3, 3}, {5, 5}}, 5, 0, 5, 0,
			head{}, ""},
		{"another row's hash", "", []head{{3, 4}}, 5, 0, 1, 1, head{3, 4}, HeadChanged},
		{"one seq with two hashes", "", []head{{3, 3}, {3, 4}}, 5, 0, 2, 1, head{3, 4}, HeadChanged},
		{"the newest rows cut off", cut, []head{{5, 5}}, 3, 0, 1, 1, head{5, 5}, HeadMissing},
		{"some heads cut off", cut, []head{{5, 5}, {2, 2}, {4, 4}, {3, 3}}, 3, 0, 4, 2, head{4, 4}, HeadMissing},
		{"its row removed", "DELETE FROM isp_audit.events WHERE seq = 3", []head{{3, 3}}, 4, 1, 1, 1, head{3, 3},
			HeadMissing},
		{"a removed row before a changed one", "DELETE FROM isp_audit.events WHERE seq = 2",
			[]head{{4, 5}, {2, 2}}, 4, 1, 2, 2, head{2, 2}, HeadMissing},
		{"the chain rewritten up to it", rewrite, []head{{4, 4}}, 5, 0, 1, 1, head{4, 4}, HeadChanged},
		{"the chain rewritten from it", rewrite, []head{{3, 3}}, 5, 0, 1, 1, head{3, 3}, HeadChanged},
		{"the chain rewritten after it", rewrite, []head{{2, 2}}, 5, 0, 1, 0, head{}, ""},
		{"a rewrite, with older and newer heads", rewrite, []head{{5, 5}, {1, 1}, {4, 4}, {2, 2}, {3, 3}}, 5, 0, 5,
			3, head{3, 3}, HeadChanged},
		{"a changed row before it", "UPDATE isp_audit.events SET outcome = 'failed' WHERE seq = 3",
			[]head{{5, 5}}, 5, 1, 1, 0, head{}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, writer, reader := open(t)
			chain(t, writer)
			hashes := map[int64][]byte{}
			for seq := int64(1); seq <= 5; seq++ {
				var hash []byte
				db.Scan("SELECT hash FROM isp_audit.events WHERE seq = $1", []any{seq}, &hash)
				hashes[seq] = hash
			}
			if c.tamper != "" {
				db.Exec("ALTER TABLE isp_audit.events DISABLE TRIGGER USER", c.tamper,
					"ALTER TABLE isp_audit.events ENABLE TRIGGER USER")
			}
			var given []Head
			for _, h := range c.given {
				given = append(given, Head{Seq: h.seq, Hash: slices.Clone(hashes[h.of])})
			}
			report, err := Verify(context.Background(), reader, given)
			if err != nil {
				t.Fatal(err)
			}
			h := report.Heads
			if report.Rows != c.rows || report.Breaks != c.breaks || h == nil || h.Given != c.count ||
				h.NotHeld != c.notHeld || h.Newest != slices.MaxFunc(c.given, func(a, b head) int {
				return int(a.seq - b.seq)
			}).seq {
				t.Fatalf("rows %d, breaks %d, heads %+v; want %d, %d, %d given, %d not held", report.Rows,
					report.Breaks, h, c.rows, c.breaks, c.count, c.notHeld)
			}
			if c.first == (head{}) {
				if h.First != nil {
					t.Fatalf("the first not held: %+v; want none", h.First)
				}
			} else if h.First == nil || h.First.Seq != c.first.seq || !bytes.Equal(h.First.Hash, hashes[c.first.of]) ||
				h.First.State != c.state {
				t.Fatalf("the first not held: %+v; want seq %d with row %d's hash, %s", h.First, c.first.seq,
					c.first.of, c.state)
			}
			if report.Intact() != (c.breaks == 0 && c.notHeld == 0) {
				t.Fatalf("intact %v with %d breaks and %d heads not held", report.Intact(), report.Breaks, h.NotHeld)
			}
			// The report holds copies: the heads given changed afterwards do not change it.
			for _, g := range given {
				g.Hash[0] ^= 1
			}
			if h.First != nil && !bytes.Equal(h.First.Hash, hashes[c.first.of]) {
				t.Fatalf("the report follows the heads given: %+v", h.First)
			}
			// Without heads, the same chain has none, and only its breaks count.
			if plain := verify(t, reader); plain.Heads != nil || plain.Intact() != (c.breaks == 0) {
				t.Fatalf("without heads: %+v", plain)
			}
		})
	}
}

// TestIntegrationVerifyEncodesAsTheDatabaseDoes: for values that are easy to print two ways (characters beyond
// ASCII, both address families, JSON with nesting, escapes and numbers, NULL everywhere), Verify's encoding of
// every row is byte for byte isp_audit.encode's, and the chain verifies.
func TestIntegrationVerifyEncodesAsTheDatabaseDoes(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	zero, huge := int64(0), int64(1)<<62
	for _, e := range []Event{
		{Action: Login, Outcome: "ok"},
		{Action: LoginFailed, Outcome: "unknown_user", Username: "Zoë Ångström ünïcödé 名前",
			ClientAddr: netip.MustParseAddr("2001:db8::a:b:c:d"), RequestID: "nginx:req.1-2_3"},
		{Action: Search, Outcome: "ok", TenantID: "tenant.b_c-1", CaseReason: "line one\nline \"two\" \\ tab\t",
			CaseReference: "Ref #1 / 2026", ResultCount: &huge, ClientAddr: netip.MustParseAddr("192.0.2.255"),
			Criteria: map[string]any{"z": []any{1, 2.5, 1e3, -0.0, "x\u0001y", nil, true}, "a": map[string]any{
				"nested": map[string]any{"deep": "é"}}, "empty": map[string]any{}, "list": []any{}}},
		{Action: Export, Outcome: "ok", ExportID: "export-9", ResultCount: &zero, Criteria: []any{"<>&'"}},
		{Action: AuditVerified, Outcome: "intact", Criteria: "just a string"},
	} {
		if _, err := Append(ctx, writer, e); err != nil {
			t.Fatal(err)
		}
	}
	// The database's encodings, as the superuser (the reader may not run isp_audit.encode).
	var seqs []int64
	var encodings [][]byte
	db.Scan(`SELECT array_agg(seq ORDER BY seq), array_agg(isp_audit.encode(e) ORDER BY seq)
		FROM isp_audit.events AS e`, nil, &seqs, &encodings)
	encoded := map[int64][]byte{}
	for i, seq := range seqs {
		encoded[seq] = encodings[i]
	}
	ours, err := reader.Query(ctx, verifySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer ours.Close()
	n := 0
	for ours.Next() {
		var x row
		if err := ours.Scan(&x.seq, &x.occurredAt, &x.userID, &x.username, &x.action, &x.tenantID, &x.requestID,
			&x.exportID, &x.caseReason, &x.caseReference, &x.criteria, &x.outcome, &x.resultCount, &x.clientAddr,
			&x.prevHash, &x.hash); err != nil {
			t.Fatal(err)
		}
		n++
		if got := encode(x); !bytes.Equal(got, encoded[x.seq]) {
			t.Errorf("row %d: Verify encodes\n%q\nthe database\n%q", x.seq, got, encoded[x.seq])
		}
		if sum := sha256.Sum256(append(slices.Clip(x.prevHash), encode(x)...)); !bytes.Equal(sum[:], x.hash) {
			t.Errorf("row %d: the stored hash is not the encoding's", x.seq)
		}
	}
	if ours.Err() != nil || n != 5 {
		t.Fatalf("%d rows, %v", n, ours.Err())
	}
	if report := verify(t, reader); !report.Intact() || report.Rows != 5 {
		t.Fatalf("report %+v", report)
	}
}

// TestIntegrationAnEmptyChain is intact, with no head.
func TestIntegrationAnEmptyChain(t *testing.T) {
	_, _, reader := open(t)
	report := verify(t, reader)
	if !report.Intact() || report.Rows != 0 || report.HeadSeq != 0 || report.HeadHash != nil || report.First != nil {
		t.Fatalf("report %+v", report)
	}
	// A head given to an empty chain is missing: every row was cut off.
	report, err := Verify(context.Background(), reader, []Head{{Seq: 1, Hash: make([]byte, sha256.Size)}})
	if err != nil || report.Intact() || report.Rows != 0 || report.Heads == nil || report.Heads.NotHeld != 1 ||
		report.Heads.First == nil || report.Heads.First.State != HeadMissing {
		t.Fatalf("a head given: %+v, %v", report, err)
	}
}

// TestIntegrationVerifyNeedsTheReader: without audit_reader the table cannot be read, and Verify says so.
func TestIntegrationVerifyNeedsTheReader(t *testing.T) {
	_, writer, _ := open(t)
	_, err := Verify(context.Background(), writer, nil)
	if sqlState(err) != "42501" || !strings.HasPrefix(err.Error(), "audit: verify: ") {
		t.Fatalf("%v", err)
	}
}
