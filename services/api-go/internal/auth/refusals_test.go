package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"isp-log-platform/services/api-go/internal/audit"
)

// rowsDB takes audit rows as isp_audit.append would, keeping each one's values, or refuses them all with fail.
type rowsDB struct {
	mu   sync.Mutex
	rows []string
	fail error
}

func (d *rowsDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.fail != nil {
		return failedRow{d.fail}
	}
	// action, outcome, user_id, username, tenant, request_id, export_id, reason, reference, criteria, count, client
	d.rows = append(d.rows, fmt.Sprintf("%v %v user=%v name=%v request=%v client=%v %v", args[0], args[1], args[2],
		args[3], args[5], args[11], args[9]))
	return seqRow(len(d.rows))
}

func (d *rowsDB) taken() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.rows...)
}

type seqRow int64

func (s seqRow) Scan(dest ...any) error {
	*dest[0].(*int64) = int64(s)
	return nil
}

type failedRow struct{ err error }

func (f failedRow) Scan(...any) error { return f.err }

var refusalsStart = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

func csrfKey(outcome, client string) refusalKey {
	return refusalKey{action: audit.CSRFFailed, outcome: outcome, route: "POST " + LoginPath,
		network: addrKey(netip.MustParseAddr(client))}
}

func addFrom(g *refusals, k refusalKey, requestID, client string) {
	g.add(k, requestID, netip.MustParseAddr(client))
}

func pending(g *refusals) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pending
}

// TestRefusalsAreGroupedByKindAndNetwork: one row per kind and network, oldest first, with the first refusal's
// request and client, the count, the first's and the last's time; IPv6 by its /64.
func TestRefusalsAreGroupedByKindAndNetwork(t *testing.T) {
	clock := &testClock{t: refusalsStart}
	g := newRefusals(clock.now)
	throttledLogin := func(client string) refusalKey {
		return refusalKey{action: audit.LoginFailed, outcome: throttled, username: "fictional.ada",
			network: addrKey(netip.MustParseAddr(client))}
	}
	addFrom(g, csrfKey("origin", "198.51.100.7"), "req-a", "198.51.100.7")
	clock.add(10 * time.Second)
	addFrom(g, csrfKey("origin", "198.51.100.7"), "req-b", "198.51.100.7")
	clock.add(10 * time.Second)
	addFrom(g, csrfKey("origin", "198.51.100.8"), "req-c", "198.51.100.8")
	clock.add(5 * time.Second)
	addFrom(g, throttledLogin("2001:db8:1:2::5"), "req-d", "2001:db8:1:2::5")
	clock.add(5 * time.Second)
	addFrom(g, throttledLogin("2001:db8:1:2::9"), "req-e", "2001:db8:1:2::9")
	clock.add(5 * time.Second)
	addFrom(g, throttledLogin("2001:db8:1:3::1"), "req-f", "2001:db8:1:3::1")
	if n := pending(g); n != 6 {
		t.Errorf("%d pending, want 6", n)
	}
	db := &rowsDB{}
	if err := g.write(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`csrf_failed origin user=<nil> name=<nil> request=req-a client=198.51.100.7 ` +
			`{"count":2,"first_at":"2026-12-18T10:00:00Z",` +
			`"last_at":"2026-12-18T10:00:10Z","network":"198.51.100.7/32","route":"POST /api/v1/auth/login"}`,
		`csrf_failed origin user=<nil> name=<nil> request=req-c client=198.51.100.8 ` +
			`{"count":1,"first_at":"2026-12-18T10:00:20Z",` +
			`"last_at":"2026-12-18T10:00:20Z","network":"198.51.100.8/32","route":"POST /api/v1/auth/login"}`,
		`login_failed throttled user=<nil> name=fictional.ada request=req-d client=2001:db8:1:2::5 ` +
			`{"count":2,"first_at":"2026-12-18T10:00:25Z",` +
			`"last_at":"2026-12-18T10:00:30Z","network":"2001:db8:1:2::/64"}`,
		`login_failed throttled user=<nil> name=fictional.ada request=req-f client=2001:db8:1:3::1 ` +
			`{"count":1,"first_at":"2026-12-18T10:00:35Z",` +
			`"last_at":"2026-12-18T10:00:35Z","network":"2001:db8:1:3::/64"}`,
	}
	if got := db.taken(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if n := pending(g); n != 0 || g.written.Load() != 4 || g.failed.Load() != 0 {
		t.Errorf("%d pending, %d written, %d failed", n, g.written.Load(), g.failed.Load())
	}
	if err := g.write(context.Background(), db); err != nil || len(db.taken()) != 4 {
		t.Errorf("a second write: %v, %d rows", err, len(db.taken()))
	}
}

// TestRefusalsBeyondTheCapAreFolded: past maxGroups networks, a new network's refusals join one group per action
// and outcome, without an address, a name or a route; a network already kept still has its own. Groups whose first
// refusals came at the same time are written in the order they were made.
func TestRefusalsBeyondTheCapAreFolded(t *testing.T) {
	clock := &testClock{t: refusalsStart}
	g := newRefusals(clock.now)
	for i := range maxGroups {
		addFrom(g, csrfKey("origin", fmt.Sprintf("192.0.2.%d", i)), fmt.Sprintf("req-%d", i), fmt.Sprintf("192.0.2.%d", i))
	}
	clock.add(time.Second)
	addFrom(g, csrfKey("origin", "192.0.2.200"), "req-x", "192.0.2.200")
	addFrom(g, csrfKey("fetch_site", "192.0.2.201"), "req-y", "192.0.2.201")
	clock.add(time.Second)
	addFrom(g, csrfKey("origin", "192.0.2.202"), "req-z", "192.0.2.202")
	addFrom(g, csrfKey("origin", "192.0.2.0"), "req-0b", "192.0.2.0")
	if g.folded.Load() != 3 {
		t.Errorf("%d folded, want 3", g.folded.Load())
	}
	db := &rowsDB{}
	if err := g.write(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	rows := db.taken()
	if len(rows) != maxGroups+2 {
		t.Fatalf("%d rows, want %d", len(rows), maxGroups+2)
	}
	if !strings.HasPrefix(rows[0], `csrf_failed origin user=<nil> name=<nil> request=req-0 client=192.0.2.0 {"count":2,`) {
		t.Errorf("the first network's row: %s", rows[0])
	}
	folded := []string{
		`csrf_failed origin user=<nil> name=<nil> request=req-x client=<nil> ` +
			`{"count":2,"first_at":"2026-12-18T10:00:01Z","folded":true,"last_at":"2026-12-18T10:00:02Z"}`,
		`csrf_failed fetch_site user=<nil> name=<nil> request=req-y client=<nil> ` +
			`{"count":1,"first_at":"2026-12-18T10:00:01Z","folded":true,"last_at":"2026-12-18T10:00:01Z"}`,
	}
	if got := rows[maxGroups:]; strings.Join(got, "\n") != strings.Join(folded, "\n") {
		t.Errorf("the folded rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(folded, "\n"))
	}
	for i, row := range rows[:maxGroups] {
		if !strings.Contains(row, fmt.Sprintf(" request=req-%d client=192.0.2.%d ", i, i)) {
			t.Errorf("row %d: %s", i, row)
		}
	}
	// The groups are gone with their rows, so the next minute has room for 60 networks again.
	addFrom(g, csrfKey("origin", "192.0.2.203"), "req-n", "192.0.2.203")
	if g.folded.Load() != 3 {
		t.Errorf("%d folded after the write, want 3", g.folded.Load())
	}
}

// TestRefusalsWaitForTheDatabase: when a row cannot be written, its group and every later one are kept, joined by
// what comes meanwhile, and written the next time.
func TestRefusalsWaitForTheDatabase(t *testing.T) {
	clock := &testClock{t: refusalsStart}
	g := newRefusals(clock.now)
	addFrom(g, csrfKey("origin", "198.51.100.7"), "req-a", "198.51.100.7")
	clock.add(time.Second)
	addFrom(g, csrfKey("token", "198.51.100.8"), "req-b", "198.51.100.8")
	db := &rowsDB{fail: errors.New("fictional outage")}
	if err := g.write(context.Background(), db); err == nil {
		t.Fatal("a failed write answered no error")
	}
	if n := pending(g); n != 2 || g.failed.Load() != 1 || g.written.Load() != 0 {
		t.Errorf("after the failure: %d pending, %d failed, %d written", n, g.failed.Load(), g.written.Load())
	}
	clock.add(time.Minute)
	addFrom(g, csrfKey("origin", "198.51.100.7"), "req-c", "198.51.100.7")
	addFrom(g, csrfKey("origin", "198.51.100.9"), "req-d", "198.51.100.9")
	db.fail = nil
	if err := g.write(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`csrf_failed origin user=<nil> name=<nil> request=req-a client=198.51.100.7 ` +
			`{"count":2,"first_at":"2026-12-18T10:00:00Z",` +
			`"last_at":"2026-12-18T10:01:01Z","network":"198.51.100.7/32","route":"POST /api/v1/auth/login"}`,
		`csrf_failed token user=<nil> name=<nil> request=req-b client=198.51.100.8 ` +
			`{"count":1,"first_at":"2026-12-18T10:00:01Z",` +
			`"last_at":"2026-12-18T10:00:01Z","network":"198.51.100.8/32","route":"POST /api/v1/auth/login"}`,
		`csrf_failed origin user=<nil> name=<nil> request=req-d client=198.51.100.9 ` +
			`{"count":1,"first_at":"2026-12-18T10:01:01Z",` +
			`"last_at":"2026-12-18T10:01:01Z","network":"198.51.100.9/32","route":"POST /api/v1/auth/login"}`,
	}
	if got := db.taken(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if n := pending(g); n != 0 || g.written.Load() != 3 {
		t.Errorf("%d pending, %d written", n, g.written.Load())
	}
}

// TestStopRefusals: at a stop the gathered refusals are written; without the database they are counted as lost,
// with an error line giving their number.
func TestStopRefusals(t *testing.T) {
	for _, down := range []bool{false, true} {
		journal := &bytes.Buffer{}
		db := &rowsDB{}
		h := &Handler{db: db, logger: slog.New(slog.NewJSONHandler(journal, nil)), refused: newRefusals(time.Now)}
		addFrom(h.refused, csrfKey("origin", "198.51.100.7"), "req-a", "198.51.100.7")
		addFrom(h.refused, csrfKey("origin", "198.51.100.7"), "req-b", "198.51.100.7")
		addFrom(h.refused, csrfKey("token", "198.51.100.8"), "req-c", "198.51.100.8")
		if down {
			db.fail = errors.New("fictional outage")
		}
		h.StopRefusals(context.Background())
		var b strings.Builder
		h.refused.writeMetrics(&b)
		switch {
		case !down && (len(db.taken()) != 2 || h.refused.lost.Load() != 0 || journal.Len() != 0):
			t.Errorf("with the database: %d rows, %d lost, journal %s", len(db.taken()), h.refused.lost.Load(), journal)
		case down && (len(db.taken()) != 0 || h.refused.lost.Load() != 3 || pending(h.refused) != 0 ||
			!strings.Contains(journal.String(),
				`"level":"ERROR","msg":"audit: refusals lost at stop","refusals":3,"reason":"failed"`)):
			t.Errorf("without the database: %d rows, %d lost, journal %s", len(db.taken()), h.refused.lost.Load(), journal)
		}
		if down && !strings.Contains(b.String(), "isp_api_refusals_lost_total 3\n") {
			t.Errorf("metrics %s", b.String())
		}
	}
}
