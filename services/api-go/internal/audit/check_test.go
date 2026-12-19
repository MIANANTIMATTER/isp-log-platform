package audit

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"isp-log-platform/services/api-go/internal/catalog"
)

// TestLine: the system log's line for each finding, as docs/runbooks/audit.md (section 3) gives it.
func TestLine(t *testing.T) {
	hash := bytes.Repeat([]byte{0xab}, 32)
	head := func(seq string) string { return "; head seq " + seq + " hash " + strings.Repeat("ab", 32) }
	first := &Break{Seq: 3, Reason: BrokenLink}
	missing := &NotHeld{Head{Seq: 5, Hash: bytes.Repeat([]byte{0x0c}, 32)}, HeadMissing}
	for _, c := range []struct {
		report Report
		want   string
	}{
		{Report{}, "intact: 0 rows; head none"},
		{Report{Rows: 1, HeadSeq: 7, HeadHash: hash}, "intact: 1 row" + head("7")},
		{Report{Rows: 4, HeadSeq: 6, HeadHash: hash, Heads: &Heads{Given: 2, Newest: 5}},
			"intact: 4 rows; heads given 2, not held 0" + head("6")},
		{Report{Rows: 9, HeadSeq: 11, HeadHash: hash, Breaks: 2, First: first},
			"broken at 2 of 9 rows, the first seq 3 (link)" + head("11")},
		{Report{Rows: 4, HeadSeq: 4, HeadHash: hash, Heads: &Heads{Given: 2, Newest: 5, NotHeld: 1, First: missing}},
			"broken: 4 rows; heads given 2, not held 1, the first seq 5 (missing)" + head("4")},
		{Report{Rows: 1, HeadSeq: 3, HeadHash: hash, Breaks: 1, First: first,
			Heads: &Heads{Given: 1, Newest: 5, NotHeld: 1, First: missing}},
			"broken at 1 of 1 row, the first seq 3 (link); heads given 1, not held 1, the first seq 5 (missing)" +
				head("3")},
		{Report{Heads: &Heads{Given: 1, Newest: 5, NotHeld: 1, First: missing}},
			"broken: 0 rows; heads given 1, not held 1, the first seq 5 (missing); head none"},
	} {
		if got := c.report.Line(); got != "audit verify: "+c.want {
			t.Errorf("%s\nwant audit verify: %s", got, c.want)
		}
	}
}

// watched is a pool whose transactions note the settings a query of theirs runs under.
type watched struct {
	*pgxpool.Pool
	saw *[]string
}

type watchedTx struct {
	pgx.Tx
	saw *[]string
}

func (w watched) BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	tx, err := w.Pool.BeginTx(ctx, options)
	return watchedTx{tx, w.saw}, err
}

const settings = `SELECT concat_ws(' ', current_setting('statement_timeout'), current_setting('transaction_read_only'))`

func (w watchedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	var got string
	if err := w.Tx.QueryRow(ctx, settings).Scan(&got); err != nil {
		return nil, err
	}
	*w.saw = append(*w.saw, got)
	return w.Tx.Query(ctx, sql, args...)
}

// TestIntegrationVerifyWithin: the check reads in a read-only transaction whose statement may run for the limit, and
// leaves the connection as it was; a read past the limit is ended by PostgreSQL, also when the caller would wait; and
// the heads given are looked for.
func TestIntegrationVerifyWithin(t *testing.T) {
	db, writer, reader := open(t)
	ctx := context.Background()
	chain(t, writer)
	var saw []string
	for _, limit := range []time.Duration{time.Hour, 1500 * time.Millisecond} {
		report, err := VerifyWithin(ctx, watched{reader, &saw}, limit, nil)
		if err != nil || !report.Intact() || report.Rows != 5 || report.Heads != nil {
			t.Fatalf("%v: %+v, %v", limit, report, err)
		}
	}
	if strings.Join(saw, ", ") != "1h on, 1500ms on" {
		t.Errorf("the reads ran under %q", saw)
	}
	var after string
	if err := reader.QueryRow(ctx, settings).Scan(&after); err != nil || after != "15s off" ||
		reader.Stat().TotalConns() != 1 {
		t.Errorf("the connection afterwards: %q, %v, %d connections", after, err, reader.Stat().TotalConns())
	}
	report, err := VerifyWithin(ctx, reader, time.Hour, []Head{{Seq: 5, Hash: make([]byte, 32)}})
	if err != nil || report.Intact() || report.Heads == nil || report.Heads.First.State != HeadChanged {
		t.Errorf("a head the chain does not hold: %+v, %v", report, err)
	}

	release := db.Hold("LOCK TABLE isp_audit.events IN ACCESS EXCLUSIVE MODE")
	start := time.Now()
	_, err = VerifyWithin(ctx, reader, 200*time.Millisecond, nil)
	if took := time.Since(start); sqlState(err) != "57014" || catalog.Classify(err) != catalog.TimedOut ||
		took > 3*time.Second || !strings.HasPrefix(err.Error(), "audit: verify: ") {
		t.Errorf("a read past the limit: %v after %v", err, took)
	}
	release()
	if report := verify(t, reader); report.Rows != 5 {
		t.Errorf("the next check: %+v", report)
	}

	reader.Close()
	if _, err := VerifyWithin(ctx, reader, time.Hour, nil); err == nil ||
		!strings.HasPrefix(err.Error(), "audit: verify: ") {
		t.Errorf("a pool that begins nothing: %v", err)
	}
}
