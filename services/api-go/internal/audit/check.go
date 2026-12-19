package audit

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Beginner begins a transaction: a pool.
type Beginner interface {
	BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error)
}

// VerifyWithin is Verify in a read-only transaction of its own, whose one statement may run for limit instead of the
// pool's statement_timeout: the chain only grows, as nothing is removed from the audit (ADR 0031, decision 12).
func VerifyWithin(ctx context.Context, db Beginner, limit time.Duration, heads []Head) (Report, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return Report{}, fmt.Errorf("audit: verify: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", limit.Milliseconds())); err != nil {
		return Report{}, fmt.Errorf("audit: verify: %w", err)
	}
	return Verify(ctx, tx, heads)
}

// Line is the system log's line for a check (docs/runbooks/audit.md, section 3): what it found, then the chain's head.
// The caller adds who asked and how the check was recorded.
func (r Report) Line() string {
	line := "audit verify: "
	switch {
	case r.Breaks > 0:
		line += fmt.Sprintf("broken at %d of %s, the first seq %d (%s)", r.Breaks, RowCount(r.Rows), r.First.Seq,
			r.First.Reason)
	case r.Intact():
		line += "intact: " + RowCount(r.Rows)
	default:
		line += "broken: " + RowCount(r.Rows)
	}
	if h := r.Heads; h != nil {
		line += fmt.Sprintf("; heads given %d, not held %d", h.Given, h.NotHeld)
		if h.First != nil {
			line += fmt.Sprintf(", the first seq %d (%s)", h.First.Seq, h.First.State)
		}
	}
	if r.Rows == 0 {
		return line + "; head none"
	}
	return line + fmt.Sprintf("; head seq %d hash %s", r.HeadSeq, hex.EncodeToString(r.HeadHash))
}

// RowCount is "1 row", or "<n> rows".
func RowCount(n int64) string {
	if n == 1 {
		return "1 row"
	}
	return fmt.Sprintf("%d rows", n)
}
