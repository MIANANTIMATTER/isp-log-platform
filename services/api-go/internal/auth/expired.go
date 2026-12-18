package auth

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/sessions"
)

// RemoveOldSessions removes the session rows that ended or expired more than keep ago (isp-api's cleanup). A session
// that expired without being ended gets its session_expired audit row in the transaction that removes its row, so
// each is recorded exactly once, keep after it expired; when the row cannot be written, the session stays for the
// next round (ADR 0031, part 2.5b3). A session that ended was recorded when it ended.
func (h *Handler) RemoveOldSessions(ctx context.Context, keep time.Duration) (int64, error) {
	return h.store.CleanupWith(ctx, keep, func(tx pgx.Tx, e sessions.Expired) error {
		_, err := audit.Append(ctx, tx, expiredRow(e))
		return err
	})
}

// expiredRow is a session_expired row: outcome idle or absolute, the account, the address the session started
// from, and in criteria its state and when it started, was last used and expired. The row's own time is when it
// was written.
func expiredRow(e sessions.Expired) audit.Event {
	outcome := "idle"
	if e.Absolute {
		outcome = "absolute"
	}
	return audit.Event{Action: audit.SessionExpired, Outcome: outcome, UserID: e.UserID, Username: e.Username,
		ClientAddr: e.Client, Criteria: map[string]string{"state": string(e.State),
			"started_at":   e.Started.UTC().Format(time.RFC3339),
			"last_seen_at": e.LastSeen.UTC().Format(time.RFC3339),
			"expired_at":   e.At.UTC().Format(time.RFC3339)}}
}
