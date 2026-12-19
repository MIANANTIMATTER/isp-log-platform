package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// MaxPage bounds a page's rows.
const MaxPage = 200

// Filter chooses the rows of a Page (part 2.5c1). A zero field chooses every row.
type Filter struct {
	// From and To bound the rows' time: at From or later, and before To.
	From, To time.Time
	// Actions are the actions chosen, any of them.
	Actions []Action
	Outcome string
	UserID  string
	// Username is the exact name in the row, which for a failed login is the one that was tried.
	Username            string
	TenantID            string
	RequestID, ExportID string
	CaseReference       string
	// Client is the network of the client's address: a /32 or /128 for one address.
	Client netip.Prefix
	// Before keeps only the rows with a smaller seq: the page after one whose last row has this seq.
	Before int64
}

// Entry is one row as an auditor reads it; nil is NULL. Criteria is JSON.
type Entry struct {
	Seq                       int64
	OccurredAt                time.Time
	UserID, Username          *string
	Action, Outcome           string
	TenantID                  *string
	RequestID, ExportID       *string
	CaseReason, CaseReference *string
	Criteria                  json.RawMessage
	ResultCount               *int64
	ClientAddr                *string
	Hash                      []byte
}

// Scope limits a query to the tenants a permission is granted for (roles.Scope).
type Scope interface {
	Where(column string, args []any) (string, []any)
}

const pageColumns = `SELECT seq, occurred_at, user_id::text, username, action, outcome, tenant_id, request_id,
	export_id, case_reason, case_reference, criteria::text, result_count, host(client_addr), hash
	FROM isp_audit.events WHERE `

// Page reads the newest rows within scope that f chooses, newest first, at most limit (1 to MaxPage) of them, and
// says whether older ones are left. Rows are only ever added, each with a greater seq, so a page after another
// (Filter.Before) neither repeats nor misses a row. It needs audit_reader.
func Page(ctx context.Context, r Reader, scope Scope, f Filter, limit int) ([]Entry, bool, error) {
	if limit < 1 || limit > MaxPage {
		return nil, false, fmt.Errorf("audit: a page has 1 to %d rows", MaxPage)
	}
	where, args := f.where(scope)
	// Not a prepared statement, which pgx would keep: after five runs PostgreSQL may plan one for any value, and then
	// it reads the whole table for an action or a tenant with few rows, though their index has them.
	args = append([]any{pgx.QueryExecModeDescribeExec}, args...)
	rows, err := r.Query(ctx, pageColumns+where+fmt.Sprintf(" ORDER BY seq DESC LIMIT %d", limit+1), args...)
	if err != nil {
		return nil, false, fmt.Errorf("audit: page: %w", err)
	}
	defer rows.Close()
	var entries []Entry
	for rows.Next() {
		var e Entry
		var criteria *string
		if err := rows.Scan(&e.Seq, &e.OccurredAt, &e.UserID, &e.Username, &e.Action, &e.Outcome, &e.TenantID,
			&e.RequestID, &e.ExportID, &e.CaseReason, &e.CaseReference, &criteria, &e.ResultCount, &e.ClientAddr,
			&e.Hash); err != nil {
			return nil, false, fmt.Errorf("audit: page: %w", err)
		}
		if criteria != nil {
			e.Criteria = json.RawMessage(*criteria)
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("audit: page: %w", err)
	}
	if len(entries) > limit {
		return entries[:limit], true, nil
	}
	return entries, false, nil
}

// where is f's condition within scope, with its arguments.
func (f Filter) where(scope Scope) (string, []any) {
	condition, args := scope.Where("tenant_id", nil)
	conditions := []string{condition}
	add := func(format string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf(format, len(args)))
	}
	if !f.From.IsZero() {
		add("occurred_at >= $%d", f.From)
	}
	if !f.To.IsZero() {
		add("occurred_at < $%d", f.To)
	}
	if len(f.Actions) > 0 {
		names := make([]string, len(f.Actions))
		for i, a := range f.Actions {
			names[i] = string(a)
		}
		add("action = ANY($%d)", names)
	}
	for _, x := range []struct{ format, value string }{
		{"outcome = $%d", f.Outcome}, {"user_id = $%d::uuid", f.UserID}, {"username = $%d", f.Username},
		{"tenant_id = $%d", f.TenantID}, {"request_id = $%d", f.RequestID}, {"export_id = $%d", f.ExportID},
		{"case_reference = $%d", f.CaseReference},
	} {
		if x.value != "" {
			add(x.format, x.value)
		}
	}
	if f.Client.IsValid() {
		add("client_addr <<= $%d::inet", f.Client.String())
	}
	if f.Before > 0 {
		add("seq < $%d", f.Before)
	}
	return strings.Join(conditions, " AND "), args
}
