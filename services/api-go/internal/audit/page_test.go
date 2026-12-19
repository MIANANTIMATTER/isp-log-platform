package audit

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/testpg"
)

// everyTenant is the auditor's scope, and oneTenant a scope of tenant-a alone, which audit.view never has today.
func everyTenant() Scope {
	rights, _ := roles.Of([]roles.Assignment{{Role: roles.Auditor, EveryTenant: true}})
	return rights.Scope(roles.ViewAudit)
}

func oneTenant() Scope {
	rights, _ := roles.Of([]roles.Assignment{{Role: roles.Auditor, Tenant: "tenant-a"}})
	return rights.Scope(roles.ViewOperations)
}

// seqs are a page's rows by seq.
func seqs(t *testing.T, r Reader, scope Scope, f Filter, limit int) ([]int64, bool) {
	t.Helper()
	entries, more, err := Page(context.Background(), r, scope, f, limit)
	if err != nil {
		t.Fatalf("%+v: %v", f, err)
	}
	found := make([]int64, len(entries))
	for i, e := range entries {
		found[i] = e.Seq
	}
	return found, more
}

// add appends a row whose seq must be want, and answers when the database says it occurred.
func add(t *testing.T, db *testpg.DB, w Querier, want int64, e Event) time.Time {
	t.Helper()
	seq, err := Append(context.Background(), w, e)
	if err != nil || seq != want {
		t.Fatalf("row %d: seq %d, %v", want, seq, err)
	}
	var at time.Time
	db.Scan("SELECT occurred_at FROM isp_audit.events WHERE seq = $1", []any{seq}, &at)
	return at
}

// TestIntegrationPageFilters: each filter chooses its rows and no other, alone and together, newest first; and a
// scope of some tenants hides every other row, those without a tenant too.
func TestIntegrationPageFilters(t *testing.T) {
	db, writer, reader := open(t)
	var ana, bo string
	db.Scan("INSERT INTO isp_catalog.users (username) VALUES ('fictional.ana') RETURNING user_id::text", nil, &ana)
	db.Scan("INSERT INTO isp_catalog.users (username) VALUES ('fictional.bo') RETURNING user_id::text", nil, &bo)
	at := make([]time.Time, 8)
	for i, e := range []Event{
		{Action: Login, Outcome: "ok", UserID: ana, Username: "fictional.ana", RequestID: "api-1",
			ClientAddr: netip.MustParseAddr("198.51.100.7")},
		{Action: LoginFailed, Outcome: "wrong_password", UserID: ana, Username: "fictional.ana", RequestID: "api-2",
			ClientAddr: netip.MustParseAddr("198.51.100.77")},
		{Action: LoginFailed, Outcome: "unknown_account", Username: "fictional.typed%", RequestID: "api-3",
			ClientAddr: netip.MustParseAddr("2001:db8::7")},
		{Action: Search, Outcome: "ok", UserID: bo, Username: "fictional.bo", RequestID: "api-4", TenantID: "tenant-a",
			CaseReason: "a fictional reason", CaseReference: "CASE-1"},
		{Action: Export, Outcome: "ok", UserID: bo, Username: "fictional.bo", RequestID: "api-5", TenantID: "tenant-b",
			ExportID: "export-1", CaseReason: "a fictional reason", CaseReference: "CASE-2"},
		{Action: ExportDownloaded, Outcome: "ok", UserID: bo, Username: "fictional.bo", RequestID: "api-6",
			TenantID: "tenant-b", ExportID: "export-1"},
		{Action: AuditVerified, Outcome: "intact"},
	} {
		at[i+1] = add(t, db, writer, int64(i+1), e)
	}
	for _, c := range []struct {
		name string
		f    Filter
		want []int64
	}{
		{"none", Filter{}, []int64{7, 6, 5, 4, 3, 2, 1}},
		{"from, inclusive", Filter{From: at[5]}, []int64{7, 6, 5}},
		{"to, exclusive", Filter{To: at[3]}, []int64{2, 1}},
		{"from and to", Filter{From: at[3], To: at[5]}, []int64{4, 3}},
		{"one action", Filter{Actions: []Action{LoginFailed}}, []int64{3, 2}},
		{"two actions", Filter{Actions: []Action{Login, Export}}, []int64{5, 1}},
		{"an outcome", Filter{Outcome: "ok"}, []int64{6, 5, 4, 1}},
		{"an account", Filter{UserID: ana}, []int64{2, 1}},
		{"a name", Filter{Username: "fictional.typed%"}, []int64{3}},
		{"part of a name", Filter{Username: "fictional.%"}, []int64{}},
		{"a tenant", Filter{TenantID: "tenant-b"}, []int64{6, 5}},
		{"a request", Filter{RequestID: "api-4"}, []int64{4}},
		{"an export", Filter{ExportID: "export-1"}, []int64{6, 5}},
		{"a case", Filter{CaseReference: "CASE-1"}, []int64{4}},
		{"an address", Filter{Client: netip.MustParsePrefix("198.51.100.7/32")}, []int64{1}},
		{"a network", Filter{Client: netip.MustParsePrefix("198.51.100.0/24")}, []int64{2, 1}},
		{"an IPv6 network", Filter{Client: netip.MustParsePrefix("2001:db8::/32")}, []int64{3}},
		{"before a seq", Filter{Before: 3}, []int64{2, 1}},
		{"every filter", Filter{From: at[1], To: at[7], Actions: []Action{Search, Export}, Outcome: "ok", UserID: bo,
			Username: "fictional.bo", TenantID: "tenant-b", RequestID: "api-5", ExportID: "export-1",
			CaseReference: "CASE-2", Before: 6}, []int64{5}},
		{"two that no row meets", Filter{UserID: ana, TenantID: "tenant-a"}, []int64{}},
	} {
		if got, more := seqs(t, reader, everyTenant(), c.f, MaxPage); !slices.Equal(got, c.want) || more {
			t.Errorf("%s: %v, more %t; want %v", c.name, got, more, c.want)
		}
	}
	if got, _ := seqs(t, reader, oneTenant(), Filter{}, MaxPage); !slices.Equal(got, []int64{4}) {
		t.Errorf("tenant-a's scope: %v", got)
	}
	if got, _ := seqs(t, reader, oneTenant(), Filter{TenantID: "tenant-b"}, MaxPage); len(got) != 0 {
		t.Errorf("tenant-a's scope, filtered to tenant-b: %v", got)
	}
	if got, _ := seqs(t, reader, roles.Scope{}, Filter{}, MaxPage); len(got) != 0 {
		t.Errorf("an empty scope: %v", got)
	}
}

// TestIntegrationPagesHoldEveryRowOnce: page after page holds every row once, also when rows are added meanwhile or
// the server's clock was set back, and the last page says it is the last, also when it is full.
func TestIntegrationPagesHoldEveryRowOnce(t *testing.T) {
	db, writer, reader := open(t)
	for seq := range int64(6) {
		add(t, db, writer, seq+1, Event{Action: Login, Outcome: "ok"})
	}
	db.Exec("ALTER TABLE isp_audit.events DISABLE TRIGGER USER",
		"UPDATE isp_audit.events SET occurred_at = occurred_at - interval '1 hour' WHERE seq IN (2, 5)",
		"ALTER TABLE isp_audit.events ENABLE TRIGGER USER")
	first, more := seqs(t, reader, everyTenant(), Filter{}, 3)
	if !slices.Equal(first, []int64{6, 5, 4}) || !more {
		t.Errorf("the first page: %v, more %t", first, more)
	}
	add(t, db, writer, 7, Event{Action: Login, Outcome: "ok"})
	second, more := seqs(t, reader, everyTenant(), Filter{Before: 4}, 3)
	if !slices.Equal(second, []int64{3, 2, 1}) || more {
		t.Errorf("the last page, full: %v, more %t", second, more)
	}
	if past, more := seqs(t, reader, everyTenant(), Filter{Before: 1}, 3); len(past) != 0 || more {
		t.Errorf("past the last page: %v, more %t", past, more)
	}
	for _, limit := range []int{0, -1, MaxPage + 1} {
		if _, _, err := Page(context.Background(), reader, everyTenant(), Filter{}, limit); err == nil {
			t.Errorf("a page of %d was read", limit)
		}
	}
}

// TestIntegrationPageLeavesNoPreparedStatement: each page is planned for its own filter (Page), so the connection
// keeps no statement of it; the same query sent as pgx does by default is kept, so the test would see one.
func TestIntegrationPageLeavesNoPreparedStatement(t *testing.T) {
	_, _, reader := open(t)
	ctx := context.Background()
	conn, err := reader.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	kept := func() (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE $1",
			pageColumns+"%").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for range 2 {
		seqs(t, conn, everyTenant(), Filter{Actions: []Action{RoleChanged}, Client: netip.MustParsePrefix("::/0")}, 1)
	}
	if n := kept(); n != 0 {
		t.Errorf("%d prepared statements after two pages", n)
	}
	rows, err := conn.Query(ctx, pageColumns+"seq < $1", 1)
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if n := kept(); n != 1 {
		t.Errorf("%d prepared statements after a query of pgx's default kind", n)
	}
}

// TestIntegrationPageGivesEachColumn: every column as written, NULLs as nil, the address without its mask and the
// hash of the row; a login without audit_reader, or a caller that has gone, reads nothing.
func TestIntegrationPageGivesEachColumn(t *testing.T) {
	db, writer, reader := open(t)
	var user string
	db.Scan("INSERT INTO isp_catalog.users (username) VALUES ('fictional.user') RETURNING user_id::text", nil, &user)
	count := int64(3)
	first := add(t, db, writer, 1, Event{Action: Search, Outcome: "ok", UserID: user, Username: "fictional.user",
		TenantID: "tenant-a", RequestID: "api-1", ExportID: "export-1", CaseReason: "a fictional case reason",
		CaseReference: "CASE-1", Criteria: map[string]any{"ip": "192.0.2.1"}, ResultCount: &count,
		ClientAddr: netip.MustParseAddr("198.51.100.7")})
	second := add(t, db, writer, 2, Event{Action: AuditVerified, Outcome: "intact"})
	hash := func(seq int64) (h []byte) {
		db.Scan("SELECT hash FROM isp_audit.events WHERE seq = $1", []any{seq}, &h)
		return h
	}
	text := func(s string) *string { return &s }
	want := []Entry{{Seq: 2, OccurredAt: second, Action: "audit_verified", Outcome: "intact", Hash: hash(2)},
		{Seq: 1, OccurredAt: first, UserID: &user, Username: text("fictional.user"), Action: "search", Outcome: "ok",
			TenantID: text("tenant-a"), RequestID: text("api-1"), ExportID: text("export-1"),
			CaseReason: text("a fictional case reason"), CaseReference: text("CASE-1"),
			Criteria: []byte(`{"ip": "192.0.2.1"}`), ResultCount: &count, ClientAddr: text("198.51.100.7"),
			Hash: hash(1)}}
	got, more, err := Page(context.Background(), reader, everyTenant(), Filter{}, MaxPage)
	if err != nil || more || !reflect.DeepEqual(got, want) {
		t.Errorf("%+v, more %t, %v\nwant %+v", got, more, err, want)
	}
	if bytes.Equal(hash(1), hash(2)) {
		t.Error("two rows have one hash")
	}
	_, _, err = Page(context.Background(), writer, everyTenant(), Filter{}, MaxPage)
	if catalog.Classify(err) != catalog.MissingPrivileges || !strings.HasPrefix(err.Error(), "audit: page: ") {
		t.Errorf("without audit_reader: %v", err)
	}
	gone, leave := context.WithCancel(context.Background())
	leave()
	_, _, err = Page(gone, reader, everyTenant(), Filter{}, MaxPage)
	if !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "audit: page: ") {
		t.Errorf("for a caller that has gone: %v", err)
	}
}
