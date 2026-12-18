package audit

import (
	"context"
	"encoding/hex"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// TestTheActions: migration 20's list, in its order (the integration tests hold the database to it).
func TestTheActions(t *testing.T) {
	want := []Action{"login", "login_failed", "logout", "session_expired", "password_changed", "search",
		"search_refused", "export", "export_downloaded", "export_expired", "user_changed", "role_changed",
		"device_changed", "alert_acknowledged", "alert_silenced", "live_started", "live_stopped", "csrf_failed",
		"bootstrap", "audit_verified"}
	if got := Actions(); !slices.Equal(got, want) {
		t.Fatalf("actions %v, want %v", got, want)
	}
	list := Actions()
	list[0] = "changed"
	if Actions()[0] != Login {
		t.Fatal("Actions gives the package's own list")
	}
}

func TestClipName(t *testing.T) {
	long := strings.Repeat("é", MaxName+5)
	for _, c := range []struct{ name, in, want string }{
		{"empty stays empty (NULL)", "", ""},
		{"a valid name is kept", "fictional.user@example", "fictional.user@example"},
		{"any typed text is kept", "<b>x</b> 'y'", "<b>x</b> 'y'"},
		{"exactly the limit is kept", strings.Repeat("a", MaxName), strings.Repeat("a", MaxName)},
		{"characters, not bytes, are counted", long, strings.Repeat("é", MaxName)},
		{"invalid UTF-8 is replaced", "a\xffb", "a\uFFFDb"},
		{"NUL is removed", "a\x00b", "ab"},
	} {
		got := ClipName(c.in)
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
		if !utf8.ValidString(got) || utf8.RuneCountInString(got) > MaxName {
			t.Errorf("%s: %q is not one the table takes", c.name, got)
		}
	}
}

// noDatabase fails a test that reaches the database.
type noDatabase struct{ t *testing.T }

func (n noDatabase) QueryRow(context.Context, string, ...any) pgx.Row {
	n.t.Fatal("the database was reached")
	return nil
}

func TestAppendRefusesBeforeTheDatabase(t *testing.T) {
	for _, c := range []struct {
		name string
		e    Event
	}{
		{"an unknown action", Event{Action: "deleted", Outcome: "ok"}},
		{"no action", Event{Outcome: "ok"}},
		{"no outcome", Event{Action: Login}},
		{"an outcome that is not a word", Event{Action: Login, Outcome: "OK"}},
		{"an outcome with a space", Event{Action: Login, Outcome: "not ok"}},
		{"criteria that are not JSON", Event{Action: Search, Outcome: "ok", Criteria: func() {}}},
	} {
		_, err := Append(context.Background(), noDatabase{t}, c.e)
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", c.name, err)
		}
	}
}

// recorder keeps what Append sends and answers seq 42.
type recorder struct {
	sql  string
	args []any
}

func (r *recorder) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	r.sql, r.args = sql, args
	return seq42{}
}

type seq42 struct{}

func (seq42) Scan(dest ...any) error {
	*dest[0].(*int64) = 42
	return nil
}

func TestAppendSendsTheEvent(t *testing.T) {
	count := int64(7)
	for _, c := range []struct {
		name string
		e    Event
		want []any
	}{
		{"empty values are NULL", Event{Action: Logout, Outcome: "ok"},
			[]any{"logout", "ok", nil, nil, nil, nil, nil, nil, nil, nil, (*int64)(nil), nil}},
		{"every value", Event{Action: Search, Outcome: "ok", UserID: "8c6e1c9a-0f1e-4d1e-9d43-111111111111",
			Username: "fictional.user", TenantID: "tenant-a", RequestID: "api-1", ExportID: "export-1",
			CaseReason: "a fictional case reason", CaseReference: "CASE-1",
			Criteria: map[string]any{"ip": "192.0.2.1", "port": 1024}, ResultCount: &count,
			ClientAddr: netip.MustParseAddr("2001:db8::1")},
			[]any{"search", "ok", "8c6e1c9a-0f1e-4d1e-9d43-111111111111", "fictional.user", "tenant-a", "api-1",
				"export-1", "a fictional case reason", "CASE-1", `{"ip":"192.0.2.1","port":1024}`, &count,
				"2001:db8::1"}},
		{"a mapped address is IPv4, without a zone", Event{Action: Login, Outcome: "ok",
			ClientAddr: netip.MustParseAddr("::ffff:192.0.2.7")},
			[]any{"login", "ok", nil, nil, nil, nil, nil, nil, nil, nil, (*int64)(nil), "192.0.2.7"}},
		{"a zone is dropped", Event{Action: Login, Outcome: "ok", ClientAddr: netip.MustParseAddr("fe80::1%eth0")},
			[]any{"login", "ok", nil, nil, nil, nil, nil, nil, nil, nil, (*int64)(nil), "fe80::1"}},
		{"a failed login's name is clipped", Event{Action: LoginFailed, Outcome: "unknown_user",
			Username: strings.Repeat("x", MaxName+1)},
			[]any{"login_failed", "unknown_user", nil, strings.Repeat("x", MaxName), nil, nil, nil, nil, nil, nil,
				(*int64)(nil), nil}},
	} {
		r := &recorder{}
		seq, err := Append(context.Background(), r, c.e)
		if err != nil || seq != 42 {
			t.Fatalf("%s: %d, %v", c.name, seq, err)
		}
		if r.sql != appendSQL {
			t.Errorf("%s: sent %q", c.name, r.sql)
		}
		if len(r.args) != len(c.want) {
			t.Fatalf("%s: %d arguments, want %d", c.name, len(r.args), len(c.want))
		}
		for i := range c.want {
			if !same(r.args[i], c.want[i]) {
				t.Errorf("%s: argument %d is %#v, want %#v", c.name, i+1, r.args[i], c.want[i])
			}
		}
	}
}

func same(a, b any) bool {
	if pa, ok := a.(*int64); ok {
		pb, ok := b.(*int64)
		return ok && (pa == nil) == (pb == nil) && (pa == nil || *pa == *pb)
	}
	return a == b
}

// TestTheEncoding: one row's bytes, written out by hand from migration 20's description, so a change to the
// encoding (which would break every stored chain) fails here.
func TestTheEncoding(t *testing.T) {
	ok, username := "ok", "ü"
	x := row{seq: 7, occurredAt: time.UnixMicro(1797520976123456), username: &username, action: "login",
		outcome: &ok}
	want := "0000000c" + "6973702d61756469742d7631" + // isp-audit-v1
		"00000001" + "37" + // seq 7
		"00000010" + "31373937353230393736313233343536" + // 1797520976123456 microseconds
		"ffffffff" + // user_id NULL
		"00000002" + "c3bc" + // username, 1 character in 2 bytes
		"00000005" + "6c6f67696e" + // login
		"ffffffff" + "ffffffff" + "ffffffff" + // tenant, request and export NULL
		"ffffffff" + "ffffffff" + "ffffffff" + // case reason, reference and criteria NULL
		"00000002" + "6f6b" + // ok
		"ffffffff" + "ffffffff" // result count and address NULL
	if got := hex.EncodeToString(encode(x)); got != want {
		t.Fatalf("encoding\n got %s\nwant %s", got, want)
	}
	empty := ""
	x.tenantID = &empty
	if hex.EncodeToString(encode(x)) == want {
		t.Fatal("an empty text encodes as NULL")
	}
}
