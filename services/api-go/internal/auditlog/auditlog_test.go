package auditlog

import (
	"encoding/json"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/server"
)

const anID = "00000000-0000-4000-8000-00000000000a"

// TestParseReadsEachField: each field alone, every field at once, and an HTML form's empty ones, which are not given.
func TestParseReadsEachField(t *testing.T) {
	utc := time.Date(2026, 12, 19, 15, 0, 0, 0, time.UTC)
	long := strings.Repeat("é", 128)
	for _, c := range []struct {
		name  string
		form  string
		want  audit.Filter
		limit int
	}{
		{"none", "", audit.Filter{}, 50},
		{"all empty", "from=&to=&action=&outcome=&user_id=&username=&tenant_id=&request_id=&export_id=" +
			"&case_reference=&client=&before=&limit=", audit.Filter{}, 50},
		{"from", "from=2026-12-19T15:00:00Z", audit.Filter{From: utc}, 50},
		{"to, in another zone", "to=2026-12-19T20:00:00.5%2B05:00", audit.Filter{To: utc.Add(time.Second / 2)}, 50},
		{"an action", "action=login_failed", audit.Filter{Actions: []audit.Action{audit.LoginFailed}}, 50},
		{"two actions, and an empty one", "action=login&action=&action=logout",
			audit.Filter{Actions: []audit.Action{audit.Login, audit.Logout}}, 50},
		{"outcome", "outcome=wrong_password", audit.Filter{Outcome: "wrong_password"}, 50},
		{"user_id", "user_id=" + anID, audit.Filter{UserID: anID}, 50},
		{"user_id in upper case", "user_id=" + strings.ToUpper(anID), audit.Filter{UserID: strings.ToUpper(anID)}, 50},
		{"username, as it was typed", "username=+Typed%25+%26%C3%A9", audit.Filter{Username: " Typed% &é"}, 50},
		{"the longest username", "username=" + url.QueryEscape(long), audit.Filter{Username: long}, 50},
		{"tenant_id", "tenant_id=tenant-a", audit.Filter{TenantID: "tenant-a"}, 50},
		{"request_id", "request_id=api-0123456789ab", audit.Filter{RequestID: "api-0123456789ab"}, 50},
		{"export_id", "export_id=export:1", audit.Filter{ExportID: "export:1"}, 50},
		{"case_reference", "case_reference=CASE+1/2026", audit.Filter{CaseReference: "CASE 1/2026"}, 50},
		{"an address", "client=198.51.100.7", audit.Filter{Client: netip.MustParsePrefix("198.51.100.7/32")}, 50},
		{"an IPv6 address", "client=2001:db8::7", audit.Filter{Client: netip.MustParsePrefix("2001:db8::7/128")}, 50},
		{"a mapped address", "client=::ffff:198.51.100.7",
			audit.Filter{Client: netip.MustParsePrefix("198.51.100.7/32")}, 50},
		{"a network by one of its addresses", "client=198.51.100.7/24",
			audit.Filter{Client: netip.MustParsePrefix("198.51.100.0/24")}, 50},
		{"before and limit", "before=1&limit=1", audit.Filter{Before: 1}, 1},
		{"the greatest before and limit", "before=9223372036854775807&limit=200",
			audit.Filter{Before: 9223372036854775807}, 200},
		{"a CSRF token, checked before", "csrf_token=anything", audit.Filter{}, 50},
	} {
		form, err := url.ParseQuery(c.form)
		if err != nil {
			t.Fatal(err)
		}
		got, limit, err := parse(form)
		// Times are compared as instants.
		if !got.From.Equal(c.want.From) || !got.To.Equal(c.want.To) {
			t.Errorf("%s: from %v to %v", c.name, got.From, got.To)
		}
		got.From, got.To, c.want.From, c.want.To = time.Time{}, time.Time{}, time.Time{}, time.Time{}
		if err != nil || limit != c.limit || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %+v, limit %d, %v", c.name, got, limit, err)
		}
	}
	every := url.Values{"from": {"2026-12-19T14:00:00Z"}, "to": {"2026-12-19T15:00:00Z"},
		"action": {"search", "export"}, "outcome": {"ok"}, "user_id": {anID}, "username": {"fictional.user"},
		"tenant_id": {"tenant-a"}, "request_id": {"api-1"}, "export_id": {"export-1"}, "case_reference": {"CASE-1"},
		"client": {"192.0.2.0/24"}, "before": {"9"}, "limit": {"7"}, "csrf_token": {"anything"}}
	known := slices.Sorted(slices.Values(fields))
	if names := slices.Sorted(maps.Keys(every)); !slices.Equal(names, known) {
		t.Fatalf("the test has not every field: %v, fields %v", names, known)
	}
	want := audit.Filter{From: utc.Add(-time.Hour), To: utc, Actions: []audit.Action{audit.Search, audit.Export},
		Outcome: "ok", UserID: anID, Username: "fictional.user", TenantID: "tenant-a", RequestID: "api-1",
		ExportID: "export-1", CaseReference: "CASE-1", Client: netip.MustParsePrefix("192.0.2.0/24"), Before: 9}
	if got, limit, err := parse(every); err != nil || limit != 7 || !reflect.DeepEqual(got, want) {
		t.Errorf("every field: %+v, limit %d, %v", got, limit, err)
	}
	for _, a := range audit.Actions() {
		got, _, err := parse(url.Values{"action": {string(a)}})
		if err != nil || !slices.Equal(got.Actions, []audit.Action{a}) {
			t.Errorf("action %s: %+v, %v", a, got, err)
		}
	}
}

// TestTheDescriptionMatches: openapi.yaml has the forms' fields, the audit's actions, the words a check finds, and each
// answer's columns, all required, and no others.
func TestTheDescriptionMatches(t *testing.T) {
	data, err := os.ReadFile("../../openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	type object struct {
		Properties map[string]any
		Required   []string
		Enum       []string
	}
	var doc struct {
		Paths map[string]struct {
			Post struct {
				RequestBody struct {
					Content map[string]struct{ Schema object }
				} `yaml:"requestBody"`
			}
		}
		Components struct{ Schemas map[string]object }
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string][]string{EventsPath: fields, VerifyPath: {auth.CSRFField}} {
		form := doc.Paths[path].Post.RequestBody.Content[server.FormType].Schema.Properties
		if got := slices.Sorted(maps.Keys(form)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
			t.Errorf("%s: the form's fields: %v, want %v", path, got, want)
		}
	}
	var actions []string
	for _, a := range audit.Actions() {
		actions = append(actions, string(a))
	}
	if got := doc.Components.Schemas["AuditAction"].Enum; !slices.Equal(got, actions) {
		t.Errorf("the actions: %v, want %v", got, actions)
	}
	for _, c := range []struct {
		schema, column string
		want           []any
	}{
		{"AuditBreak", "reason", []any{audit.BrokenLink, audit.BrokenHash}},
		{"AuditHeadNotHeld", "state", []any{audit.HeadMissing, audit.HeadChanged}},
	} {
		column, _ := doc.Components.Schemas[c.schema].Properties[c.column].(map[string]any)
		if got, _ := column["enum"].([]any); !slices.Equal(got, c.want) {
			t.Errorf("%s's %s: %v, want %v", c.schema, c.column, got, c.want)
		}
	}
	for name, v := range map[string]any{"AuditEvents": page{}, "AuditEvent": event{}, "AuditCheck": result{},
		"AuditHead": rowAt{}, "AuditBreak": brokenAt{}, "AuditKeptHeads": keptHeads{}, "AuditHeadNotHeld": notHeld{}} {
		answer, err := json.Marshal(v)
		var columns map[string]any
		if err != nil || json.Unmarshal(answer, &columns) != nil {
			t.Fatal(err)
		}
		want := slices.Sorted(maps.Keys(columns))
		s := doc.Components.Schemas[name]
		if got := slices.Sorted(maps.Keys(s.Properties)); !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
		if got := slices.Sorted(slices.Values(s.Required)); !slices.Equal(got, want) {
			t.Errorf("%s requires %v, want %v", name, got, want)
		}
	}
}

// TestParseRefuses: an unknown field, a field given twice and a value that is not its kind are each refused, in words
// that name the field and repeat nothing that was sent.
func TestParseRefuses(t *testing.T) {
	const onlyThese = "the form may have only these fields: from, to, action, outcome, user_id, username, tenant_id, " +
		"request_id, export_id, case_reference, client, before, limit, csrf_token"
	const (
		action   = "action must be an action of the audit, such as login_failed"
		outcome  = "outcome must be a word in lower case, such as ok"
		user     = "user_id must be an account's id, a UUID"
		name     = "username must be text of at most 128 characters"
		tenant   = "tenant_id must be a tenant's id"
		request  = "request_id must be a request id"
		export   = "export_id must be an export id"
		ref      = "case_reference must be text of at most 200 characters"
		from     = "from must be a time with its zone, such as 2026-12-19T15:00:00Z"
		to       = "to must be a time with its zone, such as 2026-12-19T15:00:00Z"
		order    = "from must be before to"
		client   = "client must be an address or a network, such as 192.0.2.0/24"
		before   = "before must be a whole number from 1 to 9223372036854775807"
		limit    = "limit must be a whole number from 1 to 200"
		onceOnly = "only action may be given more than once"
	)
	for _, c := range []struct{ form, want string }{
		{"sent=1", onlyThese},
		{"Username=sent", onlyThese},
		{"username=sent&user=sent", onlyThese},
		{"username=sent&username=sent", onceOnly},
		{"username=&username=sent", onceOnly},
		{"csrf_token=sent&csrf_token=sent", onceOnly},
		{"action=sent", action},
		{"action=LOGIN", action},
		{"action=login&action=sent", action},
		{"outcome=Sent", outcome},
		{"outcome=sent%0A", outcome},
		{"outcome=" + strings.Repeat("o", 64), outcome},
		{"user_id=sent", user},
		{"user_id={" + anID + "}", user},
		{"user_id=" + strings.ReplaceAll(anID, "-", ""), user},
		{"user_id=" + anID + "%0A", user},
		{"username=" + strings.Repeat("u", 129), name},
		{"username=sent%00", name},
		{"username=sent%FF", name},
		{"tenant_id=Sent", tenant},
		{"tenant_id=-sent", tenant},
		{"request_id=sent+sent", request},
		{"request_id=" + strings.Repeat("r", 65), request},
		{"export_id=sent/sent", export},
		{"case_reference=" + strings.Repeat("c", 201), ref},
		{"case_reference=sent%00", ref},
		{"from=sent", from},
		{"from=2026-12-19", from},
		{"from=2026-12-19T15:00:00", from},
		{"to=2026-12-19+15:00:00Z", to},
		{"to=2026-02-30T15:00:00Z", to},
		{"to=0001-01-01T00:00:00Z", to},
		{"from=2026-12-19T15:00:00Z&to=2026-12-19T15:00:00Z", order},
		{"from=2026-12-19T15:00:01Z&to=2026-12-19T15:00:00Z", order},
		{"from=2026-12-19T15:00:00Z&to=2026-12-19T19:00:00%2B05:00", order},
		{"client=sent", client},
		{"client=198.51.100.7/33", client},
		{"client=198.51.100.0/024", client},
		{"client=198.51.100", client},
		{"client=fe80::1%25sent", client},
		{"client=::ffff:198.51.100.0/120", client},
		{"before=0", before},
		{"before=-1", before},
		{"before=9223372036854775808", before},
		{"before=sent", before},
		{"limit=0", limit},
		{"limit=201", limit},
		{"limit=1.5", limit},
		{"limit=1e2", limit},
	} {
		form, err := url.ParseQuery(c.form)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := parse(form); err == nil || err.Error() != c.want {
			t.Errorf("%s: %v", c.form, err)
		} else if strings.Contains(strings.ToLower(err.Error()), "sent") {
			t.Errorf("%s: the error repeats what was sent", c.form)
		}
	}
}
