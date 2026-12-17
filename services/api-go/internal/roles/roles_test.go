package roles

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// TestTheRoleTable writes the role table out a second time, by the permissions' own names: a change to either
// fails here. The columns are viewer, investigator, device_admin, platform_admin and auditor. Y: granted for the
// assignment's tenant (and for every tenant by an assignment without one, where the role may have that); E: granted
// only by an assignment for every tenant; -: never.
func TestTheRoleTable(t *testing.T) {
	want := []struct{ permission, cells string }{
		{"operations.view", "Y Y Y Y Y"},
		{"alerts.act", "- - Y Y -"},
		{"live.view", "- Y Y Y -"},
		{"live.quarantine", "- - Y Y -"},
		{"search", "- Y - - -"},
		{"export", "- Y - - -"},
		{"subscriber.data", "- Y - - -"},
		{"subscriber.masked", "Y - - - -"},
		{"raw_lines", "- Y - - -"},
		{"devices.manage", "- - Y Y -"},
		{"quarantine.view", "- - Y Y -"},
		{"users.manage", "- - - E -"},
		{"settings.manage", "- - - E -"},
		{"server.view", "- - - E E"},
		{"audit.view", "- - - - E"},
		{"exports.history", "- - - - E"},
	}
	roles := []string{"viewer", "investigator", "device_admin", "platform_admin", "auditor"}
	// Only these may be assigned without a tenant, for every tenant (ADR 0031 decision 10).
	everyTenant := map[string]bool{"platform_admin": true, "auditor": true}
	if got := Names(); !slices.Equal(got, roles) {
		t.Fatalf("roles %q", got)
	}
	var listed []Permission
	for _, row := range want {
		listed = append(listed, Permission(row.permission))
	}
	if got := Permissions(); !slices.Equal(got, listed) {
		t.Fatalf("permissions %q", got)
	}
	for _, row := range want {
		p := Permission(row.permission)
		cells := strings.Fields(row.cells)
		if PlatformWide(p) != slices.Contains(cells, "E") {
			t.Errorf("%s: platform-wide %t", p, PlatformWide(p))
		}
		for i, role := range roles {
			one, ignored := Of([]Assignment{{Role: role, Tenant: "tenant-a"}})
			if len(ignored) != 0 {
				t.Fatalf("%s for one tenant: %v", role, ignored)
			}
			wantOne := map[bool]string{true: "tenant-a", false: "none"}[cells[i] == "Y"]
			if got := one.Scope(p).String(); got != wantOne {
				t.Errorf("%s, %s for one tenant: %s, want %s", p, role, got, wantOne)
			}
			all, ignored := Of([]Assignment{{Role: role, EveryTenant: true}})
			wantAll := "none"
			if everyTenant[role] {
				if len(ignored) != 0 {
					t.Fatalf("%s for every tenant: %v", role, ignored)
				}
				if cells[i] != "-" {
					wantAll = "every"
				}
			} else if len(ignored) != 1 || ignored[0].Reason != NoTenant {
				t.Errorf("%s for every tenant: ignored %v", role, ignored)
			}
			if got := all.Scope(p).String(); got != wantAll {
				t.Errorf("%s, %s for every tenant: %s, want %s", p, role, got, wantAll)
			}
		}
	}
	// No other permission is granted, by any role.
	for _, role := range roles {
		r, _ := Of([]Assignment{{Role: role, Tenant: "tenant-a"}, {Role: role, EveryTenant: true}})
		for p := range r.scopes {
			if !slices.Contains(listed, p) {
				t.Errorf("%s grants %s", role, p)
			}
		}
	}
}

// TestAssignmentsCombine: an account's assignments add up per permission, each tenant once, sorted; one for every
// tenant takes in the rest; a platform_admin for one tenant gets that tenant's permissions, not the platform's.
func TestAssignmentsCombine(t *testing.T) {
	r, ignored := Of([]Assignment{
		{Role: Viewer, Tenant: "tenant-b"},
		{Role: Viewer, Tenant: "tenant-a"},
		{Role: Viewer, Tenant: "tenant-a"},
		{Role: Investigator, Tenant: "tenant-c"},
	})
	if len(ignored) != 0 {
		t.Fatal(ignored)
	}
	for p, want := range map[Permission]string{
		ViewOperations:  "tenant-a,tenant-b,tenant-c",
		MaskedUsernames: "tenant-a,tenant-b",
		Search:          "tenant-c",
		SubscriberData:  "tenant-c",
		RawLines:        "tenant-c",
		ActOnAlerts:     "none",
		ViewAudit:       "none",
	} {
		if got := r.Scope(p).String(); got != want {
			t.Errorf("%s: %s, want %s", p, got, want)
		}
	}
	for _, c := range []struct {
		p      Permission
		tenant string
		want   bool
	}{
		{MaskedUsernames, "tenant-a", true}, {SubscriberData, "tenant-a", false}, {SubscriberData, "tenant-c", true},
		{MaskedUsernames, "tenant-c", false}, {ViewOperations, "tenant-d", false}, {ViewOperations, "", false},
		{Search, "tenant-c", true}, {Permission("search "), "tenant-c", false}, {Permission(""), "tenant-c", false},
	} {
		if got := r.Can(c.p, c.tenant); got != c.want {
			t.Errorf("Can(%q, %q) = %t", c.p, c.tenant, got)
		}
	}

	r, ignored = Of([]Assignment{
		{Role: DeviceAdmin, Tenant: "tenant-a"},
		{Role: PlatformAdmin, EveryTenant: true},
		{Role: Viewer, Tenant: "tenant-b"},
	})
	if len(ignored) != 0 {
		t.Fatal(ignored)
	}
	for p, want := range map[Permission]string{
		ViewOperations: "every", ManageDevices: "every", ManageUsers: "every", MaskedUsernames: "tenant-b",
		Search: "none", ViewAudit: "none",
	} {
		if got := r.Scope(p).String(); got != want {
			t.Errorf("with every tenant, %s: %s, want %s", p, got, want)
		}
	}

	r, ignored = Of([]Assignment{{Role: PlatformAdmin, Tenant: "tenant-a"}, {Role: Auditor, Tenant: "tenant-b"}})
	if len(ignored) != 0 {
		t.Fatal(ignored)
	}
	for p, want := range map[Permission]string{
		ViewOperations: "tenant-a,tenant-b", ManageDevices: "tenant-a", ManageUsers: "none", ManageSettings: "none",
		ViewServer: "none", ViewAudit: "none", ViewExportHistory: "none",
	} {
		if got := r.Scope(p).String(); got != want {
			t.Errorf("for one tenant, %s: %s, want %s", p, got, want)
		}
	}
}

// TestWhatGrantsNothing: an unknown role, a tenant-less assignment of a role that needs a tenant, and a malformed
// one grant nothing and are answered with why; the others still grant theirs. No assignments, and the zero
// Rights, grant nothing.
func TestWhatGrantsNothing(t *testing.T) {
	for _, c := range []struct {
		a    Assignment
		want string
	}{
		{Assignment{Role: "noc", Tenant: "tenant-a"}, UnknownRole},
		{Assignment{Role: "", Tenant: "tenant-a"}, UnknownRole},
		{Assignment{Role: "Viewer", Tenant: "tenant-a"}, UnknownRole},
		{Assignment{Role: "viewer ", Tenant: "tenant-a"}, UnknownRole},
		{Assignment{Role: "noc", EveryTenant: true}, UnknownRole},
		{Assignment{Role: Viewer, EveryTenant: true}, NoTenant},
		{Assignment{Role: Investigator, EveryTenant: true}, NoTenant},
		{Assignment{Role: DeviceAdmin, EveryTenant: true}, NoTenant},
		{Assignment{Role: Viewer}, Malformed},
		{Assignment{Role: PlatformAdmin}, Malformed},
		{Assignment{Role: Auditor, Tenant: "tenant-a", EveryTenant: true}, Malformed},
		{Assignment{Role: Viewer, Tenant: "Tenant-A"}, Malformed},
		{Assignment{Role: Viewer, Tenant: "-tenant"}, Malformed},
		{Assignment{Role: Viewer, Tenant: "tenant a"}, Malformed},
		{Assignment{Role: Viewer, Tenant: "tenant-a\n"}, Malformed},
		{Assignment{Role: Viewer, Tenant: strings.Repeat("a", 64)}, Malformed},
	} {
		r, ignored := Of([]Assignment{c.a})
		if len(ignored) != 1 || ignored[0].Assignment != c.a || ignored[0].Reason != c.want {
			t.Errorf("%+v: ignored %v, want %s", c.a, ignored, c.want)
		}
		for _, p := range Permissions() {
			if !r.Scope(p).Empty() {
				t.Errorf("%+v grants %s", c.a, p)
			}
		}
	}
	// The longest tenant id is 63 characters.
	if r, ignored := Of([]Assignment{{Role: Viewer, Tenant: strings.Repeat("a", 63)}}); len(ignored) != 0 ||
		r.Scope(ViewOperations).Empty() {
		t.Errorf("a 63-character tenant: %v", ignored)
	}
	r, ignored := Of([]Assignment{{Role: Viewer, EveryTenant: true}, {Role: Viewer, Tenant: "tenant-a"}})
	if len(ignored) != 1 || r.Scope(ViewOperations).String() != "tenant-a" {
		t.Errorf("beside an ignored one: %s, %v", r.Scope(ViewOperations), ignored)
	}
	for name, r := range map[string]Rights{"no assignments": first(Of(nil)), "the zero Rights": {}} {
		for _, p := range Permissions() {
			if !r.Scope(p).Empty() || r.Can(p, "tenant-a") || r.Can(p, "") {
				t.Errorf("%s grant %s", name, p)
			}
		}
	}
}

func first(r Rights, _ []Ignored) Rights { return r }

// TestTheScope: none, some and every tenant; Tenants is a copy; only every tenant holds a row without a tenant.
func TestTheScope(t *testing.T) {
	var none Scope
	some := first(Of([]Assignment{{Role: Viewer, Tenant: "tenant-b"}, {Role: Viewer, Tenant: "tenant-a"}})).
		Scope(ViewOperations)
	every := first(Of([]Assignment{{Role: Auditor, EveryTenant: true}})).Scope(ViewOperations)
	for _, c := range []struct {
		name         string
		s            Scope
		empty, all   bool
		tenants      []string
		text         string
		a, c, absent bool
	}{
		{"none", none, true, false, nil, "none", false, false, false},
		{"some", some, false, false, []string{"tenant-a", "tenant-b"}, "tenant-a,tenant-b", true, false, false},
		{"every", every, false, true, nil, "every", true, true, true},
	} {
		if c.s.Empty() != c.empty || c.s.Every() != c.all || !slices.Equal(c.s.Tenants(), c.tenants) ||
			c.s.String() != c.text {
			t.Errorf("%s: empty %t, every %t, tenants %q, %q", c.name, c.s.Empty(), c.s.Every(), c.s.Tenants(), c.s)
		}
		if c.s.Allows("tenant-a") != c.a || c.s.Allows("tenant-c") != c.c || c.s.Allows("") != c.absent {
			t.Errorf("%s: allows tenant-a %t, tenant-c %t, none %t", c.name, c.s.Allows("tenant-a"),
				c.s.Allows("tenant-c"), c.s.Allows(""))
		}
	}
	got := some.Tenants()
	got[0] = "tenant-z"
	if some.String() != "tenant-a,tenant-b" {
		t.Errorf("Tenants is not a copy: %s", some)
	}
}

// TestWhere: the condition for every tenant, none and some, the tenants appended as the next argument (a copy),
// and a panic for anything but a column's name.
func TestWhere(t *testing.T) {
	var none Scope
	some := first(Of([]Assignment{{Role: Viewer, Tenant: "tenant-b"}, {Role: Viewer, Tenant: "tenant-a"}})).
		Scope(ViewOperations)
	every := first(Of([]Assignment{{Role: PlatformAdmin, EveryTenant: true}})).Scope(ViewOperations)
	own := []any{"own", 7}
	for _, c := range []struct {
		s    Scope
		want string
		args int
	}{
		{every, "TRUE", 2}, {none, "FALSE", 2}, {some, "d.tenant_id = ANY($3)", 3},
	} {
		cond, args := c.s.Where("d.tenant_id", own)
		if cond != c.want || len(args) != c.args || args[0] != "own" || args[1] != 7 {
			t.Errorf("%s: %q, %v", c.s, cond, args)
		}
	}
	cond, args := some.Where("tenant_id", nil)
	tenants, ok := args[0].([]string)
	if cond != "tenant_id = ANY($1)" || len(args) != 1 || !ok || !slices.Equal(tenants, []string{"tenant-a", "tenant-b"}) {
		t.Fatalf("%q, %v", cond, args)
	}
	tenants[0] = "tenant-z"
	if !some.Allows("tenant-a") {
		t.Error("the argument is not a copy")
	}
	for _, bad := range []string{"", "tenant_id; DROP TABLE x", "tenant_id = tenant_id OR TRUE", "1tenant",
		"a.b.c", "Tenant_id", "tenant_id ", " tenant_id", "(tenant_id)", "d.", ".tenant_id", "tenant-id", "tenant_id\n"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%q: no panic", bad)
				}
			}()
			some.Where(bad, nil)
		}()
	}
	for _, good := range []string{"tenant_id", "d.tenant_id", "_t.tenant_id2"} {
		if cond, _ := every.Where(good, nil); cond != "TRUE" {
			t.Errorf("%q: %q", good, cond)
		}
	}
}

// ExampleScope_Where: a query limited to an account's tenants.
func ExampleScope_Where() {
	rights, _ := Of([]Assignment{{Role: Viewer, Tenant: "tenant-b"}, {Role: Viewer, Tenant: "tenant-a"}})
	args := []any{true}
	cond, args := rights.Scope(ViewOperations).Where("d.tenant_id", args)
	fmt.Println("SELECT d.device_id FROM isp_catalog.devices d WHERE d.enabled = $1 AND " + cond)
	fmt.Println(args[1])
	// Output:
	// SELECT d.device_id FROM isp_catalog.devices d WHERE d.enabled = $1 AND d.tenant_id = ANY($2)
	// [tenant-a tenant-b]
}
