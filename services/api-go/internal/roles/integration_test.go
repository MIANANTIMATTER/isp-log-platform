package roles

// Integration tests against the development PostgreSQL: make test-integration runs them with
// ISP_API_INTEGRATION=1 (internal/testpg), each on a database of its own with every migration applied.

import (
	"slices"
	"strings"
	"testing"

	"isp-log-platform/services/api-go/internal/testpg"
)

// TestIntegrationTheTableHasTheCatalogsRoles: isp_catalog.roles (migration 1) holds exactly the table's roles, so
// no assignment the catalog accepts names a role the table does not know.
func TestIntegrationTheTableHasTheCatalogsRoles(t *testing.T) {
	db := testpg.New(t, true)
	var list string
	db.Scan(`SELECT string_agg(role_name, ',' ORDER BY role_name) FROM isp_catalog.roles`, nil, &list)
	want := Names()
	slices.Sort(want)
	if list != strings.Join(want, ",") {
		t.Errorf("isp_catalog.roles: %s", list)
	}
}

// TestIntegrationWhereOnPostgreSQL: on rows of three tenants and one without a tenant, with the query's own
// argument first, no tenant finds nothing, some find only theirs, and every tenant finds every row.
func TestIntegrationWhereOnPostgreSQL(t *testing.T) {
	db := testpg.New(t, false)
	some := first(Of([]Assignment{{Role: Viewer, Tenant: "tenant-c"}, {Role: Viewer, Tenant: "tenant-a"},
		{Role: Viewer, Tenant: "tenant-z"}})).Scope(ViewOperations)
	one := first(Of([]Assignment{{Role: Viewer, Tenant: "tenant-b"}})).Scope(ViewOperations)
	every := first(Of([]Assignment{{Role: Auditor, EveryTenant: true}})).Scope(ViewOperations)
	for _, c := range []struct {
		s    Scope
		want string
	}{
		{Scope{}, ""},
		{some, "tenant-a,tenant-c"},
		{one, "tenant-b"},
		{every, "tenant-a,tenant-b,tenant-c,(none)"},
	} {
		cond, args := c.s.Where("v.tenant_id", []any{"kept"})
		var got string
		db.Scan(`SELECT coalesce(string_agg(coalesce(v.tenant_id, '(none)'), ',' ORDER BY v.tenant_id NULLS LAST), '')
			FROM (VALUES ('tenant-a', 'kept'), ('tenant-b', 'kept'), ('tenant-c', 'kept'), (NULL, 'kept'),
				('tenant-a', 'dropped')) AS v(tenant_id, state)
			WHERE v.state = $1 AND `+cond, args, &got)
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.s, got, c.want)
		}
	}
}
