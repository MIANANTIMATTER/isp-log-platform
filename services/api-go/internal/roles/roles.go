// Package roles is the role table (ADR 0031 decision 10, part 2.4c1): the permissions an endpoint, or a field of
// an answer, can need; which role grants which; and the tenants an account's role assignments grant each one for.
// It reads no database and serves nothing: internal/accounts reads an account's assignments, and internal/auth
// checks them before an endpoint's handler runs (part 2.4c2).
//
// Deny by default: a role this table does not have, a tenant-less assignment of a role that needs a tenant, a
// malformed assignment and an empty scope all grant nothing.
package roles

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Permission is what an endpoint, or a field of an answer, needs.
type Permission string

// The permissions. The first eleven are granted for the tenants of an account's assignments; the last five are
// for the platform as a whole, and only an assignment for every tenant grants them.
const (
	// ViewOperations: the overview, device status and alerts, read only. The spec's "dashboards, device status,
	// alerts (read)", and the auditor's operations pages (owner question 9, ADR 0032 decision 10).
	ViewOperations Permission = "operations.view"
	// ActOnAlerts: acknowledge and silence alerts (owner question 9, ADR 0032 decision 10).
	ActOnAlerts Permission = "alerts.act"
	// LiveLogs: live logs with their parsed fields (ADR 0032 decision 5); their raw lines and usernames only with
	// RawLines and SubscriberData too.
	LiveLogs Permission = "live.view"
	// LiveQuarantine: the live quarantine stream (ADR 0032 decision 5).
	LiveQuarantine Permission = "live.quarantine"
	// Search: subscriber (CGNAT) search and saved searches, each search with a case reason (ADR 0031).
	Search Permission = "search"
	// Export: CSV exports of searches, each with a case reason, and their download (ADR 0031).
	Export Permission = "export"
	// SubscriberData: full PPPoE and BNG usernames and NAT mappings, wherever an answer could hold them (D-14,
	// ADR 0033 decision 5).
	SubscriberData Permission = "subscriber.data"
	// MaskedUsernames: PPPoE usernames masked on the server to their first and last character, and no BNG
	// usernames and no NAT mappings at all (D-14, ADR 0031 "What each role sees", ADR 0033 decision 5).
	MaskedUsernames Permission = "subscriber.masked"
	// RawLines: raw log lines, which hold the usernames (ADR 0032 decision 5, ADR 0033 decision 5).
	RawLines Permission = "raw_lines"
	// ManageDevices: add, disable and edit routers, their thresholds and mutes, through the controlled reload.
	ManageDevices Permission = "devices.manage"
	// ViewQuarantine: the quarantine summary.
	ViewQuarantine Permission = "quarantine.view"

	// ManageUsers: accounts and their role assignments.
	ManageUsers Permission = "users.manage"
	// ManageSettings: the platform's settings.
	ManageSettings Permission = "settings.manage"
	// ViewServer: server and system health and the version (the monitoring spec's operations pages, section 4.3).
	ViewServer Permission = "server.view"
	// ViewAudit: the audit log.
	ViewAudit Permission = "audit.view"
	// ViewExportHistory: every account's export history.
	ViewExportHistory Permission = "exports.history"
)

// permissions is every permission, in the order above.
var permissions = []Permission{ViewOperations, ActOnAlerts, LiveLogs, LiveQuarantine, Search, Export, SubscriberData,
	MaskedUsernames, RawLines, ManageDevices, ViewQuarantine, ManageUsers, ManageSettings, ViewServer, ViewAudit,
	ViewExportHistory}

// platformWide are the permissions only an assignment for every tenant grants.
var platformWide = map[Permission]bool{ManageUsers: true, ManageSettings: true, ViewServer: true, ViewAudit: true,
	ViewExportHistory: true}

// The roles, as migration 1 adds them to isp_catalog.roles.
const (
	Viewer        = "viewer"
	Investigator  = "investigator"
	DeviceAdmin   = "device_admin"
	PlatformAdmin = "platform_admin"
	Auditor       = "auditor"
)

// names is every role, in the order above.
var names = []string{Viewer, Investigator, DeviceAdmin, PlatformAdmin, Auditor}

// role is what one role grants.
type role struct {
	// everyTenant: an assignment without a tenant means every tenant, those added later too. Only for
	// platform_admin and auditor (ADR 0031 decision 10); for any other role such an assignment grants nothing.
	everyTenant bool
	grants      []Permission
}

// table is the role table: the spec's, as the owner's answers of 4 and 9 Dec 2026 narrow it (ADR 0031 "What each
// role sees", ADR 0032 decisions 5 and 10, ADR 0033 decision 5). Its test writes it out a second time.
//   - Subscriber search, export, full usernames, NAT mappings and raw lines are the investigator's only: the
//     spec's "platform admin: all of the above" is read as narrowed by D-14 and ADRs 0032 and 0033, as a search
//     without them shows nothing.
//   - device_admin reads the operations pages it needs to manage routers and act on alerts.
var table = map[string]role{
	Viewer:       {grants: []Permission{ViewOperations, MaskedUsernames}},
	Investigator: {grants: []Permission{ViewOperations, LiveLogs, Search, Export, SubscriberData, RawLines}},
	DeviceAdmin: {grants: []Permission{ViewOperations, ActOnAlerts, LiveLogs, LiveQuarantine, ManageDevices,
		ViewQuarantine}},
	PlatformAdmin: {everyTenant: true, grants: []Permission{ViewOperations, ActOnAlerts, LiveLogs, LiveQuarantine,
		ManageDevices, ViewQuarantine, ManageUsers, ManageSettings, ViewServer}},
	Auditor: {everyTenant: true, grants: []Permission{ViewOperations, ViewServer, ViewAudit, ViewExportHistory}},
}

// Permissions are every permission, in the table's order.
func Permissions() []Permission { return slices.Clone(permissions) }

// PlatformWide reports whether only an assignment for every tenant grants p.
func PlatformWide(p Permission) bool { return platformWide[p] }

// Names are the roles, in the table's order.
func Names() []string { return slices.Clone(names) }

// tenantIDs is migration 1's rule for isp_catalog.tenants.tenant_id.
var tenantIDs = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// Assignment is one of an account's role assignments: a row of isp_catalog.user_roles.
type Assignment struct {
	Role string
	// Tenant is the assignment's tenant. A row without one sets EveryTenant instead.
	Tenant      string
	EveryTenant bool
}

// The reasons an assignment grants nothing.
const (
	// UnknownRole: a role the table does not have.
	UnknownRole = "unknown_role"
	// NoTenant: no tenant, on a role that needs one.
	NoTenant = "no_tenant"
	// Malformed: both a tenant and every tenant, neither, or a tenant that is not a tenant id.
	Malformed = "malformed"
)

// Reasons are every reason an assignment can grant nothing for.
func Reasons() []string { return []string{UnknownRole, NoTenant, Malformed} }

// Ignored is an assignment that grants nothing, and why.
type Ignored struct {
	Assignment Assignment
	Reason     string
}

// Rights are what an account's assignments grant: each permission's scope. The zero value grants nothing.
type Rights struct {
	scopes map[Permission]Scope
}

// Of works out what an account's assignments grant, and answers each one that grants nothing.
func Of(assignments []Assignment) (Rights, []Ignored) {
	var ignored []Ignored
	every := map[Permission]bool{}
	some := map[Permission]map[string]bool{}
	for _, a := range assignments {
		r, known := table[a.Role]
		switch {
		case !known:
			ignored = append(ignored, Ignored{Assignment: a, Reason: UnknownRole})
			continue
		case a.EveryTenant && a.Tenant != "", !a.EveryTenant && !tenantIDs.MatchString(a.Tenant):
			ignored = append(ignored, Ignored{Assignment: a, Reason: Malformed})
			continue
		case a.EveryTenant && !r.everyTenant:
			ignored = append(ignored, Ignored{Assignment: a, Reason: NoTenant})
			continue
		}
		for _, p := range r.grants {
			switch {
			case a.EveryTenant:
				every[p] = true
			case platformWide[p]:
				// Not for one tenant.
			default:
				if some[p] == nil {
					some[p] = map[string]bool{}
				}
				some[p][a.Tenant] = true
			}
		}
	}
	rights := Rights{scopes: map[Permission]Scope{}}
	for _, p := range permissions {
		switch {
		case every[p]:
			rights.scopes[p] = Scope{every: true}
		case len(some[p]) > 0:
			tenants := make([]string, 0, len(some[p]))
			for t := range some[p] {
				tenants = append(tenants, t)
			}
			slices.Sort(tenants)
			rights.scopes[p] = Scope{tenants: tenants}
		}
	}
	return rights, ignored
}

// Scope is p's scope: empty when p is not granted, or not a permission.
func (r Rights) Scope(p Permission) Scope { return r.scopes[p] }

// Can reports whether p is granted for this tenant.
func (r Rights) Can(p Permission, tenant string) bool { return r.scopes[p].Allows(tenant) }

// Scope is the tenants a permission is granted for: none (the zero value), some, or every tenant.
type Scope struct {
	every bool
	// tenants are sorted, each once; nil for none and for every tenant.
	tenants []string
}

// Empty reports whether the scope grants nothing.
func (s Scope) Empty() bool { return !s.every && len(s.tenants) == 0 }

// Every reports whether the scope is every tenant, those added later and rows without a tenant too.
func (s Scope) Every() bool { return s.every }

// Tenants are the scope's tenants, sorted; nil for none and for every tenant.
func (s Scope) Tenants() []string { return slices.Clone(s.tenants) }

// Allows reports whether the scope holds this tenant; "" is a row without a tenant, which only every tenant holds.
func (s Scope) Allows(tenant string) bool {
	if s.every {
		return true
	}
	_, found := slices.BinarySearch(s.tenants, tenant)
	return found
}

// String is "every", "none" or the tenants, for logs and tests.
func (s Scope) String() string {
	switch {
	case s.every:
		return "every"
	case len(s.tenants) == 0:
		return "none"
	}
	return strings.Join(s.tenants, ",")
}

// columns is what Where takes as a column: a name, or an alias and a name.
var columns = regexp.MustCompile(`^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$`)

// Where is the scope as a query's condition on column, a column of tenant ids: "TRUE" for every tenant (rows
// without a tenant too), "FALSE" for none, and otherwise "column = ANY($n)", with the tenants appended to args as
// $n. column is the query's own text, never a request's value: anything but a column's name panics.
func (s Scope) Where(column string, args []any) (string, []any) {
	if !columns.MatchString(column) {
		panic(fmt.Sprintf("roles: %q is not a column", column))
	}
	switch {
	case s.every:
		return "TRUE", args
	case len(s.tenants) == 0:
		return "FALSE", args
	}
	args = append(args, slices.Clone(s.tenants))
	return fmt.Sprintf("%s = ANY($%d)", column, len(args)), args
}
