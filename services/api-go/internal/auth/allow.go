package auth

// Authorization (ADR 0031 decision 10, part 2.4c2): every route is made by Public, AnySession or Allow, which
// declare who may use it; server.New refuses a route without a declaration, and the authorization matrix in
// cmd/isp-api checks every route against every kind of caller.

import (
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

// The permissions of routes that no role grants.
const (
	// PermissionPublic needs no session: the login and the logout, which check what they need themselves.
	PermissionPublic = "public"
	// PermissionSession needs a live session of any account, also one that must change its password first: the
	// session's own answer and the password change.
	PermissionSession = "session"
)

// notAllowed is the answer to a request its account's roles do not allow. It names neither the permission nor a
// tenant.
const notAllowed = "your role does not allow this"

// authz is what Allow counts: refused requests by permission, and ignored assignments by reason, each a name to
// an *atomic.Uint64. The zero value counts nothing yet.
type authz struct {
	forbidden, ignored sync.Map
}

func add(counts *sync.Map, name string) {
	n, _ := counts.LoadOrStore(name, &atomic.Uint64{})
	n.(*atomic.Uint64).Add(1)
}

func load(counts *sync.Map, name string) string {
	if n, ok := counts.Load(name); ok {
		return strconv.FormatUint(n.(*atomic.Uint64).Load(), 10)
	}
	return "0"
}

// Caller is a request Allow let through: its session, what its account's role assignments grant, and the tenants
// the endpoint's permission is granted for, never none. A handler limits every query to Scope (roles.Scope.Where),
// and asks Rights about fields that need another permission, such as usernames (roles.SubscriberData).
type Caller struct {
	Session sessions.Session
	Rights  roles.Rights
	Scope   roles.Scope
	// Client is the browser's address, for the request's audit row.
	Client netip.Addr
}

// Public is a route that needs no session.
func (h *Handler) Public(method, path string, next http.HandlerFunc) server.Route {
	return server.Route{Method: method, Path: path, Permission: PermissionPublic, Handler: next}
}

// AnySession is a route for any live session, also one that must change its password first (require).
func (h *Handler) AnySession(method, path string,
	next func(http.ResponseWriter, *http.Request, sessions.Session)) server.Route {
	return server.Route{Method: method, Path: path, Permission: PermissionSession, Handler: h.require(true, next)}
}

// Allow is a route for an active session whose account's role assignments grant p, for at least one tenant (only an
// assignment for every tenant grants a platform-wide permission). The assignments are read at every request, so a
// change counts at once. Before them it answers everything require answers; then 403 forbidden without p, and 503
// unavailable when they cannot be read. An assignment that grants nothing is logged at every request it is read
// in. p must be one of roles.Permissions(): anything else panics when the route is made.
func (h *Handler) Allow(p roles.Permission, method, path string,
	next func(http.ResponseWriter, *http.Request, Caller)) server.Route {
	if !slices.Contains(roles.Permissions(), p) {
		panic(fmt.Sprintf("auth: %q is not a permission", p))
	}
	return server.Route{Method: method, Path: path, Permission: string(p),
		Handler: h.require(false, func(w http.ResponseWriter, r *http.Request, s sessions.Session) {
			list, err := accounts.Assignments(r.Context(), h.db, s.UserID)
			if err != nil {
				h.unavailable(w, r, "authorization", err)
				return
			}
			rights, ignored := roles.Of(list)
			for _, i := range ignored {
				add(&h.authz.ignored, i.Reason)
				h.logger.Warn("role assignment ignored", "request_id", server.RequestID(r), "user_id", s.UserID,
					"role", i.Assignment.Role, "reason", i.Reason)
			}
			scope := rights.Scope(p)
			if scope.Empty() {
				add(&h.authz.forbidden, string(p))
				h.logger.Warn("request forbidden", "request_id", server.RequestID(r), "user_id", s.UserID,
					"permission", string(p))
				server.WriteError(w, r, "forbidden", notAllowed)
				return
			}
			next(w, r, Caller{Session: s, Rights: rights, Scope: scope, Client: clientAddress(r)})
		})}
}

// writeMetrics writes Allow's series: one per permission and one per reason, whatever happened.
func (a *authz) writeMetrics(w io.Writer) {
	for _, p := range roles.Permissions() {
		_, _ = io.WriteString(w, `isp_api_forbidden_total{permission="`+string(p)+`"} `+load(&a.forbidden, string(p))+"\n")
	}
	for _, reason := range roles.Reasons() {
		_, _ = io.WriteString(w, `isp_api_role_assignments_ignored_total{reason="`+reason+`"} `+load(&a.ignored, reason)+"\n")
	}
}
