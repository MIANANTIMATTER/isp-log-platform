// Package auditlog serves the auditor's view of the audit (ADR 0031 decision 12), for the accounts whose role grants
// audit.view (internal/roles: the auditor's): its rows, filtered and a page at a time, newest first (part 2.5c1), and
// the check of its chain (part 2.5c2, verify.go).
//
// The filters are fields of a POST's form, never part of an address: a row's username may be a password typed in the
// wrong field, and addresses end up in logs and browser histories. A field this endpoint does not know, or cannot
// read, is refused, never passed over: a search wider than asked, or an empty one, would mislead the auditor. No
// filter is logged, and no error repeats one.
package auditlog

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/roles"
	"isp-log-platform/services/api-go/internal/server"
)

// EventsPath reads the audit's rows.
const EventsPath = "/api/v1/audit/events"

const (
	// defaultPage is a page's size unless the form has a limit.
	defaultPage = 50
	// searchesAtOnce bounds the searches that run at once. Each holds one of api.db_max_connections, which the logins
	// and /ready need too, for up to the pool's statement timeout (15 s).
	searchesAtOnce = 2
	// turnWait bounds one more search's wait for its turn, in which it holds no connection.
	turnWait = 10 * time.Second
)

// DB is the pool, whose login holds audit_reader, to read the audit, and api_identity, to record a check of it.
type DB interface {
	audit.Reader
	audit.Beginner
	audit.Querier
}

// Handler serves the auditor's endpoints.
type Handler struct {
	db     DB
	logger *slog.Logger
	turns  chan struct{}
	wait   time.Duration
	check
}

// New returns a Handler. openLog opens the system log, where a check's line goes, and kept gives the heads of the chain
// that isp-api has written there since it started, which the chain must still hold.
func New(db DB, logger *slog.Logger, openLog func() (SystemLog, error), kept func() []audit.Head) *Handler {
	return &Handler{db: db, logger: logger, turns: make(chan struct{}, searchesAtOnce), wait: turnWait,
		check: newCheck(openLog, kept)}
}

// Routes are the endpoints, for main's route table. Both may be nil when only the table is needed.
func Routes(a *auth.Handler, h *Handler) []server.Route {
	return []server.Route{
		a.Allow(roles.ViewAudit, http.MethodPost, EventsPath, h.events),
		a.Allow(roles.ViewAudit, http.MethodPost, VerifyPath, h.verify),
	}
}

// event is one row of an answer; a null is NULL.
type event struct {
	Seq           int64           `json:"seq"`
	OccurredAt    time.Time       `json:"occurred_at"`
	UserID        *string         `json:"user_id"`
	Username      *string         `json:"username"`
	Action        string          `json:"action"`
	Outcome       string          `json:"outcome"`
	TenantID      *string         `json:"tenant_id"`
	RequestID     *string         `json:"request_id"`
	ExportID      *string         `json:"export_id"`
	CaseReason    *string         `json:"case_reason"`
	CaseReference *string         `json:"case_reference"`
	Criteria      json.RawMessage `json:"criteria"`
	ResultCount   *int64          `json:"result_count"`
	ClientAddr    *string         `json:"client_addr"`
	Hash          string          `json:"hash"`
}

// page is an answer. NextBefore is the before of the next page's request, null on the last page.
type page struct {
	Events     []event `json:"events"`
	NextBefore *int64  `json:"next_before"`
}

func (h *Handler) events(w http.ResponseWriter, r *http.Request, c auth.Caller) {
	form, ok := server.ReadForm(w, r)
	if !ok {
		return
	}
	filter, limit, err := parse(form)
	if err != nil {
		server.WriteError(w, r, "invalid_request", err.Error())
		return
	}
	entries, more, err := h.search(r.Context(), c.Scope, filter, limit)
	if err != nil {
		h.failed(w, r, err)
		return
	}
	answer := page{Events: make([]event, len(entries))}
	for i, e := range entries {
		answer.Events[i] = event{Seq: e.Seq, OccurredAt: e.OccurredAt.UTC(), UserID: e.UserID, Username: e.Username,
			Action: e.Action, Outcome: e.Outcome, TenantID: e.TenantID, RequestID: e.RequestID, ExportID: e.ExportID,
			CaseReason: e.CaseReason, CaseReference: e.CaseReference, Criteria: e.Criteria, ResultCount: e.ResultCount,
			ClientAddr: e.ClientAddr, Hash: hex.EncodeToString(e.Hash)}
	}
	if more {
		answer.NextBefore = &entries[len(entries)-1].Seq
	}
	// Who read the audit; what they asked for stays out of the journal.
	h.logger.Info("audit read", "request_id", server.RequestID(r), "user_id", c.Session.UserID, "rows", len(entries))
	server.WriteJSON(w, http.StatusOK, answer)
}

// errBusy is a search that had no turn within turnWait.
var errBusy = errors.New("searchesAtOnce searches are running")

// search reads a page once it has one of the searchesAtOnce turns.
func (h *Handler) search(ctx context.Context, s audit.Scope, f audit.Filter, limit int) ([]audit.Entry, bool, error) {
	wait := time.NewTimer(h.wait)
	defer wait.Stop()
	select {
	case h.turns <- struct{}{}:
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-wait.C:
		return nil, false, errBusy
	}
	defer func() { <-h.turns }()
	return audit.Page(ctx, h.db, s, f, limit)
}

// failed answers a search that failed: its class goes to the journal, never the database's message, which can hold
// values.
func (h *Handler) failed(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		return // the client went away
	case errors.Is(err, errBusy):
		w.Header().Set("Retry-After", "1")
		server.WriteError(w, r, "busy", "other searches of the audit are running: try again shortly")
		return
	}
	reason := catalog.Classify(err)
	h.logger.Error("audit log: the audit cannot be read", "request_id", server.RequestID(r), "reason", reason.Label())
	message := "the audit cannot be read now: try again later"
	if reason == catalog.TimedOut {
		message = "the audit could not be searched in time: choose a shorter time, or filter by account or action"
	}
	server.WriteError(w, r, "unavailable", message)
}

// The rules of the form's fields, as migration 20's.
var (
	uuids    = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)
	words    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
	tenants  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	requests = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
)

// fields are the form's fields. Only action may be given more than once; csrf_token is checked before (internal/auth).
var fields = []string{"from", "to", "action", "outcome", "user_id", "username", "tenant_id", "request_id", "export_id",
	"case_reference", "client", "before", "limit", "csrf_token"}

// parse reads the form's filters and page size. An empty field is one not given, as an HTML form sends it. An error
// is a fixed text that names the field and repeats no value.
func parse(form url.Values) (audit.Filter, int, error) {
	var f audit.Filter
	for name, values := range form {
		if !slices.Contains(fields, name) {
			return f, 0, errors.New("the form may have only these fields: " + strings.Join(fields, ", "))
		}
		if name != "action" && len(values) != 1 {
			return f, 0, errors.New("only action may be given more than once")
		}
	}
	for _, name := range form["action"] {
		if name == "" {
			continue
		}
		if !slices.Contains(audit.Actions(), audit.Action(name)) {
			return f, 0, errors.New("action must be an action of the audit, such as login_failed")
		}
		f.Actions = append(f.Actions, audit.Action(name))
	}
	for _, x := range []struct {
		name string
		into *string
		fits func(string) bool
		want string
	}{
		{"outcome", &f.Outcome, words.MatchString, "a word in lower case, such as ok"},
		{"user_id", &f.UserID, uuids.MatchString, "an account's id, a UUID"},
		{"username", &f.Username, upTo(audit.MaxName), "text of at most 128 characters"},
		{"tenant_id", &f.TenantID, tenants.MatchString, "a tenant's id"},
		{"request_id", &f.RequestID, requests.MatchString, "a request id"},
		{"export_id", &f.ExportID, requests.MatchString, "an export id"},
		{"case_reference", &f.CaseReference, upTo(200), "text of at most 200 characters"},
	} {
		if value := form.Get(x.name); value != "" {
			if !x.fits(value) {
				return f, 0, errors.New(x.name + " must be " + x.want)
			}
			*x.into = value
		}
	}
	for name, into := range map[string]*time.Time{"from": &f.From, "to": &f.To} {
		if value := form.Get(name); value != "" {
			at, err := time.Parse(time.RFC3339Nano, value)
			if err != nil || at.IsZero() { // a zero time would be no limit
				return f, 0, errors.New(name + " must be a time with its zone, such as 2026-12-19T15:00:00Z")
			}
			*into = at
		}
	}
	if !f.From.IsZero() && !f.To.IsZero() && !f.From.Before(f.To) {
		return f, 0, errors.New("from must be before to")
	}
	if value := form.Get("client"); value != "" {
		network, ok := networkOf(value)
		if !ok {
			return f, 0, errors.New("client must be an address or a network, such as 192.0.2.0/24")
		}
		f.Client = network
	}
	limit := int64(defaultPage)
	for _, x := range []struct {
		name string
		max  int64
		into *int64
	}{{"before", math.MaxInt64, &f.Before}, {"limit", audit.MaxPage, &limit}} {
		if value := form.Get(x.name); value != "" {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 1 || n > x.max {
				return f, 0, fmt.Errorf("%s must be a whole number from 1 to %d", x.name, x.max)
			}
			*x.into = n
		}
	}
	return f, int(limit), nil
}

// networkOf reads a network, or one address as a network of its own, without a zone. An IPv4 address mapped into IPv6
// is the IPv4 one, as in the audit's rows.
func networkOf(value string) (netip.Prefix, bool) {
	if address, err := netip.ParseAddr(value); err == nil && address.Zone() == "" {
		address = address.Unmap()
		return netip.PrefixFrom(address, address.BitLen()), true
	}
	network, err := netip.ParsePrefix(value)
	return network.Masked(), err == nil && !network.Addr().Is4In6()
}

// upTo is the rule of a text column: valid UTF-8 without NUL, at most n characters.
func upTo(n int) func(string) bool {
	return func(s string) bool {
		return utf8.ValidString(s) && !strings.Contains(s, "\x00") && utf8.RuneCountInString(s) <= n
	}
}
