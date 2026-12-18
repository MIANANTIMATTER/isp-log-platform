// Package auth is isp-api's login, logout, session and password endpoints (ADR 0031 decisions 1 to 3, 7 and 8;
// parts 2.4b3b1 and 2.4b3b2), and Allow, which every other endpoint goes through (allow.go, part 2.4c2): it lets a
// request through only when its account's roles grant the endpoint's permission (internal/roles).
//
// A login sends a username and a password as an HTML form; the password may instead be a one-time token from
// isp-api bootstrap-admin. A login with a token, or with a password that must be changed, gets a session that
// allows only its own answer, logout and the password change. Every login attempt costs one Argon2id
// hash, also for an unknown account or one without a password, and every failure has one answer, so neither the
// answer nor its time tells whether an account exists.
//
// The session's token is only in the cookie __Host-isp_session (Secure, HttpOnly, SameSite=Strict, Path=/, no
// Domain). A login always makes a new session with a new token, never one the browser chose, and ends the session
// the browser sent, if any. A password change ends every session of the account and gives a new one.
//
// Every request that may change state must come from this platform's own pages (csrf.go, part 2.4b4a): login,
// logout and every route through AnySession or Allow. Every password check, a login's or a chosen password
// change's, goes through the throttle (throttle.go, part 2.4b4b).
//
// Journal lines name the account by its id, never by what was typed: a failed login's line has no username,
// because people type passwords into that field. No line, error or metric holds a password or a token.
//
// Every login, failed login, logout and password change, and every refused password change, is an audit row
// (internal/audit, part 2.5b1), written in the action's own transaction: if the row cannot be written, the action
// is not done and the answer is 503 unavailable. A failed login's row keeps the username that was tried (ADR 0031,
// decision 12), which only an auditor reads.
package auth

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/token"
)

// CookieName is the session cookie. The __Host- prefix makes browsers accept it only with Secure, Path=/ and no
// Domain, from this host.
const CookieName = "__Host-isp_session"

// The endpoints' paths.
const (
	LoginPath    = "/api/v1/auth/login"
	LogoutPath   = "/api/v1/auth/logout"
	SessionPath  = "/api/v1/auth/session"
	PasswordPath = "/api/v1/auth/password"
)

// formType is the only body a login takes: what an HTML form and HTMX send.
const formType = "application/x-www-form-urlencoded"

// The fixed answers of a failed login or a refused session. None repeats a value from the request.
const (
	loginFailed       = "the username or password is not right"
	notLoggedIn       = "this needs a session: log in first"
	sessionOver       = "the session has ended or expired: log in again"
	mustChange        = "the password must be changed first"
	sessionsFull      = "the platform has as many sessions as it allows: try again later"
	catalogNotUsable  = "the account database cannot be used now: try again later"
	notAForm          = "the body must be " + formType
	formNotRead       = "the form cannot be read"
	oneUsernamePasswd = "the form must have one username and one password"
	passwordForm      = "the form must have one new_password, and one current_password for an active session"
	wrongCurrent      = "the current password is not right"
	tooManyAttempts   = "too many failed attempts: try again later"
)

// The results of a password change, for /metrics.
const (
	changeOK = iota
	changeWrongPassword
	changeRejected
	changeThrottled
	changeError
	numChangeResults
)

var changeResults = [numChangeResults]string{"ok", "wrong_password", "rejected", "throttled", "error"}

// rules names each rule of a new password for the journal.
var rules = map[error]string{
	password.ErrTooShort: "too_short", password.ErrLong: "too_long", password.ErrNotText: "not_text",
	password.ErrIsUsername: "contains_username", password.ErrCommon: "too_common",
}

// The results of a login, for /metrics.
const (
	loginOK = iota
	loginFailedResult
	loginThrottled
	loginFull
	loginError
	numLoginResults
)

var loginResults = [numLoginResults]string{"ok", "failed", "throttled", "full", "error"}

// Handler serves the endpoints.
type Handler struct {
	db     accounts.Querier
	store  *sessions.Store
	hasher *password.Hasher
	logger *slog.Logger
	// dummy is a hash no password matches: an unknown account, or one without a password, costs the same one hash
	// as a wrong password.
	dummy   string
	logins  [numLoginResults]atomic.Uint64
	logouts atomic.Uint64
	changes [numChangeResults]atomic.Uint64
	csrf    [numCSRFReasons]atomic.Uint64
	// throttle counts failed password checks (decision 5).
	throttle *throttle
	authz    authz
	// refused gathers the cheap refusals' audit rows (refusals.go).
	refused *refusals
}

// New returns a Handler. It computes one hash, the dummy one.
func New(ctx context.Context, db accounts.Querier, store *sessions.Store, hasher *password.Hasher,
	logger *slog.Logger) (*Handler, error) {
	unguessable, _, err := token.New()
	if err != nil {
		return nil, err
	}
	dummy, err := hasher.Hash(ctx, unguessable)
	if err != nil {
		return nil, err
	}
	return &Handler{db: db, store: store, hasher: hasher, logger: logger, dummy: dummy, throttle: newThrottle(time.Now),
		refused: newRefusals(time.Now)}, nil
}

// Routes are the endpoints, for main's route table. h may be nil when only the table is needed.
func Routes(h *Handler) []server.Route {
	return []server.Route{
		h.Public(http.MethodPost, LoginPath, h.login),
		h.Public(http.MethodPost, LogoutPath, h.logout),
		h.AnySession(http.MethodGet, SessionPath, h.session),
		h.AnySession(http.MethodPost, PasswordPath, h.changePassword),
	}
}

// sessionView is the session's answer, the same at a login, a password change and from SessionPath. It holds the
// session's CSRF token, masked anew for each answer, never the session's own token.
type sessionView struct {
	UserID            string    `json:"user_id"`
	Username          string    `json:"username"`
	State             string    `json:"state"`
	IdleExpiresAt     time.Time `json:"idle_expires_at"`
	AbsoluteExpiresAt time.Time `json:"absolute_expires_at"`
	CSRFToken         string    `json:"csrf_token"`
}

func view(s sessions.Session) sessionView {
	return sessionView{UserID: s.UserID, Username: s.Username, State: string(s.State),
		IdleExpiresAt: s.IdleExpiresAt.UTC(), AbsoluteExpiresAt: s.AbsoluteExpiresAt.UTC(),
		CSRFToken: maskedToken(s.CSRFSecret)}
}

func (h *Handler) login(w http.ResponseWriter, r *http.Request) {
	// No session yet, so no token: the browser's own headers say where the form came from.
	if why := crossOrigin(r); why >= 0 {
		h.csrfFailed(w, r, why, "", "")
		return
	}
	form, ok := readForm(w, r)
	if !ok {
		return
	}
	username, okUser := single(form, "username")
	secret, okSecret := single(form, "password")
	if !okUser || !okSecret {
		server.WriteError(w, r, "invalid_request", oneUsernamePasswd)
		return
	}
	ctx, client := r.Context(), clientAddress(r)
	// Before the account is read or a hash computed: a username or address with too many recent failures waits.
	at, wait := h.throttle.admit(username, client, token.Valid(secret))
	if at == nil {
		h.tooMany(w, r, wait, &h.logins[loginThrottled], audit.LoginFailed, "", username)
		return
	}
	acct, err := accounts.FindLogin(ctx, h.db, username)
	known := err == nil
	if err != nil && !errors.Is(err, accounts.ErrNoSuchUser) {
		at.abandoned()
		h.unavailable(w, r, "login", err)
		return
	}
	// One hash, whatever the account; none when the username waits and only a token may be checked.
	match, rehash := false, false
	if !at.tokenOnly {
		stored := h.dummy
		if known && acct.PasswordHash != "" {
			stored = acct.PasswordHash
		}
		match, rehash, err = h.hasher.Verify(ctx, secret, stored)
		switch {
		case errors.Is(err, password.ErrTooLong):
			match = false // longer than any password, so not hashed
		case errors.Is(err, password.ErrStoredHash):
			h.logger.Error("an account's stored password hash is not valid", "request_id", server.RequestID(r),
				"user_id", acct.UserID)
			match = false
		case err != nil:
			at.abandoned()
			h.unavailable(w, r, "login", err)
			return
		}
	}
	passwordOK := known && acct.PasswordHash != "" && match
	// A secret in a token's form is looked up whatever the account, so the lookup's time tells nothing either.
	tokenOK := false
	if !passwordOK && token.Valid(secret) {
		owner, err := accounts.TokenOwner(ctx, h.db, token.Sum(secret))
		if err != nil {
			at.abandoned()
			h.unavailable(w, r, "login", err)
			return
		}
		tokenOK = known && owner == acct.UserID
	}
	var state sessions.State
	var with string
	var also func(pgx.Tx) error
	switch {
	case !known:
		h.loginFailed(w, r, at, "unknown_account", "", username, client)
		return
	case !acct.Active:
		h.loginFailed(w, r, at, "not_active", acct.UserID, username, client)
		return
	case passwordOK:
		with, state = "password", sessions.Active
		if acct.MustChange {
			state = sessions.PasswordChange
		}
		if rehash {
			// A stronger hash of the same password, written with the session (ADR 0031 decision 1).
			if stronger, err := h.hasher.Hash(ctx, secret); err == nil {
				also = func(tx pgx.Tx) error { return accounts.Rehash(ctx, tx, acct.UserID, acct.PasswordHash, stronger) }
			}
		}
	case tokenOK:
		with, state = "one_time_token", sessions.PasswordChange
		sum := token.Sum(secret)
		also = func(tx pgx.Tx) error { return accounts.UseToken(ctx, tx, acct.UserID, sum) }
	default:
		h.loginFailed(w, r, at, "wrong_password", acct.UserID, username, client)
		return
	}
	// The login's audit row is the session's transaction's last statement: no session without its row.
	row := h.row(r, audit.Login, "ok", acct.UserID, acct.Username, client)
	row.Criteria = map[string]string{"with": with, "state": string(state)}
	sess, err := h.store.Start(ctx, acct.UserID, state, client, cookieToken(r), withRow(ctx, also, row))
	switch {
	case errors.Is(err, accounts.ErrTokenNotValid): // used by another login meanwhile
		h.loginFailed(w, r, at, "wrong_password", acct.UserID, username, client)
		return
	case errors.Is(err, sessions.ErrNotActive): // disabled meanwhile
		h.loginFailed(w, r, at, "not_active", acct.UserID, username, client)
		return
	case errors.Is(err, sessions.ErrFull):
		at.abandoned()
		h.logger.Warn("login refused: the platform has as many sessions as it allows", "request_id",
			server.RequestID(r), "user_id", acct.UserID, "client", addressText(client))
		if h.record(w, r, "login", h.row(r, audit.LoginFailed, "sessions_full", acct.UserID, username, client)) {
			h.logins[loginFull].Add(1)
			server.WriteError(w, r, "sessions_full", sessionsFull)
		}
		return
	case err != nil:
		at.abandoned()
		h.unavailable(w, r, "login", err)
		return
	}
	at.succeeded()
	h.logins[loginOK].Add(1)
	h.logger.Info("login", "request_id", server.RequestID(r), "user_id", acct.UserID, "with", with,
		"state", string(state), "client", addressText(client))
	setCookie(w, sess.Token)
	server.WriteJSON(w, http.StatusOK, view(sess))
}

// failed logs a failed login: why, from a fixed list; the account only when the username named one.
func (h *Handler) failed(r *http.Request, why, userID string, client netip.Addr) {
	attrs := []any{"request_id", server.RequestID(r), "reason", why}
	if userID != "" {
		attrs = append(attrs, "user_id", userID)
	}
	h.logger.Warn("login failed", append(attrs, "client", addressText(client))...)
}

// refuse is every failed login's one answer.
func (h *Handler) refuse(w http.ResponseWriter, r *http.Request) {
	server.WriteError(w, r, "login_failed", loginFailed)
}

// loginFailed logs, records, counts and answers a failed login (401 login_failed), keeping its failure in the
// throttle whatever happens next. Its audit row has the username that was tried, and when this failure locked the
// username, for how long. Without its row the answer is 503, counted as an error: each login has one result.
func (h *Handler) loginFailed(w http.ResponseWriter, r *http.Request, at *attempt, why, userID, tried string,
	client netip.Addr) {
	h.failed(r, why, userID, client)
	row := h.row(r, audit.LoginFailed, why, userID, tried, client)
	if h.throttleFailure(r, at, userID, client) {
		row.Criteria = map[string]int{"locked_minutes": int(lockFor / time.Minute)}
	}
	if h.record(w, r, "login", row) {
		h.logins[loginFailedResult].Add(1)
		h.refuse(w, r)
	}
}

// throttleFailure keeps a failed password check's failure, and when it locked the username says so in the journal
// and answers true.
func (h *Handler) throttleFailure(r *http.Request, at *attempt, userID string, client netip.Addr) bool {
	if !at.failed() {
		return false
	}
	attrs := []any{"request_id", server.RequestID(r)}
	if userID != "" {
		attrs = append(attrs, "user_id", userID)
	}
	h.logger.Warn("login locked", append(attrs, "minutes", int(lockFor/time.Minute), "client", addressText(client))...)
	return true
}

// row is an audit row of request r: its id and the client's address are the request's.
func (h *Handler) row(r *http.Request, action audit.Action, outcome, userID, username string,
	client netip.Addr) audit.Event {
	return audit.Event{Action: action, Outcome: outcome, UserID: userID, Username: username,
		RequestID: server.RequestID(r), ClientAddr: client}
}

// recordTimeout bounds a refusal's row, which does not end when the client goes away.
const recordTimeout = 10 * time.Second

// record writes an action's audit row in a transaction of its own, for an action that changed nothing, such as a
// refusal. The refusal has happened, its password checked, so the row is written even when the client has gone
// away. When it cannot be written, it answers 503 unavailable, as for what, and false: nothing goes unaudited.
func (h *Handler) record(w http.ResponseWriter, r *http.Request, what string, row audit.Event) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), recordTimeout)
	defer cancel()
	if _, err := audit.Append(ctx, h.db, row); err != nil {
		h.unavailable(w, r, what, err)
		return false
	}
	return true
}

// withRow runs also (nil for none), then writes row, in the transaction of a change: the change and its row commit
// together or not at all.
func withRow(ctx context.Context, also func(pgx.Tx) error, row audit.Event) func(pgx.Tx) error {
	return func(tx pgx.Tx) error {
		if also != nil {
			if err := also(tx); err != nil {
				return err
			}
		}
		_, err := audit.Append(ctx, tx, row)
		return err
	}
}

// tooMany answers a password check the throttle refused: 429 too_many_attempts, with the wait in Retry-After, in
// whole seconds. It has no journal line of its own (the request's line has the status): a refused attempt costs
// nothing, so its lines could come faster than anyone reads them. For the same reason its audit row is gathered
// with others (refusals.go): action's, outcome throttled, for the account userID ("" for a login, refused before
// the account is read) and the username given.
func (h *Handler) tooMany(w http.ResponseWriter, r *http.Request, wait time.Duration, count *atomic.Uint64,
	action audit.Action, userID, username string) {
	count.Add(1)
	client := clientAddress(r)
	h.refused.add(refusalKey{action: action, outcome: throttled, userID: userID, username: audit.ClipName(username),
		network: addrKey(client)}, server.RequestID(r), client)
	w.Header().Set("Retry-After", strconv.FormatInt(int64((wait+time.Second-1)/time.Second), 10))
	server.WriteError(w, r, "too_many_attempts", tooManyAttempts)
}

func (h *Handler) unavailable(w http.ResponseWriter, r *http.Request, what string, err error) {
	switch what {
	case "login":
		h.logins[loginError].Add(1)
	case "password change":
		h.changes[changeError].Add(1)
	}
	if errors.Is(err, context.Canceled) {
		return // the client went away
	}
	// The class of the failure only: a server's message can hold values.
	h.logger.Error(what+": the account database cannot be used", "request_id", server.RequestID(r),
		"reason", catalog.Classify(err).Label())
	server.WriteError(w, r, "unavailable", catalogNotUsable)
}

// logout ends the cookie's session. A live session must send its CSRF token, so a page elsewhere cannot log the
// user out; without one there is nothing to end, and only the cookie is cleared.
func (h *Handler) logout(w http.ResponseWriter, r *http.Request) {
	if why := crossOrigin(r); why >= 0 {
		h.csrfFailed(w, r, why, "", "")
		return
	}
	text, username := cookieToken(r), ""
	if text != "" {
		s, err := h.store.Check(r.Context(), text)
		switch {
		case err == nil:
			if !h.sameSession(w, r, s) {
				return
			}
			username = s.Username
		case errors.Is(err, sessions.ErrNone), errors.Is(err, sessions.ErrEnded), errors.Is(err, sessions.ErrExpired):
		default:
			h.unavailable(w, r, "logout", err)
			return
		}
	}
	// Only a live session ends, with its audit row in the same transaction.
	client := clientAddress(r)
	userID, err := h.store.EndWith(r.Context(), text, sessions.Logout, func(tx pgx.Tx, userID string) error {
		_, err := audit.Append(r.Context(), tx, h.row(r, audit.Logout, "ok", userID, username, client))
		return err
	})
	if err != nil {
		h.unavailable(w, r, "logout", err)
		return
	}
	if userID != "" {
		h.logouts.Add(1)
		h.logger.Info("logout", "request_id", server.RequestID(r), "user_id", userID)
	}
	clearCookie(w)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) session(w http.ResponseWriter, _ *http.Request, s sessions.Session) {
	server.WriteJSON(w, http.StatusOK, view(s))
}

// changePassword sets a new password for the session's account: the forced change after a one-time token or a
// password that must be changed, or a chosen one, which needs the current password. The new password must pass
// the rules (internal/password). Every session of the account then ends, as do its unused one-time tokens, and
// the answer is a new session with a new cookie.
func (h *Handler) changePassword(w http.ResponseWriter, r *http.Request, s sessions.Session) {
	form, ok := readForm(w, r)
	if !ok {
		return
	}
	newPassword, okNew := single(form, "new_password")
	current, okCurrent := single(form, "current_password")
	if !okNew || (s.State == sessions.Active && !okCurrent) {
		server.WriteError(w, r, "invalid_request", passwordForm)
		return
	}
	ctx, client := r.Context(), clientAddress(r)
	if s.State == sessions.Active {
		// The current password is a password check like a login's, so a session cannot guess it faster.
		at, wait := h.throttle.admit(s.Username, client, false)
		if at == nil {
			h.tooMany(w, r, wait, &h.changes[changeThrottled], audit.PasswordChanged, s.UserID, s.Username)
			return
		}
		acct, err := accounts.FindLogin(ctx, h.db, s.Username)
		if err != nil && !errors.Is(err, accounts.ErrNoSuchUser) {
			at.abandoned()
			h.unavailable(w, r, "password change", err)
			return
		}
		mine := err == nil && acct.UserID == s.UserID && acct.PasswordHash != ""
		stored := h.dummy
		if mine {
			stored = acct.PasswordHash
		}
		match, _, err := h.hasher.Verify(ctx, current, stored)
		switch {
		case errors.Is(err, password.ErrTooLong), errors.Is(err, password.ErrStoredHash):
			match = false
		case err != nil:
			at.abandoned()
			h.unavailable(w, r, "password change", err)
			return
		}
		if !mine || !match {
			h.logger.Warn("password change refused", "request_id", server.RequestID(r), "reason", "wrong_current_password",
				"user_id", s.UserID, "client", addressText(client))
			row := h.row(r, audit.PasswordChanged, "wrong_current_password", s.UserID, s.Username, client)
			if h.throttleFailure(r, at, s.UserID, client) {
				row.Criteria = map[string]int{"locked_minutes": int(lockFor / time.Minute)}
			}
			if h.record(w, r, "password change", row) {
				h.changes[changeWrongPassword].Add(1)
				server.WriteError(w, r, "wrong_password", wrongCurrent)
			}
			return
		}
		at.succeeded()
	}
	if err := password.Check(newPassword, s.Username); err != nil {
		h.logger.Info("password change refused", "request_id", server.RequestID(r), "reason", "rule",
			"rule", rules[err], "user_id", s.UserID, "client", addressText(client))
		row := h.row(r, audit.PasswordChanged, "rejected", s.UserID, s.Username, client)
		row.Criteria = map[string]string{"rule": rules[err]}
		if h.record(w, r, "password change", row) {
			h.changes[changeRejected].Add(1)
			server.WriteError(w, r, "password_rejected", err.Error())
		}
		return
	}
	hash, err := h.hasher.Hash(ctx, newPassword)
	if err != nil {
		h.unavailable(w, r, "password change", err)
		return
	}
	row := h.row(r, audit.PasswordChanged, "ok", s.UserID, s.Username, client)
	row.Criteria = map[string]bool{"forced": s.State == sessions.PasswordChange}
	fresh, err := h.store.Replace(ctx, cookieToken(r), s.UserID, sessions.PasswordChanged, sessions.Active, client,
		withRow(ctx, func(tx pgx.Tx) error { return accounts.SetPassword(ctx, tx, s.UserID, hash) }, row))
	switch {
	case errors.Is(err, sessions.ErrEnded), errors.Is(err, sessions.ErrNotActive):
		// Ended, or its account disabled, since require read it.
		clearCookie(w)
		server.WriteError(w, r, "session_expired", sessionOver)
		return
	case err != nil:
		h.unavailable(w, r, "password change", err)
		return
	}
	h.changes[changeOK].Add(1)
	h.logger.Info("password changed", "request_id", server.RequestID(r), "user_id", s.UserID,
		"forced", s.State == sessions.PasswordChange, "client", addressText(client))
	setCookie(w, fresh.Token)
	server.WriteJSON(w, http.StatusOK, view(fresh))
}

// require serves next only for a request with an active session or, when settling, also one that must change its
// password first. Without a session it answers 401 unauthenticated; for an ended or expired one 401
// session_expired, and the cookie is cleared; for a session that must change its password first, unless settling,
// 403 password_change_required. A session in any other state (pending_second_factor, kept for MFA) gets nothing. A
// request that may change state must also come from this platform's own pages and send the session's CSRF token,
// otherwise 403 csrf_failed (csrf.go).
func (h *Handler) require(settling bool, next func(http.ResponseWriter, *http.Request, sessions.Session)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if changesState(r.Method) {
			if why := crossOrigin(r); why >= 0 {
				h.csrfFailed(w, r, why, "", "")
				return
			}
		}
		text := cookieToken(r)
		if text == "" {
			server.WriteError(w, r, "unauthenticated", notLoggedIn)
			return
		}
		s, err := h.store.Check(r.Context(), text)
		switch {
		case errors.Is(err, sessions.ErrNone):
			clearCookie(w)
			server.WriteError(w, r, "unauthenticated", notLoggedIn)
			return
		case errors.Is(err, sessions.ErrEnded), errors.Is(err, sessions.ErrExpired):
			clearCookie(w)
			server.WriteError(w, r, "session_expired", sessionOver)
			return
		case err != nil:
			h.unavailable(w, r, "session check", err)
			return
		}
		switch {
		case s.State == sessions.Active:
		case s.State == sessions.PasswordChange && settling:
		case s.State == sessions.PasswordChange:
			server.WriteError(w, r, "password_change_required", mustChange)
			return
		default:
			server.WriteError(w, r, "unauthenticated", notLoggedIn)
			return
		}
		if changesState(r.Method) && !h.sameSession(w, r, s) {
			return
		}
		next(w, r, s)
	}
}

// WriteMetrics writes the logins', logouts', password changes', CSRF failures' and the throttle's series; every
// label value comes from a fixed list.
func (h *Handler) WriteMetrics(w io.Writer) {
	for i, result := range loginResults {
		_, _ = io.WriteString(w, `isp_api_logins_total{result="`+result+`"} `+strconv.FormatUint(h.logins[i].Load(), 10)+"\n")
	}
	_, _ = io.WriteString(w, "isp_api_logouts_total "+strconv.FormatUint(h.logouts.Load(), 10)+"\n")
	for i, result := range changeResults {
		_, _ = io.WriteString(w, `isp_api_password_changes_total{result="`+result+`"} `+strconv.FormatUint(h.changes[i].Load(), 10)+"\n")
	}
	for i, reason := range csrfReasons {
		_, _ = io.WriteString(w, `isp_api_csrf_failures_total{reason="`+reason+`"} `+strconv.FormatUint(h.csrf[i].Load(), 10)+"\n")
	}
	users, addrs, locks, evicted := h.throttle.counts()
	_, _ = io.WriteString(w, `isp_api_login_throttle_keys{kind="username"} `+strconv.Itoa(users)+"\n"+
		`isp_api_login_throttle_keys{kind="address"} `+strconv.Itoa(addrs)+"\n"+
		"isp_api_login_throttle_evictions_total "+strconv.FormatUint(evicted, 10)+"\n"+
		"isp_api_login_locks_total "+strconv.FormatUint(locks, 10)+"\n")
	h.authz.writeMetrics(w)
	h.refused.writeMetrics(w)
}

// readForm reads a form body: refused with 400 unless it is application/x-www-form-urlencoded (UTF-8) and can be
// parsed; a body over api.max_request_bytes is refused with 413 by server.ReadBody.
func readForm(w http.ResponseWriter, r *http.Request) (url.Values, bool) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if charset, has := params["charset"]; err != nil || media != formType || (has && !strings.EqualFold(charset, "utf-8")) {
		server.WriteError(w, r, "invalid_request", notAForm)
		return nil, false
	}
	body, ok := server.ReadBody(w, r)
	if !ok {
		return nil, false
	}
	form, err := url.ParseQuery(string(body))
	if err != nil {
		server.WriteError(w, r, "invalid_request", formNotRead)
		return nil, false
	}
	return form, true
}

// single is the form's one value of key; false when it is missing or given more than once.
func single(form url.Values, key string) (string, bool) {
	values := form[key]
	if len(values) != 1 {
		return "", false
	}
	return values[0], true
}

// cookieToken is the session cookie's value, or "" when there is none or more than one.
func cookieToken(r *http.Request) string {
	cookies := r.CookiesNamed(CookieName)
	if len(cookies) != 1 {
		return ""
	}
	return cookies[0].Value
}

func setCookie(w http.ResponseWriter, value string) {
	http.SetCookie(w, &http.Cookie{Name: CookieName, Value: value, Path: "/", Secure: true, HttpOnly: true,
		SameSite: http.SameSiteStrictMode})
}

func clearCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{Name: CookieName, Value: "", Path: "/", MaxAge: -1, Secure: true, HttpOnly: true,
		SameSite: http.SameSiteStrictMode})
}

// clientAddress is the browser's address: X-Real-IP, which nginx sets to the address it was reached from (part
// 2.10a), when there is exactly one that parses; otherwise the connection's. api.listen is loopback only, so only a
// process on the host can send the header itself.
func clientAddress(r *http.Request) netip.Addr {
	if values := r.Header.Values("X-Real-IP"); len(values) == 1 {
		if a, err := netip.ParseAddr(strings.TrimSpace(values[0])); err == nil && a.Zone() == "" {
			return a.Unmap()
		}
	}
	if ap, err := netip.ParseAddrPort(r.RemoteAddr); err == nil {
		return ap.Addr().Unmap()
	}
	return netip.Addr{}
}

// addressText is a client address for a journal line.
func addressText(a netip.Addr) string {
	if !a.IsValid() {
		return "unknown"
	}
	return a.String()
}
