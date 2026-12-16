// Package auth is isp-api's login, logout and session endpoints (ADR 0031 decisions 1, 3, 7 and 8; part 2.4b3b1),
// and Require, which every other endpoint goes through.
//
// A login sends a username and a password as an HTML form; the password may instead be a one-time token from
// isp-api bootstrap-admin. A login with a token, or with a password that must be changed, gets a session that
// allows only its own answer, logout and the password change (part 2.4b3b2). Every login attempt costs one Argon2id
// hash, also for an unknown account or one without a password, and every failure has one answer, so neither the
// answer nor its time tells whether an account exists. Throttling and lockout come in part 2.4b4.
//
// The session's token is only in the cookie __Host-isp_session (Secure, HttpOnly, SameSite=Strict, Path=/, no
// Domain). A login always makes a new session with a new token, never one the browser chose, and ends the session
// the browser sent, if any.
//
// Journal lines name the account by its id, never by what was typed: a failed login's line has no username,
// because people type passwords into that field. No line, error or metric holds a password or a token.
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
	LoginPath   = "/api/v1/auth/login"
	LogoutPath  = "/api/v1/auth/logout"
	SessionPath = "/api/v1/auth/session"
)

// formType is the only body a login takes: what an HTML form and HTMX send.
const formType = "application/x-www-form-urlencoded"

// Access is what a session must be for an endpoint.
type Access int

const (
	// Full is an active session.
	Full Access = iota
	// Settling also allows a session that must change its password first: for the session's own answer, logout
	// and the password change only.
	Settling
)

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
)

// The results of a login, for /metrics.
const (
	loginOK = iota
	loginFailedResult
	loginFull
	loginError
	numLoginResults
)

var loginResults = [numLoginResults]string{"ok", "failed", "full", "error"}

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
	return &Handler{db: db, store: store, hasher: hasher, logger: logger, dummy: dummy}, nil
}

// Routes are the endpoints, for main's route table. h may be nil when only the table is needed.
func Routes(h *Handler) []server.Route {
	return []server.Route{
		{Method: http.MethodPost, Path: LoginPath, Handler: h.login},
		{Method: http.MethodPost, Path: LogoutPath, Handler: h.logout},
		{Method: http.MethodGet, Path: SessionPath, Handler: h.Require(Settling, h.session)},
	}
}

// sessionView is the session's answer, the same at a login and from SessionPath. It holds no token.
type sessionView struct {
	UserID            string    `json:"user_id"`
	Username          string    `json:"username"`
	State             string    `json:"state"`
	IdleExpiresAt     time.Time `json:"idle_expires_at"`
	AbsoluteExpiresAt time.Time `json:"absolute_expires_at"`
}

func view(s sessions.Session) sessionView {
	return sessionView{UserID: s.UserID, Username: s.Username, State: string(s.State),
		IdleExpiresAt: s.IdleExpiresAt.UTC(), AbsoluteExpiresAt: s.AbsoluteExpiresAt.UTC()}
}

func (h *Handler) login(w http.ResponseWriter, r *http.Request) {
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
	acct, err := accounts.FindLogin(ctx, h.db, username)
	known := err == nil
	if err != nil && !errors.Is(err, accounts.ErrNoSuchUser) {
		h.unavailable(w, r, "login", err)
		return
	}
	// One hash, whatever the account.
	stored := h.dummy
	if known && acct.PasswordHash != "" {
		stored = acct.PasswordHash
	}
	match, rehash, err := h.hasher.Verify(ctx, secret, stored)
	switch {
	case errors.Is(err, password.ErrTooLong):
		match = false // longer than any password, so not hashed
	case errors.Is(err, password.ErrStoredHash):
		h.logger.Error("an account's stored password hash is not valid", "request_id", server.RequestID(r),
			"user_id", acct.UserID)
		match = false
	case err != nil:
		h.unavailable(w, r, "login", err)
		return
	}
	passwordOK := known && acct.PasswordHash != "" && match
	// A secret in a token's form is looked up whatever the account, so the lookup's time tells nothing either.
	tokenOK := false
	if !passwordOK && token.Valid(secret) {
		owner, err := accounts.TokenOwner(ctx, h.db, token.Sum(secret))
		if err != nil {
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
		h.failed(r, "unknown_account", "", client)
		h.refuse(w, r)
		return
	case !acct.Active:
		h.failed(r, "not_active", acct.UserID, client)
		h.refuse(w, r)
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
		h.failed(r, "wrong_password", acct.UserID, client)
		h.refuse(w, r)
		return
	}
	sess, err := h.store.Start(ctx, acct.UserID, state, client, cookieToken(r), also)
	switch {
	case errors.Is(err, accounts.ErrTokenNotValid): // used by another login meanwhile
		h.failed(r, "wrong_password", acct.UserID, client)
		h.refuse(w, r)
		return
	case errors.Is(err, sessions.ErrNotActive): // disabled meanwhile
		h.failed(r, "not_active", acct.UserID, client)
		h.refuse(w, r)
		return
	case errors.Is(err, sessions.ErrFull):
		h.logins[loginFull].Add(1)
		h.logger.Warn("login refused: the platform has as many sessions as it allows", "request_id",
			server.RequestID(r), "user_id", acct.UserID, "client", addressText(client))
		server.WriteError(w, r, "sessions_full", sessionsFull)
		return
	case err != nil:
		h.unavailable(w, r, "login", err)
		return
	}
	h.logins[loginOK].Add(1)
	h.logger.Info("login", "request_id", server.RequestID(r), "user_id", acct.UserID, "with", with,
		"state", string(state), "client", addressText(client))
	setCookie(w, sess.Token)
	server.WriteJSON(w, http.StatusOK, view(sess))
}

// failed counts and logs a failed login: why, from a fixed list; the account only when the username named one.
func (h *Handler) failed(r *http.Request, why, userID string, client netip.Addr) {
	h.logins[loginFailedResult].Add(1)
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

func (h *Handler) unavailable(w http.ResponseWriter, r *http.Request, what string, err error) {
	if what == "login" {
		h.logins[loginError].Add(1)
	}
	if errors.Is(err, context.Canceled) {
		return // the client went away
	}
	// The class of the failure only: a server's message can hold values.
	h.logger.Error(what+": the account database cannot be used", "request_id", server.RequestID(r),
		"reason", catalog.Classify(err).Label())
	server.WriteError(w, r, "unavailable", catalogNotUsable)
}

func (h *Handler) logout(w http.ResponseWriter, r *http.Request) {
	userID, err := h.store.End(r.Context(), cookieToken(r), sessions.Logout)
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

// Require serves next only for a request with a session that access allows. Without one it answers 401
// unauthenticated; for an ended or expired one 401 session_expired, and the cookie is cleared; for a session that
// must change its password first, where access is Full, 403 password_change_required. A session in any other state
// (pending_second_factor, kept for MFA) gets nothing.
func (h *Handler) Require(access Access, next func(http.ResponseWriter, *http.Request, sessions.Session)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		case s.State == sessions.PasswordChange && access == Settling:
		case s.State == sessions.PasswordChange:
			server.WriteError(w, r, "password_change_required", mustChange)
			return
		default:
			server.WriteError(w, r, "unauthenticated", notLoggedIn)
			return
		}
		next(w, r, s)
	}
}

// WriteMetrics writes the logins' and logouts' series; every label value comes from a fixed list.
func (h *Handler) WriteMetrics(w io.Writer) {
	for i, result := range loginResults {
		_, _ = io.WriteString(w, `isp_api_logins_total{result="`+result+`"} `+strconv.FormatUint(h.logins[i].Load(), 10)+"\n")
	}
	_, _ = io.WriteString(w, "isp_api_logouts_total "+strconv.FormatUint(h.logouts.Load(), 10)+"\n")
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
