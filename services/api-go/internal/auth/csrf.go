package auth

// CSRF (ADR 0031 decision 9, part 2.4b4a). A request that may change state must come from this platform's own
// pages: the browser says so in Sec-Fetch-Site and Origin, which a page elsewhere cannot set, and a request with a
// session must also send that session's CSRF token, which a page elsewhere cannot read. The session cookie's
// SameSite=Strict already keeps it off requests from other sites; these checks do not rely on that.

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

// CSRFHeader carries a session's CSRF token on HTMX requests; a plain form sends it as the field CSRFField.
const (
	CSRFHeader = "X-CSRF-Token"
	CSRFField  = "csrf_token"
	// csrfLength is a token's length: a 32-byte mask and the 32-byte secret masked with it, as unpadded URL-safe
	// Base64.
	csrfLength = 86
)

const csrfMessage = "the request did not come from this platform's own pages: reload the page and try again"

// The reasons a CSRF check fails, for the journal and /metrics.
const (
	csrfFetchSite = iota
	csrfOrigin
	csrfToken
	numCSRFReasons
)

var csrfReasons = [numCSRFReasons]string{"fetch_site", "origin", "token"}

// maskedToken is the session's CSRF token for one answer: a random mask, then the secret XORed with it. It differs in
// every answer, so a compressed answer does not repeat the secret, and every one is valid for the session.
func maskedToken(secret []byte) string {
	b := make([]byte, 2*len(secret))
	_, _ = rand.Read(b[:len(secret)]) // crypto/rand.Read never fails (Go 1.24 and later)
	for i := range secret {
		b[len(secret)+i] = b[i] ^ secret[i]
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// tokenFits says whether text is a token of the session whose CSRF secret is secret, comparing in constant time.
func tokenFits(text string, secret []byte) bool {
	if len(secret) != sessions.CSRFBytes || len(text) != csrfLength {
		return false
	}
	// Go's decoder skips line breaks, so 86 characters decode to 64 bytes only when none of them is one.
	b, err := base64.RawURLEncoding.Strict().DecodeString(text)
	if err != nil || len(b) != 2*len(secret) {
		return false
	}
	unmasked := make([]byte, len(secret))
	for i := range secret {
		unmasked[i] = b[i] ^ b[len(secret)+i]
	}
	return subtle.ConstantTimeCompare(unmasked, secret) == 1
}

// changesState says whether a request's method may change state: all but RFC 9110's safe methods. Safe methods
// never change state here (decision 9), so they are not checked.
func changesState(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return false
	}
	return true
}

// crossOrigin answers why a request did not come from this platform's own pages, or -1 when it did: exactly one
// Sec-Fetch-Site, same-origin, and exactly one Origin, https:// with the Host the request was sent to. nginx passes
// the browser's Host on, with its port (part 2.10a).
func crossOrigin(r *http.Request) int {
	if site := r.Header.Values("Sec-Fetch-Site"); len(site) != 1 || site[0] != "same-origin" {
		return csrfFetchSite
	}
	if origin := r.Header.Values("Origin"); len(origin) != 1 || r.Host == "" ||
		!strings.EqualFold(origin[0], "https://"+r.Host) {
		return csrfOrigin
	}
	return -1
}

// sentToken is the request's CSRF token: the CSRFHeader, or else a form body's csrf_token field, "" for none or for
// more than one. A form body is read within api.max_request_bytes and put back for the handler; ok is false when it
// could not be read, and the request has then been answered.
func sentToken(w http.ResponseWriter, r *http.Request) (text string, ok bool) {
	if values := r.Header.Values(CSRFHeader); len(values) > 0 {
		if len(values) == 1 {
			return values[0], true
		}
		return "", true
	}
	if media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || media != server.FormType {
		return "", true
	}
	body, ok := server.ReadBody(w, r)
	if !ok {
		return "", false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	form, err := url.ParseQuery(string(body))
	if err != nil {
		return "", true // a malformed form has no token
	}
	text, _ = single(form, CSRFField)
	return text, true
}

// csrfFailed counts, logs, gathers the audit row of (refusals.go) and answers a failed check: 403 csrf_failed. The
// account, userID and username, is named when the request had a session.
func (h *Handler) csrfFailed(w http.ResponseWriter, r *http.Request, why int, userID, username string) {
	h.csrf[why].Add(1)
	client := clientAddress(r)
	attrs := []any{"request_id", server.RequestID(r), "reason", csrfReasons[why]}
	if userID != "" {
		attrs = append(attrs, "user_id", userID)
	}
	h.logger.Warn("csrf check failed", append(attrs, "client", addressText(client))...)
	h.refused.add(refusalKey{action: audit.CSRFFailed, outcome: csrfReasons[why], userID: userID, username: username,
		route: r.Method + " " + r.URL.Path, network: addrKey(client)}, server.RequestID(r), client)
	server.WriteError(w, r, "csrf_failed", csrfMessage)
}

// sameSession checks a request with session s that may change state: it must send s's CSRF token. ok is false when
// it did not, and the request has then been answered.
func (h *Handler) sameSession(w http.ResponseWriter, r *http.Request, s sessions.Session) bool {
	text, ok := sentToken(w, r)
	if !ok {
		return false
	}
	if !tokenFits(text, s.CSRFSecret) {
		h.csrfFailed(w, r, csrfToken, s.UserID, s.Username)
		return false
	}
	return true
}
