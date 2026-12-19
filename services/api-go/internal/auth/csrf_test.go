package auth

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

func secretOf(b byte) []byte { return bytes.Repeat([]byte{b}, sessions.CSRFBytes) }

// TestTheCSRFToken: a token is masked anew for every answer, every one fits its session, and nothing else does.
func TestTheCSRFToken(t *testing.T) {
	secret := secretOf(7)
	seen := map[string]bool{}
	for range 100 {
		text := maskedToken(secret)
		if len(text) != csrfLength || seen[text] || !tokenFits(text, secret) {
			t.Fatalf("token %q: length %d, seen %t", text, len(text), seen[text])
		}
		seen[text] = true
	}
	text := maskedToken(secret)
	changed := func(i int) string {
		b := []byte(text)
		if b[i] == 'A' {
			b[i] = 'B'
		} else {
			b[i] = 'A'
		}
		return string(b)
	}
	for name, bad := range map[string]string{
		"another session's":            maskedToken(secretOf(8)),
		"empty":                        "",
		"a character of the mask":      changed(0),
		"a character of the secret":    changed(60),
		"the last character":           changed(csrfLength - 1),
		"one character short":          text[:csrfLength-1],
		"one character more":           text + "A",
		"padded":                       text + "==",
		"with a line break inserted":   text[:40] + "\n" + text[40:],
		"with a line break":            text[:40] + "\n" + text[41:],
		"with a line break for two":    text[:40] + "\r\n" + text[42:],
		"with a carriage return":       text[:40] + "\r" + text[41:],
		"not URL-safe Base64":          text[:40] + "+" + text[41:],
		"the secret, unmasked":         base64.RawURLEncoding.EncodeToString(secret),
		"two tokens one after other":   text + text,
		"standard Base64 with padding": base64.StdEncoding.EncodeToString(append(make([]byte, len(secret)), secret...)),
	} {
		if tokenFits(bad, secret) {
			t.Errorf("%s fits: %q", name, bad)
		}
	}
	// Any mask fits, a zero one or the secret itself: making either needs the secret.
	if !tokenFits(base64.RawURLEncoding.EncodeToString(append(secret, make([]byte, len(secret))...)), secret) {
		t.Error("the secret as its own mask does not fit")
	}
	if !tokenFits(base64.RawURLEncoding.EncodeToString(append(make([]byte, len(secret)), secret...)), secret) {
		t.Error("a zero mask does not fit")
	}
	// A session without its secret, or with a short one, has no token that fits: not even 86 line breaks, which
	// decode to nothing.
	if tokenFits(maskedToken(nil), nil) || tokenFits(strings.Repeat("\n", csrfLength), nil) ||
		tokenFits(text, secret[:16]) || tokenFits(maskedToken(secret[:16]), secret[:16]) {
		t.Error("a token fits a missing or short secret")
	}
}

// TestWhereARequestCameFrom: only Sec-Fetch-Site same-origin, once, and Origin https:// with the request's Host,
// once, are this platform's own pages.
func TestWhereARequestCameFrom(t *testing.T) {
	header := func(site, origin string) http.Header {
		h := http.Header{}
		if site != "" {
			h.Set("Sec-Fetch-Site", site)
		}
		if origin != "" {
			h.Set("Origin", origin)
		}
		return h
	}
	for _, c := range []struct {
		name, host string
		header     http.Header
		want       int
	}{
		{"this platform's page", "example.com", header("same-origin", "https://example.com"), -1},
		{"with its port", "example.com:8443", header("same-origin", "https://example.com:8443"), -1},
		{"the host in capitals", "EXAMPLE.com", header("same-origin", "https://example.com"), -1},
		{"no headers", "example.com", header("", ""), csrfFetchSite},
		{"another site", "example.com", header("cross-site", "https://elsewhere.example"), csrfFetchSite},
		{"another origin of the same site", "example.com", header("same-site", "https://www.example.com"), csrfFetchSite},
		{"typed in the address bar", "example.com", header("none", "https://example.com"), csrfFetchSite},
		{"same-origin in capitals", "example.com", header("Same-Origin", "https://example.com"), csrfFetchSite},
		{"Sec-Fetch-Site twice", "example.com", http.Header{"Sec-Fetch-Site": {"same-origin", "same-origin"},
			"Origin": {"https://example.com"}}, csrfFetchSite},
		{"Origin alone", "example.com", header("", "https://example.com"), csrfFetchSite},
		{"no Origin", "example.com", header("same-origin", ""), csrfOrigin},
		{"Origin null", "example.com", header("same-origin", "null"), csrfOrigin},
		{"over plain HTTP", "example.com", header("same-origin", "http://example.com"), csrfOrigin},
		{"another port", "example.com", header("same-origin", "https://example.com:8443"), csrfOrigin},
		{"without the port", "example.com:8443", header("same-origin", "https://example.com"), csrfOrigin},
		{"another host", "example.com", header("same-origin", "https://elsewhere.example"), csrfOrigin},
		{"a host that only starts the same", "example.com", header("same-origin", "https://example.com.elsewhere.example"), csrfOrigin},
		{"with a path", "example.com", header("same-origin", "https://example.com/"), csrfOrigin},
		{"Origin twice", "example.com", http.Header{"Sec-Fetch-Site": {"same-origin"},
			"Origin": {"https://example.com", "https://example.com"}}, csrfOrigin},
		{"no Host", "", header("same-origin", "https://"), csrfOrigin},
	} {
		r := httptest.NewRequest("POST", LoginPath, nil)
		r.Host = c.host
		r.Header = c.header
		if got := crossOrigin(r); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

// TestWhatChangesState: every method but RFC 9110's safe ones is checked; methods are case-sensitive.
func TestWhatChangesState(t *testing.T) {
	for _, m := range []string{"GET", "HEAD", "OPTIONS", "TRACE"} {
		if changesState(m) {
			t.Errorf("%s is checked", m)
		}
	}
	for _, m := range []string{"POST", "PUT", "PATCH", "DELETE", "CONNECT", "PROPFIND", "get"} {
		if !changesState(m) {
			t.Errorf("%s is not checked", m)
		}
	}
}

// TestTheTokenSent: X-CSRF-Token, else a form's csrf_token; once, or not at all. A form read for it is put back for
// the handler; a body that cannot be read is answered.
func TestTheTokenSent(t *testing.T) {
	for _, c := range []struct {
		name, contentType, body string
		headers                 []string
		want                    string
	}{
		{"in the header", "", "", []string{"from-header"}, "from-header"},
		{"the header before the form", server.FormType, "csrf_token=from-form", []string{"from-header"}, "from-header"},
		{"the header twice", "", "", []string{"a", "b"}, ""},
		{"the header twice and a form", server.FormType, "csrf_token=from-form", []string{"a", "b"}, ""},
		{"in the form", server.FormType, "new_password=x&csrf_token=from-form", nil, "from-form"},
		{"in a UTF-8 form", server.FormType + "; charset=UTF-8", "csrf_token=from-form", nil, "from-form"},
		{"twice in the form", server.FormType, "csrf_token=a&csrf_token=b", nil, ""},
		{"in a body that is not a form", "application/json", `{"csrf_token":"from-json"}`, nil, ""},
		{"a form without its type", "", "csrf_token=from-form", nil, ""},
		{"a malformed form", server.FormType, "csrf_token=from-form&%zz", nil, ""},
		{"none", server.FormType, "new_password=x", nil, ""},
	} {
		r := httptest.NewRequest("POST", PasswordPath, strings.NewReader(c.body))
		if c.contentType != "" {
			r.Header.Set("Content-Type", c.contentType)
		}
		for _, v := range c.headers {
			r.Header.Add(CSRFHeader, v)
		}
		rec := httptest.NewRecorder()
		got, ok := sentToken(rec, r)
		if !ok || got != c.want || rec.Body.Len() != 0 {
			t.Errorf("%s: %q %t %s", c.name, got, ok, rec.Body)
		}
		if rest, _ := io.ReadAll(r.Body); string(rest) != c.body {
			t.Errorf("%s: the handler would read %q", c.name, rest)
		}
	}
	r := httptest.NewRequest("POST", PasswordPath, nil)
	r.Header.Set("Content-Type", server.FormType)
	r.Body = io.NopCloser(iotest.ErrReader(errors.New("the connection broke")))
	rec := httptest.NewRecorder()
	if _, ok := sentToken(rec, r); ok || rec.Code != 400 || errorCode(t, rec) != "invalid_request" {
		t.Errorf("a broken body: %t %d %s", ok, rec.Code, rec.Body)
	}
}

// TestEveryChangeIsCheckedFirst: every route that may change state refuses a request from elsewhere before the
// database, 403 csrf_failed, with its cookie kept, a journal line and the metric; a safe route is not checked.
func TestEveryChangeIsCheckedFirst(t *testing.T) {
	h, journal := offlineLogged(t)
	checked := 0
	for _, route := range Routes(h) {
		r := httptest.NewRequest(route.Method, route.Path, strings.NewReader("csrf_token=x&new_password=y"))
		r.Header.Set("Content-Type", server.FormType)
		r.Header.Set("Cookie", CookieName+"="+strings.Repeat("A", 43))
		r.Header.Set("X-Real-IP", "198.51.100.7")
		r.Header.Set("Sec-Fetch-Site", "cross-site")
		r.Header.Set("Origin", "https://elsewhere.example")
		if !changesState(route.Method) {
			r.Header.Del("Cookie") // so a safe route answers without the database
		}
		rec := httptest.NewRecorder()
		route.Handler.ServeHTTP(rec, r)
		if !changesState(route.Method) {
			if rec.Code == 403 {
				t.Errorf("%s %s is checked: %d %s", route.Method, route.Path, rec.Code, rec.Body)
			}
			continue
		}
		checked++
		if rec.Code != 403 || errorCode(t, rec) != "csrf_failed" || rec.Header().Get("Set-Cookie") != "" {
			t.Errorf("%s %s: %d %v %s", route.Method, route.Path, rec.Code, rec.Header(), rec.Body)
		}
		if strings.Contains(rec.Body.String(), "elsewhere") {
			t.Errorf("%s %s: the answer repeats the request: %s", route.Method, route.Path, rec.Body)
		}
	}
	if checked != 3 {
		t.Errorf("%d routes checked, want 3", checked)
	}
	var lines int
	for _, line := range strings.Split(strings.TrimSpace(journal.String()), "\n") {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatalf("not a JSON line: %s", line)
		}
		_, named := fields["user_id"]
		if fields["msg"] != "csrf check failed" || fields["level"] != "WARN" || fields["reason"] != "fetch_site" ||
			fields["client"] != "198.51.100.7" || named {
			t.Errorf("journal line %s", line)
		}
		lines++
	}
	if lines != 3 || h.csrf[csrfFetchSite].Load() != 3 || h.csrf[csrfOrigin].Load() != 0 || h.csrf[csrfToken].Load() != 0 {
		t.Errorf("%d journal lines, failures %d %d %d", lines, h.csrf[csrfFetchSite].Load(), h.csrf[csrfOrigin].Load(),
			h.csrf[csrfToken].Load())
	}
}
