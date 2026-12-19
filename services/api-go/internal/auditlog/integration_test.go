package auditlog

// Integration tests against the development PostgreSQL (make test-integration, internal/testpg): the endpoint behind
// isp-api's own server, sessions and permissions, with the login's three group roles.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
	"isp-log-platform/services/api-go/internal/testpg"
)

const login = "it_go_auditlog"

// journal is what the server logged.
type journal struct {
	mu  sync.Mutex
	log bytes.Buffer
}

func (j *journal) Write(p []byte) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.log.Write(p)
}

func (j *journal) String() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.log.String()
}

// env is isp-api's server on a database of its own, with an auditor's session.
type env struct {
	t            *testing.T
	db           *testpg.DB
	catalog      *catalog.Catalog
	log          *journal
	host         string
	auditor      string // the account's id
	cookie, csrf string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{t: t, db: testpg.New(t, true), log: &journal{}}
	file := e.db.Login(login, "api_reader", "api_identity", "audit_reader")
	logger := slog.New(slog.NewTextHandler(e.log, nil))
	var err error
	if e.catalog, err = catalog.Open(config.Catalog{Host: "127.0.0.1", Port: e.db.Port, Database: e.db.Name,
		User: login, PasswordFile: file, MaxConnections: 8}, logger); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.catalog.Close)
	store, err := sessions.New(e.catalog.Pool(), sessions.Default)
	if err != nil {
		t.Fatal(err)
	}
	a, err := auth.New(context.Background(), e.catalog.Pool(), store, password.New(2), logger)
	if err != nil {
		t.Fatal(err)
	}
	loop := netip.MustParseAddrPort("127.0.0.1:0")
	srv, err := server.New(config.Settings{Listen: loop, MetricsListen: loop, MaxConnections: 32,
		MaxRequestBytes: 65536, MaxHeaderBytes: 8192, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 10 * time.Second,
		ShutdownTimeout: 5 * time.Second, LogLevel: "info"}, logger, server.BuildInfo{},
		append(auth.Routes(a), Routes(a, New(e.catalog.Pool(), logger))...))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	api, _ := srv.Addrs()
	e.host = api.String()
	e.db.Scan("INSERT INTO isp_catalog.users (username) VALUES ('fictional.auditor') RETURNING user_id::text", nil,
		&e.auditor)
	e.db.Exec("INSERT INTO isp_catalog.user_roles (user_id, role_name) VALUES ('" + e.auditor + "', 'auditor')")
	address := netip.MustParseAddr("198.51.100.30")
	s, err := store.Start(context.Background(), e.auditor, sessions.Active, address, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	e.cookie = s.Token
	var answer struct {
		CSRF string `json:"csrf_token"`
	}
	if status, _, body := e.send(http.MethodGet, auth.SessionPath, nil); status != 200 ||
		json.Unmarshal(body, &answer) != nil || answer.CSRF == "" {
		t.Fatalf("the auditor's session: %d %s", status, body)
	}
	e.csrf = answer.CSRF
	return e
}

// send sends one request with the auditor's session, as the platform's own pages do.
func (e *env) send(method, path string, form url.Values) (int, http.Header, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(method, "http://"+e.host+path, strings.NewReader(form.Encode()))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Origin", "https://"+e.host)
	req.Header.Set("X-Real-IP", "198.51.100.30")
	req.Header.Set("X-Request-Id", "nginx-1")
	req.Header.Set("Cookie", auth.CookieName+"="+e.cookie)
	if form != nil {
		req.Header.Set("Content-Type", server.FormType)
	}
	if e.csrf != "" && form.Get("csrf_token") == "" {
		req.Header.Set(auth.CSRFHeader, e.csrf)
	}
	resp, err := (&http.Client{Timeout: 90 * time.Second}).Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, body
}

// add appends a row and answers its seq.
func (e *env) add(event audit.Event) int64 {
	e.t.Helper()
	seq, err := audit.Append(context.Background(), e.catalog.Pool(), event)
	if err != nil {
		e.t.Fatal(err)
	}
	return seq
}

// answered is an answer's rows by seq, and its next_before: 0 is null.
func (e *env) answered(form url.Values) ([]int64, int64) {
	e.t.Helper()
	status, _, body := e.send(http.MethodPost, EventsPath, form)
	var answer struct {
		Events []struct{ Seq int64 }
		Next   *int64 `json:"next_before"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || status != http.StatusOK || answer.Events == nil {
		e.t.Fatalf("%v: %d %s", form, status, body)
	}
	var found []int64
	for _, x := range answer.Events {
		found = append(found, x.Seq)
	}
	if answer.Next == nil {
		return found, 0
	}
	return found, *answer.Next
}

// TestIntegrationAnAuditorReadsTheAudit: the answer byte for byte, for a row with every column and one with only
// those it must have, and the same with the CSRF token in the form; the journal says who read how many rows, and
// holds neither a filter nor a row's value.
func TestIntegrationAnAuditorReadsTheAudit(t *testing.T) {
	e := newEnv(t)
	count := int64(3)
	e.add(audit.Event{Action: audit.Search, Outcome: "ok", UserID: e.auditor, Username: "fictional.auditor",
		TenantID: "tenant-a", RequestID: "api-1", ExportID: "export-1", CaseReason: "a <fictional> reason",
		CaseReference: "CASE-1", Criteria: map[string]any{"ip": "192.0.2.1"}, ResultCount: &count,
		ClientAddr: netip.MustParseAddr("198.51.100.7")})
	e.add(audit.Event{Action: audit.AuditVerified, Outcome: "intact"})
	row := func(seq int) (at, hash string) {
		var when time.Time
		var h []byte
		e.db.Scan("SELECT occurred_at, hash FROM isp_audit.events WHERE seq = $1", []any{seq}, &when, &h)
		return when.UTC().Format(time.RFC3339Nano), hex.EncodeToString(h)
	}
	firstAt, firstHash := row(1)
	secondAt, secondHash := row(2)
	want := `{"events":[{"seq":2,"occurred_at":"` + secondAt + `","user_id":null,"username":null,` +
		`"action":"audit_verified","outcome":"intact","tenant_id":null,"request_id":null,"export_id":null,` +
		`"case_reason":null,"case_reference":null,"criteria":null,"result_count":null,"client_addr":null,` +
		`"hash":"` + secondHash + `"},{"seq":1,"occurred_at":"` + firstAt + `","user_id":"` + e.auditor +
		`","username":"fictional.auditor","action":"search","outcome":"ok","tenant_id":"tenant-a",` +
		`"request_id":"api-1","export_id":"export-1","case_reason":"a \u003cfictional\u003e reason",` +
		`"case_reference":"CASE-1","criteria":{"ip":"192.0.2.1"},"result_count":3,"client_addr":"198.51.100.7",` +
		`"hash":"` + firstHash + `"}],"next_before":null}` + "\n"
	status, header, body := e.send(http.MethodPost, EventsPath, url.Values{"limit": {"2"}})
	if status != http.StatusOK || string(body) != want {
		t.Errorf("%d %s\nwant %s", status, body, want)
	}
	if header.Get("Content-Type") != "application/json" || header.Get("Cache-Control") != "no-store" ||
		header.Get("X-Request-Id") != "nginx-1" {
		t.Errorf("headers %v", header)
	}
	if found, next := e.answered(url.Values{"username": {"fictional.auditor"}, "case_reference": {"CASE-1"},
		"csrf_token": {e.csrf}}); !slices.Equal(found, []int64{1}) || next != 0 {
		t.Errorf("with the token in the form: %v, next_before %d", found, next)
	}
	log := e.log.String()
	if n := strings.Count(log, "method=POST route="+EventsPath+" status=200"); n != 2 {
		t.Errorf("%d request lines for the endpoint:\n%s", n, log)
	}
	for _, rows := range []string{"2", "1"} {
		line := `level=INFO msg="audit read" request_id=nginx-1 user_id=` + e.auditor + " rows=" + rows + "\n"
		if strings.Count(log, line) != 1 {
			t.Errorf("not one line %s:\n%s", line, log)
		}
	}
	for _, value := range []string{"fictional", "CASE-1", "192.0.2.1", "tenant-a", "export-1", firstHash} {
		if strings.Contains(log, value) {
			t.Errorf("the journal holds %q:\n%s", value, log)
		}
	}
}

// TestIntegrationNextBeforeLeadsThroughEveryPage: following next_before gives every row once, newest first, also
// with a filter, and null ends it.
func TestIntegrationNextBeforeLeadsThroughEveryPage(t *testing.T) {
	e := newEnv(t)
	for i := range 7 {
		outcome := "ok"
		if i%2 == 1 {
			outcome = "other"
		}
		e.add(audit.Event{Action: audit.Login, Outcome: outcome})
	}
	for _, c := range []struct {
		form url.Values
		want []string
	}{
		{url.Values{"limit": {"3"}}, []string{"[7 6 5]", "[4 3 2]", "[1]"}},
		{url.Values{"limit": {"2"}, "outcome": {"ok"}}, []string{"[7 5]", "[3 1]"}},
		{url.Values{}, []string{"[7 6 5 4 3 2 1]"}},
		{url.Values{"outcome": {"none"}}, []string{"[]"}},
	} {
		var pages []string
		for {
			found, next := e.answered(c.form)
			pages = append(pages, fmt.Sprint(found))
			if next == 0 || len(pages) > 9 {
				break
			}
			if next != found[len(found)-1] {
				t.Errorf("%v: next_before %d after %v", c.form, next, found)
			}
			c.form.Set("before", fmt.Sprint(next))
		}
		if !slices.Equal(pages, c.want) {
			t.Errorf("%v: %v", c.form, pages)
		}
	}
}

// TestIntegrationEachFieldReachesTheQuery: a form with every filter finds its one row, and with any one of them
// changed to a value the row does not have, none.
func TestIntegrationEachFieldReachesTheQuery(t *testing.T) {
	e := newEnv(t)
	seq := e.add(audit.Event{Action: audit.Export, Outcome: "ok", UserID: e.auditor, Username: "fictional.auditor",
		TenantID: "tenant-a", RequestID: "api-1", ExportID: "export-1", CaseReason: "a fictional reason",
		CaseReference: "CASE-1", ClientAddr: netip.MustParseAddr("198.51.100.7")})
	now := time.Now()
	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	every := url.Values{"from": {at(-time.Hour)}, "to": {at(time.Hour)}, "action": {"search", "export"},
		"outcome": {"ok"}, "user_id": {e.auditor}, "username": {"fictional.auditor"}, "tenant_id": {"tenant-a"},
		"request_id": {"api-1"}, "export_id": {"export-1"}, "case_reference": {"CASE-1"},
		"client": {"198.51.100.0/24"}, "before": {fmt.Sprint(seq + 1)}, "limit": {"1"}}
	if found, next := e.answered(every); !slices.Equal(found, []int64{seq}) || next != 0 {
		t.Fatalf("every filter: %v, next_before %d", found, next)
	}
	others := map[string]string{"from": at(time.Minute), "to": at(-time.Minute), "action": "login", "outcome": "other",
		"user_id": anID, "username": "fictional.other", "tenant_id": "tenant-b", "request_id": "api-2",
		"export_id": "export-2", "case_reference": "CASE-2", "client": "192.0.2.0/24", "before": fmt.Sprint(seq)}
	for _, field := range fields {
		other, has := others[field]
		if !has {
			if field != "limit" && field != "csrf_token" {
				t.Errorf("%s: not tried", field)
			}
			continue
		}
		form := url.Values{}
		for name, values := range every {
			form[name] = values
		}
		form[field] = []string{other}
		if found, _ := e.answered(form); len(found) != 0 {
			t.Errorf("%s=%s: %v", field, other, found)
		}
	}
}

// TestIntegrationWhatTheEndpointRefuses: a form it cannot honour, a body that is no form or too large, and another
// method; and a login that lost audit_reader is answered 503 and logged by its class.
func TestIntegrationWhatTheEndpointRefuses(t *testing.T) {
	e := newEnv(t)
	refused := func(name string, status int, body []byte, want int, code, message string) {
		t.Helper()
		answer := fmt.Sprintf(`{"request_id":"nginx-1","error":{"code":%q,"message":%q}}`+"\n", code, message)
		if status != want || string(body) != answer {
			t.Errorf("%s: %d %s", name, status, body)
		}
	}
	status, _, body := e.send(http.MethodPost, EventsPath, url.Values{"username": {"a", "b"}})
	refused("two usernames", status, body, 400, "invalid_request", "only action may be given more than once")
	status, _, body = e.send(http.MethodPost, EventsPath, nil)
	refused("no form", status, body, 400, "invalid_request", "the body must be application/x-www-form-urlencoded")
	status, _, body = e.send(http.MethodPost, EventsPath, url.Values{"username": {strings.Repeat("a", 65536)}})
	refused("too large", status, body, 413, "request_too_large",
		"the request body is larger than api.max_request_bytes (65536)")
	status, header, body := e.send(http.MethodGet, EventsPath, nil)
	refused("GET", status, body, 405, "method_not_allowed", "this endpoint does not answer that method")
	if header.Get("Allow") != http.MethodPost {
		t.Errorf("Allow %q", header.Get("Allow"))
	}
	e.db.Exec("REVOKE audit_reader FROM " + login)
	status, _, body = e.send(http.MethodPost, EventsPath, url.Values{"username": {"fictional.typed"}})
	refused("without audit_reader", status, body, 503, "unavailable", "the audit cannot be read now: try again later")
	log := e.log.String()
	if !strings.Contains(log, `level=ERROR msg="audit log: the audit cannot be read" request_id=nginx-1 `+
		"reason=missing_privileges\n") || strings.Contains(log, "fictional.typed") {
		t.Errorf("the journal:\n%s", log)
	}
}
