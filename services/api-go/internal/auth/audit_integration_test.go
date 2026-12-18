package auth

// The audit rows of logins, logouts and password changes (part 2.5b1), against the development PostgreSQL:
// make test-integration runs them with ISP_API_INTEGRATION=1 (internal/testpg).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/accounts"
	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/sessions"
)

// appendFunction is migration 20's function, as a grant names it.
const appendFunction = `isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)`

// auditRow is a row of isp_audit.events as these tests compare it, with NULL as "".
type auditRow struct {
	Action    string         `json:"action"`
	Outcome   string         `json:"outcome"`
	UserID    string         `json:"user_id"`
	Username  string         `json:"username"`
	RequestID string         `json:"request_id"`
	Client    string         `json:"client"`
	Criteria  map[string]any `json:"criteria"`
	// Other is the columns these actions leave NULL: the tenant, the export, the case and the result count.
	Other string `json:"other"`
}

// String is the row without its request id, which is new in every run.
func (r auditRow) String() string {
	s := fmt.Sprintf("%s %s user=%s name=%s client=%s", r.Action, r.Outcome, r.UserID, r.Username, r.Client)
	if r.Criteria != nil {
		s += fmt.Sprint(" ", r.Criteria)
	}
	if r.Other != "" {
		s += " other=" + r.Other
	}
	return s
}

// audited is the audit's rows, oldest first, as the superuser reads them.
func (e *env) audited(t *testing.T) []auditRow {
	t.Helper()
	var text string
	e.db.Scan(`SELECT coalesce(json_agg(json_build_object('action', action, 'outcome', outcome,
			'user_id', coalesce(user_id::text, ''), 'username', coalesce(username, ''),
			'request_id', coalesce(request_id, ''), 'client', coalesce(host(client_addr), ''), 'criteria', criteria,
			'other', concat_ws(' ', tenant_id, export_id, case_reason, case_reference, result_count)) ORDER BY seq),
			'[]')::text
		FROM isp_audit.events`, nil, &text)
	var rows []auditRow
	if err := json.Unmarshal([]byte(text), &rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// rowsAre compares the audit's rows with want, and each row's request id with its answer's.
func (e *env) rowsAre(t *testing.T, want []string, answers []answer) {
	t.Helper()
	rows := e.audited(t)
	var got []string
	for i, row := range rows {
		got = append(got, row.String())
		if i < len(answers) && row.RequestID != answers[i].header.Get("X-Request-Id") {
			t.Errorf("row %d has request id %q, its answer %q", i+1, row.RequestID, answers[i].header.Get("X-Request-Id"))
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("audit rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestIntegrationEachActionHasItsAuditRow: the row of each login, failed login, logout and password change, and of
// each refused change, with the request's id and the browser's address. A logout that ends no live session has no
// row, and no row holds a password or a token.
func TestIntegrationEachActionHasItsAuditRow(t *testing.T) {
	e := serve(t, sessions.Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 2, Total: 2})
	ada := e.account(t, "fictional.ada", goodPassword, false, true)
	off := e.account(t, "fictional.off", goodPassword, false, false)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	e.secret(tok.Text, newPassword)
	var want []string
	var answers []answer
	audited := func(a answer, status int, row string) answer {
		t.Helper()
		if a.status != status {
			t.Errorf("%s: %d %s", row, a.status, a.body)
		}
		want, answers = append(want, row), append(answers, a)
		return a
	}
	as := func(action, outcome, user, name string) string {
		return fmt.Sprintf("%s %s user=%s name=%s client=%s", action, outcome, user, name, browser)
	}

	in := audited(e.login(t, "fictional.ada", goodPassword, ""), 200,
		as("login", "ok", ada, "fictional.ada")+" map[state:active with:password]")
	audited(e.login(t, "fictional.ada", otherPassword, ""), 401,
		as("login_failed", "wrong_password", ada, "fictional.ada"))
	audited(e.login(t, "fictional.nobody", otherPassword, ""), 401,
		as("login_failed", "unknown_account", "", "fictional.nobody"))
	audited(e.login(t, "fictional.off", goodPassword, ""), 401, as("login_failed", "not_active", off, "fictional.off"))
	cookie := in.cookie(t)
	audited(e.change(t, cookie, url.Values{"current_password": {otherPassword}, "new_password": {newPassword}}), 403,
		as("password_changed", "wrong_current_password", ada, "fictional.ada"))
	audited(e.change(t, cookie, url.Values{"current_password": {goodPassword}, "new_password": {"password1234567890"}}),
		400, as("password_changed", "rejected", ada, "fictional.ada")+" map[rule:too_common]")
	changed := audited(e.change(t, cookie, url.Values{"current_password": {goodPassword}, "new_password": {newPassword}}),
		200, as("password_changed", "ok", ada, "fictional.ada")+" map[forced:false]")
	admin := audited(e.login(t, "fictional.admin", tok.Text, ""), 200,
		as("login", "ok", tok.UserID, "fictional.admin")+" map[state:password_change with:one_time_token]")
	forced := audited(e.change(t, admin.cookie(t), url.Values{"new_password": {otherPassword}}), 200,
		as("password_changed", "ok", tok.UserID, "fictional.admin")+" map[forced:true]")
	// Two sessions are the platform's cap.
	audited(e.login(t, "fictional.ada", newPassword, ""), 503, as("login_failed", "sessions_full", ada, "fictional.ada"))
	audited(e.do(t, "POST", LogoutPath, changed.cookie(t), nil), 204, as("logout", "ok", ada, "fictional.ada"))
	e.secret(in.cookie(t), changed.cookie(t), admin.cookie(t), forced.cookie(t))

	// Nothing to end: no row.
	e.db.Exec(`UPDATE isp_auth.sessions SET created_at = now() - interval '31 minutes',
		last_seen_at = now() - interval '31 minutes', idle_expires_at = now() - interval '1 minute'
		WHERE session_sha256 = sha256(convert_to('` + forced.cookie(t) + `', 'UTF8'))`)
	for name, cookie := range map[string]string{"ended": changed.cookie(t), "expired": forced.cookie(t),
		"unknown": strings.Repeat("A", 43), "none": ""} {
		if a := e.do(t, "POST", LogoutPath, cookie, nil); a.status != 204 {
			t.Errorf("a logout of a session %s: %d %s", name, a.status, a.body)
		}
	}
	e.rowsAre(t, want, answers)
	e.mu.Lock()
	secrets := append(slices.Clone(e.secrets), goodPassword, otherPassword)
	e.mu.Unlock()
	for _, s := range secrets {
		for _, row := range e.audited(t) {
			if strings.Contains(fmt.Sprintf("%+v", row), s) {
				t.Errorf("an audit row holds %q", s)
			}
		}
	}
	if m := e.metrics(); !strings.Contains(m, `isp_api_logins_total{result="failed"} 3`+"\n") ||
		!strings.Contains(m, `isp_api_logins_total{result="full"} 1`+"\n") ||
		!strings.Contains(m, `isp_api_logins_total{result="error"} 0`+"\n") ||
		!strings.Contains(m, `isp_api_password_changes_total{result="wrong_password"} 1`+"\n") ||
		!strings.Contains(m, `isp_api_password_changes_total{result="rejected"} 1`+"\n") {
		t.Errorf("metrics %s", m)
	}
}

// TestIntegrationALockIsInItsRow: the failure that locks a username says so in its row, whether a login's or a
// password change's.
func TestIntegrationALockIsInItsRow(t *testing.T) {
	e := serve(t, sessions.Default)
	ada := e.account(t, "fictional.ada", goodPassword, false, true)
	bob := e.account(t, "fictional.bob", goodPassword, false, true)
	e.secret(newPassword)
	var want []string
	as := func(action, outcome, user, name string) string {
		return fmt.Sprintf("%s %s user=%s name=%s client=%s", action, outcome, user, name, browser)
	}
	cookie := e.login(t, "fictional.ada", goodPassword, "").cookie(t)
	e.secret(cookie)
	want = append(want, as("login", "ok", ada, "fictional.ada")+" map[state:active with:password]")
	// A minute apart, so neither the username nor the address waits, and all inside the throttle's window.
	fail := func(a answer, status int, row string) {
		t.Helper()
		if a.status != status {
			t.Errorf("%s: %d %s", row, a.status, a.body)
		}
		want = append(want, row)
		e.later(61 * time.Second)
	}
	for range lockAfter - 1 {
		fail(e.login(t, "fictional.ada", otherPassword, ""), 401, as("login_failed", "wrong_password", ada, "fictional.ada"))
	}
	fail(e.change(t, cookie, url.Values{"current_password": {otherPassword}, "new_password": {newPassword}}), 403,
		as("password_changed", "wrong_current_password", ada, "fictional.ada")+" map[locked_minutes:15]")
	for i := range lockAfter {
		row := as("login_failed", "wrong_password", bob, "fictional.bob")
		if i == lockAfter-1 {
			row += " map[locked_minutes:15]"
		}
		fail(e.login(t, "fictional.bob", otherPassword, ""), 401, row)
	}
	e.rowsAre(t, want, nil)
}

// TestIntegrationNoActionWithoutItsAuditRow: when the row cannot be written, the action is not done and the answer
// is 503 unavailable, counted as an error, without a cookie. A failure still counts in the throttle.
func TestIntegrationNoActionWithoutItsAuditRow(t *testing.T) {
	e := serve(t, sessions.Default)
	ada := e.account(t, "fictional.ada", goodPassword, false, true)
	tok, err := accounts.Bootstrap(context.Background(), e.pool, "fictional.admin")
	if err != nil {
		t.Fatal(err)
	}
	cookie := e.login(t, "fictional.ada", goodPassword, "").cookie(t)
	e.secret(tok.Text, newPassword, cookie)
	state := func() string {
		t.Helper()
		var s string
		e.db.Scan(`SELECT concat_ws(' ',
				(SELECT string_agg(state || coalesce(':' || end_reason, ''), ',' ORDER BY created_at) FROM isp_auth.sessions),
				(SELECT count(*) FROM isp_auth.one_time_tokens WHERE ended_at IS NULL),
				(SELECT md5(password_hash) FROM isp_auth.credentials WHERE user_id = $1),
				(SELECT count(*) FROM isp_audit.events))`, []any{ada}, &s)
		return s
	}
	before := state()
	e.db.Exec("REVOKE EXECUTE ON FUNCTION " + appendFunction + " FROM api_identity")
	unavailable := func(name string, a answer) {
		t.Helper()
		if a.status != 503 || a.code() != "unavailable" || len(a.header.Values("Set-Cookie")) != 0 {
			t.Errorf("%s: %d %s %v", name, a.status, a.body, a.header.Values("Set-Cookie"))
		}
	}
	unavailable("a login", e.login(t, "fictional.ada", goodPassword, ""))
	unavailable("a token's login", e.login(t, "fictional.admin", tok.Text, ""))
	unavailable("a failed login", e.login(t, "fictional.ada", otherPassword, ""))
	unavailable("a wrong current password",
		e.change(t, cookie, url.Values{"current_password": {otherPassword}, "new_password": {newPassword}}))
	// Both failures count, unrecorded; the right current passwords below then clear the username's.
	if user, addr := e.held("fictional.ada"); user != 2 || addr != 2 {
		t.Errorf("the throttle holds %d failures of the username and %d of the address, want 2 and 2", user, addr)
	}
	unavailable("a rejected password",
		e.change(t, cookie, url.Values{"current_password": {goodPassword}, "new_password": {"password1234567890"}}))
	unavailable("a password change",
		e.change(t, cookie, url.Values{"current_password": {goodPassword}, "new_password": {newPassword}}))
	unavailable("a logout", e.do(t, "POST", LogoutPath, cookie, nil))
	if after := state(); after != before {
		t.Errorf("without the audit: %s, before %s", after, before)
	}
	if s := e.do(t, "GET", SessionPath, cookie, nil); s.status != 200 {
		t.Errorf("the session after its logout failed: %d %s", s.status, s.body)
	}
	for what, n := range map[string]int{"login": 3, "password change": 3, "logout": 1} {
		lines := e.lines(t, what+": the account database cannot be used")
		if len(lines) != n {
			t.Errorf("%d lines for a %s, want %d: %v", len(lines), what, n, lines)
		}
		for _, line := range lines {
			if line["reason"] != "missing_privileges" || line["level"] != "ERROR" {
				t.Errorf("journal %v", line)
			}
		}
	}
	if m := e.metrics(); !strings.Contains(m, `isp_api_logins_total{result="error"} 3`+"\n") ||
		!strings.Contains(m, `isp_api_logins_total{result="failed"} 0`+"\n") ||
		!strings.Contains(m, `isp_api_logins_total{result="ok"} 1`+"\n") ||
		!strings.Contains(m, `isp_api_password_changes_total{result="error"} 3`+"\n") ||
		!strings.Contains(m, `isp_api_password_changes_total{result="wrong_password"} 0`+"\n") ||
		!strings.Contains(m, `isp_api_password_changes_total{result="rejected"} 0`+"\n") ||
		!strings.Contains(m, "isp_api_logouts_total 0\n") {
		t.Errorf("metrics %s", m)
	}

	// With the grant back, the next login works and is the second row.
	e.db.Exec("GRANT EXECUTE ON FUNCTION " + appendFunction + " TO api_identity")
	if a := e.login(t, "fictional.ada", goodPassword, ""); a.status != 200 {
		t.Errorf("with the grant back: %d %s", a.status, a.body)
	} else {
		e.secret(a.cookie(t))
	}
	if rows := e.audited(t); len(rows) != 2 || rows[1].Action != "login" || rows[1].Outcome != "ok" {
		t.Errorf("rows %v", rows)
	}
}

// TestIntegrationAnExpiredSessionIsAuditedOnce: a session that expired without being ended gets one
// session_expired row, idle or absolute, as the cleanup removes its row; a session that ended gets none; without the
// row the session stays, and the next round writes it (part 2.5b3).
func TestIntegrationAnExpiredSessionIsAuditedOnce(t *testing.T) {
	e := serve(t, sessions.Limits{Idle: 30 * time.Minute, Absolute: 8 * time.Hour, PerUser: 10, Total: 10})
	ctx := context.Background()
	ada := e.account(t, "fictional.ada", goodPassword, false, true)
	start := func(columns string) {
		t.Helper()
		sess, err := e.store.Start(ctx, ada, sessions.Active, netip.MustParseAddr(browser), "", nil)
		if err != nil {
			t.Fatal(err)
		}
		e.db.Exec(`UPDATE isp_auth.sessions SET ` + columns + `
			WHERE session_sha256 = sha256(convert_to('` + sess.Token + `', 'UTF8'))`)
	}
	start(`created_at = '2026-01-10 08:00:00+00', last_seen_at = '2026-01-10 08:05:00+00',
		idle_expires_at = '2026-01-10 08:35:00+00', absolute_expires_at = '2026-01-10 16:00:00+00'`)
	start(`state = 'password_change', created_at = '2026-01-11 09:00:00+00', last_seen_at = '2026-01-11 16:30:00+00',
		idle_expires_at = '2026-01-11 17:00:00+00', absolute_expires_at = '2026-01-11 17:00:00+00'`)
	start(`created_at = '2026-01-08 08:00:00+00', last_seen_at = '2026-01-08 08:00:00+00',
		idle_expires_at = '2026-01-08 08:30:00+00', absolute_expires_at = '2026-01-08 16:00:00+00',
		ended_at = '2026-01-08 08:10:00+00', end_reason = 'logout'`)
	start(`created_at = now() - interval '3 hours', last_seen_at = now() - interval '3 hours',
		idle_expires_at = now() - interval '1 hour', absolute_expires_at = now() - interval '1 hour'`)
	as := func(outcome, state, started, seen, expired string) string {
		return fmt.Sprintf("session_expired %s user=%s name=fictional.ada client=%s map[expired_at:%s "+
			"last_seen_at:%s started_at:%s state:%s]", outcome, ada, browser, expired, seen, started, state)
	}
	want := []string{
		as("idle", "active", "2026-01-10T08:00:00Z", "2026-01-10T08:05:00Z", "2026-01-10T08:35:00Z"),
		as("absolute", "password_change", "2026-01-11T09:00:00Z", "2026-01-11T16:30:00Z", "2026-01-11T17:00:00Z"),
	}
	if n, err := e.h.RemoveOldSessions(ctx, 24*time.Hour); err != nil || n != 3 {
		t.Errorf("the cleanup: %d removed, %v", n, err)
	}
	e.rowsAre(t, want, nil)
	if n, err := e.h.RemoveOldSessions(ctx, 24*time.Hour); err != nil || n != 0 {
		t.Errorf("a second cleanup: %d removed, %v", n, err)
	}
	e.rowsAre(t, want, nil)
	for _, row := range e.audited(t) {
		if row.RequestID != "" {
			t.Errorf("a cleanup's row has the request id %q", row.RequestID)
		}
	}

	start(`created_at = '2026-01-12 08:00:00+00', last_seen_at = '2026-01-12 08:00:00+00',
		idle_expires_at = '2026-01-12 08:30:00+00', absolute_expires_at = '2026-01-12 16:00:00+00'`)
	e.db.Exec("REVOKE EXECUTE ON FUNCTION " + appendFunction + " FROM api_identity")
	n, err := e.h.RemoveOldSessions(ctx, 24*time.Hour)
	var left int
	e.db.Scan("SELECT count(*) FROM isp_auth.sessions", nil, &left)
	if err == nil || n != 0 || left != 2 {
		t.Errorf("a cleanup without the audit: %d removed, %v, %d sessions left", n, err, left)
	}
	e.rowsAre(t, want, nil)
	e.db.Exec("GRANT EXECUTE ON FUNCTION " + appendFunction + " TO api_identity")
	if n, err := e.h.RemoveOldSessions(ctx, 24*time.Hour); err != nil || n != 1 {
		t.Errorf("the next cleanup: %d removed, %v", n, err)
	}
	e.rowsAre(t, append(want, as("idle", "active", "2026-01-12T08:00:00Z", "2026-01-12T08:00:00Z",
		"2026-01-12T08:30:00Z")), nil)
}

// TestIntegrationARefusalIsRecordedAfterTheClientLeft: a refusal has happened, so its row is written even when the
// request's context has ended, as when a client closes the connection right after sending a password.
func TestIntegrationARefusalIsRecordedAfterTheClientLeft(t *testing.T) {
	e := serve(t, sessions.Default)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("POST", LoginPath, nil).WithContext(ctx)
	w := httptest.NewRecorder()
	row := e.h.row(r, audit.LoginFailed, "wrong_password", "", "fictional.gone", netip.MustParseAddr(browser))
	if !e.h.record(w, r, "login", row) {
		t.Errorf("not recorded: %d %s", w.Code, w.Body)
	}
	if rows := e.audited(t); len(rows) != 1 ||
		rows[0].String() != "login_failed wrong_password user= name=fictional.gone client="+browser {
		t.Errorf("rows %v", rows)
	}
}

// brief is a gathered refusal's row without its times, which are the run's.
func brief(r auditRow) string {
	return fmt.Sprintf("%s %s user=%s name=%s client=%s count=%v network=%v route=%v", r.Action, r.Outcome, r.UserID,
		r.Username, r.Client, r.Criteria["count"], r.Criteria["network"], r.Criteria["route"])
}

// TestIntegrationCheapRefusalsAreGathered: a throttled login or password change and a CSRF failure have no row of
// their own; the minute's write gives one per kind and network, with their number and the first one's request id and
// client, IPv6 by its /64 (part 2.5b2).
func TestIntegrationCheapRefusalsAreGathered(t *testing.T) {
	e := serve(t, sessions.Default)
	ada := e.account(t, "fictional.ada", goodPassword, false, true)
	cookie := e.login(t, "fictional.ada", goodPassword, "").cookie(t)
	e.secret(cookie, newPassword)
	for range backoffAfter {
		e.login(t, "fictional.ada", otherPassword, "")
	}
	status := func(a answer, want int) answer {
		t.Helper()
		if a.status != want {
			t.Errorf("%d, want %d: %s", a.status, want, a.body)
		}
		return a
	}
	firstThrottled := status(e.login(t, "fictional.ada", otherPassword, ""), 429)
	status(e.login(t, "fictional.ada", otherPassword, ""), 429)
	throttledChange := status(e.change(t, cookie,
		url.Values{"current_password": {otherPassword}, "new_password": {newPassword}}), 429)
	form := url.Values{"username": {"fictional.ada"}, "password": {otherPassword}}
	elsewhere := http.Header{"Sec-Fetch-Site": {"cross-site"}, "Origin": {"https://elsewhere.example"}}
	firstCross := status(e.send(t, "POST", LoginPath, "", form, elsewhere), 403)
	status(e.send(t, "POST", LoginPath, "", form, elsewhere), 403)
	noToken := status(e.send(t, "POST", LogoutPath, cookie, nil, e.ownPage()), 403)
	six := e.ownPage()
	six.Set("Sec-Fetch-Site", "same-site")
	six.Set("X-Real-IP", "2001:db8:1:2::5")
	firstSix := status(e.send(t, "POST", LoginPath, "", form, six), 403)
	six.Set("X-Real-IP", "2001:db8:1:2::9")
	status(e.send(t, "POST", LoginPath, "", form, six), 403)
	if n := len(e.audited(t)); n != 1+backoffAfter {
		t.Errorf("%d rows before the write, want %d: a refusal was written at once", n, 1+backoffAfter)
	}

	e.h.writeRefusals(context.Background())
	rows := e.audited(t)[1+backoffAfter:]
	want := []string{
		"login_failed throttled user= name=fictional.ada client=" + browser + " count=2 network=" + browser +
			"/32 route=<nil>",
		"password_changed throttled user=" + ada + " name=fictional.ada client=" + browser + " count=1 network=" + browser +
			"/32 route=<nil>",
		"csrf_failed fetch_site user= name= client=" + browser + " count=2 network=" + browser + "/32 route=POST " +
			LoginPath,
		"csrf_failed token user=" + ada + " name=fictional.ada client=" + browser + " count=1 network=" + browser +
			"/32 route=POST " + LogoutPath,
		"csrf_failed fetch_site user= name= client=2001:db8:1:2::5 count=2 network=2001:db8:1:2::/64 route=POST " +
			LoginPath,
	}
	var got []string
	for _, r := range rows {
		got = append(got, brief(r))
	}
	if !slices.Equal(got, want) {
		t.Errorf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for i, a := range []answer{firstThrottled, throttledChange, firstCross, noToken, firstSix} {
		if i < len(rows) && rows[i].RequestID != a.header.Get("X-Request-Id") {
			t.Errorf("row %d has request id %q, its first refusal %q", i, rows[i].RequestID, a.header.Get("X-Request-Id"))
		}
	}
	if m := e.metrics(); !strings.Contains(m, "isp_api_refusals_pending 0\n") ||
		!strings.Contains(m, `isp_api_refusal_rows_total{result="written"} 5`+"\n") ||
		!strings.Contains(m, `isp_api_refusal_rows_total{result="failed"} 0`+"\n") {
		t.Errorf("metrics %s", m)
	}
	e.h.writeRefusals(context.Background())
	if n := len(e.audited(t)); n != 1+backoffAfter+len(want) {
		t.Errorf("%d rows after a second write, want %d", n, 1+backoffAfter+len(want))
	}
}

// TestIntegrationRefusalsWaitForTheAudit: a write the database refuses keeps the refusals, says so in the journal,
// and the next write records them.
func TestIntegrationRefusalsWaitForTheAudit(t *testing.T) {
	e := serve(t, sessions.Default)
	elsewhere := http.Header{"Sec-Fetch-Site": {"cross-site"}, "Origin": {"https://elsewhere.example"}}
	form := url.Values{"username": {"fictional.ada"}, "password": {otherPassword}}
	e.send(t, "POST", LoginPath, "", form, elsewhere)
	e.db.Exec("REVOKE EXECUTE ON FUNCTION " + appendFunction + " FROM api_identity")
	e.h.writeRefusals(context.Background())
	e.send(t, "POST", LoginPath, "", form, elsewhere)
	lines := e.lines(t, "audit: refusals not recorded yet, tried again in a minute")
	if len(lines) != 1 || lines[0]["reason"] != "missing_privileges" || lines[0]["level"] != "WARN" {
		t.Errorf("journal %v", lines)
	}
	if m := e.metrics(); !strings.Contains(m, "isp_api_refusals_pending 2\n") ||
		!strings.Contains(m, `isp_api_refusal_rows_total{result="failed"} 1`+"\n") {
		t.Errorf("metrics %s", m)
	}
	e.db.Exec("GRANT EXECUTE ON FUNCTION " + appendFunction + " TO api_identity")
	e.h.writeRefusals(context.Background())
	if rows := e.audited(t); len(rows) != 1 || brief(rows[0]) != "csrf_failed fetch_site user= name= client="+browser+
		" count=2 network="+browser+"/32 route=POST "+LoginPath {
		t.Errorf("rows %v", rows)
	}
}
