package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"isp-log-platform/services/api-go/internal/config"
)

// Fictional values (RFC 5737 addresses and an invented username) that must never reach a log line.
const (
	secretIP   = "192.0.2.55"
	secretIP2  = "198.51.100.7"
	secretUser = "pppoe-fictional-user-0042"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func testSettings() config.Settings {
	loop := netip.MustParseAddrPort("127.0.0.1:0")
	return config.Settings{
		Listen: loop, MetricsListen: loop, MaxConnections: 8, MaxRequestBytes: 1024, MaxHeaderBytes: 4096,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
		IdleTimeout: 5 * time.Second, ShutdownTimeout: 3 * time.Second, LogLevel: "debug",
	}
}

type running struct {
	srv       *Server
	api, mon  string
	logs      *syncBuffer
	stop      context.CancelFunc
	done      chan error
	stoppedOK bool
}

func start(t *testing.T, settings config.Settings, routes []Route, deps ...Dependency) *running {
	t.Helper()
	return startWith(t, settings, routes, func(srv *Server) {
		for _, d := range deps {
			srv.Require(d)
		}
	})
}

// startWith starts a server after prepare has added what it needs.
func startWith(t *testing.T, settings config.Settings, routes []Route, prepare func(*Server)) *running {
	t.Helper()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	srv, err := New(settings, logger, BuildInfo{Version: "0.1.0", Go: "go-test", Revision: "unknown"}, routes)
	if err != nil {
		t.Fatal(err)
	}
	prepare(srv)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{srv: srv, logs: logs, stop: cancel, done: make(chan error, 1)}
	api, mon := srv.Addrs()
	r.api, r.mon = "http://"+api.String(), "http://"+mon.String()
	go func() { r.done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(10 * time.Second):
			t.Error("the server did not stop")
		}
	})
	return r
}

func client() *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
}

func do(t *testing.T, method, url string, body io.Reader, header map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, data
}

func decodeError(t *testing.T, resp *http.Response, body []byte, status int, code string) errorBody {
	t.Helper()
	if resp.StatusCode != status {
		t.Fatalf("status %d, want %d: %s", resp.StatusCode, status, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type %q", ct)
	}
	var e errorBody
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		t.Fatalf("not the error format: %v: %s", err, body)
	}
	if e.Error.Code != code || e.Error.Message == "" {
		t.Errorf("error %+v, want code %s", e.Error, code)
	}
	if e.RequestID == "" || e.RequestID != resp.Header.Get("X-Request-Id") {
		t.Errorf("request id %q in the body, %q in the header", e.RequestID, resp.Header.Get("X-Request-Id"))
	}
	return e
}

var generatedID = regexp.MustCompile(`^api-[0-9a-f]{24}$`)

func TestEveryPathAnswersTheUniformNotFound(t *testing.T) {
	r := start(t, testSettings(), APIRoutes())
	for _, path := range []string{"/", "/api/v1/search", "//double", "/a/../b", "/x?ip=" + secretIP} {
		resp, body := do(t, "GET", r.api+path, nil, nil)
		decodeError(t, resp, body, 404, "not_found")
		if resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s: headers %v", path, resp.Header)
		}
		if strings.Contains(string(body), secretIP) {
			t.Errorf("%s: the answer repeats a request value: %s", path, body)
		}
	}
	// OPTIONS * goes to our handler too, not Go's built-in answer.
	conn, err := net.Dial("tcp", strings.TrimPrefix(r.api, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprint(conn, "OPTIONS * HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	decodeError(t, resp, body, 404, "not_found")
}

func TestRequestIDsAreKeptWhenValidAndReplacedOtherwise(t *testing.T) {
	r := start(t, testSettings(), nil)
	resp, body := do(t, "GET", r.api+"/x", nil, map[string]string{"X-Request-Id": "nginx-0f:a_b.c"})
	if e := decodeError(t, resp, body, 404, "not_found"); e.RequestID != "nginx-0f:a_b.c" {
		t.Errorf("a valid id was replaced by %q", e.RequestID)
	}
	for _, bad := range []string{"has space", strings.Repeat("a", 65), "semi;colon", secretIP + "/32", "é"} {
		resp, body := do(t, "GET", r.api+"/x", nil, map[string]string{"X-Request-Id": bad})
		if e := decodeError(t, resp, body, 404, "not_found"); !generatedID.MatchString(e.RequestID) {
			t.Errorf("%q was answered with id %q", bad, e.RequestID)
		}
	}
	resp, body = do(t, "GET", r.api+"/x", nil, nil)
	first := decodeError(t, resp, body, 404, "not_found").RequestID
	resp, body = do(t, "GET", r.api+"/x", nil, nil)
	second := decodeError(t, resp, body, 404, "not_found").RequestID
	if !generatedID.MatchString(first) || first == second {
		t.Errorf("generated ids %q and %q", first, second)
	}
	if got := r.srv.Metrics().RequestIDsReplaced.Load(); got != 5 {
		t.Errorf("replaced ids counted %d, want 5 (a missing id is not counted)", got)
	}
}

func TestMethodNotAllowedNamesTheAllowedMethods(t *testing.T) {
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }
	r := start(t, testSettings(), []Route{{"GET", "/t", ok}, {"DELETE", "/t", ok}})
	resp, body := do(t, "POST", r.api+"/t", nil, nil)
	decodeError(t, resp, body, 405, "method_not_allowed")
	if allow := resp.Header.Get("Allow"); allow != "GET, DELETE" {
		t.Errorf("Allow %q", allow)
	}
	if resp, _ := do(t, "DELETE", r.api+"/t", nil, nil); resp.StatusCode != 204 {
		t.Errorf("DELETE %d", resp.StatusCode)
	}
}

func TestAnEmptyAnswerIsCountedAs200(t *testing.T) {
	r := start(t, testSettings(), []Route{{"GET", "/empty", func(http.ResponseWriter, *http.Request) {}}})
	if resp, _ := do(t, "GET", r.api+"/empty", nil, nil); resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := scrape(t, r)[`isp_api_requests_total{route="/empty",method="GET",status="200"}`]; got != "1" {
		t.Errorf("counted %q, want 1 as 200", got)
	}
	if !strings.Contains(r.logs.String(), `"route":"/empty","status":200`) {
		t.Errorf("logged: %s", r.logs.String())
	}
}

func TestNewRefusesABadRouteTable(t *testing.T) {
	ok := func(http.ResponseWriter, *http.Request) {}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, routes := range map[string][]Route{
		"listed twice":   {{"GET", "/a", ok}, {"GET", "/a", ok}},
		"unknown method": {{"BREW", "/a", ok}},
		"relative path":  {{"GET", "a", ok}},
		"no handler":     {{"GET", "/a", nil}},
	} {
		if _, err := New(testSettings(), logger, BuildInfo{}, routes); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestBodiesAreBounded(t *testing.T) {
	var s *Server
	echo := func(w http.ResponseWriter, r *http.Request) {
		body, ok := s.ReadBody(w, r)
		if ok {
			fmt.Fprintf(w, "%d", len(body))
		}
	}
	r := start(t, testSettings(), []Route{{"POST", "/echo", echo}})
	s = r.srv
	resp, body := do(t, "POST", r.api+"/echo", strings.NewReader(strings.Repeat("x", 1024)), nil)
	if resp.StatusCode != 200 || string(body) != "1024" {
		t.Errorf("a body at the limit: %d %s", resp.StatusCode, body)
	}
	// Declared too large: refused before routing, so even an unknown path answers 413.
	for _, path := range []string{"/echo", "/unknown"} {
		resp, body = do(t, "POST", r.api+path, strings.NewReader(strings.Repeat("x", 1025)), nil)
		decodeError(t, resp, body, 413, "request_too_large")
	}
	// Chunked, so the size is only known while reading.
	resp, body = do(t, "POST", r.api+"/echo", io.MultiReader(strings.NewReader(strings.Repeat("y", 4096))), nil)
	if resp.Request.ContentLength != -1 && resp.Request.ContentLength != 0 {
		t.Fatalf("the test body was not chunked")
	}
	decodeError(t, resp, body, 413, "request_too_large")
	if got := s.Metrics().BodiesTooLarge.Load(); got != 3 {
		t.Errorf("bodies too large counted %d, want 3", got)
	}
}

func TestAPanicIsAnInternalErrorAndLogsNoValue(t *testing.T) {
	boom := func(http.ResponseWriter, *http.Request) {
		panic(fmt.Sprintf("lookup of %s for %s failed", secretIP, secretUser))
	}
	r := start(t, testSettings(), []Route{{"GET", "/boom", boom}})
	resp, body := do(t, "GET", r.api+"/boom", nil, nil)
	e := decodeError(t, resp, body, 500, "internal")
	if r.srv.Metrics().Panics.Load() != 1 {
		t.Error("the panic was not counted")
	}
	logs := r.logs.String()
	if strings.Contains(logs, secretIP) || strings.Contains(logs, secretUser) {
		t.Errorf("the panic value reached the log: %s", logs)
	}
	if !strings.Contains(logs, `"msg":"handler panicked"`) || !strings.Contains(logs, e.RequestID) {
		t.Errorf("no panic line with the request id: %s", logs)
	}
	// The server keeps serving.
	resp, body = do(t, "GET", r.api+"/x", nil, nil)
	decodeError(t, resp, body, 404, "not_found")
}

func TestLogsCarryNoRequestData(t *testing.T) {
	r := start(t, testSettings(), nil)
	header := map[string]string{"X-Subscriber": secretUser, "Cookie": "session=" + secretUser, "User-Agent": secretUser}
	do(t, "POST", r.api+"/api/v1/x/"+secretIP+"?user="+secretUser, strings.NewReader(secretIP2), header)
	do(t, secretUser[:5], r.api+"/"+secretIP2, nil, nil) // an invented method
	logs := r.logs.String()
	for _, v := range []string{secretIP, secretIP2, secretUser, "pppoe"} {
		if strings.Contains(logs, v) {
			t.Errorf("%q reached the log: %s", v, logs)
		}
	}
	var lines []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(logs), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("not a JSON line: %q", l)
		}
		if m["msg"] == "request" {
			lines = append(lines, m)
		}
	}
	if len(lines) != 2 {
		t.Fatalf("%d request lines, want 2", len(lines))
	}
	keys := []string{}
	for k := range lines[0] {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if want := "bytes duration_ms level method msg request_id route status time"; strings.Join(keys, " ") != want {
		t.Errorf("a request line has %v, want exactly %s", keys, want)
	}
	if lines[0]["method"] != "POST" || lines[1]["method"] != "other" || lines[0]["route"] != "unmatched" {
		t.Errorf("request lines %v", lines)
	}
}

var seriesLine = regexp.MustCompile(`^[a-z_]+(\{[a-z_]+="[^"\\\n]*"(,[a-z_]+="[^"\\\n]*")*\})? [0-9]+(\.[0-9]+)?$`)

func scrape(t *testing.T, r *running) map[string]string {
	t.Helper()
	resp, body := do(t, "GET", r.mon+"/metrics", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/metrics %d", resp.StatusCode)
	}
	series := map[string]string{}
	for _, l := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		if strings.HasPrefix(l, "#") {
			continue
		}
		if !seriesLine.MatchString(l) {
			t.Errorf("not the Step 1.10a format: %q", l)
			continue
		}
		i := strings.LastIndexByte(l, ' ')
		series[l[:i]] = l[i+1:]
	}
	return series
}

func TestMetricsAreWellFormedAndBounded(t *testing.T) {
	r := start(t, testSettings(), nil)
	for i := 0; i < 40; i++ {
		do(t, []string{"GET", "POST", "BREW" + fmt.Sprint(i), "DELETE"}[i%4], fmt.Sprintf("%s/p%d/%s", r.api, i, secretIP), nil, nil)
	}
	series := scrape(t, r)
	for name, value := range map[string]string{
		`isp_api_requests_total{route="unmatched",method="GET",status="404"}`:   "10",
		`isp_api_requests_total{route="unmatched",method="other",status="404"}`: "10",
		`isp_api_request_seconds_count`:                                         "40",
		`isp_api_request_seconds_bucket{le="+Inf"}`:                             "40",
		`isp_api_build_info{version="0.1.0",go="go-test",revision="unknown"}`:   "1",
		`isp_api_ready`:              "1",
		`isp_api_connections_limit`:  "8",
		`isp_api_requests_in_flight`: "0",
	} {
		if series[name] != value {
			t.Errorf("%s = %q, want %s", name, series[name], value)
		}
	}
	requestSeries := 0
	for name := range series {
		if strings.HasPrefix(name, "isp_api_requests_total") {
			requestSeries++
		}
		if strings.Contains(name, secretIP) || strings.Contains(name, "BREW") || strings.Contains(name, "/p1") {
			t.Errorf("a request value became a label: %s", name)
		}
	}
	if requestSeries != 4 {
		t.Errorf("%d request series for 40 different paths and 13 methods, want 4", requestSeries)
	}
}

// dependency stands in for the catalog.
type dependency struct {
	name string
	ok   atomic.Bool
}

func (d *dependency) Ready() (bool, string) {
	return d.ok.Load(), d.name + " unavailable: a fixed reason"
}
func (d *dependency) WriteMetrics(w io.Writer) {
	fmt.Fprintf(w, "isp_api_%s_up %d\n", d.name, map[bool]int{true: 1}[d.ok.Load()])
}

// TestReadyWaitsForEveryDependency: /ready and isp_api_ready say not ready, with the first unusable dependency's
// reason, until each one is usable; /metrics carries each dependency's series.
func TestReadyWaitsForEveryDependency(t *testing.T) {
	first, second := &dependency{name: "first"}, &dependency{name: "second"}
	r := start(t, testSettings(), nil, first, second)
	check := func(status int, body, ready string) {
		t.Helper()
		resp, got := do(t, "GET", r.mon+"/ready", nil, nil)
		if resp.StatusCode != status || string(got) != body {
			t.Errorf("/ready: %d %q, want %d %q", resp.StatusCode, got, status, body)
		}
		if series := scrape(t, r); series["isp_api_ready"] != ready {
			t.Errorf("isp_api_ready %s, want %s", series["isp_api_ready"], ready)
		}
	}
	check(503, "first unavailable: a fixed reason\n", "0")
	first.ok.Store(true)
	check(503, "second unavailable: a fixed reason\n", "0")
	second.ok.Store(true)
	check(200, "ready\n", "1")
	if series := scrape(t, r); series["isp_api_first_up"] != "1" || series["isp_api_second_up"] != "1" {
		t.Errorf("the dependencies' series: %v", series)
	}
	first.ok.Store(false)
	check(503, "first unavailable: a fixed reason\n", "0")
}

// reporter has series of its own and no say in readiness.
type reporter struct{}

func (reporter) WriteMetrics(w io.Writer) { fmt.Fprint(w, "isp_api_reporter_series 7\n") }

// TestReportedSeriesDoNotDecideReadiness: series added with Report are on /metrics, and /ready does not wait for
// them.
func TestReportedSeriesDoNotDecideReadiness(t *testing.T) {
	r := startWith(t, testSettings(), nil, func(srv *Server) { srv.Report(reporter{}) })
	if resp, body := do(t, "GET", r.mon+"/ready", nil, nil); resp.StatusCode != 200 || string(body) != "ready\n" {
		t.Errorf("/ready: %d %q", resp.StatusCode, body)
	}
	if series := scrape(t, r); series["isp_api_reporter_series"] != "7" {
		t.Errorf("the reported series: %v", series)
	}
}

func TestMonitoringListener(t *testing.T) {
	r := start(t, testSettings(), nil)
	for path, want := range map[string]string{"/health": "ok\n", "/ready": "ready\n"} {
		resp, body := do(t, "GET", r.mon+path, nil, nil)
		if resp.StatusCode != 200 || string(body) != want {
			t.Errorf("%s: %d %q", path, resp.StatusCode, body)
		}
	}
	if resp, _ := do(t, "HEAD", r.mon+"/ready", nil, nil); resp.StatusCode != 200 {
		t.Errorf("HEAD /ready %d", resp.StatusCode)
	}
	if resp, _ := do(t, "GET", r.mon+"/api/v1/search", nil, nil); resp.StatusCode != 404 {
		t.Errorf("an API path on the monitoring listener: %d", resp.StatusCode)
	}
	if resp, _ := do(t, "POST", r.mon+"/metrics", nil, nil); resp.StatusCode != 405 || resp.Header.Get("Allow") != "GET, HEAD" {
		t.Errorf("POST /metrics: %d %v", resp.StatusCode, resp.Header)
	}
	// The monitoring paths are not served on the API listener.
	resp, body := do(t, "GET", r.api+"/metrics", nil, nil)
	decodeError(t, resp, body, 404, "not_found")
}

func TestMonitoringConnectionsAreCapped(t *testing.T) {
	r := start(t, testSettings(), nil)
	var held []net.Conn
	defer func() {
		for _, c := range held {
			c.Close()
		}
	}()
	addr := strings.TrimPrefix(r.mon, "http://")
	for i := 0; i < monitoringConnections; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	waitFor(t, func() bool {
		return r.srv.Metrics().MonitoringRefused.Load() == 0 && len(held) == monitoringConnections
	})
	extra, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	_ = extra.SetReadDeadline(time.Now().Add(3 * time.Second))
	if n, err := extra.Read(make([]byte, 1)); n != 0 || err == nil {
		t.Errorf("a connection over the cap was served")
	}
	waitFor(t, func() bool { return r.srv.Metrics().MonitoringRefused.Load() == 1 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached in 5 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTheConnectionLimitAnswersBusy(t *testing.T) {
	settings := testSettings()
	settings.MaxConnections = 2
	r := start(t, settings, nil)
	addr := strings.TrimPrefix(r.api, "http://")
	var held []net.Conn
	for i := 0; i < 2; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	waitFor(t, func() bool { return r.srv.Metrics().ConnectionsOpen.Load() == 2 })
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(c, "GET /x HTTP/1.1\r\nHost: x\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	c.Close()
	var e errorBody
	if err := json.Unmarshal(body, &e); err != nil || resp.StatusCode != 503 || e.Error.Code != "busy" ||
		resp.Header.Get("Retry-After") != "1" || !generatedID.MatchString(e.RequestID) {
		t.Errorf("over the limit: %d %v %s", resp.StatusCode, resp.Header, body)
	}
	if got := r.srv.Metrics().ConnectionsRefused.Load(); got != 1 {
		t.Errorf("refused %d", got)
	}
	if series := scrape(t, r); series["isp_api_connections_refused_total"] != "1" {
		t.Errorf("the refusal is not in /metrics")
	}
	held[0].Close()
	waitFor(t, func() bool { return r.srv.Metrics().ConnectionsOpen.Load() == 1 })
	resp2, body2 := do(t, "GET", r.api+"/x", nil, nil)
	decodeError(t, resp2, body2, 404, "not_found")
	held[1].Close()
}

func TestShutdownLetsInFlightRequestsFinish(t *testing.T) {
	release := make(chan struct{})
	slow := func(w http.ResponseWriter, _ *http.Request) {
		<-release
		w.WriteHeader(204)
	}
	r := start(t, testSettings(), []Route{{"GET", "/slow", slow}})
	result := make(chan int, 1)
	go func() {
		resp, err := client().Get(r.api + "/slow")
		if err != nil {
			result <- -1
			return
		}
		resp.Body.Close()
		result <- resp.StatusCode
	}()
	waitFor(t, func() bool { return r.srv.Metrics().InFlight.Load() == 1 })
	r.stop()
	// /ready turns 503 at once, while the monitoring listener stays up for the drain.
	waitFor(t, func() bool {
		resp, err := client().Get(r.mon + "/ready")
		if err != nil {
			return false
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode == 503 && string(body) == "shutting down\n"
	})
	// No new API connection is accepted.
	if _, err := client().Get(r.api + "/x"); err == nil {
		t.Error("a new request was served during the shutdown")
	}
	close(release)
	if status := <-result; status != 204 {
		t.Errorf("the in-flight request ended with %d", status)
	}
	select {
	case err := <-r.done:
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
		r.done <- nil
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
	if logs := r.logs.String(); !strings.Contains(logs, `"msg":"isp-api stopped"`) {
		t.Errorf("no stop line: %s", logs)
	}
}

func TestShutdownClosesWhatIsStillRunningAtTheLimit(t *testing.T) {
	settings := testSettings()
	settings.ShutdownTimeout = 300 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	hang := func(http.ResponseWriter, *http.Request) { <-release }
	r := start(t, settings, []Route{{"GET", "/hang", hang}})
	failed := make(chan error, 1)
	go func() {
		resp, err := client().Get(r.api + "/hang")
		if err == nil {
			resp.Body.Close()
		}
		failed <- err
	}()
	waitFor(t, func() bool { return r.srv.Metrics().InFlight.Load() == 1 })
	began := time.Now()
	r.stop()
	select {
	case err := <-r.done:
		if !errors.Is(err, ErrShutdownForced) {
			t.Errorf("Serve: %v, want ErrShutdownForced", err)
		}
		r.done <- nil
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("the shutdown took %v with a 300 ms limit", took)
	}
	if err := <-failed; err == nil {
		t.Error("the hanging request was answered")
	}
}

// TestOpenAPIMatchesTheServer: every served route and monitoring path is described, nothing else is, and every
// error code is listed.
func TestOpenAPIMatchesTheServer(t *testing.T) {
	data, err := os.ReadFile("../../openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		OpenAPI    string                    `yaml:"openapi"`
		Paths      map[string]map[string]any `yaml:"paths"`
		Components struct {
			Schemas struct {
				Error struct {
					Properties struct {
						Error struct {
							Properties struct {
								Code struct {
									Enum []string `yaml:"enum"`
								} `yaml:"code"`
							} `yaml:"properties"`
						} `yaml:"error"`
					} `yaml:"properties"`
				} `yaml:"Error"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Errorf("openapi %q", doc.OpenAPI)
	}
	verbs := map[string]bool{"get": true, "head": true, "post": true, "put": true, "patch": true, "delete": true, "options": true}
	described := map[string]bool{}
	for path, item := range doc.Paths {
		listener, _ := item["x-isp-listener"].(string)
		if listener == "" {
			listener = "api"
		}
		for verb := range item {
			if verbs[verb] {
				described[listener+" "+strings.ToUpper(verb)+" "+path] = true
			}
		}
	}
	served := map[string]bool{}
	for _, r := range APIRoutes() {
		served["api "+r.Method+" "+r.Path] = true
	}
	for _, p := range MonitoringPaths {
		served["monitoring GET "+p] = true
	}
	for k := range served {
		if !described[k] {
			t.Errorf("served but not in openapi.yaml: %s", k)
		}
	}
	for k := range described {
		if !served[k] {
			t.Errorf("in openapi.yaml but not served: %s", k)
		}
	}
	listed := map[string]bool{}
	for _, c := range doc.Components.Schemas.Error.Properties.Error.Properties.Code.Enum {
		listed[c] = true
	}
	for code := range Codes {
		if !listed[code] {
			t.Errorf("error code %s is not in openapi.yaml", code)
		}
	}
	if len(listed) != len(Codes) {
		t.Errorf("openapi.yaml lists %d error codes, the server has %d", len(listed), len(Codes))
	}
}
