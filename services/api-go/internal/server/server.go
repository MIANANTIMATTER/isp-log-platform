// Package server is isp-api's HTTP skeleton (part 2.4a1, ADR 0002, ADR 0031): the API listener for nginx and the
// loopback monitoring listener for isp-monitor.
//
// Every API request gets a request id, is bounded in size and time, is logged without subscriber data, and every
// error has one format. Logs never carry the path, the query, headers or the body: only the request id, the method
// (from a fixed list), the matched route from the route table, the status, the size and the time taken.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"isp-log-platform/services/api-go/internal/config"
)

// Route is one entry of the API's route table. Only exact paths are matched; the table, the metrics labels and the
// OpenAPI description all use Path as the route's name. The production table is assembled in main from the
// packages that own the endpoints (internal/auth from part 2.4b3b1), and the OpenAPI description must match it.
//
// Permission is who may use the route (ADR 0031 decision 10, part 2.4c2), as internal/auth's Public, AnySession and
// Allow declare it: New refuses a route without one, and the authorization matrix (cmd/isp-api) checks that every
// route keeps to it.
type Route struct {
	Method     string
	Path       string
	Permission string
	Handler    http.HandlerFunc
}

// MonitoringPaths are the monitoring listener's paths, answered to GET and HEAD.
var MonitoringPaths = []string{"/health", "/metrics", "/ready"}

// BuildInfo names the running build in /metrics and the start log line.
type BuildInfo struct {
	Version  string
	Go       string
	Revision string
}

// Monitoring listener bounds, as for isp-search's (docs/runbooks/metrics.md).
const (
	monitoringHeaderBytes  = 8 << 10
	monitoringReadTimeout  = 2 * time.Second
	monitoringWriteTimeout = 5 * time.Second
	monitoringConnections  = 8
)

// MetricsWriter is something with series of its own on /metrics, such as the password hasher (part 2.4b1).
type MetricsWriter interface {
	// WriteMetrics writes its series; every label value comes from a fixed list.
	WriteMetrics(w io.Writer)
}

// Dependency is something isp-api needs in order to answer, such as the catalog (part 2.4a2b). /ready is 503
// while one is not usable.
type Dependency interface {
	MetricsWriter
	// Ready reports whether it is usable now and, if not, why: words from a fixed list that hold no secret.
	Ready() (bool, string)
}

// Server is isp-api's two listeners.
type Server struct {
	settings config.Settings
	logger   *slog.Logger
	build    BuildInfo
	metrics  *Metrics
	routes   map[string]map[string]http.HandlerFunc
	deps     []Dependency
	reports  []MetricsWriter
	started  atomic.Bool
	draining atomic.Bool

	api, monitoring      *http.Server
	apiLn, monitoringLn  net.Listener
	apiAddr, monitorAddr net.Addr
	serveErrors          chan error
}

// New builds a server with the given route table.
func New(settings config.Settings, logger *slog.Logger, build BuildInfo, routes []Route) (*Server, error) {
	s := &Server{
		settings: settings, logger: logger, build: build, metrics: newMetrics(),
		routes: map[string]map[string]http.HandlerFunc{}, serveErrors: make(chan error, 2),
	}
	for _, r := range routes {
		if !strings.HasPrefix(r.Path, "/") || r.Handler == nil || methodLabel(r.Method) == "other" {
			return nil, fmt.Errorf("route %q %q is not valid", r.Method, r.Path)
		}
		if r.Permission == "" {
			return nil, fmt.Errorf("route %s %s declares no permission", r.Method, r.Path)
		}
		if s.routes[r.Path] == nil {
			s.routes[r.Path] = map[string]http.HandlerFunc{}
		}
		if _, dup := s.routes[r.Path][r.Method]; dup {
			return nil, fmt.Errorf("route %s %s is listed twice", r.Method, r.Path)
		}
		s.routes[r.Path][r.Method] = r.Handler
	}
	s.api = &http.Server{
		Handler:                      http.HandlerFunc(s.serveAPI),
		ReadHeaderTimeout:            settings.ReadHeaderTimeout,
		ReadTimeout:                  settings.ReadTimeout,
		WriteTimeout:                 settings.WriteTimeout,
		IdleTimeout:                  settings.IdleTimeout,
		MaxHeaderBytes:               settings.MaxHeaderBytes,
		DisableGeneralOptionsHandler: true,
		ErrorLog:                     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	s.monitoring = &http.Server{
		Handler:                      http.HandlerFunc(s.serveMonitoring),
		ReadHeaderTimeout:            monitoringReadTimeout,
		ReadTimeout:                  monitoringReadTimeout,
		WriteTimeout:                 monitoringWriteTimeout,
		IdleTimeout:                  monitoringReadTimeout,
		MaxHeaderBytes:               monitoringHeaderBytes,
		DisableGeneralOptionsHandler: true,
		ErrorLog:                     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	return s, nil
}

// Metrics gives the server's metrics, for tests.
func (s *Server) Metrics() *Metrics { return s.metrics }

// Require adds a dependency that /ready waits for. Call it before Start.
func (s *Server) Require(d Dependency) { s.deps = append(s.deps, d) }

// Report adds series to /metrics from something /ready does not wait for. Call it before Start.
func (s *Server) Report(m MetricsWriter) { s.reports = append(s.reports, m) }

// readiness is /ready's answer: ready once started and while every dependency is usable; otherwise the reason, the
// first dependency's when several are not usable.
func (s *Server) readiness() (bool, string) {
	switch {
	case s.draining.Load():
		return false, "shutting down"
	case !s.started.Load():
		return false, "starting"
	}
	for _, d := range s.deps {
		if ok, why := d.Ready(); !ok {
			return false, why
		}
	}
	return true, "ready"
}

// Start binds both listeners and starts serving; the server is ready once it returns nil and its dependencies are.
func (s *Server) Start() error {
	apiLn, err := net.Listen("tcp", s.settings.Listen.String())
	if err != nil {
		return fmt.Errorf("cannot listen on api.listen: %w", err)
	}
	monitoringLn, err := net.Listen("tcp", s.settings.MetricsListen.String())
	if err != nil {
		_ = apiLn.Close()
		return fmt.Errorf("cannot listen on api.metrics_listen: %w", err)
	}
	s.apiLn = newLimitListener(apiLn, s.settings.MaxConnections, s.metrics, s.logger)
	s.monitoringLn = &capListener{Listener: monitoringLn, slots: make(chan struct{}, monitoringConnections),
		refused: &s.metrics.MonitoringRefused}
	s.apiAddr, s.monitorAddr = apiLn.Addr(), monitoringLn.Addr()
	go func() { s.serveErrors <- s.api.Serve(s.apiLn) }()
	go func() { s.serveErrors <- s.monitoring.Serve(s.monitoringLn) }()
	s.started.Store(true)
	s.logger.Info("isp-api started", "listen", s.apiAddr.String(), "metrics_listen", s.monitorAddr.String(),
		"version", s.build.Version, "go", s.build.Go, "revision", s.build.Revision)
	return nil
}

// Addrs are the bound addresses of the API and monitoring listeners, after Start.
func (s *Server) Addrs() (api, monitoring net.Addr) { return s.apiAddr, s.monitorAddr }

// ErrShutdownForced means requests were still running at api.shutdown_seconds and their connections were closed.
var ErrShutdownForced = errors.New("requests were still running at api.shutdown_seconds; their connections were closed")

// Serve runs until ctx ends (SIGTERM or SIGINT in main) or a listener fails, then shuts down gracefully: /ready
// turns 503 at once, no new connection is accepted, and in-flight requests get api.shutdown_seconds to finish.
func (s *Server) Serve(ctx context.Context) error {
	var failure error
	select {
	case <-ctx.Done():
	case err := <-s.serveErrors:
		failure = fmt.Errorf("a listener stopped: %w", err)
	}
	s.draining.Store(true)
	s.logger.Info("isp-api stopping", "in_flight", s.metrics.InFlight.Load(),
		"shutdown_seconds", int(s.settings.ShutdownTimeout/time.Second))
	deadline, cancel := context.WithTimeout(context.Background(), s.settings.ShutdownTimeout)
	defer cancel()
	if err := s.api.Shutdown(deadline); err != nil {
		_ = s.api.Close()
		s.logger.Warn("isp-api shutdown limit reached; open connections closed",
			"in_flight", s.metrics.InFlight.Load())
		if failure == nil {
			failure = ErrShutdownForced
		}
	}
	_ = s.monitoring.Close()
	if failure == nil {
		s.logger.Info("isp-api stopped")
	}
	return failure
}

// requestState is filled in while a request is handled, for its log line and metrics.
type requestState struct {
	id    string
	route string
	srv   *Server
}

type stateKey struct{}

// RequestID gives the request id of a request handled by the API listener.
func RequestID(r *http.Request) string {
	if st, ok := r.Context().Value(stateKey{}).(*requestState); ok {
		return st.id
	}
	return ""
}

// recorder notes the status and size of an answer.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
	wrote  bool
}

func (w *recorder) WriteHeader(status int) {
	if !w.wrote {
		w.status, w.wrote = status, true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *recorder) Write(p []byte) (int, error) {
	if !w.wrote {
		w.status, w.wrote = http.StatusOK, true
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the connection (flush, deadlines) for later streaming answers.
func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *Server) serveAPI(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	st := &requestState{id: r.Header.Get("X-Request-Id"), route: "unmatched", srv: s}
	if !validRequestID(st.id) {
		if st.id != "" {
			s.metrics.RequestIDsReplaced.Add(1)
		}
		st.id = newRequestID()
	}
	r = r.WithContext(context.WithValue(r.Context(), stateKey{}, st))
	rec := &recorder{ResponseWriter: w}
	h := rec.Header()
	h.Set("X-Request-Id", st.id)
	// API answers may carry subscriber data: never cached, never sniffed (ADR 0031; pages add their own in 2.8).
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	s.metrics.InFlight.Add(1)
	defer func() {
		s.metrics.InFlight.Add(-1)
		if p := recover(); p != nil {
			if p == http.ErrAbortHandler {
				panic(p)
			}
			s.metrics.Panics.Add(1)
			// The panic value can hold request data, so only where it happened is logged.
			s.logger.Error("handler panicked", "request_id", st.id, "route", st.route, "at", callers())
			if !rec.wrote {
				writeError(rec, st.id, "internal", "internal error; the request id identifies it in the log")
			}
		}
		status := rec.status
		if !rec.wrote {
			status = http.StatusOK // what Go's server sends for a handler that wrote nothing
		}
		took := time.Since(started)
		s.metrics.observe(st.route, r.Method, status, took)
		s.logger.Info("request", "request_id", st.id, "method", methodLabel(r.Method), "route", st.route,
			"status", status, "bytes", rec.bytes, "duration_ms", float64(took.Microseconds())/1000)
	}()
	s.route(rec, r, st)
}

func (s *Server) route(w http.ResponseWriter, r *http.Request, st *requestState) {
	if r.ContentLength > s.settings.MaxRequestBytes {
		s.metrics.BodiesTooLarge.Add(1)
		w.Header().Set("Connection", "close")
		writeError(w, st.id, "request_too_large",
			"the request body is larger than api.max_request_bytes ("+strconv.FormatInt(s.settings.MaxRequestBytes, 10)+")")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.settings.MaxRequestBytes)
	byMethod, ok := s.routes[r.URL.Path]
	if !ok {
		writeError(w, st.id, "not_found", "no such endpoint")
		return
	}
	st.route = r.URL.Path
	handler, ok := byMethod[r.Method]
	if !ok {
		allowed := make([]string, 0, len(byMethod))
		for _, m := range methods {
			if _, has := byMethod[m]; has {
				allowed = append(allowed, m)
			}
		}
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		writeError(w, st.id, "method_not_allowed", "this endpoint does not answer that method")
		return
	}
	handler(w, r)
}

// ReadBody reads the body of a request handled by the API listener, within api.max_request_bytes. A larger body is
// answered 413, one that cannot be read (the client went away) 400; ok is false after either.
func ReadBody(w http.ResponseWriter, r *http.Request) (body []byte, ok bool) {
	body, err := io.ReadAll(r.Body)
	if err == nil {
		return body, true
	}
	var tooLarge *http.MaxBytesError
	st, _ := r.Context().Value(stateKey{}).(*requestState)
	if errors.As(err, &tooLarge) && st != nil {
		st.srv.metrics.BodiesTooLarge.Add(1)
		w.Header().Set("Connection", "close")
		writeError(w, st.id, "request_too_large",
			"the request body is larger than api.max_request_bytes ("+strconv.FormatInt(st.srv.settings.MaxRequestBytes, 10)+")")
		return nil, false
	}
	writeError(w, RequestID(r), "invalid_request", "the request body could not be read")
	return nil, false
}

// callers names the functions and lines of a panic, without argument values.
func callers() string {
	pcs := make([]uintptr, 16)
	n := runtime.Callers(4, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	var parts []string
	for {
		f, more := frames.Next()
		if !strings.HasPrefix(f.Function, "runtime.") {
			parts = append(parts, f.Function+":"+strconv.Itoa(f.Line))
		}
		if !more || len(parts) == 8 {
			break
		}
	}
	return strings.Join(parts, " < ")
}

func (s *Server) serveMonitoring(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		h.Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = w.Write([]byte("only GET and HEAD are supported\n"))
		return
	}
	switch r.URL.Path {
	case "/metrics":
		ready, _ := s.readiness()
		var b strings.Builder
		b.WriteString(s.metrics.render(ready, s.build))
		for _, d := range s.deps {
			d.WriteMetrics(&b)
		}
		for _, m := range s.reports {
			m.WriteMetrics(&b)
		}
		_, _ = w.Write([]byte(b.String()))
	case "/health":
		_, _ = w.Write([]byte("ok\n"))
	case "/ready":
		ready, why := s.readiness()
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_, _ = w.Write([]byte(why + "\n"))
	default:
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("not found: use /metrics, /health or /ready\n"))
	}
}
