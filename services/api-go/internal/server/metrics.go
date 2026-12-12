package server

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The metrics follow the Step 1.10a text format (docs/runbooks/metrics.md): one `name{labels} value` line per
// series, `#` lines are comments. Every label value comes from a fixed list, so the number of series is bounded
// whatever a client sends.

// methods are the request methods counted by name; any other is counted as "other".
var methods = []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}

// statuses are the answer statuses counted by number; any other is counted as "other".
var statuses = []int{200, 201, 204, 400, 401, 403, 404, 405, 408, 409, 413, 415, 422, 429, 431, 500, 503}

// latencyBuckets are the upper bounds of the request-time histogram, in seconds.
var latencyBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

func methodLabel(m string) string {
	for _, known := range methods {
		if m == known {
			return m
		}
	}
	return "other"
}

func statusLabel(s int) string {
	for _, known := range statuses {
		if s == known {
			return strconv.Itoa(s)
		}
	}
	return "other"
}

type requestKey struct{ route, method, status string }

// Metrics are isp-api's counters and gauges.
type Metrics struct {
	mu       sync.Mutex
	requests map[requestKey]uint64
	buckets  []uint64 // cumulative counts are computed when rendered
	sum      float64
	count    uint64

	InFlight           atomic.Int64
	ConnectionsOpen    atomic.Int64
	ConnectionsLimit   atomic.Int64
	ConnectionsRefused atomic.Uint64
	BodiesTooLarge     atomic.Uint64
	RequestIDsReplaced atomic.Uint64
	Panics             atomic.Uint64
	MonitoringRefused  atomic.Uint64
}

func newMetrics() *Metrics {
	return &Metrics{requests: map[requestKey]uint64{}, buckets: make([]uint64, len(latencyBuckets)+1)}
}

// observe counts one answered request. route must come from the route table or be "unmatched".
func (m *Metrics) observe(route, method string, status int, took time.Duration) {
	key := requestKey{route: route, method: methodLabel(method), status: statusLabel(status)}
	seconds := took.Seconds()
	i := sort.SearchFloat64s(latencyBuckets, seconds) // the first bound >= seconds, or len for +Inf
	m.mu.Lock()
	m.requests[key]++
	m.buckets[i]++
	m.sum += seconds
	m.count++
	m.mu.Unlock()
}

// render writes every series. ready and the build labels are passed in by the server.
func (m *Metrics) render(ready bool, build BuildInfo) string {
	var b strings.Builder
	line := func(format string, args ...any) {
		fmt.Fprintf(&b, format, args...)
		b.WriteByte('\n')
	}
	line("# isp-api metrics (ADR 0002, docs/runbooks/metrics.md)")
	line(`isp_api_build_info{version="%s",go="%s",revision="%s"} 1`, build.Version, build.Go, build.Revision)
	r := 0
	if ready {
		r = 1
	}
	line("isp_api_ready %d", r)

	m.mu.Lock()
	keys := make([]requestKey, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, c := keys[i], keys[j]
		if a.route != c.route {
			return a.route < c.route
		}
		if a.method != c.method {
			return a.method < c.method
		}
		return a.status < c.status
	})
	for _, k := range keys {
		line(`isp_api_requests_total{route="%s",method="%s",status="%s"} %d`, k.route, k.method, k.status, m.requests[k])
	}
	var cumulative uint64
	for i, bound := range latencyBuckets {
		cumulative += m.buckets[i]
		line(`isp_api_request_seconds_bucket{le="%s"} %d`, strconv.FormatFloat(bound, 'f', -1, 64), cumulative)
	}
	cumulative += m.buckets[len(latencyBuckets)]
	line(`isp_api_request_seconds_bucket{le="+Inf"} %d`, cumulative)
	line("isp_api_request_seconds_sum %s", strconv.FormatFloat(m.sum, 'f', 6, 64))
	line("isp_api_request_seconds_count %d", m.count)
	m.mu.Unlock()

	line("isp_api_requests_in_flight %d", m.InFlight.Load())
	line("isp_api_connections_open %d", m.ConnectionsOpen.Load())
	line("isp_api_connections_limit %d", m.ConnectionsLimit.Load())
	line("isp_api_connections_refused_total %d", m.ConnectionsRefused.Load())
	line("isp_api_request_bodies_too_large_total %d", m.BodiesTooLarge.Load())
	line("isp_api_request_ids_replaced_total %d", m.RequestIDsReplaced.Load())
	line("isp_api_panics_total %d", m.Panics.Load())
	line("isp_api_monitoring_connections_refused_total %d", m.MonitoringRefused.Load())
	return b.String()
}
