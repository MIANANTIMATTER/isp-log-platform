package server

import (
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// limitListener keeps at most max connections open on the API listener (api.max_connections). One more is
// answered 503 "busy" in the uniform error format and closed, and counted; it never waits in a queue.
type limitListener struct {
	net.Listener
	max     int64
	metrics *Metrics
	logger  *slog.Logger
	// refusing bounds the goroutines that answer refused connections; past it a connection is closed at once.
	refusing   chan struct{}
	lastLogged atomic.Int64
}

const (
	maxRefusing    = 64
	refuseDeadline = time.Second
	refuseLogEvery = 10 * time.Second
	refuseDrainMax = 64 << 10
)

func newLimitListener(inner net.Listener, max int, metrics *Metrics, logger *slog.Logger) *limitListener {
	metrics.ConnectionsLimit.Store(int64(max))
	return &limitListener{
		Listener: inner, max: int64(max), metrics: metrics, logger: logger,
		refusing: make(chan struct{}, maxRefusing),
	}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.metrics.ConnectionsOpen.Add(1) <= l.max {
			return &countedConn{Conn: c, open: &l.metrics.ConnectionsOpen}, nil
		}
		l.metrics.ConnectionsOpen.Add(-1)
		l.metrics.ConnectionsRefused.Add(1)
		l.logRefusal()
		select {
		case l.refusing <- struct{}{}:
			go func() {
				defer func() { <-l.refusing }()
				refuse(c)
			}()
		default:
			_ = c.Close()
		}
	}
}

// logRefusal logs at most one line per refuseLogEvery, so a flood of connections cannot flood the journal.
func (l *limitListener) logRefusal() {
	now := time.Now().UnixNano()
	last := l.lastLogged.Load()
	if now-last < int64(refuseLogEvery) || !l.lastLogged.CompareAndSwap(last, now) {
		return
	}
	l.logger.Warn("connection refused: api.max_connections are open",
		"max_connections", l.max, "refused_total", l.metrics.ConnectionsRefused.Load())
}

// refuse answers 503 busy, then reads a little of what the client sent so that closing does not reset the
// connection before the client has read the answer.
func refuse(c net.Conn) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(refuseDeadline))
	body := errorJSON(newRequestID(), "busy", "too many connections are open; try again shortly")
	head := "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n" +
		"Retry-After: 1\r\nConnection: close\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n"
	if _, err := c.Write(append([]byte(head), body...)); err != nil {
		return
	}
	if tcp, ok := c.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(c, refuseDrainMax))
}

// countedConn lowers the open-connection gauge once, when it is closed.
type countedConn struct {
	net.Conn
	open *atomic.Int64
	once sync.Once
}

func (c *countedConn) Close() error {
	c.once.Do(func() { c.open.Add(-1) })
	return c.Conn.Close()
}

// capListener keeps at most cap(slots) connections open on the monitoring listener; one more is closed at once and
// counted. isp-monitor needs one at a time.
type capListener struct {
	net.Listener
	slots   chan struct{}
	refused *atomic.Uint64
}

func (l *capListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &slotConn{Conn: c, slots: l.slots}, nil
		default:
			l.refused.Add(1)
			_ = c.Close()
		}
	}
}

// slotConn frees its slot once, when it is closed.
type slotConn struct {
	net.Conn
	slots chan struct{}
	once  sync.Once
}

func (c *slotConn) Close() error {
	c.once.Do(func() { <-c.slots })
	return c.Conn.Close()
}
