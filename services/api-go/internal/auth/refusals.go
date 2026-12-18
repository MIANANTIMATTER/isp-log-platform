package auth

// Cheap refusals (part 2.5b2; ADR 0031 decisions 5, 9 and 12): a throttled login or password change, and a CSRF
// failure. Each costs its sender nothing, not even a hash, while every audit row takes the chain's lock, so a row per
// refusal would let anyone slow every audited action down. They are gathered in memory instead, by kind and network,
// and written once a minute: one row per group, with how many refusals it holds and when the first and the last came.
// At most maxGroups networks' groups are kept; refusals beyond them are folded into a group per action and outcome,
// without an address, a name or a route. A group stays until its row is written: a write that fails is tried again
// the next minute, and isp-api writes what it holds when it stops. Every refusal is in a row, or counted as lost when
// isp-api stopped without the database.

import (
	"cmp"
	"context"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/catalog"
)

const (
	// RefusalsEvery is how often isp-api writes the gathered refusals.
	RefusalsEvery = time.Minute
	// maxGroups bounds the networks' groups kept, and so the rows written each minute and the memory held.
	maxGroups = 60
	// throttled is the outcome of a throttled login's or password change's row.
	throttled = "throttled"
)

// refusalKey is what a group's refusals share.
type refusalKey struct {
	action           audit.Action
	outcome          string
	userID, username string
	// route is the method and path refused, for a CSRF failure: one of the route table's, so a short list.
	route string
	// network is the client's address, or its /64 for IPv6, as the throttle counts it; the zero Prefix when folded.
	network netip.Prefix
}

// group is a key's refusals since its last row.
type group struct {
	n           int64
	first, last time.Time
	requestID   string     // the first refusal's
	client      netip.Addr // the first refusal's; none when folded
	// order is when the group was made, among groups whose first refusals came at the same time.
	order uint64
}

// refusals gathers cheap refusals until their rows are written.
type refusals struct {
	mu     sync.Mutex
	groups map[refusalKey]*group
	// networks counts the groups with a network, which maxGroups bounds.
	networks int
	pending  int64
	made     uint64
	now      func() time.Time
	// For /metrics.
	written, failed, folded, lost atomic.Uint64
}

func newRefusals(now func() time.Time) *refusals {
	return &refusals{groups: map[refusalKey]*group{}, now: now}
}

// add gathers one refusal.
func (g *refusals) add(k refusalKey, requestID string, client netip.Addr) {
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pending++
	g.made++
	g.join(k, &group{n: 1, first: now, last: now, requestID: requestID, client: client, order: g.made})
}

// join adds a group's refusals to its key's, or to its action's and outcome's without a network when maxGroups
// networks are kept already. The caller holds mu.
func (g *refusals) join(k refusalKey, in *group) {
	kept := g.groups[k]
	if kept == nil && k.network.IsValid() && g.networks >= maxGroups {
		g.folded.Add(uint64(in.n))
		k = refusalKey{action: k.action, outcome: k.outcome}
		in = &group{n: in.n, first: in.first, last: in.last, requestID: in.requestID, order: in.order}
		kept = g.groups[k]
	}
	if kept == nil {
		g.groups[k] = in
		if k.network.IsValid() {
			g.networks++
		}
		return
	}
	kept.n += in.n
	if in.first.Before(kept.first) {
		kept.first, kept.requestID, kept.client, kept.order = in.first, in.requestID, in.client, in.order
	}
	if in.last.After(kept.last) {
		kept.last = in.last
	}
}

// write writes a row for every group, oldest first, each in a transaction of its own, and keeps for the next time
// the groups whose rows it could not write. It answers the first failure.
func (g *refusals) write(ctx context.Context, db audit.Querier) error {
	g.mu.Lock()
	taken := g.groups
	g.groups, g.networks = make(map[refusalKey]*group, len(taken)), 0
	g.mu.Unlock()
	keys := make([]refusalKey, 0, len(taken))
	for k := range taken {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b refusalKey) int {
		if c := taken[a].first.Compare(taken[b].first); c != 0 {
			return c
		}
		return cmp.Compare(taken[a].order, taken[b].order)
	})
	var failure error
	var kept []refusalKey
	for _, k := range keys {
		if failure == nil {
			_, err := audit.Append(ctx, db, taken[k].row(k))
			if err == nil {
				g.written.Add(1)
				g.mu.Lock()
				g.pending -= taken[k].n
				g.mu.Unlock()
				continue
			}
			failure = err
			g.failed.Add(1)
		}
		// The database did not take a row: the rest wait for the next time too.
		kept = append(kept, k)
	}
	if len(kept) > 0 {
		g.mu.Lock()
		for _, k := range kept {
			g.join(k, taken[k])
		}
		g.mu.Unlock()
	}
	return failure
}

// drop forgets every group, and answers how many refusals they held.
func (g *refusals) drop() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := g.pending
	g.groups, g.networks, g.pending = map[refusalKey]*group{}, 0, 0
	return n
}

// row is the audit row of a key's group: the first refusal's request and client, and in criteria the count, the
// first's and the last's time, the network, the route, and whether the group was folded.
func (gr *group) row(k refusalKey) audit.Event {
	c := map[string]any{"count": gr.n, "first_at": gr.first.UTC().Format(time.RFC3339),
		"last_at": gr.last.UTC().Format(time.RFC3339)}
	if k.network.IsValid() {
		c["network"] = k.network.String()
	} else {
		c["folded"] = true
	}
	if k.route != "" {
		c["route"] = k.route
	}
	return audit.Event{Action: k.action, Outcome: k.outcome, UserID: k.userID, Username: k.username,
		RequestID: gr.requestID, ClientAddr: gr.client, Criteria: c}
}

// writeMetrics writes the refusals' series.
func (g *refusals) writeMetrics(w io.Writer) {
	g.mu.Lock()
	pending := g.pending
	g.mu.Unlock()
	_, _ = io.WriteString(w, "isp_api_refusals_pending "+strconv.FormatInt(pending, 10)+"\n"+
		`isp_api_refusal_rows_total{result="written"} `+strconv.FormatUint(g.written.Load(), 10)+"\n"+
		`isp_api_refusal_rows_total{result="failed"} `+strconv.FormatUint(g.failed.Load(), 10)+"\n"+
		"isp_api_refusals_folded_total "+strconv.FormatUint(g.folded.Load(), 10)+"\n"+
		"isp_api_refusals_lost_total "+strconv.FormatUint(g.lost.Load(), 10)+"\n")
}

// RecordRefusals writes the gathered refusals every RefusalsEvery until ctx ends. A failure is logged by its class,
// and its groups are written the next time.
func (h *Handler) RecordRefusals(ctx context.Context) {
	tick := time.NewTicker(RefusalsEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		h.writeRefusals(ctx)
	}
}

// writeRefusals writes the gathered refusals once, logging a failure.
func (h *Handler) writeRefusals(ctx context.Context) {
	if err := h.refused.write(ctx, h.db); err != nil && ctx.Err() == nil {
		h.logger.Warn("audit: refusals not recorded yet, tried again in a minute", "reason",
			catalog.Classify(err).Label())
	}
}

// StopRefusals writes what is gathered, within ctx, once the server takes no more requests. What it cannot write is
// counted as lost and logged with its number.
func (h *Handler) StopRefusals(ctx context.Context) {
	err := h.refused.write(ctx, h.db)
	if err == nil {
		return
	}
	n := h.refused.drop()
	h.refused.lost.Add(uint64(n))
	h.logger.Error("audit: refusals lost at stop", "refusals", n, "reason", catalog.Classify(err).Label())
}
