package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/catalog"
)

// The audit chain's head goes to the system log at the start and then every headEvery (ADR 0031, decision 12;
// part 2.5b4a): a copy kept outside the database, which shows the newest rows cut off, or the chain rewritten, as
// the chain itself cannot (docs/runbooks/audit.md). A head that could not be written is tried again after
// headRetry.
const (
	headEvery = time.Hour
	headRetry = time.Minute
)

// heads writes the audit chain's head to the system log, facility auth, as bootstrap-admin and audit verify do, so
// that api.log_level cannot turn it off. Reading the head needs audit_reader, which /ready checks. It also keeps the
// heads it has written, which an auditor's check (internal/auditlog) looks for in the chain: one an hour.
type heads struct {
	db      audit.Reader
	logger  *slog.Logger
	written atomic.Uint64
	failed  atomic.Uint64
	mu      sync.Mutex
	kept    []audit.Head
}

// all are the heads written so far.
func (h *heads) all() []audit.Head {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.kept)
}

// run writes the head at once, then every `every` until ctx ends; after a failure it tries again after retry.
func (h *heads) run(ctx context.Context, every, retry time.Duration) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		next := every
		if !h.write(ctx) {
			next = retry
		}
		timer.Reset(next)
	}
}

// write reads the head and writes its line, "audit head: seq <n> hash <hex>", or "audit head: none" for an empty
// chain. A failure is logged and counted.
func (h *heads) write(ctx context.Context) bool {
	head, err := audit.ReadHead(ctx, h.db)
	if err != nil {
		if ctx.Err() == nil {
			h.failed.Add(1)
			h.logger.Warn("audit head not written: the audit could not be read", "reason",
				catalog.Classify(err).Label())
		}
		return false
	}
	line := "audit head: none"
	if !head.Empty() {
		line = fmt.Sprintf("audit head: seq %d hash %s", head.Seq, hex.EncodeToString(head.Hash))
	}
	sysLog, err := openJournal()
	if err == nil {
		err = sysLog.Notice(line)
		_ = sysLog.Close()
	}
	if err != nil {
		h.failed.Add(1)
		h.logger.Warn("audit head not written: the system log did not take it")
		return false
	}
	if !head.Empty() {
		h.mu.Lock()
		h.kept = append(h.kept, head)
		h.mu.Unlock()
	}
	h.written.Add(1)
	return true
}

// WriteMetrics writes the heads' series.
func (h *heads) WriteMetrics(w io.Writer) {
	fmt.Fprintf(w, "isp_api_audit_heads_total{result=\"written\"} %d\n", h.written.Load())
	fmt.Fprintf(w, "isp_api_audit_heads_total{result=\"failed\"} %d\n", h.failed.Load())
}
