package auditlog

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/server"
)

// VerifyPath checks the audit's chain (part 2.5c2), as isp-api audit verify does on the server.
const VerifyPath = "/api/v1/audit/verify"

// The bounds of a check: reading the chain, about 5 s for a million rows, and then recording it. Together they are
// shorter than api.write_timeout_seconds (60), after which no answer can be sent.
const (
	checkTimeout  = 45 * time.Second
	recordTimeout = 10 * time.Second
)

// SystemLog takes a check's line, at facility auth: main's, which isp-api audit verify writes to as well.
type SystemLog interface {
	Notice(line string) error
	Err(line string) error
	Close() error
}

// check is what the chain's check needs beside the Handler's own.
type check struct {
	openLog  func() (SystemLog, error)
	kept     func() []audit.Head
	running  chan struct{}
	limit    time.Duration
	stopping context.Context
	stop     context.CancelFunc
}

func newCheck(openLog func() (SystemLog, error), kept func() []audit.Head) check {
	stopping, stop := context.WithCancel(context.Background())
	return check{openLog: openLog, kept: kept, running: make(chan struct{}, 1), limit: checkTimeout,
		stopping: stopping, stop: stop}
}

// Stop ends a check that is running, which may take longer than api.shutdown_seconds, and refuses others.
func (h *Handler) Stop() { h.stop() }

// rowAt is a row by its seq and hash.
type rowAt struct {
	Seq  int64  `json:"seq"`
	Hash string `json:"hash"`
}

// brokenAt is the first row that breaks the chain: its seq, and why (link or hash).
type brokenAt struct {
	Seq    int64  `json:"seq"`
	Reason string `json:"reason"`
}

// keptHeads is what the chain holds of the heads isp-api has written since it started.
type keptHeads struct {
	Given        int64    `json:"given"`
	Newest       int64    `json:"newest"`
	NotHeld      int64    `json:"not_held"`
	FirstNotHeld *notHeld `json:"first_not_held"`
}

// notHeld is a head the chain does not hold as it was written, and what it has instead: missing (no row) or changed
// (a row with another hash).
type notHeld struct {
	rowAt
	State string `json:"state"`
}

// result is a check's answer. A null head is an empty chain, null kept heads are none written yet, and a null
// recorded_seq is a check whose audit row could not be written.
type result struct {
	Intact      bool       `json:"intact"`
	Rows        int64      `json:"rows"`
	Head        *rowAt     `json:"head"`
	Breaks      int64      `json:"breaks"`
	FirstBreak  *brokenAt  `json:"first_break"`
	KeptHeads   *keptHeads `json:"kept_heads"`
	RecordedSeq *int64     `json:"recorded_seq"`
	InSystemLog bool       `json:"in_system_log"`
}

// verify checks the whole chain, and that it still holds the heads isp-api has written to the system log since it
// started. The check is an audit row with the account and a line in the system log with the chain's head, as the
// command's is. One check runs at a time. A check that was made is answered even when it could not be recorded, as the
// command prints it: the answer says so.
func (h *Handler) verify(w http.ResponseWriter, r *http.Request, c auth.Caller) {
	form, ok := server.ReadForm(w, r)
	if !ok {
		return
	}
	for name := range form {
		if name != auth.CSRFField {
			server.WriteError(w, r, "invalid_request", "the form may have only this field: "+auth.CSRFField)
			return
		}
	}
	select {
	case h.running <- struct{}{}:
		defer func() { <-h.running }()
	default:
		w.Header().Set("Retry-After", "5")
		server.WriteError(w, r, "busy", "the audit is being checked already: try again shortly")
		return
	}
	// As for the command, without the system log nothing is checked.
	sysLog, err := h.openLog()
	if err != nil {
		h.notChecked(w, r, c, "system_log", "the system log cannot be opened, so the audit was not checked")
		return
	}
	defer sysLog.Close()
	ctx, cancel := context.WithTimeout(r.Context(), h.limit)
	defer cancel()
	defer context.AfterFunc(h.stopping, cancel)()
	report, err := audit.VerifyWithin(ctx, h.db, h.limit, h.kept())
	switch {
	case err == nil:
	case r.Context().Err() != nil:
		h.logger.Info("audit check ended: the client went away", "request_id", server.RequestID(r), "user_id",
			c.Session.UserID)
		return
	case h.stopping.Err() != nil:
		h.notChecked(w, r, c, "stopping", "isp-api is stopping, so the audit was not checked: try again shortly")
		return
	default:
		reason := catalog.Classify(err)
		message := "the audit cannot be read now: try again later"
		if reason == catalog.TimedOut {
			message = "the audit could not be checked in time here: isp-api audit verify checks it on the server"
		}
		h.notChecked(w, r, c, reason.Label(), message)
		return
	}

	// The check is made: it is recorded, whatever becomes of the request.
	recording, done := context.WithTimeout(context.WithoutCancel(r.Context()), recordTimeout)
	defer done()
	event := audit.Verified(report)
	event.UserID, event.Username = c.Session.UserID, c.Session.Username
	event.RequestID, event.ClientAddr = server.RequestID(r), c.Client
	answer := answerOf(report)
	recorded := ""
	if seq, err := audit.Append(recording, h.db, event); err != nil {
		reason := catalog.Classify(err).Label()
		h.logger.Error("audit check not recorded", "request_id", server.RequestID(r), "reason", reason)
		recorded = "not recorded: " + reason
	} else {
		answer.RecordedSeq, recorded = &seq, fmt.Sprintf("recorded as seq %d", seq)
	}
	write, log := sysLog.Notice, h.logger.Info
	if !report.Intact() {
		write, log = sysLog.Err, h.logger.Error
	}
	log("audit checked", "request_id", server.RequestID(r), "user_id", c.Session.UserID, "intact", report.Intact(),
		"rows", report.Rows)
	if err := write(report.Line() + "; asked by user " + c.Session.UserID + "; " + recorded); err != nil {
		h.logger.Error("audit check: the system log did not take its line", "request_id", server.RequestID(r))
	} else {
		answer.InSystemLog = true
	}
	server.WriteJSON(w, http.StatusOK, answer)
}

// notChecked answers and logs a check that could not be made.
func (h *Handler) notChecked(w http.ResponseWriter, r *http.Request, c auth.Caller, reason, message string) {
	h.logger.Error("audit check failed", "request_id", server.RequestID(r), "user_id", c.Session.UserID, "reason",
		reason)
	server.WriteError(w, r, "unavailable", message)
}

// answerOf is what a check found, without how it was recorded.
func answerOf(r audit.Report) result {
	a := result{Intact: r.Intact(), Rows: r.Rows, Breaks: r.Breaks}
	if r.Rows > 0 {
		a.Head = &rowAt{r.HeadSeq, hex.EncodeToString(r.HeadHash)}
	}
	if r.First != nil {
		a.FirstBreak = &brokenAt{r.First.Seq, r.First.Reason}
	}
	if r.Heads != nil {
		a.KeptHeads = &keptHeads{Given: r.Heads.Given, Newest: r.Heads.Newest, NotHeld: r.Heads.NotHeld}
		if first := r.Heads.First; first != nil {
			a.KeptHeads.FirstNotHeld = &notHeld{rowAt{first.Seq, hex.EncodeToString(first.Hash)}, first.State}
		}
	}
	return a
}
