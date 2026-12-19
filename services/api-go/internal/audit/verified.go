package audit

import "encoding/hex"

// The outcomes of an audit_verified row.
const (
	Intact = "intact"
	Broken = "broken"
)

// checked is an audit_verified row's criteria: what a check found, and no row's content. A null head is an empty
// chain, and a null first break an intact one. Heads is there only when heads were given.
type checked struct {
	HeadSeq          *int64        `json:"head_seq"`
	HeadHash         *string       `json:"head_hash"`
	Breaks           int64         `json:"breaks"`
	FirstBreakSeq    *int64        `json:"first_break_seq"`
	FirstBreakReason *string       `json:"first_break_reason"`
	Heads            *headsChecked `json:"heads,omitempty"`
}

// headsChecked is what a check found of the heads given; a null first one is all of them held.
type headsChecked struct {
	Given             int64   `json:"given"`
	Newest            int64   `json:"newest"`
	NotHeld           int64   `json:"not_held"`
	FirstNotHeldSeq   *int64  `json:"first_not_held_seq"`
	FirstNotHeldHash  *string `json:"first_not_held_hash"`
	FirstNotHeldState *string `json:"first_not_held"`
}

// Verified is the audit_verified row that records a check: its outcome, the rows checked as its result count, and
// as its criteria the head, the first break and what it found of any heads given. The caller adds who asked, when
// someone did (the auditor's check, part 2.5c); a row from isp-api audit verify has no account.
func Verified(r Report) Event {
	c := checked{Breaks: r.Breaks}
	if r.Rows > 0 {
		seq, hash := r.HeadSeq, hex.EncodeToString(r.HeadHash)
		c.HeadSeq, c.HeadHash = &seq, &hash
	}
	if r.First != nil {
		seq, reason := r.First.Seq, r.First.Reason
		c.FirstBreakSeq, c.FirstBreakReason = &seq, &reason
	}
	if h := r.Heads; h != nil {
		c.Heads = &headsChecked{Given: h.Given, Newest: h.Newest, NotHeld: h.NotHeld}
		if h.First != nil {
			seq, hash, state := h.First.Seq, hex.EncodeToString(h.First.Hash), h.First.State
			c.Heads.FirstNotHeldSeq, c.Heads.FirstNotHeldHash, c.Heads.FirstNotHeldState = &seq, &hash, &state
		}
	}
	rows, outcome := r.Rows, Intact
	if !r.Intact() {
		outcome = Broken
	}
	return Event{Action: AuditVerified, Outcome: outcome, ResultCount: &rows, Criteria: c}
}
