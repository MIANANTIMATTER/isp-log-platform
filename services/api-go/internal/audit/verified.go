package audit

import "encoding/hex"

// The outcomes of an audit_verified row.
const (
	Intact = "intact"
	Broken = "broken"
)

// checked is an audit_verified row's criteria: what a check found, and no row's content. A null head is an empty
// chain, and a null first break an intact one.
type checked struct {
	HeadSeq          *int64  `json:"head_seq"`
	HeadHash         *string `json:"head_hash"`
	Breaks           int64   `json:"breaks"`
	FirstBreakSeq    *int64  `json:"first_break_seq"`
	FirstBreakReason *string `json:"first_break_reason"`
}

// Verified is the audit_verified row that records a check: its outcome, the rows checked as its result count, and
// the head and the first break as its criteria. The caller adds who asked, when someone did (the auditor's check,
// part 2.5c); a row from isp-api audit verify has no account.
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
	rows, outcome := r.Rows, Intact
	if !r.Intact() {
		outcome = Broken
	}
	return Event{Action: AuditVerified, Outcome: outcome, ResultCount: &rows, Criteria: c}
}
