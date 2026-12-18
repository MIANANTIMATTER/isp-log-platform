package audit

import (
	"bytes"
	"encoding/json"
	"testing"
)

// TestVerified: the audit_verified row for an empty, an intact and a broken chain, its criteria as Append sends
// them.
func TestVerified(t *testing.T) {
	head := bytes.Repeat([]byte{0xab}, 32)
	hex := "abababababababababababababababababababababababababababababababab"
	for _, c := range []struct {
		name     string
		report   Report
		outcome  string
		criteria string
	}{
		{"an empty chain", Report{}, Intact,
			`{"head_seq":null,"head_hash":null,"breaks":0,"first_break_seq":null,"first_break_reason":null}`},
		{"an intact chain", Report{Rows: 4, HeadSeq: 4, HeadHash: head}, Intact,
			`{"head_seq":4,"head_hash":"` + hex + `","breaks":0,"first_break_seq":null,"first_break_reason":null}`},
		{"a broken chain",
			Report{Rows: 9, HeadSeq: 11, HeadHash: head, Breaks: 2, First: &Break{Seq: 3, Reason: BrokenLink}}, Broken,
			`{"head_seq":11,"head_hash":"` + hex + `","breaks":2,"first_break_seq":3,"first_break_reason":"link"}`},
	} {
		e := Verified(c.report)
		criteria, err := json.Marshal(e.Criteria)
		if err != nil {
			t.Fatal(err)
		}
		if e.Action != AuditVerified || e.Outcome != c.outcome || e.ResultCount == nil ||
			*e.ResultCount != c.report.Rows || string(criteria) != c.criteria {
			t.Errorf("%s: %+v, criteria %s", c.name, e, criteria)
		}
		if e.UserID != "" || e.Username != "" || e.RequestID != "" || e.ClientAddr.IsValid() {
			t.Errorf("%s: names someone: %+v", c.name, e)
		}
	}
	// The event holds copies: a report changed afterwards does not change it.
	r := Report{Rows: 1, HeadSeq: 1, HeadHash: head, Breaks: 1, First: &Break{Seq: 1, Reason: BrokenHash}}
	e := Verified(r)
	r.Rows, r.HeadSeq, r.First.Seq, r.First.Reason = 7, 7, 7, BrokenLink
	want := `{"head_seq":1,"head_hash":"` + hex + `","breaks":1,"first_break_seq":1,"first_break_reason":"hash"}`
	if criteria, _ := json.Marshal(e.Criteria); *e.ResultCount != 1 || string(criteria) != want {
		t.Errorf("the event follows the report: %d, %s", *e.ResultCount, criteria)
	}
}
