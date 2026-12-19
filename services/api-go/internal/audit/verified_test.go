package audit

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// TestVerified: the audit_verified row for an empty, an intact and a broken chain, and for heads given that the
// chain holds or does not, its criteria as Append sends them.
func TestVerified(t *testing.T) {
	head, given := bytes.Repeat([]byte{0xab}, 32), bytes.Repeat([]byte{0x0c}, 32)
	hex, givenHex := strings.Repeat("ab", 32), strings.Repeat("0c", 32)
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
		{"heads given that the chain holds",
			Report{Rows: 4, HeadSeq: 4, HeadHash: head, Heads: &Heads{Given: 3, Newest: 4}}, Intact,
			`{"head_seq":4,"head_hash":"` + hex + `","breaks":0,"first_break_seq":null,"first_break_reason":null,` +
				`"heads":{"given":3,"newest":4,"not_held":0,"first_not_held_seq":null,"first_not_held_hash":null,` +
				`"first_not_held":null}}`},
		{"heads given that the chain does not hold",
			Report{Rows: 4, HeadSeq: 4, HeadHash: head, Heads: &Heads{Given: 2, Newest: 6, NotHeld: 1,
				First: &NotHeld{Head{Seq: 6, Hash: given}, HeadMissing}}}, Broken,
			`{"head_seq":4,"head_hash":"` + hex + `","breaks":0,"first_break_seq":null,"first_break_reason":null,` +
				`"heads":{"given":2,"newest":6,"not_held":1,"first_not_held_seq":6,"first_not_held_hash":"` +
				givenHex + `","first_not_held":"missing"}}`},
		{"a head given to a broken chain",
			Report{Rows: 9, HeadSeq: 11, HeadHash: head, Breaks: 2, First: &Break{Seq: 3, Reason: BrokenLink},
				Heads: &Heads{Given: 1, Newest: 2, NotHeld: 1,
					First: &NotHeld{Head{Seq: 2, Hash: given}, HeadChanged}}},
			Broken,
			`{"head_seq":11,"head_hash":"` + hex + `","breaks":2,"first_break_seq":3,"first_break_reason":"link",` +
				`"heads":{"given":1,"newest":2,"not_held":1,"first_not_held_seq":2,"first_not_held_hash":"` +
				givenHex + `","first_not_held":"changed"}}`},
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
	r := Report{Rows: 1, HeadSeq: 1, HeadHash: slices.Clone(head), Breaks: 1,
		First: &Break{Seq: 1, Reason: BrokenHash}, Heads: &Heads{Given: 1, Newest: 1, NotHeld: 1,
			First: &NotHeld{Head{Seq: 1, Hash: slices.Clone(given)}, HeadChanged}}}
	e := Verified(r)
	r.Rows, r.HeadSeq, r.HeadHash[0], r.First.Seq, r.First.Reason = 7, 7, 0, 7, BrokenLink
	r.Heads.Given, r.Heads.Newest, r.Heads.NotHeld = 7, 7, 7
	r.Heads.First.Seq, r.Heads.First.Hash[0], r.Heads.First.State = 7, 0, HeadMissing
	want := `{"head_seq":1,"head_hash":"` + hex + `","breaks":1,"first_break_seq":1,"first_break_reason":"hash",` +
		`"heads":{"given":1,"newest":1,"not_held":1,"first_not_held_seq":1,"first_not_held_hash":"` + givenHex +
		`","first_not_held":"changed"}}`
	if criteria, _ := json.Marshal(e.Criteria); *e.ResultCount != 1 || string(criteria) != want {
		t.Errorf("the event follows the report: %d, %s", *e.ResultCount, criteria)
	}
}
