// Package audit is isp-api's audit (ADR 0031, decision 12; migration 20): one append-only table, isp_audit.events,
// whose rows form a SHA-256 hash chain. A row goes in only through the database's isp_audit.append, in the caller's
// transaction, so an action and its row are written together or not at all. Verify reads every row and checks each
// hash and each link itself, from the columns' values, without the database's own functions.
//
// Nothing here logs. A row's criteria are a search's or an export's query values: sensitive, read only by an
// auditor, and never written to the journal.
package audit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// Action is what a row records, from migration 20's fixed list.
type Action string

// The actions. Search, export, admin, alert and live-log rows come with those parts (2.6, 2.7 and 2.9).
const (
	Login             Action = "login"
	LoginFailed       Action = "login_failed"
	Logout            Action = "logout"
	SessionExpired    Action = "session_expired"
	PasswordChanged   Action = "password_changed"
	Search            Action = "search"
	SearchRefused     Action = "search_refused"
	Export            Action = "export"
	ExportDownloaded  Action = "export_downloaded"
	ExportExpired     Action = "export_expired"
	UserChanged       Action = "user_changed"
	RoleChanged       Action = "role_changed"
	DeviceChanged     Action = "device_changed"
	AlertAcknowledged Action = "alert_acknowledged"
	AlertSilenced     Action = "alert_silenced"
	LiveStarted       Action = "live_started"
	LiveStopped       Action = "live_stopped"
	CSRFFailed        Action = "csrf_failed"
	Bootstrap         Action = "bootstrap"
	AuditVerified     Action = "audit_verified"
)

var actions = []Action{Login, LoginFailed, Logout, SessionExpired, PasswordChanged, Search, SearchRefused, Export,
	ExportDownloaded, ExportExpired, UserChanged, RoleChanged, DeviceChanged, AlertAcknowledged, AlertSilenced,
	LiveStarted, LiveStopped, CSRFFailed, Bootstrap, AuditVerified}

// Actions is every action, in migration 20's order.
func Actions() []Action { return slices.Clone(actions) }

// MaxName is migration 20's limit on a row's username, in characters.
const MaxName = 128

// outcomes is migration 20's rule for an outcome: a short lower-case word, such as ok or wrong_password.
var outcomes = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// ErrInvalid is an event the database would refuse, found before it is sent; the wrapped text says what.
var ErrInvalid = errors.New("audit: invalid event")

// Event is one row to append. An empty string, a nil Criteria, a nil ResultCount and the zero ClientAddr are
// NULL. The database sets the row's seq, its time and its hashes.
type Event struct {
	Action  Action
	Outcome string
	// UserID is the account's id; Username its name, or for a failed login the name that was tried (clipped).
	UserID, Username string
	TenantID         string
	// RequestID and ExportID are 1 to 64 characters of A-Z a-z 0-9 . _ : -, as the server's request ids.
	RequestID, ExportID string
	// CaseReason and CaseReference are a search's or an export's reason and reference.
	CaseReason, CaseReference string
	// Criteria is written as JSON: the query's values, or what an action needs to be understood.
	Criteria    any
	ResultCount *int64
	ClientAddr  netip.Addr
}

// Querier runs one statement: a pool, a connection or a transaction. Append needs a login holding api_identity.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Reader runs a query: Verify needs a login holding audit_reader.
type Reader interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

const appendSQL = `SELECT isp_audit.append($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12::inet)`

// ClipName makes any name one the table takes: valid UTF-8 without NUL, at most MaxName characters. A failed
// login's name is whatever was typed, so it is clipped rather than refused.
func ClipName(name string) string {
	name = strings.ReplaceAll(strings.ToValidUTF8(name, "\uFFFD"), "\x00", "")
	if utf8.RuneCountInString(name) <= MaxName {
		return name
	}
	n := 0
	for i := range name {
		if n == MaxName {
			return name[:i]
		}
		n++
	}
	return name
}

// Append writes one row in q's transaction (or alone, for a pool) and returns its seq. The row is in the chain only
// if that transaction commits; a rolled-back one leaves a gap in seq, never in the chain.
func Append(ctx context.Context, q Querier, e Event) (int64, error) {
	if !slices.Contains(actions, e.Action) {
		return 0, fmt.Errorf("%w: unknown action %q", ErrInvalid, e.Action)
	}
	if !outcomes.MatchString(e.Outcome) {
		return 0, fmt.Errorf("%w: the outcome must be a lower-case word", ErrInvalid)
	}
	var criteria any
	if e.Criteria != nil {
		data, err := json.Marshal(e.Criteria)
		if err != nil {
			return 0, fmt.Errorf("%w: the criteria are not JSON: %v", ErrInvalid, err)
		}
		criteria = string(data)
	}
	var addr any
	if e.ClientAddr.IsValid() {
		addr = e.ClientAddr.Unmap().WithZone("").String()
	}
	var seq int64
	err := q.QueryRow(ctx, appendSQL, string(e.Action), e.Outcome, null(e.UserID), null(ClipName(e.Username)),
		null(e.TenantID), null(e.RequestID), null(e.ExportID), null(e.CaseReason), null(e.CaseReference), criteria,
		e.ResultCount, addr).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("audit: append: %w", err)
	}
	return seq, nil
}

func null(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// The reasons a row breaks the chain.
const (
	// BrokenLink is a row whose prev_hash is not the hash of the row before it (32 zero bytes for the first): a row
	// before it was removed, or its prev_hash changed.
	BrokenLink = "link"
	// BrokenHash is a row whose hash is not SHA-256(prev_hash || its encoding): the row, or its hash, changed.
	BrokenHash = "hash"
)

// Break is a row that breaks the chain.
type Break struct {
	Seq    int64
	Reason string
}

// Report is what Verify found.
type Report struct {
	Rows int64
	// HeadSeq and HeadHash are the newest row's: 0 and nil for an empty table.
	HeadSeq  int64
	HeadHash []byte
	// Breaks counts the rows that break the chain, and First is the first of them (nil when there is none).
	Breaks int64
	First  *Break
	// Heads is what the chain holds of the heads kept elsewhere that Verify was given; nil when none was given.
	Heads *Heads
}

// Intact says whether every row's hash and link are right and the chain holds every head given.
func (r Report) Intact() bool { return r.Breaks == 0 && (r.Heads == nil || r.Heads.NotHeld == 0) }

// What the chain holds at the seq of a head given to Verify that it does not hold (part 2.5b4b).
const (
	// HeadMissing is a head whose seq the chain has no row for: the newest rows were cut off, or its row removed.
	HeadMissing = "missing"
	// HeadChanged is a head whose seq has another hash in the chain: the chain was rewritten up to it.
	HeadChanged = "changed"
)

// Heads is what Verify found of the heads given: how many different ones, the newest seq among them, how many the
// chain does not hold, and the first of those by seq (nil when it holds them all).
type Heads struct {
	Given   int64
	Newest  int64
	NotHeld int64
	First   *NotHeld
}

// NotHeld is a head given that the chain does not hold, and why: HeadMissing or HeadChanged.
type NotHeld struct {
	Head
	State string
}

// Head is a chain head: a row's seq and hash, such as the newest row's. The zero Head is an empty chain's.
type Head struct {
	Seq  int64
	Hash []byte
}

// Empty says whether the head is an empty chain's.
func (h Head) Empty() bool { return len(h.Hash) == 0 }

// headSQL reads the newest row's seq and hash, through the primary key's index.
const headSQL = `SELECT seq, hash FROM isp_audit.events ORDER BY seq DESC LIMIT 1`

// ReadHead reads the chain's head, the newest row's seq and hash, without checking the chain: what isp-api writes
// to the system log every hour (ADR 0031, decision 12), so that the newest rows cut off, or the chain rewritten,
// show against a copy kept outside the database. It needs audit_reader.
func ReadHead(ctx context.Context, r Reader) (Head, error) {
	rows, err := r.Query(ctx, headSQL)
	if err != nil {
		return Head{}, fmt.Errorf("audit: head: %w", err)
	}
	defer rows.Close()
	var h Head
	if rows.Next() {
		if err := rows.Scan(&h.Seq, &h.Hash); err != nil {
			return Head{}, fmt.Errorf("audit: head: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return Head{}, fmt.Errorf("audit: head: %w", err)
	}
	return h, nil
}

// verifySQL reads each column as Verify encodes it: the integers and the time as values, the uuid, jsonb and inet
// columns as their text, as isp_audit.encode does.
const verifySQL = `SELECT seq, occurred_at, user_id::text, username, action, tenant_id, request_id, export_id,
	case_reason, case_reference, criteria::text, outcome, result_count, client_addr::text, prev_hash, hash
	FROM isp_audit.events ORDER BY seq`

// row is one row as Verify reads it; nil is NULL.
type row struct {
	seq                                          int64
	occurredAt                                   time.Time
	userID, username                             *string
	action                                       string
	tenantID, requestID, exportID                *string
	caseReason, caseReference, criteria, outcome *string
	resultCount                                  *int64
	clientAddr                                   *string
	prevHash, hash                               []byte
}

// Verify reads the whole table in seq order, in one statement and so one snapshot, and checks every row: its link
// to the row before, then its hash. Each row is checked against the hash stored in the row before it, so one
// changed row is one break, not a break of every row after it. It cannot see the newest rows cut off, or the chain
// rewritten (ADR 0031): the heads written elsewhere can. Each head given (none for no check) must still be in the
// chain, with the same hash, in the same snapshot; a head shows what was done to the rows up to it after it was
// written.
func Verify(ctx context.Context, r Reader, heads []Head) (Report, error) {
	// The heads given by seq, each different hash once.
	given := map[int64][][]byte{}
	var report Report
	if len(heads) > 0 {
		report.Heads = &Heads{}
	}
	for _, h := range heads {
		if !slices.ContainsFunc(given[h.Seq], func(b []byte) bool { return bytes.Equal(b, h.Hash) }) {
			given[h.Seq] = append(given[h.Seq], slices.Clone(h.Hash))
			report.Heads.Given++
			report.Heads.Newest = max(report.Heads.Newest, h.Seq)
		}
	}
	notHeld := func(seq int64, hash []byte, state string) {
		report.Heads.NotHeld++
		if first := report.Heads.First; first == nil || seq < first.Seq {
			report.Heads.First = &NotHeld{Head{Seq: seq, Hash: hash}, state}
		}
	}
	rows, err := r.Query(ctx, verifySQL)
	if err != nil {
		return Report{}, fmt.Errorf("audit: verify: %w", err)
	}
	defer rows.Close()
	previous := make([]byte, sha256.Size)
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.seq, &x.occurredAt, &x.userID, &x.username, &x.action, &x.tenantID, &x.requestID,
			&x.exportID, &x.caseReason, &x.caseReference, &x.criteria, &x.outcome, &x.resultCount, &x.clientAddr,
			&x.prevHash, &x.hash); err != nil {
			return Report{}, fmt.Errorf("audit: verify: %w", err)
		}
		report.Rows++
		reason := ""
		if !bytes.Equal(x.prevHash, previous) {
			reason = BrokenLink
		} else if sum := sha256.Sum256(append(slices.Clip(x.prevHash), encode(x)...)); !bytes.Equal(sum[:], x.hash) {
			reason = BrokenHash
		}
		if reason != "" {
			report.Breaks++
			if report.First == nil {
				report.First = &Break{Seq: x.seq, Reason: reason}
			}
		}
		for _, hash := range given[x.seq] {
			if !bytes.Equal(hash, x.hash) {
				notHeld(x.seq, hash, HeadChanged)
			}
		}
		delete(given, x.seq)
		previous = x.hash
		report.HeadSeq, report.HeadHash = x.seq, x.hash
	}
	if err := rows.Err(); err != nil {
		return Report{}, fmt.Errorf("audit: verify: %w", err)
	}
	// What is left was never seen.
	for seq, hashes := range given {
		for _, hash := range hashes {
			notHeld(seq, hash, HeadMissing)
		}
	}
	return report, nil
}

// version is the encoding's tag, its first field.
const version = "isp-audit-v1"

// encode is a row's encoding, as isp_audit.encode makes it (migration 20): the tag, then every column but the two
// hashes in table order, each as its text after the text's length in bytes (4 bytes, big-endian; -1 for NULL).
func encode(x row) []byte {
	text := func(s string) *string { return &s }
	b := field(nil, text(version))
	b = field(b, text(strconv.FormatInt(x.seq, 10)))
	b = field(b, text(strconv.FormatInt(x.occurredAt.UnixMicro(), 10)))
	b = field(b, x.userID)
	b = field(b, x.username)
	b = field(b, &x.action)
	b = field(b, x.tenantID)
	b = field(b, x.requestID)
	b = field(b, x.exportID)
	b = field(b, x.caseReason)
	b = field(b, x.caseReference)
	b = field(b, x.criteria)
	b = field(b, x.outcome)
	var count *string
	if x.resultCount != nil {
		count = text(strconv.FormatInt(*x.resultCount, 10))
	}
	b = field(b, count)
	return field(b, x.clientAddr)
}

func field(b []byte, s *string) []byte {
	if s == nil {
		return binary.BigEndian.AppendUint32(b, 0xffffffff)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(*s)))
	return append(b, *s...)
}
