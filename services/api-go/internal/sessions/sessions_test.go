package sessions

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// unusedDB fails the test's purpose if anything reaches the database.
type unusedDB struct{ used int }

func (d *unusedDB) Begin(context.Context) (pgx.Tx, error) {
	d.used++
	return nil, errors.New("the database was used")
}

func (d *unusedDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.used++
	return pgconn.CommandTag{}, errors.New("the database was used")
}

func (d *unusedDB) QueryRow(context.Context, string, ...any) pgx.Row {
	d.used++
	return nil
}

func TestTheLimitsAreChecked(t *testing.T) {
	if _, err := New(&unusedDB{}, Default); err != nil {
		t.Fatalf("the default: %v", err)
	}
	for _, l := range []Limits{
		{Idle: 59 * time.Second, Absolute: time.Hour, PerUser: 1, Total: 1},
		{Idle: 2 * time.Hour, Absolute: time.Hour, PerUser: 1, Total: 1},
		{Idle: time.Hour, Absolute: 25 * time.Hour, PerUser: 1, Total: 1},
		{Idle: time.Hour, Absolute: 8 * time.Hour, PerUser: 0, Total: 1},
		{Idle: time.Hour, Absolute: 8 * time.Hour, PerUser: 3, Total: 2},
	} {
		if _, err := New(&unusedDB{}, l); err == nil {
			t.Errorf("%+v was accepted", l)
		}
	}
	for _, l := range []Limits{
		{Idle: time.Minute, Absolute: time.Minute, PerUser: 1, Total: 1},
		{Idle: time.Hour, Absolute: MaxAbsolute, PerUser: 3, Total: 3},
	} {
		if _, err := New(&unusedDB{}, l); err != nil {
			t.Errorf("%+v: %v", l, err)
		}
	}
}

// TestAMalformedTokenNeverReachesTheDatabase: a cookie that cannot be a token is no session.
func TestAMalformedTokenNeverReachesTheDatabase(t *testing.T) {
	db := &unusedDB{}
	s, err := New(db, Default)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"", "short", strings.Repeat("A", 44), strings.Repeat("+", 43), "x' OR '1'='1"} {
		if _, err := s.Check(context.Background(), text); !errors.Is(err, ErrNone) {
			t.Errorf("%q: %v", text, err)
		}
		if ended, err := s.End(context.Background(), text, Logout); ended != "" || err != nil {
			t.Errorf("ending %q: %q, %v", text, ended, err)
		}
	}
	if db.used != 0 {
		t.Errorf("the database was used %d times", db.used)
	}
	var out bytes.Buffer
	s.WriteMetrics(&out)
	if !strings.Contains(out.String(), "isp_api_session_checks_total{result=\"none\"} 5\n") {
		t.Errorf("/metrics:\n%s", out.String())
	}
}

func TestTheSeriesAreAFixedList(t *testing.T) {
	s, err := New(&unusedDB{}, Default)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	s.WriteMetrics(&out)
	want := `isp_api_sessions_started_total 0
isp_api_sessions_refused_total{reason="full"} 0
isp_api_sessions_ended_total{reason="logout"} 0
isp_api_sessions_ended_total{reason="replaced"} 0
isp_api_sessions_ended_total{reason="limit"} 0
isp_api_sessions_ended_total{reason="password_changed"} 0
isp_api_sessions_ended_total{reason="disabled"} 0
isp_api_session_checks_total{result="ok"} 0
isp_api_session_checks_total{result="none"} 0
isp_api_session_checks_total{result="ended"} 0
isp_api_session_checks_total{result="expired"} 0
isp_api_sessions_removed_total 0
isp_api_sessions_limit{per="user"} 3
isp_api_sessions_limit{per="platform"} 30
`
	if out.String() != want {
		t.Errorf("/metrics:\n%s", out.String())
	}
}
