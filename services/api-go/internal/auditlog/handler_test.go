package auditlog

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/server"
)

// reader is a DB whose query is the test's own, and which does nothing else.
type reader func(ctx context.Context, sql string) error

func (f reader) Query(ctx context.Context, sql string, _ ...any) (pgx.Rows, error) {
	return nil, f(ctx, sql)
}

func (reader) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) { panic("not used") }

func (reader) QueryRow(context.Context, string, ...any) pgx.Row { panic("not used") }

// over is a Handler on db, without a system log or heads.
func over(db DB, logger *slog.Logger) *Handler { return New(db, logger, nil, nil) }

// ask sends one form to the endpoint's handler, as Allow calls it.
func ask(ctx context.Context, h *Handler, form string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, EventsPath, strings.NewReader(form))
	r.Header.Set("Content-Type", server.FormType)
	w := httptest.NewRecorder()
	h.events(w, r, auth.Caller{})
	return w
}

// TestTheCallersTenantsReachTheQuery: the rows are limited to the tenants the caller's permission is granted for,
// here none. Only an assignment for every tenant grants audit.view today (roles), so no request can show this.
func TestTheCallersTenantsReachTheQuery(t *testing.T) {
	var sent string
	h := over(reader(func(_ context.Context, sql string) error {
		sent = sql
		return errors.New("no more is needed")
	}), slog.New(slog.DiscardHandler))
	ask(context.Background(), h, "outcome=ok")
	if !strings.Contains(sent, " WHERE FALSE AND outcome = $1 ") {
		t.Errorf("a caller without a tenant: %s", sent)
	}
}

// TestAFailedSearch: what each failure answers, and what it leaves in the journal: its class, and never the form or
// the database's own words.
func TestAFailedSearch(t *testing.T) {
	database := func(code string) error {
		return &pgconn.PgError{Code: code, Message: "the database's words about fictional.user"}
	}
	for _, c := range []struct {
		name   string
		err    error
		code   string
		answer string
		line   string
	}{
		{"a timeout", database("57014"), "unavailable",
			"the audit could not be searched in time: choose a shorter time, or filter by account or action",
			"timeout"},
		{"no audit_reader", database("42501"), "unavailable", "the audit cannot be read now: try again later",
			"missing_privileges"},
		{"anything else", errors.New("words about fictional.user"), "unavailable",
			"the audit cannot be read now: try again later", "failed"},
	} {
		var log bytes.Buffer
		failing := reader(func(context.Context, string) error { return c.err })
		h := over(failing, slog.New(slog.NewTextHandler(&log, nil)))
		w := ask(context.Background(), h, "username=fictional.user")
		want := `{"request_id":"","error":{"code":"` + c.code + `","message":"` + c.answer + `"}}` + "\n"
		if w.Code != http.StatusServiceUnavailable || w.Body.String() != want || w.Header().Get("Retry-After") != "" {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body)
		}
		line := `level=ERROR msg="audit log: the audit cannot be read" request_id="" reason=` + c.line + "\n"
		if !strings.HasSuffix(log.String(), line) || strings.Count(log.String(), "\n") != 1 {
			t.Errorf("%s: logged %s", c.name, log.String())
		}
	}
}

// TestSearchesAtOnce: two searches run at once and one more waits for its turn, without a query; with none in time it
// is answered 503 busy. The wait does not bound a search that has its turn, which gives it back when it ends, fails or
// panics; one whose client has gone takes none.
func TestSearchesAtOnce(t *testing.T) {
	var log bytes.Buffer
	started, end := make(chan struct{}, 8), make(chan struct{})
	h := over(reader(func(context.Context, string) error {
		started <- struct{}{}
		<-end
		return errors.New("ended")
	}), slog.New(slog.NewTextHandler(&log, nil)))
	answers := make(chan *httptest.ResponseRecorder, 8)
	for range 3 {
		go func() { answers <- ask(context.Background(), h, "") }()
	}
	<-started
	<-started
	select {
	case <-started:
		t.Fatal("a third search ran at once")
	case <-time.After(200 * time.Millisecond):
	}

	hurried := *h // the same turns
	hurried.wait = 50 * time.Millisecond
	w := ask(context.Background(), &hurried, "")
	const busy = `{"request_id":"","error":{"code":"busy",` +
		`"message":"other searches of the audit are running: try again shortly"}}`
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != busy+"\n" || w.Header().Get("Retry-After") != "1" {
		t.Errorf("without a turn: %d %s, Retry-After %q", w.Code, w.Body, w.Header().Get("Retry-After"))
	}
	if log.Len() != 0 {
		t.Errorf("a busy answer was logged as a failure: %s", log.String())
	}

	gone, leave := context.WithCancel(context.Background())
	leave()
	if w := ask(gone, h, ""); w.Body.Len() != 0 {
		t.Errorf("a client that has gone was answered %s", w.Body)
	}

	end <- struct{}{}
	<-answers
	<-started // the third has the turn now
	end <- struct{}{}
	end <- struct{}{}
	<-answers
	<-answers
	if len(h.turns) != 0 {
		t.Errorf("%d turns were not given back", len(h.turns))
	}
	hurried.db = reader(func(ctx context.Context, _ string) error {
		time.Sleep(3 * hurried.wait)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("ended")
	})
	if w := ask(context.Background(), &hurried, ""); !strings.Contains(w.Body.String(), "cannot be read now") {
		t.Errorf("a search that took longer than the wait: %s", w.Body)
	}
	h.db = reader(func(context.Context, string) error { panic("a fictional panic") })
	func() {
		defer func() { _ = recover() }()
		ask(context.Background(), h, "")
		t.Error("the panic was swallowed")
	}()
	if len(h.turns) != 0 {
		t.Error("a search that panicked kept its turn")
	}
}
