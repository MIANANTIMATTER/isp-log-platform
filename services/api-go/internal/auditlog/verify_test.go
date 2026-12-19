package auditlog

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"isp-log-platform/services/api-go/internal/audit"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

// systemLog is the system log a check writes to: its lines, each after its level. It can be made to open for nobody,
// or to take no line.
type systemLog struct {
	mu            sync.Mutex
	lines         []string
	opened, open  int // opened so far, and not closed yet
	absent, fails bool
}

func (s *systemLog) dial() (SystemLog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.absent {
		return nil, errors.New("fictional: no system log")
	}
	s.opened++
	s.open++
	return s, nil
}

func (s *systemLog) write(line string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fails {
		return errors.New("fictional: the system log refused the line")
	}
	s.lines = append(s.lines, line)
	return nil
}

func (s *systemLog) Notice(line string) error { return s.write("notice: " + line) }
func (s *systemLog) Err(line string) error    { return s.write("err: " + line) }

func (s *systemLog) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open--
	return nil
}

// set changes how the system log answers.
func (s *systemLog) set(absent, fails bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.absent, s.fails = absent, fails
}

// has fails the test unless the system log has exactly these lines and was closed after each use.
func (s *systemLog) has(t *testing.T, want ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.Join(s.lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("the system log:\n%s\nwant:\n%s", strings.Join(s.lines, "\n"), strings.Join(want, "\n"))
	}
	if s.open != 0 {
		t.Errorf("the system log was left open %d times", s.open)
	}
}

// beginner is a DB that a check cannot begin to read: its BeginTx is the test's own. It does nothing else.
type beginner func(ctx context.Context) error

func (f beginner) BeginTx(ctx context.Context, _ pgx.TxOptions) (pgx.Tx, error) { return nil, f(ctx) }

func (beginner) Query(context.Context, string, ...any) (pgx.Rows, error) { panic("not used") }

func (beginner) QueryRow(context.Context, string, ...any) pgx.Row { panic("not used") }

// checker is a Handler on db whose check writes to a system log and a journal of its own, and looks for no heads.
func checker(db DB) (*Handler, *systemLog, *journal) {
	system, log := &systemLog{}, &journal{}
	h := New(db, slog.New(slog.NewTextHandler(log, nil)), system.dial, func() []audit.Head { return nil })
	return h, system, log
}

// askCheck sends one form to the check's handler, as Allow calls it.
func askCheck(ctx context.Context, h *Handler, form string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, VerifyPath, strings.NewReader(form))
	r.Header.Set("Content-Type", server.FormType)
	w := httptest.NewRecorder()
	h.verify(w, r, auth.Caller{Session: sessions.Session{UserID: anID}})
	return w
}

// refusal is an error's whole answer.
func refusal(code, message string) string {
	return `{"request_id":"","error":{"code":"` + code + `","message":"` + message + `"}}` + "\n"
}

// TestACheckThatCannotBeMade: what each failure answers and leaves in the journal, its class and never the database's
// own words; the system log has no line of it, and the next check may run.
func TestACheckThatCannotBeMade(t *testing.T) {
	database := func(code string) error {
		return &pgconn.PgError{Code: code, Message: "the database's words about fictional.user"}
	}
	const tooLong = "the audit could not be checked in time here: isp-api audit verify checks it on the server"
	for _, c := range []struct {
		name   string
		err    error // nil waits for the check's own limit
		absent bool  // the system log
		answer string
		reason string
	}{
		{"a statement ended by PostgreSQL", database("57014"), false, tooLong, "timeout"},
		{"the limit", nil, false, tooLong, "timeout"},
		{"no audit_reader", database("42501"), false, "the audit cannot be read now: try again later",
			"missing_privileges"},
		{"anything else", errors.New("words about fictional.user"), false,
			"the audit cannot be read now: try again later", "failed"},
		{"no system log", errors.New("not reached"), true,
			"the system log cannot be opened, so the audit was not checked", "system_log"},
	} {
		begun := 0
		h, system, log := checker(beginner(func(ctx context.Context) error {
			begun++
			if c.err != nil {
				return c.err
			}
			<-ctx.Done()
			return ctx.Err()
		}))
		h.limit = 50 * time.Millisecond
		system.set(c.absent, false)
		w := askCheck(context.Background(), h, "")
		if w.Code != http.StatusServiceUnavailable || w.Body.String() != refusal("unavailable", c.answer) ||
			w.Header().Get("Retry-After") != "" {
			t.Errorf("%s: %d %s", c.name, w.Code, w.Body)
		}
		line := `level=ERROR msg="audit check failed" request_id="" user_id=` + anID + " reason=" + c.reason + "\n"
		if !strings.HasSuffix(log.String(), line) || strings.Count(log.String(), "\n") != 1 {
			t.Errorf("%s: logged %s", c.name, log)
		}
		if (begun == 0) != c.absent || len(h.running) != 0 {
			t.Errorf("%s: read %d times, %d checks running", c.name, begun, len(h.running))
		}
		system.has(t)
	}
}

// TestOneCheckAtATime: while a check runs another is answered 503 busy at once and opens nothing; the next one runs
// once the first has ended, also when that one panicked.
func TestOneCheckAtATime(t *testing.T) {
	started, end := make(chan struct{}, 8), make(chan struct{})
	h, system, log := checker(beginner(func(context.Context) error {
		started <- struct{}{}
		<-end
		return errors.New("ended")
	}))
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- askCheck(context.Background(), h, "") }()
	<-started
	asked := time.Now()
	w := askCheck(context.Background(), h, "")
	if took := time.Since(asked); w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "5" ||
		w.Body.String() != refusal("busy", "the audit is being checked already: try again shortly") ||
		took > 2*time.Second {
		t.Errorf("a second check: %d %s, Retry-After %q, after %v", w.Code, w.Body, w.Header().Get("Retry-After"), took)
	}
	if len(started) != 0 || system.opened != 1 || log.String() != "" {
		t.Errorf("a second check began: %d reads, the system log opened %d times, logged %s", len(started),
			system.opened, log)
	}
	end <- struct{}{}
	<-first
	go func() { first <- askCheck(context.Background(), h, "") }()
	<-started
	end <- struct{}{}
	<-first

	h.db = beginner(func(context.Context) error { panic("a fictional panic") })
	func() {
		defer func() { _ = recover() }()
		askCheck(context.Background(), h, "")
		t.Error("the panic was swallowed")
	}()
	if len(h.running) != 0 {
		t.Error("a check that panicked kept its turn")
	}
	system.has(t)
}

// TestACheckEndsEarly: with its client, who gets no answer; and with isp-api, which answers it, and any later one.
func TestACheckEndsEarly(t *testing.T) {
	started := make(chan struct{}, 8)
	h, system, log := checker(beginner(func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}))
	ctx, leave := context.WithCancel(context.Background())
	answer := make(chan *httptest.ResponseRecorder, 1)
	go func() { answer <- askCheck(ctx, h, "") }()
	<-started
	leave()
	if w := <-answer; w.Body.Len() != 0 {
		t.Errorf("a client that has gone was answered %s", w.Body)
	}
	go func() { answer <- askCheck(context.Background(), h, "") }()
	<-started
	h.Stop()
	later := func() *httptest.ResponseRecorder { return askCheck(context.Background(), h, "") }
	for i, w := range []*httptest.ResponseRecorder{<-answer, later()} {
		if w.Code != http.StatusServiceUnavailable || w.Body.String() != refusal("unavailable",
			"isp-api is stopping, so the audit was not checked: try again shortly") {
			t.Errorf("check %d at a stop: %d %s", i, w.Code, w.Body)
		}
	}
	var logged []string
	for line := range strings.Lines(log.String()) {
		_, text, _ := strings.Cut(line, " ") // after the time
		logged = append(logged, text)
	}
	const stopping = `level=ERROR msg="audit check failed" request_id="" user_id=` + anID + " reason=stopping\n"
	if strings.Join(logged, "") != `level=INFO msg="audit check ended: the client went away" request_id="" user_id=`+
		anID+"\n"+stopping+stopping {
		t.Errorf("logged:\n%s", log)
	}
	system.has(t)
}

// emptyAudit is a DB whose audit has no row: a check of it succeeds. It notes the statement that bounds the read, and
// writing the check's own row, seq 7, is the test's.
type emptyAudit struct {
	bound  *string
	record func(ctx context.Context) error
}

type (
	emptyTx struct {
		pgx.Tx
		bound *string
	}
	noRows    struct{ pgx.Rows }
	recording struct {
		ctx    context.Context
		record func(ctx context.Context) error
	}
)

func (e emptyAudit) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) {
	return emptyTx{bound: e.bound}, nil
}

func (emptyAudit) Query(context.Context, string, ...any) (pgx.Rows, error) { panic("not used") }

func (e emptyAudit) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	return recording{ctx, e.record}
}

func (x emptyTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	*x.bound = sql
	return pgconn.CommandTag{}, nil
}

func (emptyTx) Query(context.Context, string, ...any) (pgx.Rows, error) { return noRows{}, nil }
func (emptyTx) Rollback(context.Context) error                          { return nil }
func (noRows) Next() bool                                               { return false }
func (noRows) Err() error                                               { return nil }
func (noRows) Close()                                                   {}

func (r recording) Scan(dest ...any) error {
	*dest[0].(*int64) = 7
	return r.record(r.ctx)
}

// TestACheckIsRecordedWithoutItsClient: once made, a check is recorded although its client has gone and isp-api stops,
// within a time of its own; the read and the recording together end before the answer's own timeout, as shipped.
func TestACheckIsRecordedWithoutItsClient(t *testing.T) {
	ctx, leave := context.WithCancel(context.Background())
	var (
		h      *Handler
		system *systemLog
		bound  string
		left   time.Duration
	)
	h, system, _ = checker(emptyAudit{&bound, func(recording context.Context) error {
		leave()
		h.Stop()
		time.Sleep(50 * time.Millisecond)
		if deadline, ok := recording.Deadline(); ok {
			left = time.Until(deadline)
		}
		return recording.Err()
	}})
	w := askCheck(ctx, h, "")
	if w.Code != http.StatusOK || !strings.HasSuffix(w.Body.String(), `,"recorded_seq":7,"in_system_log":true}`+"\n") {
		t.Errorf("%d %s", w.Code, w.Body)
	}
	system.has(t, "notice: audit verify: intact: 0 rows; head none; asked by user "+anID+"; recorded as seq 7")
	if bound != "SET LOCAL statement_timeout = 45000" || left < 7*time.Second || left > 10*time.Second {
		t.Errorf("the read was bound by %q, and the recording had %v left", bound, left)
	}
	settings, err := config.Load("../../../../configs/platform.example.yaml")
	if err != nil || settings.WriteTimeout < checkTimeout+recordTimeout+5*time.Second {
		t.Errorf("api.write_timeout_seconds is %v, %v", settings.WriteTimeout, err)
	}
}

// TestWhatACheckRefuses: a body that is no form and a field it does not know, before anything is opened; the CSRF
// token's field, checked before, is the only one.
func TestWhatACheckRefuses(t *testing.T) {
	h, system, log := checker(beginner(func(context.Context) error { return errors.New("begun") }))
	for _, c := range []struct{ form, want string }{
		{"heads=sent", refusal("invalid_request", "the form may have only this field: csrf_token")},
		{"csrf_token=sent&limit=1", refusal("invalid_request", "the form may have only this field: csrf_token")},
		{"csrf_token=%zz", refusal("invalid_request", "the form cannot be read")},
	} {
		w := askCheck(context.Background(), h, c.form)
		if w.Code != http.StatusBadRequest || w.Body.String() != c.want {
			t.Errorf("%s: %d %s", c.form, w.Code, w.Body)
		}
	}
	r := httptest.NewRequest(http.MethodPost, VerifyPath, nil)
	w := httptest.NewRecorder()
	h.verify(w, r, auth.Caller{})
	if w.Code != http.StatusBadRequest ||
		w.Body.String() != refusal("invalid_request", "the body must be application/x-www-form-urlencoded") {
		t.Errorf("no form: %d %s", w.Code, w.Body)
	}
	if system.opened != 0 || log.String() != "" {
		t.Errorf("a refused check opened the system log %d times, logged %s", system.opened, log)
	}
	if w := askCheck(context.Background(), h, "csrf_token=anything"); w.Code != http.StatusServiceUnavailable ||
		system.opened != 1 {
		t.Errorf("with the token's field: %d %s", w.Code, w.Body)
	}
}
