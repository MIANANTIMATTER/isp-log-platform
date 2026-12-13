package accounts

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// unusedDB fails the test's purpose if anything reaches the database.
type unusedDB struct{ begun int }

func (d *unusedDB) Begin(context.Context) (pgx.Tx, error) {
	d.begun++
	return nil, errors.New("the database was used")
}

func TestBadUsernamesAreRefusedBeforeTheDatabase(t *testing.T) {
	for _, name := range []string{"", strings.Repeat("a", 129), "two words", "o'quote", `back\slash`, "tab\tname",
		"line\nbreak", "semi;colon", "ümlaut", "name\x00"} {
		db := &unusedDB{}
		if _, err := Bootstrap(context.Background(), db, name); !errors.Is(err, ErrBadUsername) {
			t.Errorf("bootstrap %q: %v", name, err)
		}
		if _, err := Recover(context.Background(), db, name); !errors.Is(err, ErrBadUsername) {
			t.Errorf("recover %q: %v", name, err)
		}
		if db.begun != 0 {
			t.Errorf("%q reached the database", name)
		}
		if !Refused(CheckUsername(name)) {
			t.Errorf("%q: not a refusal", name)
		}
	}
	for _, name := range []string{"a", strings.Repeat("z", 128), "fictional.admin", "ops_admin-2", "admin@example.test"} {
		if err := CheckUsername(name); err != nil {
			t.Errorf("%q: %v", name, err)
		}
	}
}

func TestATokenIsRandomAndOnlyItsHashIsKept(t *testing.T) {
	first, sum, err := newToken()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(first)
	if err != nil || len(first) != 43 || len(raw) != TokenBytes {
		t.Fatalf("the token %d characters, %d bytes: %v", len(first), len(raw), err)
	}
	if want := sha256.Sum256([]byte(first)); string(sum) != string(want[:]) {
		t.Error("the kept hash is not the SHA-256 of the token's text")
	}
	second, _, _ := newToken()
	if second == first {
		t.Error("two tokens are the same")
	}
}

func TestEachDatabaseAnswerHasItsRefusal(t *testing.T) {
	pg := func(code, constraint string) error {
		return &pgconn.PgError{Code: code, ConstraintName: constraint, Message: "server words with a secret"}
	}
	for _, c := range []struct {
		name string
		in   error
		want error
	}{
		{"an active admin", pg("ISA01", ""), ErrAdminExists},
		{"a taken username", pg("23505", "users_username_key"), ErrUsernameTaken},
		{"a username's form", pg("23514", "users_username_check"), ErrBadUsername},
	} {
		if got := refusal(c.in); !errors.Is(got, c.want) || !Refused(got) {
			t.Errorf("%s: %v", c.name, got)
		}
	}
	// Any other answer keeps its SQLSTATE and the server's error for errors.As, but not its words.
	for _, in := range []error{pg("23505", "one_time_tokens_pkey"), pg("23514", "one_time_tokens_check"),
		pg("42501", ""), pg("3F000", "")} {
		got := refusal(in)
		var pgErr *pgconn.PgError
		if Refused(got) || !errors.As(got, &pgErr) || strings.Contains(got.Error(), "secret") ||
			got.Error() != "the database refused the change (SQLSTATE "+pgErr.Code+")" {
			t.Errorf("%v: %v", in, got)
		}
	}
	other := errors.New("dial tcp: connection refused")
	if got := refusal(other); got != other || Refused(got) {
		t.Errorf("a connection failure: %v", got)
	}
}
