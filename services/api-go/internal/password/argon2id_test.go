package password

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// referenceVectors were made once by the reference C implementation, Ubuntu 26.04's argon2 0~20190702+dfsg-5 in
// a throwaway container: printf '%s' <password> | argon2 <salt> -id -t <t> -k <m> -p <p> -l <bytes> -e. The
// passwords and salts are fictional.
var referenceVectors = []struct {
	password, salt, phc string
	current             bool // made with Default, 16-byte salt and 32-byte output
}{
	{"fictional correct horse battery staple", "fictional-salt-1",
		"$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMQ$FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z38", true},
	// UTF-8 already in NFKC: precomposed letters, sharp s, CJK and a check mark.
	{"fictional p\u00e4ssw\u00f6rd \u00df \u5bc6\u7801 \u2713", "fictional-salt-2",
		"$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMg$CVjVdbVys1bYIn/OxA7X2U0/9fN/1B659fYMf3i8x84", true},
	{"fictional older hash parameters", "fictional-salt-3",
		"$argon2id$v=19$m=47104,t=1,p=1$ZmljdGlvbmFsLXNhbHQtMw$iUeQC7EmawL8h3G2zIZwa8VdnA4TYsiBkGpqdupJrB0", false},
	{"fictional longer salt and hash", "fictional-salt-for-a-longer-run!",
		"$argon2id$v=19$m=19456,t=2,p=2$ZmljdGlvbmFsLXNhbHQtZm9yLWEtbG9uZ2VyLXJ1biE$lR2/XDj2jMR1h8uw6HffCbWBIIg9LzdCzG9TKrP0mSSdP9lv8jffUlsA6heauIPIVMYdqwBieSNBIlAIVhbf0A", false},
}

// cheap keeps the tests fast where the cost does not matter; only these tests can choose it.
var cheap = Params{Memory: 64, Time: 1, Threads: 1}

func TestTheReferenceImplementationsAnswers(t *testing.T) {
	h := New(4)
	ctx := context.Background()
	for _, v := range referenceVectors {
		if v.current {
			got, err := h.hash(ctx, v.password, []byte(v.salt))
			if err != nil || got != v.phc {
				t.Errorf("hash of %q: %q, %v; want %q", v.salt, got, err, v.phc)
			}
		}
		ok, rehash, err := h.Verify(ctx, v.password, v.phc)
		if err != nil || !ok || rehash == v.current {
			t.Errorf("verify %q: ok %v, rehash %v, %v", v.salt, ok, rehash, err)
		}
		if ok, _, err := h.Verify(ctx, v.password+"!", v.phc); err != nil || ok {
			t.Errorf("a wrong password for %q: ok %v, %v", v.salt, ok, err)
		}
	}
}

func TestHashAndVerify(t *testing.T) {
	h := newHasher(2, cheap)
	ctx := context.Background()
	const secret = "fictional round trip secret"
	first, err := h.Hash(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	second, _ := h.Hash(ctx, secret)
	if first == second || !strings.HasPrefix(first, "$argon2id$v=19$m=64,t=1,p=1$") || strings.Contains(first, secret) {
		t.Errorf("two hashes of one password: %q, %q", first, second)
	}
	for _, c := range []struct {
		password   string
		ok, rehash bool
		stored     string
	}{
		{secret, true, false, first},
		{secret, true, false, second},
		{"fictional round trip secreT", false, false, first},
		{"", false, false, first},
		// A hash with other parameters still verifies, and is to be written again with the current ones.
		{referenceVectors[0].password, true, true, referenceVectors[0].phc},
	} {
		ok, rehash, err := h.Verify(ctx, c.password, c.stored)
		if err != nil || ok != c.ok || rehash != c.rehash {
			t.Errorf("verify %q: ok %v rehash %v %v, want ok %v rehash %v", c.password, ok, rehash, err, c.ok, c.rehash)
		}
	}
}

// TestOneSpellingOfEachPassword: NFKC makes a composed and a decomposed letter, and full-width and plain letters,
// the same password.
func TestOneSpellingOfEachPassword(t *testing.T) {
	h := newHasher(1, cheap)
	ctx := context.Background()
	for _, pair := range [][2]string{
		{"fictional caf\u00e9 terrace", "fictional cafe\u0301 terrace"},
		{"fictional \uff21\uff22\uff23 wing", "fictional ABC wing"},
	} {
		stored, err := h.Hash(ctx, pair[0])
		if err != nil {
			t.Fatal(err)
		}
		if ok, _, err := h.Verify(ctx, pair[1], stored); err != nil || !ok {
			t.Errorf("%q and %q differ: %v", pair[0], pair[1], err)
		}
	}
}

func TestStoredHashesOutsideTheLimitsAreRefused(t *testing.T) {
	h := newHasher(1, cheap)
	good := referenceVectors[0].phc
	salt := "$ZmljdGlvbmFsLXNhbHQtMQ$"
	key := "FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z38"
	for name, stored := range map[string]string{
		"empty":                   "",
		"argon2i":                 strings.Replace(good, "$argon2id$", "$argon2i$", 1),
		"argon2d":                 strings.Replace(good, "$argon2id$", "$argon2d$", 1),
		"version 16":              strings.Replace(good, "$v=19$", "$v=16$", 1),
		"no version":              "$argon2id$m=65536,t=3,p=4" + salt + key,
		"a field more":            good + "$x",
		"space before":            " " + good,
		"parameters out of order": "$argon2id$v=19$t=3,m=65536,p=4" + salt + key,
		"a parameter more":        "$argon2id$v=19$m=65536,t=3,p=4,keyid=1" + salt + key,
		"a leading zero":          "$argon2id$v=19$m=065536,t=3,p=4" + salt + key,
		"a sign":                  "$argon2id$v=19$m=+65536,t=3,p=4" + salt + key,
		"memory over 256 MiB":     "$argon2id$v=19$m=262145,t=3,p=4" + salt + key,
		"memory under 8 per lane": "$argon2id$v=19$m=31,t=3,p=4" + salt + key,
		"no pass":                 "$argon2id$v=19$m=65536,t=0,p=4" + salt + key,
		"11 passes":               "$argon2id$v=19$m=65536,t=11,p=4" + salt + key,
		"no lane":                 "$argon2id$v=19$m=65536,t=3,p=0" + salt + key,
		"17 lanes":                "$argon2id$v=19$m=65536,t=3,p=17" + salt + key,
		"lanes over 255":          "$argon2id$v=19$m=65536,t=3,p=260" + salt + key,
		"an 8-byte salt":          "$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFs$" + key,
		"a padded salt":           "$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMQ==$" + key,
		"a URL-safe salt":         "$argon2id$v=19$m=65536,t=3,p=4$ZmljdGlvbmFsLXNhbHQtMQ$" + strings.ReplaceAll(key, "/", "_"),
		"a 16-byte output":        "$argon2id$v=19$m=65536,t=3,p=4" + salt + "FHshlkS/++Tc2RTAKfm3sA",
		"a second spelling":       "$argon2id$v=19$m=65536,t=3,p=4" + salt + "FHshlkS/++Tc2RTAKfm3sMjiRKy+61HUt0yoq0m/z39",
	} {
		_, _, err := h.Verify(context.Background(), referenceVectors[0].password, stored)
		if !errors.Is(err, ErrStoredHash) {
			t.Errorf("%s: %v", name, err)
		} else if stored != "" && strings.Contains(err.Error(), stored) {
			t.Errorf("%s: the error repeats the hash", name)
		}
	}
	if hashes := h.hashes.Load(); hashes != 0 {
		t.Errorf("%d hashes computed for refused stored hashes", hashes)
	}
}

func TestAnOverlongInputIsNotHashed(t *testing.T) {
	h := newHasher(1, cheap)
	long := strings.Repeat("\u00e9", MaxInputBytes/2+1)
	if _, err := h.Hash(context.Background(), long); !errors.Is(err, ErrTooLong) {
		t.Errorf("hash: %v", err)
	}
	if _, _, err := h.Verify(context.Background(), long, referenceVectors[0].phc); !errors.Is(err, ErrTooLong) {
		t.Errorf("verify: %v", err)
	}
	if h.hashes.Load() != 0 {
		t.Error("an overlong input was hashed")
	}
}

// TestAtMostTheLimitAtOnce: with every slot taken, a hash waits and is counted, a cancelled wait gives up without
// holding a slot, and a freed slot lets the waiting hash run.
func TestAtMostTheLimitAtOnce(t *testing.T) {
	h := newHasher(4, cheap)
	for i := 0; i < 4; i++ {
		h.slots <- struct{}{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := h.Hash(ctx, "fictional waiting secret"); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled wait: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := h.Hash(context.Background(), "fictional waiting secret")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a fifth hash ran with four slots taken: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	<-h.slots
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting hash did not run when a slot was freed")
	}
	var metrics bytes.Buffer
	h.WriteMetrics(&metrics)
	for _, want := range []string{
		"isp_api_password_hashes_limit 4\n", "isp_api_password_hashes_in_flight 0\n",
		"isp_api_password_hash_waits_total 2\n", "isp_api_password_hashes_total 1\n",
	} {
		if !strings.Contains(metrics.String(), want) {
			t.Errorf("metrics have no %q:\n%s", strings.TrimSpace(want), metrics.String())
		}
	}
	if len(h.slots) != 3 {
		t.Errorf("%d slots taken, want the 3 still held by the test", len(h.slots))
	}
}

func TestNewHasherUsesTheRecommendedSetting(t *testing.T) {
	h := New(0)
	if h.params != (Params{Memory: 65536, Time: 3, Threads: 4}) || cap(h.slots) != 1 {
		t.Errorf("params %+v, %d at once", h.params, cap(h.slots))
	}
}

// BenchmarkTheRecommendedSetting measures one hash at the Default setting. ADR 0031 targets 0.2 to 0.5 s on the
// server; the pilot's own figure comes from isp_api_password_hash_seconds_total over isp_api_password_hashes_total.
func BenchmarkTheRecommendedSetting(b *testing.B) {
	h := New(1)
	for b.Loop() {
		if _, err := h.Hash(context.Background(), "fictional benchmark secret"); err != nil {
			b.Fatal(err)
		}
	}
}
