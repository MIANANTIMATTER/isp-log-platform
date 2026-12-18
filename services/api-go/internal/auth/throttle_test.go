package auth

import (
	"fmt"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/audit"
)

// testClock is a clock that moves only when told.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func testThrottle() (*throttle, *testClock) {
	c := &testClock{t: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}
	return newThrottle(c.now), c
}

var here, there = netip.MustParseAddr("198.51.100.7"), netip.MustParseAddr("198.51.100.8")

// elsewhere is a client address of its own for each i.
func elsewhere(i int) netip.Addr { return netip.AddrFrom4([4]byte{192, 0, 2, byte(i)}) }

// fail lets an attempt in and keeps its failure, answering whether it locked the username.
func fail(t *testing.T, th *throttle, username string, client netip.Addr) bool {
	t.Helper()
	at, wait := th.admit(username, client, false)
	if at == nil {
		t.Fatalf("%s from %s must wait %v", username, client, wait)
	}
	return at.failed()
}

// waits is how long an attempt must wait now; one let in is taken back.
func waits(th *throttle, username string, client netip.Addr) time.Duration {
	at, wait := th.admit(username, client, false)
	if at != nil {
		at.abandoned()
	}
	return wait
}

// failTimes fails n times from addresses of their own, each after any wait.
func failTimes(t *testing.T, th *throttle, clock *testClock, username string, n int) {
	t.Helper()
	for i := range n {
		clock.add(waits(th, username, elsewhere(200)))
		fail(t, th, username, elsewhere(100+i))
	}
}

// TestAUsernameWaitsThenIsLocked: 4 failures are free; after the 5th each attempt waits 1, 2, 4, 8 and 16 s; the
// 10th locks the username for 15 minutes, from any address; then every failure has left the window.
func TestAUsernameWaitsThenIsLocked(t *testing.T) {
	th, clock := testThrottle()
	for i := range 4 {
		fail(t, th, "fictional.user.1", elsewhere(i))
	}
	if w := waits(th, "fictional.user.1", elsewhere(50)); w != 0 {
		t.Fatalf("after 4 failures: %v", w)
	}
	fail(t, th, "fictional.user.1", elsewhere(4))
	for i, seconds := range []time.Duration{1, 2, 4, 8, 16} {
		want := seconds * time.Second
		if w := waits(th, "fictional.user.1", elsewhere(60+i)); w != want {
			t.Errorf("after %d failures: %v, want %v", 5+i, w, want)
		}
		clock.add(want - time.Millisecond)
		if w := waits(th, "fictional.user.1", elsewhere(70+i)); w != time.Millisecond {
			t.Errorf("after %d failures, a moment early: %v", 5+i, w)
		}
		clock.add(time.Millisecond)
		if locked := fail(t, th, "fictional.user.1", elsewhere(5+i)); locked != (i == 4) {
			t.Errorf("failure %d locked: %t", 6+i, locked)
		}
	}
	if w := waits(th, "fictional.user.1", elsewhere(80)); w != lockFor {
		t.Errorf("locked: %v", w)
	}
	if w := waits(th, "fictional.user.2", elsewhere(81)); w != 0 {
		t.Errorf("another username: %v", w)
	}
	clock.add(lockFor - time.Second)
	if w := waits(th, "fictional.user.1", elsewhere(82)); w != time.Second {
		t.Errorf("a second before the lock ends: %v", w)
	}
	clock.add(time.Second)
	for i := range 4 {
		fail(t, th, "fictional.user.1", elsewhere(90+i))
	}
	if w := waits(th, "fictional.user.1", elsewhere(83)); w != 0 {
		t.Errorf("4 failures after the lock: %v", w)
	}
	if _, _, locks, _ := th.counts(); locks != 1 {
		t.Errorf("%d locks", locks)
	}
}

// TestAnAddressWaitsUpToAMinute: whatever the usernames, an address waits 1 s after its 5th failure, doubling up to
// 60 s, and is never locked; another address does not wait.
func TestAnAddressWaitsUpToAMinute(t *testing.T) {
	th, clock := testThrottle()
	user := func(i int) string { return fmt.Sprintf("fictional.user.%d", i) }
	for i := range 5 {
		fail(t, th, user(i), here)
	}
	for i, seconds := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60, 60} {
		if w := waits(th, user(100+i), here); w != seconds*time.Second {
			t.Errorf("after %d failures: %v", 5+i, w)
		}
		clock.add(seconds * time.Second)
		if fail(t, th, user(5+i), here) {
			t.Errorf("failure %d locked a username", 6+i)
		}
	}
	if w := waits(th, user(200), there); w != 0 {
		t.Errorf("another address: %v", w)
	}
}

// TestFailuresLeaveTheWindow: a failure counts for 15 minutes.
func TestFailuresLeaveTheWindow(t *testing.T) {
	th, clock := testThrottle()
	for range 4 {
		fail(t, th, "fictional.user.1", here)
	}
	clock.add(throttleWindow - time.Nanosecond)
	fail(t, th, "fictional.user.1", here)
	if w := waits(th, "fictional.user.1", here); w != time.Second {
		t.Errorf("5 failures within the window: %v", w)
	}
	clock.add(time.Nanosecond)
	if w := waits(th, "fictional.user.1", here); w != 0 {
		t.Errorf("4 of them out of the window: %v", w)
	}
}

// TestASuccessClearsItsUsernameNotItsAddress: or one account's login would clear the guesses at another.
func TestASuccessClearsItsUsernameNotItsAddress(t *testing.T) {
	th, _ := testThrottle()
	for range 4 {
		fail(t, th, "fictional.user.1", here)
	}
	at, _ := th.admit("fictional.user.1", here, false)
	at.succeeded()
	for i := range 4 {
		fail(t, th, "fictional.user.1", elsewhere(i))
	}
	if w := waits(th, "fictional.user.1", elsewhere(10)); w != 0 {
		t.Errorf("the username kept its failures: %v", w)
	}
	fail(t, th, "fictional.user.2", here)
	if w := waits(th, "fictional.user.3", here); w != time.Second {
		t.Errorf("the address lost its failures, or kept the success's: %v", w)
	}
}

// TestAttemptsAtOnceCannotPassTheLimit: each attempt is counted when let in, so 50 at once let only 5 in.
func TestAttemptsAtOnceCannotPassTheLimit(t *testing.T) {
	th, _ := testThrottle()
	var wg sync.WaitGroup
	var in atomic.Int32
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if at, _ := th.admit("fictional.user.1", elsewhere(i), false); at != nil {
				in.Add(1)
			}
		}()
	}
	wg.Wait()
	if in.Load() != backoffAfter {
		t.Errorf("%d let in", in.Load())
	}
}

// TestAnAbandonedAttemptIsTakenBack: an attempt that ended without an answer about the secret counts for nothing,
// and undoes the lock it made.
func TestAnAbandonedAttemptIsTakenBack(t *testing.T) {
	th, clock := testThrottle()
	failTimes(t, th, clock, "fictional.user.1", 9)
	clock.add(waits(th, "fictional.user.1", here))
	at, _ := th.admit("fictional.user.1", here, false) // the 10th: it locks
	if w := waits(th, "fictional.user.1", there); w != lockFor {
		t.Fatalf("not locked while the 10th is checked: %v", w)
	}
	at.abandoned()
	if w := waits(th, "fictional.user.1", there); w != 0 {
		t.Errorf("the abandoned attempt still counts: %v", w)
	}
	fail(t, th, "fictional.user.2", here) // the address counts it, not the abandoned one
	if w := waits(th, "fictional.user.3", here); w != 0 {
		t.Errorf("the address kept the abandoned attempt: %v", w)
	}
}

// TestATokenGoesOnWhileItsUsernameWaits: a secret in a token's form is let in, as a token only, while its username
// is locked, never while its address waits; one that succeeds clears the username.
func TestATokenGoesOnWhileItsUsernameWaits(t *testing.T) {
	th, clock := testThrottle()
	failTimes(t, th, clock, "fictional.admin", lockAfter)
	if at, wait := th.admit("fictional.admin", there, false); at != nil || wait != lockFor {
		t.Fatalf("a password while locked: %v %v", at, wait)
	}
	at, wait := th.admit("fictional.admin", there, true)
	if at == nil || !at.tokenOnly || wait != 0 {
		t.Fatalf("a token while locked: %v %v", at, wait)
	}
	at.succeeded()
	if at, _ := th.admit("fictional.admin", there, false); at == nil || at.tokenOnly {
		t.Errorf("the token's success did not clear the username: %v", at)
	}
	for i := range 5 {
		fail(t, th, fmt.Sprintf("fictional.user.%d", i), here)
	}
	if at, wait := th.admit("fictional.other", here, true); at != nil || wait != time.Second {
		t.Errorf("a token from an address that waits: %v %v", at, wait)
	}
}

// TestTheKeys: a username's key is an HMAC under a key of each process's own, and the username exactly as typed, as
// the account is looked up; an IPv6 client is keyed by its /64.
func TestTheKeys(t *testing.T) {
	a, _ := testThrottle()
	b, _ := testThrottle()
	if a.userKey("fictional.user.1") == b.userKey("fictional.user.1") {
		t.Error("two processes have the same key")
	}
	if a.userKey("fictional.user.1") != a.userKey("fictional.user.1") || a.userKey("fictional.user.1") == a.userKey("FICTIONAL.USER.1") {
		t.Error("a username's key")
	}
	for _, c := range []struct{ a, b string }{
		{"2001:db8::1", "2001:db8::ffff:1"},
		{"2001:db8::1", "2001:db8::1%eth0"},
		{"198.51.100.7", "198.51.100.7"},
	} {
		if addrKey(netip.MustParseAddr(c.a)) != addrKey(netip.MustParseAddr(c.b)) {
			t.Errorf("%s and %s are two keys", c.a, c.b)
		}
	}
	for _, c := range []struct{ a, b string }{
		{"2001:db8::1", "2001:db8:0:1::1"},
		{"198.51.100.7", "198.51.100.8"},
	} {
		if addrKey(netip.MustParseAddr(c.a)) == addrKey(netip.MustParseAddr(c.b)) {
			t.Errorf("%s and %s are one key", c.a, c.b)
		}
	}
	if addrKey(netip.Addr{}) != (netip.Prefix{}) {
		t.Error("no address")
	}
}

// TestAFullTableForgetsAKey: beyond its room a random key is forgotten, and counted; then the sweep forgets the
// records that hold nothing.
func TestAFullTableForgetsAKey(t *testing.T) {
	th, clock := testThrottle()
	th.max = 3
	for i := range 5 {
		fail(t, th, fmt.Sprintf("fictional.user.%d", i), elsewhere(i))
	}
	if users, addrs, _, evicted := th.counts(); users != 3 || addrs != 3 || evicted != 4 {
		t.Errorf("%d usernames, %d addresses, %d forgotten", users, addrs, evicted)
	}
	clock.add(throttleWindow)
	fail(t, th, "fictional.user.9", elsewhere(9))
	if users, addrs, _, _ := th.counts(); users != 1 || addrs != 1 {
		t.Errorf("after the sweep: %d usernames, %d addresses", users, addrs)
	}
}

// TestRetryAfter: the wait in whole seconds, rounded up.
func TestRetryAfter(t *testing.T) {
	h := offline(t)
	for _, c := range []struct {
		wait time.Duration
		want string
	}{{time.Nanosecond, "1"}, {time.Second, "1"}, {1200 * time.Millisecond, "2"}, {lockFor, "900"}} {
		rec := httptest.NewRecorder()
		h.tooMany(rec, httptest.NewRequest("POST", LoginPath, nil), c.wait, &h.logins[loginThrottled],
			audit.LoginFailed, "", "fictional.user")
		if rec.Code != 429 || rec.Header().Get("Retry-After") != c.want || errorCode(t, rec) != "too_many_attempts" {
			t.Errorf("%v: %d %q %s", c.wait, rec.Code, rec.Header().Get("Retry-After"), rec.Body)
		}
	}
	if h.logins[loginThrottled].Load() != 4 {
		t.Errorf("%d counted", h.logins[loginThrottled].Load())
	}
}
