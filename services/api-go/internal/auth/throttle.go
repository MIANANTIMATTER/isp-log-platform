package auth

// Throttling and lockout of password checks (ADR 0031 decision 5, part 2.4b4b). Failures are counted per username
// and per client address over 15 minutes. From the 5th, each further attempt waits: 1 s after the 5th failure,
// doubling after each one up to 60 s. A username's 10th failure locks it for 15 minutes; an address only waits,
// because colleagues behind one NAT share it. A refused attempt is answered at once, without reading the account
// or computing a hash, and is not counted.
//
// An attempt is counted as a failure when it is let in, and the count is taken back if it succeeds, so that logins
// at once cannot get past the limit. A success clears its username, never its address, or one account's login
// would clear the guesses at another. While a username waits or is locked, a secret in a one-time token's form is
// still checked, as a token only: a locked account can be recovered with `isp-api bootstrap-admin --recover`.
//
// The table is in memory: a restart clears it. It holds no username, only an HMAC of it under a key made at start,
// because people type passwords into that field. Every failure costs a hash, so the table cannot grow faster than
// api.password_hashes_at_once hashes; beyond throttleKeys keys of a kind a random one is forgotten, and counted.

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"net/netip"
	"sync"
	"time"
)

const (
	throttleWindow = 15 * time.Minute
	backoffAfter   = 5 // failures in the window before each further attempt waits
	firstBackoff   = time.Second
	longestBackoff = 60 * time.Second
	lockAfter      = 10 // a username's failures in the window that lock it
	lockFor        = 15 * time.Minute
	// keptFailures is enough to reach the longest wait: 1 s doubled 6 times is 64 s.
	keptFailures = backoffAfter + 6
	throttleKeys = 100_000
	sweepEvery   = time.Minute
)

// record is one key's failures in the window, oldest first, as nanoseconds since the throttle started (a monotonic
// clock), and the end of its lock.
type record struct {
	failures    [keptFailures]int64
	n           int
	lockedUntil int64
}

// prune forgets the failures that have left the window.
func (r *record) prune(now int64) {
	i := 0
	for i < r.n && r.failures[i] <= now-int64(throttleWindow) {
		i++
	}
	copy(r.failures[:], r.failures[i:r.n])
	r.n -= i
}

// add counts a failure at now; beyond keptFailures the oldest is forgotten, which changes no wait.
func (r *record) add(now int64) {
	if r.n == keptFailures {
		copy(r.failures[:], r.failures[1:])
		r.n--
	}
	r.failures[r.n] = now
	r.n++
}

// remove takes back one failure at t, if it is still counted.
func (r *record) remove(t int64) {
	for i := r.n - 1; i >= 0; i-- {
		if r.failures[i] == t {
			copy(r.failures[i:], r.failures[i+1:r.n])
			r.n--
			return
		}
	}
}

// wait is how long the key must wait at now, for its lock or for the backoff after its latest failure; 0 for none.
func (r *record) wait(now int64) time.Duration {
	if r == nil {
		return 0
	}
	r.prune(now)
	w := time.Duration(r.lockedUntil - now)
	if r.n >= backoffAfter {
		backoff := min(firstBackoff<<(r.n-backoffAfter), longestBackoff)
		w = max(w, time.Duration(r.failures[r.n-1]+int64(backoff)-now))
	}
	return max(w, 0)
}

// throttle is the table of failures.
type throttle struct {
	mu      sync.Mutex
	key     []byte
	clock   func() time.Time
	started time.Time
	swept   int64
	users   map[[sha256.Size]byte]*record
	addrs   map[netip.Prefix]*record
	max     int // keys of each kind
	locks   uint64
	evicted uint64
}

func newThrottle(clock func() time.Time) *throttle {
	key := make([]byte, 32)
	_, _ = rand.Read(key) // crypto/rand.Read never fails (Go 1.24 and later)
	return &throttle{key: key, clock: clock, started: clock(), users: map[[sha256.Size]byte]*record{},
		addrs: map[netip.Prefix]*record{}, max: throttleKeys}
}

func (t *throttle) now() int64 { return int64(t.clock().Sub(t.started)) }

// userKey is the username's HMAC.
func (t *throttle) userKey(username string) [sha256.Size]byte {
	m := hmac.New(sha256.New, t.key)
	m.Write([]byte(username))
	var k [sha256.Size]byte
	m.Sum(k[:0])
	return k
}

// addrKey is the client's address, and an IPv6 one's /64, which one host can hold whole.
func addrKey(a netip.Addr) netip.Prefix {
	a = a.WithZone("")
	bits := 32
	if a.Is6() {
		bits = 64
	}
	p, _ := a.Prefix(bits) // the zero Prefix for no address
	return p
}

// sweep forgets the records that hold nothing, at most once every sweepEvery.
func (t *throttle) sweep(now int64) {
	if now-t.swept < int64(sweepEvery) {
		return
	}
	t.swept = now
	for k, r := range t.users {
		if r.wait(now) == 0 && r.n == 0 {
			delete(t.users, k)
		}
	}
	for k, r := range t.addrs {
		if r.wait(now) == 0 && r.n == 0 {
			delete(t.addrs, k)
		}
	}
}

// remember answers k's record, adding one when there is none; a full table first forgets a random key.
func remember[K comparable](t *throttle, m map[K]*record, k K) *record {
	if r := m[k]; r != nil {
		return r
	}
	if len(m) >= t.max {
		for old := range m {
			delete(m, old)
			break
		}
		t.evicted++
	}
	r := &record{}
	m[k] = r
	return r
}

// attempt is a password check the throttle let in, counted as a failure until succeeded or abandoned.
type attempt struct {
	t         *throttle
	user      [sha256.Size]byte
	addr      netip.Prefix
	at        int64
	tokenOnly bool  // the username had to wait: only a one-time token may be checked
	locks     bool  // counting it locked the username
	before    int64 // the username's lock before it
}

// admit lets a password check for username from client go on, or answers how long it must wait first. While the
// username must wait, a secret in a token's form (tokenForm) still goes on, as a token only.
func (t *throttle) admit(username string, client netip.Addr, tokenForm bool) (*attempt, time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.sweep(now)
	uk, ak := t.userKey(username), addrKey(client)
	waitUser, waitAddr := t.users[uk].wait(now), t.addrs[ak].wait(now)
	if waitAddr > 0 || (waitUser > 0 && !tokenForm) {
		if tokenForm {
			return nil, waitAddr
		}
		return nil, max(waitUser, waitAddr)
	}
	u, a := remember(t, t.users, uk), remember(t, t.addrs, ak)
	at := &attempt{t: t, user: uk, addr: ak, at: now, tokenOnly: waitUser > 0, before: u.lockedUntil}
	u.add(now)
	a.add(now)
	if u.n >= lockAfter {
		u.lockedUntil = now + int64(lockFor)
		at.locks = at.before <= now
	}
	return at, 0
}

// failed keeps the attempt's failure, and answers whether it locked the username.
func (at *attempt) failed() bool {
	t := at.t
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.users[at.user]
	locked := at.locks && u != nil && u.lockedUntil > t.now()
	if locked {
		t.locks++
	}
	return locked
}

// succeeded clears the username's failures and lock, and takes back the attempt's failure at the address.
func (at *attempt) succeeded() {
	t := at.t
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.users, at.user)
	if a := t.addrs[at.addr]; a != nil {
		a.remove(at.at)
	}
}

// abandoned takes back the attempt's failure and the lock it made: it ended without an answer about the secret (the
// account database could not be used, or the platform had as many sessions as it allows).
func (at *attempt) abandoned() {
	t := at.t
	t.mu.Lock()
	defer t.mu.Unlock()
	if u := t.users[at.user]; u != nil {
		u.remove(at.at)
		if at.locks {
			u.lockedUntil = at.before
		}
	}
	if a := t.addrs[at.addr]; a != nil {
		a.remove(at.at)
	}
}

// counts answers the keys held now of each kind, the locks made and the keys forgotten for room, for /metrics.
func (t *throttle) counts() (users, addrs int, locks, evicted uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.users), len(t.addrs), t.locks, t.evicted
}
