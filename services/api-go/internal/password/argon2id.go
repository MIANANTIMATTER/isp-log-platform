// Package password hashes and checks isp-api's account passwords (ADR 0031, decisions 1 and 2): Argon2id with RFC
// 9106's second recommended setting, stored as a PHC string, with a bound on how many hashes run at once. Nothing
// here logs, and no error holds a password or a hash.
package password

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/argon2"
	"golang.org/x/text/unicode/norm"
)

// Params are Argon2id's costs.
type Params struct {
	Memory  uint32 // KiB
	Time    uint32 // passes
	Threads uint8  // lanes
}

// Default is RFC 9106's second recommended setting (section 4): 64 MiB, 3 passes, 4 lanes. Every new hash uses it,
// and a stored hash made with anything else is written again at the next successful login.
var Default = Params{Memory: 64 * 1024, Time: 3, Threads: 4}

const (
	// SaltBytes and KeyBytes are the sizes of a new hash's salt and output.
	SaltBytes = 16
	KeyBytes  = 32
	// MaxInputBytes bounds what is hashed: 128 characters (the rules' maximum) of at most 4 bytes each. A longer
	// input is refused before any hashing.
	MaxInputBytes = 512

	// The ceilings on a stored hash's parameters. A row changed in the database must not make one login take more
	// than 256 MiB or 10 passes.
	maxMemory  = 256 * 1024
	maxTime    = 10
	maxThreads = 16
	// The accepted salt and output sizes of a stored hash.
	minSalt, maxSalt = 16, 64
	minKey, maxKey   = 32, 64
)

var (
	// ErrTooLong is an input over MaxInputBytes.
	ErrTooLong = errors.New("the password is longer than any accepted password")
	// ErrStoredHash is a stored hash that is not one this package writes or accepts. It names no part of the hash.
	ErrStoredHash = errors.New("the stored password hash is not a valid Argon2id hash within the accepted limits")
)

// b64 is PHC's encoding: standard Base64 without padding, and strict, so one stored hash has one spelling.
var b64 = base64.RawStdEncoding.Strict()

// Hasher computes Argon2id hashes, at most a fixed number at once (api.password_hashes_at_once), and counts them
// for /metrics.
type Hasher struct {
	params   Params
	slots    chan struct{}
	inFlight atomic.Int64
	waits    atomic.Uint64
	hashes   atomic.Uint64
	nanos    atomic.Uint64
}

// New returns a Hasher with the Default parameters and room for atOnce hashes at once.
func New(atOnce int) *Hasher { return newHasher(atOnce, Default) }

func newHasher(atOnce int, params Params) *Hasher {
	if atOnce < 1 {
		atOnce = 1
	}
	return &Hasher{params: params, slots: make(chan struct{}, atOnce)}
}

// Hash returns the PHC string of a new hash of password with a random salt. It waits for a free slot, or until
// ctx ends.
func (h *Hasher) Hash(ctx context.Context, password string) (string, error) {
	salt := make([]byte, SaltBytes)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return "", errors.New("no random salt could be read")
	}
	return h.hash(ctx, password, salt)
}

func (h *Hasher) hash(ctx context.Context, password string, salt []byte) (string, error) {
	input, err := normalized(password)
	if err != nil {
		return "", err
	}
	key, err := h.compute(ctx, input, salt, h.params, KeyBytes)
	if err != nil {
		return "", err
	}
	return encode(h.params, salt, key), nil
}

// Verify reports whether password matches stored, a PHC string, and whether stored should be replaced by a new
// hash because it was made with other parameters than the current ones. It waits for a free slot, or until ctx
// ends.
func (h *Hasher) Verify(ctx context.Context, password, stored string) (ok, rehash bool, err error) {
	input, err := normalized(password)
	if err != nil {
		return false, false, err
	}
	params, salt, want, err := decode(stored)
	if err != nil {
		return false, false, err
	}
	got, err := h.compute(ctx, input, salt, params, uint32(len(want)))
	if err != nil {
		return false, false, err
	}
	ok = subtle.ConstantTimeCompare(got, want) == 1
	rehash = params != h.params || len(salt) != SaltBytes || len(want) != KeyBytes
	return ok, rehash, nil
}

// compute runs one Argon2id hash in a slot.
func (h *Hasher) compute(ctx context.Context, input, salt []byte, p Params, keyLen uint32) ([]byte, error) {
	select {
	case h.slots <- struct{}{}:
	default:
		h.waits.Add(1)
		select {
		case h.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	h.inFlight.Add(1)
	defer func() {
		h.inFlight.Add(-1)
		<-h.slots
	}()
	start := time.Now()
	key := argon2.IDKey(input, salt, p.Time, p.Memory, p.Threads, keyLen)
	h.nanos.Add(uint64(time.Since(start)))
	h.hashes.Add(1)
	return key, nil
}

// WriteMetrics writes the hasher's series for /metrics.
func (h *Hasher) WriteMetrics(w io.Writer) {
	fmt.Fprintf(w, "isp_api_password_hashes_limit %d\n", cap(h.slots))
	fmt.Fprintf(w, "isp_api_password_hashes_in_flight %d\n", h.inFlight.Load())
	fmt.Fprintf(w, "isp_api_password_hash_waits_total %d\n", h.waits.Load())
	fmt.Fprintf(w, "isp_api_password_hashes_total %d\n", h.hashes.Load())
	fmt.Fprintf(w, "isp_api_password_hash_seconds_total %.3f\n", float64(h.nanos.Load())/1e9)
}

// normalized is the bytes that are hashed: the password in Unicode NFKC, as NIST SP 800-63B asks, so the same
// password typed on two keyboards gives the same hash.
func normalized(password string) ([]byte, error) {
	if len(password) > MaxInputBytes {
		return nil, ErrTooLong
	}
	return []byte(norm.NFKC.String(password)), nil
}

// encode writes the PHC string: $argon2id$v=19$m=<KiB>,t=<passes>,p=<lanes>$<salt>$<hash>.
func encode(p Params, salt, key []byte) string {
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, p.Memory, p.Time, p.Threads,
		b64.EncodeToString(salt), b64.EncodeToString(key))
}

// decode reads a PHC string as encode writes it, and refuses anything else: another algorithm or version,
// parameters out of order or beyond the ceilings, a salt or output of another size, or a second spelling.
func decode(stored string) (Params, []byte, []byte, error) {
	fields := strings.Split(stored, "$")
	if len(fields) != 6 || fields[0] != "" || fields[1] != "argon2id" || fields[2] != "v="+strconv.Itoa(argon2.Version) {
		return Params{}, nil, nil, ErrStoredHash
	}
	var values [3]uint64
	parts := strings.Split(fields[3], ",")
	if len(parts) != 3 {
		return Params{}, nil, nil, ErrStoredHash
	}
	for i, name := range []string{"m=", "t=", "p="} {
		digits, found := strings.CutPrefix(parts[i], name)
		v, err := strconv.ParseUint(digits, 10, 32)
		if !found || err != nil || strconv.FormatUint(v, 10) != digits {
			return Params{}, nil, nil, ErrStoredHash
		}
		values[i] = v
	}
	p := Params{Memory: uint32(values[0]), Time: uint32(values[1]), Threads: uint8(values[2])}
	if values[2] < 1 || values[2] > maxThreads || values[1] < 1 || values[1] > maxTime ||
		values[0] < 8*values[2] || values[0] > maxMemory {
		return Params{}, nil, nil, ErrStoredHash
	}
	salt, err := b64.DecodeString(fields[4])
	if err != nil || len(salt) < minSalt || len(salt) > maxSalt {
		return Params{}, nil, nil, ErrStoredHash
	}
	key, err := b64.DecodeString(fields[5])
	if err != nil || len(key) < minKey || len(key) > maxKey {
		return Params{}, nil, nil, ErrStoredHash
	}
	return p, salt, key, nil
}
