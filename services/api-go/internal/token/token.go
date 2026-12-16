// Package token makes isp-api's bearer secrets: one-time tokens (migration 18) and session tokens (migration 19).
// Each is Bytes random bytes written as unpadded URL-safe Base64, Length characters; the database keeps only the
// SHA-256 of that text, so reading a table gives no usable token.
package token

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
)

const (
	// Bytes is a token's randomness.
	Bytes = 32
	// Length is the length of its text.
	Length = 43
)

// New makes a token's text and the SHA-256 that is kept.
func New() (string, []byte, error) {
	b, err := Random(Bytes)
	if err != nil {
		return "", nil, err
	}
	text := base64.RawURLEncoding.EncodeToString(b)
	return text, Sum(text), nil
}

// Random reads n random bytes, such as a session's CSRF secret.
func Random(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return nil, errors.New("no random bytes could be read")
	}
	return b, nil
}

// Sum is the SHA-256 kept for a token's text.
func Sum(text string) []byte {
	sum := sha256.Sum256([]byte(text))
	return sum[:]
}

// Valid says whether text has a token's form: Length characters that decode strictly to Bytes bytes. Anything else
// (a cookie someone made up, a truncated paste) is refused without a database query.
func Valid(text string) bool {
	if len(text) != Length {
		return false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(text)
	return err == nil && len(b) == Bytes
}
