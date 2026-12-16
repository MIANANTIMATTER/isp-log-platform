package token

import (
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"testing"
)

func TestATokenIsRandomAndOnlyItsHashIsKept(t *testing.T) {
	first, sum, err := New()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(first)
	if err != nil || len(first) != Length || len(raw) != Bytes || !Valid(first) {
		t.Fatalf("the token: %d characters, %d bytes: %v", len(first), len(raw), err)
	}
	if want := sha256.Sum256([]byte(first)); string(sum) != string(want[:]) || string(Sum(first)) != string(want[:]) {
		t.Error("the kept hash is not the SHA-256 of the token's text")
	}
	second, _, _ := New()
	if second == first {
		t.Error("two tokens are the same")
	}
	secret, err := Random(32)
	if err != nil || len(secret) != 32 {
		t.Errorf("a secret: %d bytes, %v", len(secret), err)
	}
}

func TestOnlyATokensFormIsValid(t *testing.T) {
	good, _, _ := New()
	for _, text := range []string{
		"",
		good[:42],
		good + "A",
		strings.Repeat("A", 42) + "B", // 43 characters whose last one has bits that strict decoding refuses
		strings.Repeat("+", 43),       // the standard alphabet, not the URL-safe one
		good[:42] + "=",
		good[:20] + " " + good[21:],
		good[:20] + "\n" + good[20:], // the decoder skips line ends, even when strict
		good + "\r\n",
	} {
		if Valid(text) {
			t.Errorf("%q is valid", text)
		}
	}
	if !Valid(strings.Repeat("A", 43)) {
		t.Error("43 A is a valid token form")
	}
}
