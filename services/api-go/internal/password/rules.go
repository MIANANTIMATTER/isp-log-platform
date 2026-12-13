package password

import (
	_ "embed"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	// MinLength and MaxLength bound a new password, in characters after NFKC (ADR 0031 decision 2; NIST SP
	// 800-63B for a password used alone). There are no composition rules.
	MinLength = 15
	MaxLength = 128
	// minUsername is the shortest username that a password may not contain; a shorter one would refuse too much.
	minUsername = 4
)

// The rules' refusals. Each names the rule, never the password.
var (
	ErrTooShort   = errors.New("the password must have at least 15 characters")
	ErrLong       = errors.New("the password must have at most 128 characters")
	ErrNotText    = errors.New("the password must be text without control characters")
	ErrIsUsername = errors.New("the password must not contain the username")
	ErrCommon     = errors.New("the password is too common or too easy to guess")
	errNoUsername = errors.New("no username given")
)

//go:embed common.txt
var commonText string

// common is the built-in list of long passwords that are tried first, lower case.
var common = func() map[string]bool {
	m := map[string]bool{}
	for _, line := range strings.Split(commonText, "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			m[line] = true
		}
	}
	return m
}()

// baseWords are words that stay guessable with digits or symbols around them ("Password123456789!") or written
// with look-alike characters ("P@ssw0rd…"), including this service's own names.
var baseWords = map[string]bool{
	"password": true, "passwd": true, "admin": true, "administrator": true, "welcome": true, "letmein": true,
	"iloveyou": true, "qwerty": true, "changeme": true, "default": true, "secret": true, "root": true, "toor": true,
	"test": true, "guest": true, "login": true, "master": true, "monkey": true, "dragon": true, "sunshine": true,
	"princess": true, "football": true, "baseball": true, "superman": true, "batman": true, "trustno": true,
	"shadow": true, "freedom": true, "whatever": true, "hello": true, "starwars": true, "computer": true,
	"internet": true, "server": true, "network": true, "isp": true, "isplog": true, "isplogs": true,
	"isplogplatform": true, "logplatform": true, "mikrotik": true, "router": true, "cgnat": true, "noc": true,
}

// lookAlikes maps the usual substitutions back to letters.
var lookAlikes = strings.NewReplacer("@", "a", "4", "a", "8", "b", "3", "e", "1", "i", "!", "i", "0", "o",
	"$", "s", "5", "s", "7", "t", "+", "t")

// Check applies the rules for a new password of the account username: 15 to 128 characters after NFKC, no control
// characters, not containing the username (case ignored), and not common. The error names the rule only.
func Check(password, username string) error {
	if username == "" {
		return errNoUsername
	}
	if len(password) > MaxInputBytes {
		return ErrLong
	}
	if !utf8.ValidString(password) {
		return ErrNotText
	}
	p := norm.NFKC.String(password)
	n := utf8.RuneCountInString(p)
	switch {
	case n < MinLength:
		return ErrTooShort
	case n > MaxLength:
		return ErrLong
	}
	for _, r := range p {
		if unicode.IsControl(r) {
			return ErrNotText
		}
	}
	lower := strings.ToLower(p)
	user := strings.ToLower(norm.NFKC.String(username))
	if lower == user || (utf8.RuneCountInString(user) >= minUsername && strings.Contains(lower, user)) {
		return ErrIsUsername
	}
	if guessable(lower) {
		return ErrCommon
	}
	return nil
}

// guessable reports whether a lower-case password is listed, is one short part repeated ("passwordpassword"), is a
// straight run ("123456789012345", "zyxwvutsrqponml"), or is only base words with digits, symbols and separators
// around or between them ("P@ssw0rd123456789!", "mikrotik-router-2026"), directly or through look-alike characters.
func guessable(p string) bool {
	if common[p] || repeated(p) || run(p) {
		return true
	}
	lettersOnly := func(s string) string {
		return strings.Map(func(r rune) rune {
			if !unicode.IsLetter(r) {
				return -1
			}
			return r
		}, s)
	}
	// The letters' span, and the digits and symbols before and after it. Up to edge look-alike characters next to
	// the span are tried as letters too, as in "@dministrator2026" or "4dmin…".
	const edge = 4
	r := []rune(p)
	first, last := 0, len(r)
	for first < last && !unicode.IsLetter(r[first]) {
		first++
	}
	for last > first && !unicode.IsLetter(r[last-1]) {
		last--
	}
	for before := 0; before <= edge && before <= first; before++ {
		for after := 0; after <= edge && last+after <= len(r); after++ {
			core := lookAlikes.Replace(string(r[first-before : last+after]))
			for _, c := range []string{core, lettersOnly(core)} {
				if common[c] || baseWordsOnly(c) {
					return true
				}
			}
		}
	}
	return common[lettersOnly(p)] || baseWordsOnly(lettersOnly(p))
}

// baseWordsOnly reports whether s is one or more base words written together.
func baseWordsOnly(s string) bool {
	if s == "" {
		return false
	}
	// ends[i]: s[:i] is base words written together.
	ends := make([]bool, len(s)+1)
	ends[0] = true
	for i := 1; i <= len(s); i++ {
		for j := 0; j < i && !ends[i]; j++ {
			ends[i] = ends[j] && baseWords[s[j:i]]
		}
	}
	return ends[len(s)]
}

// unit is the shortest part that repeated makes up s, or s itself.
func unit(s string) string {
	r := []rune(s)
	for k := 1; k <= len(r)/2; k++ {
		if len(r)%k == 0 && strings.Repeat(string(r[:k]), len(r)/k) == s {
			return string(r[:k])
		}
	}
	return s
}

// repeated reports whether s is one shorter part written two or more times.
func repeated(s string) bool { return s != "" && unit(s) != s }

// run reports whether s is a straight run of letters or digits, up or down, with digits wrapping from 9 to 0.
func run(s string) bool {
	r := []rune(s)
	if len(r) < 3 {
		return false
	}
	for _, step := range []int{1, -1} {
		straight := true
		for i := 1; i < len(r) && straight; i++ {
			straight = next(r[i-1], step) == r[i]
		}
		if straight {
			return true
		}
	}
	return false
}

func next(r rune, step int) rune {
	switch {
	case r >= '0' && r <= '9':
		return '0' + (r-'0'+rune(step)+10)%10
	case r >= 'a' && r <= 'z':
		return r + rune(step)
	}
	return -1
}
