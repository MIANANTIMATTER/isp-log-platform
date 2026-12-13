package password

import (
	"errors"
	"strings"
	"testing"
)

func TestTheRulesForANewPassword(t *testing.T) {
	const user = "fictional.admin"
	// A long passphrase with no part repeated, cut to 128 and 129 characters.
	const long = "the fictional passphrase keeps going with one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen"
	for _, c := range []struct {
		name, password, username string
		want                     error
	}{
		{"15 characters", "fictional pass1", user, nil},
		{"14 characters", "fictional pas1", user, ErrTooShort},
		{"128 characters", long[:128], user, nil},
		{"129 characters", long[:129], user, ErrLong},
		{"one phrase repeated", strings.Repeat("fictional words ", 8), user, ErrCommon},
		{"over 512 bytes", strings.Repeat("密", 171), user, ErrLong},
		{"a passphrase", "correct staple horse battery fictional", user, nil},
		{"letters from other scripts", "fictional pässwörd 密码", user, nil},
		{"an emoji is one character", "fictional pas1\U0001F511", user, nil},
		{"a decomposed letter counts once", "fictional pa1é", user, ErrTooShort},
		{"a composed letter", "fictional pa1éx", user, nil},
		{"a new line", "fictional pass\nword", user, ErrNotText},
		{"a tab", "fictional pass\tword", user, ErrNotText},
		{"a NUL", "fictional pass\x00word", user, ErrNotText},
		{"not UTF-8", "fictional pass\xffword", user, ErrNotText},
		{"the username", "Fictional.Admin", "fictional.admin", ErrIsUsername},
		{"the username inside", "Fictional.Admin-at-work-2026", user, ErrIsUsername},
		{"the username in full width", "Ｆictional.admin-at-work", user, ErrIsUsername},
		{"a short username inside is allowed", "fictional abc words here", "abc", nil},
		{"listed", "qwertyuiopasdfgh", user, ErrCommon},
		{"listed in capitals", "QwertyUiopAsdfGh", user, ErrCommon},
		{"listed with spaces", "Correct Horse Battery Staple", user, ErrCommon},
		{"listed without spaces, with digits", "correct-horse-battery-staple-1", user, ErrCommon},
		{"one character", "aaaaaaaaaaaaaaa", user, ErrCommon},
		{"one word twice", "PasswordPassword", user, ErrCommon},
		{"a short part repeated", "abc123abc123abc123", user, ErrCommon},
		{"digits up", "123456789012345", user, ErrCommon},
		{"digits down", "0987654321098765", user, ErrCommon},
		{"letters up", "abcdefghijklmnop", user, ErrCommon},
		{"letters down", "zyxwvutsrqponmlk", user, ErrCommon},
		{"a word with digits", "Password123456789", user, ErrCommon},
		{"a word with look-alikes", "P@ssw0rd123456789!", user, ErrCommon},
		{"look-alikes at the start", "@dministrator2026!!", user, ErrCommon},
		{"look-alikes at both ends", "4dministrat0r$!2026", user, ErrCommon},
		{"look-alikes and a separator", "p@ss-w0rd-2026-12-13", user, ErrCommon},
		{"two words", "Admin-Password-2026", user, ErrCommon},
		{"this service's names", "isp-log-platform-2026", user, ErrCommon},
		{"the vendor and the device", "mikrotik.router.2026", user, ErrCommon},
		{"a word inside a passphrase is fine", "my router sits behind fictional doors", user, nil},
		{"random digits", "8274619305718263", user, nil},
	} {
		err := Check(c.password, c.username)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
		if err != nil && c.password != "" && strings.Contains(err.Error(), c.password) {
			t.Errorf("%s: the error repeats the password", c.name)
		}
	}
	if err := Check("fictional pass1", ""); err == nil {
		t.Error("a password without a username was accepted")
	}
}

func TestTheListHasOnlyLongLowerCaseEntries(t *testing.T) {
	if len(common) < 40 {
		t.Fatalf("%d listed passwords", len(common))
	}
	for p := range common {
		if len([]rune(p)) < MinLength || strings.ToLower(p) != p || strings.TrimSpace(p) != p {
			t.Errorf("%q: entries are 15 characters or more, lower case, without spaces around", p)
		}
	}
}
