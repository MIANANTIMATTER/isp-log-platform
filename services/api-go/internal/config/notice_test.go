package config

import (
	"encoding/json"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// noticeSections are the sections a Notice is read from; tests change one line of them.
const noticeSections = `monitor:
  listen: 127.0.0.1:9620
  email:
    smtp: 127.0.0.1:2525
    from: isp-monitor@isp.example
    timeout_ms: 5000
    timezone: Asia/Karachi
    start_notify: [noc, management]
monitoring:
  default_silence_alert_minutes: 5
  notify_groups:
    noc: [noc@isp.example, duty+night@isp.example]
    management: [management@isp.example, noc@isp.example]
    field: [not told]
`

func notice(t *testing.T, old, replacement string) (Notice, error) {
	t.Helper()
	if strings.Count(noticeSections, old) != 1 {
		t.Fatalf("the test sections do not hold %q once", old)
	}
	return ParseNotice([]byte(strings.Replace(noticeSections, old, replacement, 1)))
}

// TestNoticeTellsEachAddressOnce: the example's settings, and two groups that share an address.
func TestNoticeTellsEachAddressOnce(t *testing.T) {
	n, err := LoadNotice(example)
	want := Notice{SMTP: netip.MustParseAddrPort("127.0.0.1:25"), From: "isp-monitor@isp.example",
		Step: 5 * time.Second, Zone: "Asia/Karachi", Groups: []string{"noc"}, To: []string{"noc@isp.example"}}
	if err != nil || !reflect.DeepEqual(n, want) {
		t.Errorf("the example: %+v, %v", n, err)
	}
	n, err = notice(t, "timeout_ms: 5000", "timeout_ms: 5000")
	want = Notice{SMTP: netip.MustParseAddrPort("127.0.0.1:2525"), From: "isp-monitor@isp.example",
		Step: 5 * time.Second, Zone: "Asia/Karachi", Groups: []string{"noc", "management"},
		To: []string{"duty+night@isp.example", "management@isp.example", "noc@isp.example"}}
	if err != nil || !reflect.DeepEqual(n, want) {
		t.Errorf("two groups: %+v, %v", n, err)
	}
	if _, err := LoadNotice("missing.yaml"); err == nil {
		t.Error("a missing file was accepted")
	}
}

// TestNobodyToTell: settings that are not there are not wrong, but they say why nobody is told.
func TestNobodyToTell(t *testing.T) {
	for _, c := range []struct{ name, doc, want string }{
		{"no monitor section", "api: {}\n", "monitor.email is not set"},
		{"an empty monitor section", "monitor:\nmonitoring:\n", "monitor.email is not set"},
		{"no email", "monitor: {listen: '127.0.0.1:9620'}\n", "monitor.email is not set"},
		{"no start_notify", strings.Replace(noticeSections, "    start_notify: [noc, management]\n", "", 1),
			"monitor.email.start_notify names no group"},
		{"an empty start_notify", strings.Replace(noticeSections, "[noc, management]", "[]", 1),
			"monitor.email.start_notify names no group"},
		{"groups without an address", strings.NewReplacer("[noc@isp.example, duty+night@isp.example]", "[]",
			"[management@isp.example, noc@isp.example]", "").Replace(noticeSections),
			"the groups in monitor.email.start_notify have no address"},
	} {
		if n, err := ParseNotice([]byte(c.doc)); err != nil || n.Nobody != c.want || len(n.To) != 0 {
			t.Errorf("%s: %+v, %v", c.name, n, err)
		}
	}
}

// TestNoticeRefused: settings that are there must be right; no error holds an address. isp-api run reads none of
// them, so it starts all the same.
func TestNoticeRefused(t *testing.T) {
	const group = "monitor.email.start_notify names a group that is not in monitoring.notify_groups"
	const plain = "monitoring.notify_groups holds an address that is not plain"
	const from = "monitor.email.from is not a plain address"
	const unread = "monitor.email or monitoring.notify_groups cannot be read"
	for _, c := range []struct{ name, old, replacement, want string }{
		{"a relay off loopback", "127.0.0.1:2525", "192.0.2.25:25",
			"monitor.email.smtp must be a loopback address (127.0.0.1 or [::1])"},
		{"no relay", "    smtp: 127.0.0.1:2525\n", "", "monitor.email.smtp is missing"},
		{"a relay without a port", "127.0.0.1:2525", "127.0.0.1", "monitor.email.smtp must be host:port"},
		{"no sender", "    from: isp-monitor@isp.example\n", "", from},
		{"a sender with a bracket", "isp-monitor@isp.example", "'a>b@isp.example'", from},
		{"a sender with a line break", "isp-monitor@isp.example", `"a@isp.example\n"`, from},
		{"a sender with two ats", "isp-monitor@isp.example", "a@b@isp.example", from},
		{"a sender too long", "isp-monitor@isp.example", strings.Repeat("a", 243) + "@isp.example", from},
		{"no timeout", "    timeout_ms: 5000\n", "", "monitor.email.timeout_ms must be 100 to 60000"},
		{"a timeout too short", "5000", "99", "monitor.email.timeout_ms must be 100 to 60000"},
		{"a timeout too long", "5000", "60001", "monitor.email.timeout_ms must be 100 to 60000"},
		{"no time zone", "    timezone: Asia/Karachi\n", "",
			"monitor.email.timezone has a form the schema does not allow"},
		{"a time zone that is a path", "Asia/Karachi", "../../etc/passwd",
			"monitor.email.timezone has a form the schema does not allow"},
		{"an unknown group", "[noc, management]", "[noc, nobody-here]", group},
		{"an address with a space", "duty+night@isp.example", "'duty night@isp.example'", plain},
		{"an address with a comma", "duty+night@isp.example", "'a@isp.example,b@isp.example'", plain},
		{"a number for a list", "[noc, management]", "7", unread},
		{"a word for the timeout", "5000", "soon", unread},
		{"not YAML", "email:", "email: [", unread},
	} {
		n, err := notice(t, c.old, c.replacement)
		if err == nil || err.Error() != c.want || !reflect.DeepEqual(n, Notice{}) {
			t.Errorf("%s: %+v, %v; want %q", c.name, n, err, c.want)
		}
		if c.name == "not YAML" {
			continue
		}
		whole := section + catalogSection + strings.Replace(noticeSections, c.old, c.replacement, 1)
		if _, err := Parse([]byte(whole)); err != nil {
			t.Errorf("%s: isp-api run does not start: %v", c.name, err)
		}
	}
	// The longest address allowed, and the shortest and the longest step.
	if n, err := notice(t, "isp-monitor@isp.example", strings.Repeat("a", 242)+"@isp.example"); err != nil ||
		len(n.From) != 254 {
		t.Errorf("an address of 254 characters: %v", err)
	}
	for text, step := range map[string]time.Duration{"100": 100 * time.Millisecond, "60000": time.Minute} {
		if n, err := notice(t, "5000", text); err != nil || n.Step != step {
			t.Errorf("a timeout of %s ms: %v, %v", text, n.Step, err)
		}
	}
}

// TestTheNoticesChecksAreTheSchemasRules holds these checks equal to the platform schema's for monitor.email.
func TestTheNoticesChecksAreTheSchemasRules(t *testing.T) {
	data, err := os.ReadFile("../../../../configs/schema/platform.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	type property struct {
		Minimum    *int64              `json:"minimum"`
		Maximum    *int64              `json:"maximum"`
		MaxLength  *int                `json:"maxLength"`
		Pattern    string              `json:"pattern"`
		Required   []string            `json:"required"`
		Properties map[string]property `json:"properties"`
	}
	var schema struct {
		Properties map[string]property `json:"properties"`
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	email := schema.Properties["monitor"].Properties["email"]
	required := slices.Clone(email.Required)
	slices.Sort(required)
	if want := []string{"from", "smtp", "timeout_ms", "timezone"}; !slices.Equal(required, want) {
		t.Errorf("the schema requires %v, isp-api %v", required, want)
	}
	if _, ok := email.Properties["start_notify"]; !ok {
		t.Error("the schema no longer describes start_notify")
	}
	from, zone, step := email.Properties["from"], email.Properties["timezone"], email.Properties["timeout_ms"]
	if from.Pattern != addressPattern || from.MaxLength == nil || *from.MaxLength != maxAddress {
		t.Errorf("from: the schema says %q, at most %v", from.Pattern, from.MaxLength)
	}
	if zone.Pattern != zonePattern {
		t.Errorf("timezone: the schema says %q", zone.Pattern)
	}
	if step.Minimum == nil || *step.Minimum != minStepMS || step.Maximum == nil || *step.Maximum != maxStepMS {
		t.Errorf("timeout_ms: the schema says %v to %v", step.Minimum, step.Maximum)
	}
	if got := email.Properties["smtp"].Pattern; got != `^(127\.0\.0\.1|\[::1\]):[0-9]{1,5}$` {
		t.Errorf("smtp: the schema's pattern is now %q; review isp-api's loopback check", got)
	}
}
