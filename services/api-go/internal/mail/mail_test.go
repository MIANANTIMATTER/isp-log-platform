package mail

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"isp-log-platform/services/api-go/internal/testsmtp"
)

// message is a fictional email with a line that starts with a dot and one that is not ASCII.
func message() Message {
	return Message{From: "isp-monitor@isp.example", To: []string{"management@isp.example", "noc@isp.example"},
		Subject: "[WARNING] a fictional subject", Body: "First line\n.hidden\n\nZoë's line\n",
		Date: time.Date(2026, 12, 19, 20, 15, 3, 0, time.FixedZone("PKT", 5*3600)), ID: "1.4@isp-api"}
}

// instead answers as usual, but reply to the lines that start with at.
func instead(at, reply string) func(string) string {
	return func(line string) string {
		if line == at || at != "" && at != "." && strings.HasPrefix(line, at) {
			return reply
		}
		return testsmtp.OK(line)
	}
}

// TestSendHandsTheMessageOver: the whole conversation, without asking for the SMTPUTF8 the relay offers, and the
// message as the relay gets it.
func TestSendHandsTheMessageOver(t *testing.T) {
	relay := testsmtp.New(t, testsmtp.OK)
	if taken, err := Send(context.Background(), relay.Addr, time.Minute, message()); taken != 2 || err != nil {
		t.Fatalf("%d, %v", taken, err)
	}
	want := []string{"(connected)", "EHLO isp-api", "MAIL FROM:<isp-monitor@isp.example> BODY=8BITMIME",
		"RCPT TO:<management@isp.example>", "RCPT TO:<noc@isp.example>", "DATA", "QUIT"}
	if got := relay.Said(); !slices.Equal(got, want) {
		t.Errorf("the conversation: %q", got)
	}
	mails := relay.Mails()
	if len(mails) != 1 || mails[0].From != "isp-monitor@isp.example" ||
		!slices.Equal(mails[0].To, []string{"management@isp.example", "noc@isp.example"}) {
		t.Fatalf("the relay took %+v", mails)
	}
	data := strings.Join([]string{"From: isp-monitor@isp.example", "To: management@isp.example,", " noc@isp.example",
		"Subject: [WARNING] a fictional subject", "Date: Sat, 19 Dec 2026 20:15:03 +0500", "Message-ID: <1.4@isp-api>",
		"MIME-Version: 1.0", "Content-Type: text/plain; charset=utf-8", "Content-Transfer-Encoding: 8bit",
		"Auto-Submitted: auto-generated", "", "First line", "..hidden", "", "Zoë's line", ""}, "\r\n")
	if mails[0].Data != data {
		t.Errorf("the message:\n%q\nwant:\n%q", mails[0].Data, data)
	}
}

// TestSendTellsTheOthers: an address the relay refuses keeps nobody else from the message; with every address
// refused, no message is sent.
func TestSendTellsTheOthers(t *testing.T) {
	relay := testsmtp.New(t, instead("RCPT TO:<management@", "550 5.1.1 <management@isp.example>: unknown"))
	taken, err := Send(context.Background(), relay.Addr, time.Minute, message())
	if taken != 1 || err == nil || err.Error() != "the relay refused an address (550)" {
		t.Errorf("one refused: %d, %v", taken, err)
	}
	if mails := relay.Mails(); len(mails) != 1 || !slices.Equal(mails[0].To, []string{"noc@isp.example"}) {
		t.Errorf("one refused: the relay took %+v", mails)
	}

	// The first refusal is the one named.
	codes := map[string]string{"RCPT TO:<management@isp.example>": "450 later", "RCPT TO:<noc@isp.example>": "550 no"}
	relay = testsmtp.New(t, func(line string) string {
		if reply, ok := codes[line]; ok {
			return reply
		}
		return testsmtp.OK(line)
	})
	taken, err = Send(context.Background(), relay.Addr, time.Minute, message())
	if taken != 0 || err == nil || err.Error() != "the relay refused an address (450)" {
		t.Errorf("both refused: %d, %v", taken, err)
	}
	if len(relay.Mails()) != 0 || slices.Contains(relay.Said(), "DATA") {
		t.Errorf("both refused: %q", relay.Said())
	}
}

// steps are the points of a conversation where the relay may fail, by the line it answers, and their names.
var steps = []struct{ at, name string }{
	{"", "the connection"}, {"EHLO ", "EHLO"}, {"MAIL FROM:", "MAIL FROM"}, {"RCPT TO:", "RCPT TO"}, {"DATA", "DATA"},
	{".", "the message"},
}

// TestSendNamesEachFailure: a relay that refuses, hangs up or falls silent at each step; nothing is taken, the reason
// is in fixed words without the relay's own, and a silence ends with the step.
func TestSendNamesEachFailure(t *testing.T) {
	for _, s := range steps {
		answers := []struct{ reply, want string }{
			{"554 5.7.1 fictional words about noc@isp.example", "the relay answered 554 to " + s.name},
			{testsmtp.Hangup, "the relay broke off at " + s.name},
			{testsmtp.Silent, "the relay gave no answer to " + s.name + " in time"},
		}
		if s.at == "RCPT TO:" {
			answers[0].want = "the relay refused an address (554)"
		}
		for _, a := range answers {
			answer := instead(s.at, a.reply)
			if s.at == "EHLO " {
				// Without EHLO the older HELO is tried.
				answer = func(line string) string {
					if strings.Contains(line, "LO isp-api") {
						return a.reply
					}
					return testsmtp.OK(line)
				}
			}
			relay := testsmtp.New(t, answer)
			start := time.Now()
			taken, err := Send(context.Background(), relay.Addr, 100*time.Millisecond, message())
			if taken != 0 || err == nil || err.Error() != a.want {
				t.Errorf("%q at %s: %d, %v; want %q", a.reply, s.name, taken, err, a.want)
			}
			if took := time.Since(start); took > 10*time.Second {
				t.Errorf("%q at %s: took %v", a.reply, s.name, took)
			}
			if mails := relay.Mails(); len(mails) != 0 {
				t.Errorf("%q at %s: the relay took %+v", a.reply, s.name, mails)
			}
		}
	}
}

// TestSendEndsWithItsContext: however long a step may take, the end of ctx ends the conversation.
func TestSendEndsWithItsContext(t *testing.T) {
	for _, s := range steps {
		relay := testsmtp.New(t, instead(s.at, testsmtp.Silent))
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		start := time.Now()
		taken, err := Send(ctx, relay.Addr, time.Hour, message())
		cancel()
		if took := time.Since(start); took > 10*time.Second || taken != 0 || err == nil ||
			err.Error() != "the relay gave no answer to "+s.name+" in time" {
			t.Errorf("silent at %s: %d, %v after %v", s.name, taken, err, took)
		}
	}
}

// TestSendToAnOlderRelay: one without EHLO or 8BITMIME still gets the message.
func TestSendToAnOlderRelay(t *testing.T) {
	relay := testsmtp.New(t, instead("EHLO ", "502 5.5.1 unknown command"))
	if taken, err := Send(context.Background(), relay.Addr, time.Minute, message()); taken != 2 || err != nil {
		t.Errorf("%d, %v", taken, err)
	}
	if said := relay.Said(); !slices.Contains(said, "HELO isp-api") ||
		!slices.Contains(said, "MAIL FROM:<isp-monitor@isp.example>") {
		t.Errorf("the conversation: %q", said)
	}
	// The relay has the message once it says so: how it says goodbye does not matter.
	for _, reply := range []string{"554 no", testsmtp.Hangup, testsmtp.Silent} {
		relay := testsmtp.New(t, instead("QUIT", reply))
		taken, err := Send(context.Background(), relay.Addr, 100*time.Millisecond, message())
		if taken != 2 || err != nil || len(relay.Mails()) != 1 {
			t.Errorf("%q to QUIT: %d, %v", reply, taken, err)
		}
	}
}

// TestSendReadsABoundedReply: a relay that never stops answering is left.
func TestSendReadsABoundedReply(t *testing.T) {
	relay := testsmtp.New(t, instead("", strings.Repeat("220-fictional\r\n", maxReplies/8)+"220 relay"))
	taken, err := Send(context.Background(), relay.Addr, time.Minute, message())
	if taken != 0 || err == nil || err.Error() != "the relay answered with too much" {
		t.Errorf("%d, %v", taken, err)
	}
}

// TestSendWithoutARelay: nothing listens.
func TestSendWithoutARelay(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := netip.MustParseAddrPort(listener.Addr().String())
	listener.Close()
	taken, err := Send(context.Background(), address, time.Minute, message())
	if taken != 0 || err == nil || err.Error() != "the relay "+address.String()+" does not answer" {
		t.Errorf("%d, %v", taken, err)
	}
}

// full is an address where a connection is neither made nor refused: nobody accepts, and the queue of those waiting
// is full, so Linux drops the next one's packets.
func full(t *testing.T) netip.AddrPort {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Listen(fd, 0); err != nil {
		t.Fatal(err)
	}
	name, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	address := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(name.(*syscall.SockaddrInet4).Port))
	for range 10 {
		conn, err := net.DialTimeout("tcp", address.String(), 200*time.Millisecond)
		if err != nil {
			return address
		}
		t.Cleanup(func() { conn.Close() })
	}
	t.Fatal("the queue does not fill")
	return address
}

// TestSendBoundsTheConnection: a relay that cannot be reached and does not refuse is left after a step, and with ctx.
func TestSendBoundsTheConnection(t *testing.T) {
	address := full(t)
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	for _, c := range []struct {
		name string
		ctx  context.Context
		step time.Duration
	}{{"a step", context.Background(), 100 * time.Millisecond}, {"its context", short, time.Minute}} {
		start := time.Now()
		taken, err := Send(c.ctx, address, c.step, message())
		if took := time.Since(start); took > 10*time.Second || taken != 0 || err == nil ||
			err.Error() != "the relay "+address.String()+" does not answer" {
			t.Errorf("ended by %s: %d, %v after %v", c.name, taken, err, took)
		}
	}
}

// TestEveryReadAndWriteIsBounded: each ends after step when the other side does nothing.
func TestEveryReadAndWriteIsBounded(t *testing.T) {
	here, there := net.Pipe()
	defer here.Close()
	defer there.Close()
	b := &bounded{Conn: here, step: 50 * time.Millisecond, left: maxReplies}
	for name, use := range map[string]func([]byte) (int, error){"read": b.Read, "write": b.Write} {
		done := make(chan error, 1)
		go func() {
			_, err := use(make([]byte, 1))
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("a %s: %v", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("a %s did not end", name)
		}
	}
}

// TestSendRefusesOtherHeaders: a header that could hold another one, or that is not ASCII, and a message for nobody;
// the relay is not even called.
func TestSendRefusesOtherHeaders(t *testing.T) {
	relay := testsmtp.New(t, testsmtp.OK)
	const header = "a header of the email is not printable ASCII"
	for name, c := range map[string]struct {
		change func(*Message)
		want   string
	}{
		"a subject with a line break": {func(m *Message) { m.Subject = "one\nBcc: nobody@isp.example" }, header},
		"a subject with a return":     {func(m *Message) { m.Subject = "one\rtwo" }, header},
		"a subject with a delete":     {func(m *Message) { m.Subject = "one\x7f" }, header},
		"a subject beyond ASCII":      {func(m *Message) { m.Subject = "Zoë" }, header},
		"a sender with a line break":  {func(m *Message) { m.From += "\n" }, header},
		"an address with a tab":       {func(m *Message) { m.To[1] += "\t" }, header},
		"an id with a line break":     {func(m *Message) { m.ID += "\n" }, header},
		"no address":                  {func(m *Message) { m.To = nil }, "the email has no address"},
	} {
		m := message()
		c.change(&m)
		if taken, err := Send(context.Background(), relay.Addr, time.Minute, m); taken != 0 || err == nil ||
			err.Error() != c.want {
			t.Errorf("%s: %d, %v", name, taken, err)
		}
	}
	if said := relay.Said(); len(said) != 0 {
		t.Errorf("the relay was called: %q", said)
	}
}
