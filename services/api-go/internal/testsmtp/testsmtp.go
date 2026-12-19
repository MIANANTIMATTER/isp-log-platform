// Package testsmtp is a fictional mail relay on loopback for isp-api's tests (part 2.5b5): it answers as a test tells
// it to and keeps what it was sent. Only tests import it.
package testsmtp

import (
	"bufio"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
)

// What a test's answer may be instead of a reply.
const (
	// Silent gives no reply and keeps the connection open until the other side closes it.
	Silent = "silent"
	// Hangup closes the connection.
	Hangup = "hang up"
)

// Mail is one message the relay took.
type Mail struct {
	From string
	// To are the addresses it took the message for.
	To []string
	// Data is the message as sent, its lines ended with CRLF and the dots still doubled.
	Data string
}

// Relay is the relay. It closes when its test ends.
type Relay struct {
	Addr   netip.AddrPort
	answer func(line string) string

	mu    sync.Mutex
	said  []string
	mails []Mail
	conns []net.Conn
}

// OK is a relay's usual answer to a line: "" is the connection itself and "." the end of a message. As Postfix does, it
// offers SMTPUTF8.
func OK(line string) string {
	switch {
	case line == "":
		return "220 fictional relay"
	case strings.HasPrefix(line, "EHLO "):
		return "250-fictional\r\n250-8BITMIME\r\n250 SMTPUTF8"
	case line == "DATA":
		return "354 go on"
	case line == "QUIT":
		return "221 bye"
	}
	return "250 ok"
}

// New starts a relay that gives each line the reply answer returns; OK is the usual one.
func New(t *testing.T, answer func(line string) string) *Relay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &Relay{Addr: netip.MustParseAddrPort(listener.Addr().String()), answer: answer}
	var running sync.WaitGroup
	running.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			r.mu.Lock()
			r.conns = append(r.conns, conn)
			r.mu.Unlock()
			running.Go(func() { r.serve(conn) })
		}
	})
	t.Cleanup(func() {
		listener.Close()
		r.mu.Lock()
		for _, conn := range r.conns {
			conn.Close()
		}
		r.mu.Unlock()
		running.Wait()
	})
	return r
}

// Said are the lines every conversation sent, a message's own left out; a connection adds "(connected)".
func (r *Relay) Said() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.said)
}

// Mails are the messages the relay took.
func (r *Relay) Mails() []Mail {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.mails)
}

func (r *Relay) serve(conn net.Conn) {
	defer conn.Close()
	in := bufio.NewReader(conn)
	// send gives a reply, and says whether the conversation goes on.
	send := func(reply string) bool {
		switch reply {
		case Silent:
			_, _ = io.Copy(io.Discard, in) // until the other side has had enough
			return false
		case Hangup:
			return false
		}
		_, err := conn.Write([]byte(reply + "\r\n"))
		return err == nil
	}
	keep := func(change func()) {
		r.mu.Lock()
		defer r.mu.Unlock()
		change()
	}
	keep(func() { r.said = append(r.said, "(connected)") })
	if !send(r.answer("")) {
		return
	}
	var mail Mail
	for {
		line, err := in.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSuffix(line, "\r\n")
		keep(func() { r.said = append(r.said, line) })
		reply := r.answer(line)
		if from, ok := address(line, "MAIL FROM:<"); ok && strings.HasPrefix(reply, "25") {
			mail = Mail{From: from}
		}
		if to, ok := address(line, "RCPT TO:<"); ok && strings.HasPrefix(reply, "25") {
			mail.To = append(mail.To, to)
		}
		if !send(reply) {
			return
		}
		if line != "DATA" || !strings.HasPrefix(reply, "354") {
			continue
		}
		for {
			text, err := in.ReadString('\n')
			if err != nil {
				return
			}
			if text == ".\r\n" {
				break
			}
			mail.Data += text
		}
		// Kept before the answer is sent, so that whoever has the answer finds the message.
		reply = r.answer(".")
		if strings.HasPrefix(reply, "250") {
			keep(func() { r.mails = append(r.mails, mail) })
		}
		if !send(reply) {
			return
		}
	}
}

// address is the address after prefix in a line such as MAIL FROM:<sender> BODY=8BITMIME.
func address(line, prefix string) (string, bool) {
	rest, found := strings.CutPrefix(line, prefix)
	address, _, closed := strings.Cut(rest, ">")
	return address, found && closed
}
