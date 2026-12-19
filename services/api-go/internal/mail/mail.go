// Package mail hands one plain-text email to the server's own relay, which sends it on (ADR 0031 decision 3, part
// 2.5b5). As for isp-monitor (crates/monitor, mail.rs) this is plain SMTP on loopback, without TLS or a login, until
// the owner's SMTP details (D-26). It never waits without a bound, and names every failure in fixed words: the
// relay's own may hold an address.
package mail

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/smtp"
	"net/textproto"
	"strings"
	"time"
)

// maxReplies bounds what is read from the relay in one conversation.
const maxReplies = 64 << 10

var errTooMuch = errors.New("the relay answered with too much")

// Message is one email. The addresses and the other header values must be printable ASCII.
type Message struct {
	From    string
	To      []string
	Subject string
	// Body is plain text in UTF-8, its lines ended with \n.
	Body string
	Date time.Time
	// ID is the Message-ID, without its angle brackets.
	ID string
}

// Send hands m to the relay. It returns for how many of m's addresses the relay took it, and an error unless that is
// all of them: why the message was not taken, or why the first refused address was refused; the others still get it.
// Each step of the conversation may take step, and all of them together end with ctx.
func Send(ctx context.Context, relay netip.AddrPort, step time.Duration, m Message) (int, error) {
	data, err := m.data()
	if err != nil {
		return 0, err
	}
	dialer := net.Dialer{Timeout: step}
	conn, err := dialer.DialContext(ctx, "tcp", relay.String())
	if err != nil {
		return 0, fmt.Errorf("the relay %s does not answer", relay)
	}
	defer conn.Close()
	// The end of ctx closes the connection, and with it whatever step waits.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	client, err := smtp.NewClient(&bounded{Conn: conn, step: step, left: maxReplies}, "localhost")
	if err != nil {
		return 0, failure(ctx, "the connection", err)
	}
	if err := client.Hello("isp-api"); err != nil {
		return 0, failure(ctx, "EHLO", err)
	}
	if err := mailFrom(client, m.From); err != nil {
		return 0, failure(ctx, "MAIL FROM", err)
	}
	taken := 0
	var refused error
	for _, to := range m.To {
		err := client.Rcpt(to)
		var reply *textproto.Error
		switch {
		case err == nil:
			taken++
		case !errors.As(err, &reply):
			return 0, failure(ctx, "RCPT TO", err)
		case refused == nil:
			refused = fmt.Errorf("the relay refused an address (%d)", reply.Code)
		}
	}
	if taken == 0 {
		return 0, refused
	}
	body, err := client.Data()
	if err != nil {
		return 0, failure(ctx, "DATA", err)
	}
	// The writer ends each line with CRLF, doubles a leading dot and, when closed, waits for the relay's answer.
	_, err = body.Write(data)
	if closed := body.Close(); err == nil {
		err = closed
	}
	if err != nil {
		return 0, failure(ctx, "the message", err)
	}
	_ = client.Quit() // the relay has the message, however it says goodbye
	return taken, refused
}

// mailFrom starts the message. Client.Mail would also ask for SMTPUTF8 from a relay that offers it, such as Postfix,
// and a server further on without it may then refuse the message; the headers and addresses here are all ASCII.
func mailFrom(client *smtp.Client, from string) error {
	line := "MAIL FROM:<" + from + ">"
	if ok, _ := client.Extension("8BITMIME"); ok {
		line += " BODY=8BITMIME"
	}
	id, err := client.Text.Cmd("%s", line)
	if err != nil {
		return err
	}
	client.Text.StartResponse(id)
	defer client.Text.EndResponse(id)
	_, _, err = client.Text.ReadResponse(250)
	return err
}

// data is the message as DATA sends it: its headers, a blank line and its body, the lines ended with \n.
func (m Message) data() ([]byte, error) {
	if len(m.To) == 0 {
		return nil, errors.New("the email has no address")
	}
	for _, value := range append([]string{m.From, m.Subject, m.ID}, m.To...) {
		if strings.ContainsFunc(value, func(c rune) bool { return c < ' ' || c > '~' }) {
			return nil, errors.New("a header of the email is not printable ASCII")
		}
	}
	// One address a line, so that no header line grows with their number.
	return []byte("From: " + m.From + "\nTo: " + strings.Join(m.To, ",\n ") + "\nSubject: " + m.Subject +
		"\nDate: " + m.Date.Format(time.RFC1123Z) + "\nMessage-ID: <" + m.ID + ">\nMIME-Version: 1.0\n" +
		"Content-Type: text/plain; charset=utf-8\nContent-Transfer-Encoding: 8bit\nAuto-Submitted: auto-generated\n\n" +
		m.Body), nil
}

// bounded is a connection whose every read and write may take step, and which reads at most left bytes.
type bounded struct {
	net.Conn
	step time.Duration
	left int
}

func (b *bounded) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, errTooMuch
	}
	_ = b.SetReadDeadline(time.Now().Add(b.step)) // fails only on a closed connection, as the read then does
	n, err := b.Conn.Read(p[:min(len(p), b.left)])
	b.left -= n
	return n, err
}

func (b *bounded) Write(p []byte) (int, error) {
	_ = b.SetWriteDeadline(time.Now().Add(b.step))
	return b.Conn.Write(p)
}

// failure names what ended the conversation at a step.
func failure(ctx context.Context, step string, err error) error {
	var reply *textproto.Error
	var network net.Error
	switch {
	case errors.As(err, &reply):
		return fmt.Errorf("the relay answered %d to %s", reply.Code, step)
	case errors.Is(err, errTooMuch):
		return errTooMuch
	case ctx.Err() != nil, errors.As(err, &network) && network.Timeout():
		return fmt.Errorf("the relay gave no answer to %s in time", step)
	default:
		return fmt.Errorf("the relay broke off at %s", step)
	}
}
