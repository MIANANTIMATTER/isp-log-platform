package config

import (
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"time"

	"go.yaml.in/yaml/v3"
)

// Notice is how isp-api emails the people who are told about the platform itself, as when an admin's account is
// recovered (ADR 0031 decision 3, part 2.5b5): through isp-monitor's relay and as its sender (monitor.email), to the
// groups isp-monitor tells at its every start (monitor.email.start_notify). Only isp-api bootstrap-admin --recover
// and check-config read it, never isp-api run, whose start must not depend on the monitor's settings.
type Notice struct {
	// SMTP is the server's own relay, on loopback.
	SMTP netip.AddrPort
	// From is the sender.
	From string
	// Step bounds each step of the conversation with the relay.
	Step time.Duration
	// Zone is the time zone an email shows beside UTC.
	Zone string
	// Groups are the groups told, and To their addresses, sorted, each once.
	Groups, To []string
	// Nobody says why To is empty, and is "" when somebody is told.
	Nobody string
}

// The schema's rules for monitor.email (TestTheNoticesChecksAreTheSchemasRules). The address rule is also
// isp-monitor's own for every address it mails (crates/monitor, settings.rs), stricter than the schema's for
// monitoring.notify_groups.
const (
	addressPattern       = `^[A-Za-z0-9._+-]+@[A-Za-z0-9._+-]+$`
	maxAddress           = 254
	zonePattern          = `^[A-Za-z_]+(/[A-Za-z0-9_+-]+){0,2}$`
	minStepMS, maxStepMS = 100, 60000
)

var (
	addressRule = regexp.MustCompile(addressPattern)
	zoneRule    = regexp.MustCompile(zonePattern)
)

// emailDoc is the part of monitor.email isp-api reads.
type emailDoc struct {
	SMTP        *string  `yaml:"smtp"`
	From        *string  `yaml:"from"`
	TimeoutMS   *int64   `yaml:"timeout_ms"`
	Timezone    *string  `yaml:"timezone"`
	StartNotify []string `yaml:"start_notify"`
}

// LoadNotice reads path and returns how the people told about the platform itself are emailed.
func LoadNotice(path string) (Notice, error) {
	data, err := read(path)
	if err != nil {
		return Notice{}, err
	}
	return ParseNotice(data)
}

// ParseNotice reads a platform.yaml document's monitor.email and the groups it names. Settings that are there must be
// right; without them, or without an address, Nobody says so.
func ParseNotice(data []byte) (Notice, error) {
	var doc struct {
		Monitor struct {
			Email *emailDoc `yaml:"email"`
		} `yaml:"monitor"`
		Monitoring struct {
			NotifyGroups map[string][]string `yaml:"notify_groups"`
		} `yaml:"monitoring"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return Notice{}, errors.New("monitor.email or monitoring.notify_groups cannot be read")
	}
	e := doc.Monitor.Email
	if e == nil {
		return Notice{Nobody: "monitor.email is not set"}, nil
	}
	relay, err := loopback("monitor.email.smtp", e.SMTP)
	if err != nil {
		return Notice{}, err
	}
	if e.From == nil || !plainAddress(*e.From) {
		return Notice{}, errors.New("monitor.email.from is not a plain address")
	}
	if e.TimeoutMS == nil || *e.TimeoutMS < minStepMS || *e.TimeoutMS > maxStepMS {
		return Notice{}, fmt.Errorf("monitor.email.timeout_ms must be %d to %d", minStepMS, maxStepMS)
	}
	if e.Timezone == nil || !zoneRule.MatchString(*e.Timezone) {
		return Notice{}, errors.New("monitor.email.timezone has a form the schema does not allow")
	}
	n := Notice{SMTP: relay, From: *e.From, Step: time.Duration(*e.TimeoutMS) * time.Millisecond, Zone: *e.Timezone,
		Groups: e.StartNotify}
	for _, group := range n.Groups {
		addresses, ok := doc.Monitoring.NotifyGroups[group]
		if !ok {
			return Notice{}, errors.New("monitor.email.start_notify names a group that is not in monitoring.notify_groups")
		}
		for _, address := range addresses {
			if !plainAddress(address) {
				return Notice{}, errors.New("monitoring.notify_groups holds an address that is not plain")
			}
			n.To = append(n.To, address)
		}
	}
	slices.Sort(n.To)
	n.To = slices.Compact(n.To)
	switch {
	case len(n.Groups) == 0:
		n.Nobody = "monitor.email.start_notify names no group"
	case len(n.To) == 0:
		n.Nobody = "the groups in monitor.email.start_notify have no address"
	}
	return n, nil
}

// plainAddress says whether an address is safe in an SMTP command and a header as it is.
func plainAddress(address string) bool {
	return len(address) <= maxAddress && addressRule.MatchString(address)
}
