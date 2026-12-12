// Package config reads isp-api's settings: the api section of platform.yaml (ADR 0002, ADR 0031).
//
// The whole file is checked against configs/schema/platform.schema.json by every Rust service when it starts (the
// schema is built into each binary by inventory::PlatformSettings), by the deploy's preflight and by
// `make validate-configs`. isp-api does not carry a JSON Schema validator; it checks the api section on its own with
// the schema's rules, strictly: an unknown or missing key, a value out of range, or a listener off loopback is
// refused before anything starts. TestTheseChecksAreTheSchemasRules fails when the two differ. Errors name the
// key, never a secret.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"time"

	"go.yaml.in/yaml/v3"
)

// MaxFileBytes is the largest platform.yaml read, as for the Rust services.
const MaxFileBytes = 1 << 20

// Settings are isp-api's validated settings.
type Settings struct {
	// Listen is the API's own address, for nginx only (part 2.10a). Loopback only.
	Listen netip.AddrPort
	// MetricsListen serves /metrics, /health and /ready for isp-monitor. Loopback only, never proxied.
	MetricsListen netip.AddrPort
	// MaxConnections is how many connections may be open on Listen at once; one more is answered 503 and closed.
	MaxConnections int
	// MaxRequestBytes bounds a request body; a larger one is answered 413.
	MaxRequestBytes int64
	// MaxHeaderBytes bounds the request line and headers (Go's server answers more with 431).
	MaxHeaderBytes int
	// ReadHeaderTimeout bounds reading the request line and headers.
	ReadHeaderTimeout time.Duration
	// ReadTimeout bounds reading the whole request.
	ReadTimeout time.Duration
	// WriteTimeout bounds writing the whole answer.
	WriteTimeout time.Duration
	// IdleTimeout bounds an idle keep-alive connection.
	IdleTimeout time.Duration
	// ShutdownTimeout is how long in-flight requests may finish after SIGTERM before they are closed.
	ShutdownTimeout time.Duration
	// LogLevel is debug, info, warn or error.
	LogLevel string
}

// Bound is the allowed range of one integer key of the api section.
type Bound struct {
	Key      string
	Min, Max int64
}

// Bounds are the api section's integer keys, in the order they are checked. They must equal the schema's
// minimum and maximum for each key (TestTheseChecksAreTheSchemasRules).
var Bounds = []Bound{
	{"max_connections", 1, 10000},
	{"max_request_bytes", 1024, 1 << 20},
	{"max_header_bytes", 4096, 65536},
	{"read_header_timeout_ms", 100, 60000},
	{"read_timeout_seconds", 1, 300},
	{"write_timeout_seconds", 1, 3600},
	{"idle_timeout_seconds", 1, 3600},
	{"shutdown_seconds", 1, 300},
}

// LogLevels are the accepted values of api.log_level.
var LogLevels = []string{"debug", "info", "warn", "error"}

// apiDoc is the api section as written. Every key is required.
type apiDoc struct {
	Listen              *string `yaml:"listen"`
	MetricsListen       *string `yaml:"metrics_listen"`
	MaxConnections      *int64  `yaml:"max_connections"`
	MaxRequestBytes     *int64  `yaml:"max_request_bytes"`
	MaxHeaderBytes      *int64  `yaml:"max_header_bytes"`
	ReadHeaderTimeoutMS *int64  `yaml:"read_header_timeout_ms"`
	ReadTimeoutSeconds  *int64  `yaml:"read_timeout_seconds"`
	WriteTimeoutSeconds *int64  `yaml:"write_timeout_seconds"`
	IdleTimeoutSeconds  *int64  `yaml:"idle_timeout_seconds"`
	ShutdownSeconds     *int64  `yaml:"shutdown_seconds"`
	LogLevel            *string `yaml:"log_level"`
}

// Load reads path and returns the api section's settings.
func Load(path string) (Settings, error) {
	f, err := os.Open(path)
	if err != nil {
		return Settings{}, fmt.Errorf("cannot open the platform config: %w", err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	if err != nil {
		return Settings{}, fmt.Errorf("cannot read the platform config: %w", err)
	}
	if len(data) > MaxFileBytes {
		return Settings{}, fmt.Errorf("the platform config is larger than %d bytes", MaxFileBytes)
	}
	return Parse(data)
}

// Parse reads a platform.yaml document and returns the api section's settings.
func Parse(data []byte) (Settings, error) {
	var top map[string]yaml.Node
	if err := yaml.Unmarshal(data, &top); err != nil {
		return Settings{}, errors.New("the platform config is not a YAML mapping")
	}
	node, ok := top["api"]
	if !ok {
		return Settings{}, errors.New("the platform config has no api section")
	}
	// The section is decoded on its own with unknown keys refused; the other sections belong to other services.
	section, err := yaml.Marshal(&node)
	if err != nil {
		return Settings{}, errors.New("the api section cannot be read")
	}
	dec := yaml.NewDecoder(bytes.NewReader(section))
	dec.KnownFields(true)
	var doc apiDoc
	if err := dec.Decode(&doc); err != nil {
		return Settings{}, fmt.Errorf("invalid api section: %w", err)
	}
	return doc.settings()
}

func (d apiDoc) settings() (Settings, error) {
	var s Settings
	var err error
	if s.Listen, err = loopback("api.listen", d.Listen); err != nil {
		return Settings{}, err
	}
	if s.MetricsListen, err = loopback("api.metrics_listen", d.MetricsListen); err != nil {
		return Settings{}, err
	}
	if s.Listen.Port() == s.MetricsListen.Port() {
		return Settings{}, errors.New("api.listen and api.metrics_listen must use different ports")
	}
	values := map[string]*int64{
		"max_connections": d.MaxConnections, "max_request_bytes": d.MaxRequestBytes,
		"max_header_bytes": d.MaxHeaderBytes, "read_header_timeout_ms": d.ReadHeaderTimeoutMS,
		"read_timeout_seconds": d.ReadTimeoutSeconds, "write_timeout_seconds": d.WriteTimeoutSeconds,
		"idle_timeout_seconds": d.IdleTimeoutSeconds, "shutdown_seconds": d.ShutdownSeconds,
	}
	for _, b := range Bounds {
		v := values[b.Key]
		if v == nil {
			return Settings{}, fmt.Errorf("api.%s is missing", b.Key)
		}
		if *v < b.Min || *v > b.Max {
			return Settings{}, fmt.Errorf("api.%s must be %d to %d", b.Key, b.Min, b.Max)
		}
	}
	s.MaxConnections = int(*d.MaxConnections)
	s.MaxRequestBytes = *d.MaxRequestBytes
	s.MaxHeaderBytes = int(*d.MaxHeaderBytes)
	s.ReadHeaderTimeout = time.Duration(*d.ReadHeaderTimeoutMS) * time.Millisecond
	s.ReadTimeout = time.Duration(*d.ReadTimeoutSeconds) * time.Second
	s.WriteTimeout = time.Duration(*d.WriteTimeoutSeconds) * time.Second
	s.IdleTimeout = time.Duration(*d.IdleTimeoutSeconds) * time.Second
	s.ShutdownTimeout = time.Duration(*d.ShutdownSeconds) * time.Second
	if s.ReadHeaderTimeout > s.ReadTimeout {
		return Settings{}, errors.New("api.read_header_timeout_ms must not exceed api.read_timeout_seconds")
	}
	if d.LogLevel == nil {
		return Settings{}, errors.New("api.log_level is missing")
	}
	for _, level := range LogLevels {
		if *d.LogLevel == level {
			s.LogLevel = level
			return s, nil
		}
	}
	return Settings{}, errors.New("api.log_level must be debug, info, warn or error")
}

// loopback parses host:port and refuses anything but a loopback address with a port from 1 to 65535.
func loopback(key string, value *string) (netip.AddrPort, error) {
	if value == nil {
		return netip.AddrPort{}, fmt.Errorf("%s is missing", key)
	}
	host, port, err := net.SplitHostPort(*value)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("%s must be host:port", key)
	}
	// Exactly the two addresses the schema's pattern allows.
	addr, err := netip.ParseAddr(host)
	if err != nil || (addr != netip.MustParseAddr("127.0.0.1") && addr != netip.IPv6Loopback()) {
		return netip.AddrPort{}, fmt.Errorf("%s must be a loopback address (127.0.0.1 or [::1])", key)
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 {
		return netip.AddrPort{}, fmt.Errorf("%s must have a port from 1 to 65535", key)
	}
	return netip.AddrPortFrom(addr, uint16(number)), nil
}
