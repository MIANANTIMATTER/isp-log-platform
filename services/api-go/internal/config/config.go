// Package config reads isp-api's settings: the api section of platform.yaml (ADR 0002, ADR 0031).
//
// The whole file is checked against configs/schema/platform.schema.json by every Rust service when it starts (the
// schema is built into each binary by inventory::PlatformSettings), by the deploy's preflight and by
// `make validate-configs`. isp-api does not carry a JSON Schema validator; it checks the api section on its own with
// the schema's rules, strictly: an unknown or missing key, a value out of range, or a listener off loopback is
// refused before anything starts. TestTheseChecksAreTheSchemasRules fails when the two differ. Errors name the
// key, never a secret.
//
// From part 2.4a2b it also reads the catalog section's host, port, database and sslmode: isp-api logs in to the same
// PostgreSQL as its own role (api.user, a member of api_reader and api_identity, migration 17, and of audit_reader,
// migration 20), never as the writer.
//
// From part 2.5b5 Notice reads isp-monitor's email settings too, for the alert email of a recovered admin.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"regexp"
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
	// PasswordHashesAtOnce bounds the Argon2id hashes computed at once, each using 64 MiB (ADR 0031).
	PasswordHashesAtOnce int
	// SessionIdle ends a session not used for this long; SessionAbsolute ends it this long after the login, at most
	// 24 hours (ADR 0031 decision 7, part 2.4b3b1).
	SessionIdle, SessionAbsolute time.Duration
	// SessionsPerUser is how many sessions one account may have; a login beyond it ends the account's oldest.
	SessionsPerUser int
	// SessionsMax is how many sessions the platform may have; a login beyond it is refused.
	SessionsMax int
	// Catalog is where and as whom isp-api logs in to PostgreSQL (part 2.4a2b).
	Catalog Catalog
}

// Catalog is isp-api's PostgreSQL login: api.user with the secret in api.password_file, on the server the catalog
// section names. As for every service, the server must be on loopback with sslmode disable until TLS is built.
type Catalog struct {
	Host         string
	Port         uint16
	Database     string
	User         string
	PasswordFile string
	// MaxConnections bounds the pool (api.db_max_connections).
	MaxConnections int
}

// Patterns are the schema's patterns for the string keys checked here, by their place in platform.yaml. They must
// equal the schema's (TestTheseChecksAreTheSchemasRules).
var Patterns = map[string]string{
	"api.user":          `^[a-z_][a-z0-9_]{0,62}$`,
	"api.password_file": `^/[A-Za-z0-9._/-]+$`,
	"catalog.host":      `^[A-Za-z0-9.-]+$`,
	"catalog.database":  `^[a-z_][a-z0-9_]{0,62}$`,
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
	{"db_max_connections", 1, 64},
	{"password_hashes_at_once", 1, 16},
	{"session_idle_minutes", 1, 1440},
	{"session_absolute_hours", 1, 24},
	{"sessions_per_user", 1, 20},
	{"sessions_max", 1, 10000},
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
	User                *string `yaml:"user"`
	PasswordFile        *string `yaml:"password_file"`
	DBMaxConnections    *int64  `yaml:"db_max_connections"`
	PasswordHashes      *int64  `yaml:"password_hashes_at_once"`
	SessionIdleMinutes  *int64  `yaml:"session_idle_minutes"`
	SessionAbsoluteHrs  *int64  `yaml:"session_absolute_hours"`
	SessionsPerUser     *int64  `yaml:"sessions_per_user"`
	SessionsMax         *int64  `yaml:"sessions_max"`
}

// catalogDoc is the part of the catalog section isp-api reads. The section's other keys are the writer's.
type catalogDoc struct {
	Host     *string `yaml:"host"`
	Port     *int64  `yaml:"port"`
	Database *string `yaml:"database"`
	User     *string `yaml:"user"`
	SSLMode  *string `yaml:"sslmode"`
}

// Load reads path and returns the api section's settings.
func Load(path string) (Settings, error) {
	data, err := read(path)
	if err != nil {
		return Settings{}, err
	}
	return Parse(data)
}

// read returns the platform config's bytes, at most MaxFileBytes of them.
func read(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("cannot open the platform config: %w", err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("cannot read the platform config: %w", err)
	}
	if len(data) > MaxFileBytes {
		return nil, fmt.Errorf("the platform config is larger than %d bytes", MaxFileBytes)
	}
	return data, nil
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
	s, err := doc.settings()
	if err != nil {
		return Settings{}, err
	}
	catalogNode, ok := top["catalog"]
	if !ok {
		return Settings{}, errors.New("the platform config has no catalog section")
	}
	var c catalogDoc
	if err := catalogNode.Decode(&c); err != nil {
		return Settings{}, errors.New("the catalog section cannot be read")
	}
	if s.Catalog, err = c.catalog(doc); err != nil {
		return Settings{}, err
	}
	return s, nil
}

func (c catalogDoc) catalog(api apiDoc) (Catalog, error) {
	host, err := matching("catalog.host", c.Host)
	if err != nil {
		return Catalog{}, err
	}
	// The rule of every service's catalog connection (crates/catalog, config.rs): no credentials over a network.
	if addr, err := netip.ParseAddr(host); host != "localhost" && (err != nil || !addr.IsLoopback()) {
		return Catalog{}, errors.New("catalog.host must be loopback: TLS is not implemented yet")
	}
	if c.Port == nil || *c.Port < 1 || *c.Port > 65535 {
		return Catalog{}, errors.New("catalog.port must be 1 to 65535")
	}
	database, err := matching("catalog.database", c.Database)
	if err != nil {
		return Catalog{}, err
	}
	if c.SSLMode == nil || *c.SSLMode != "disable" {
		return Catalog{}, errors.New("catalog.sslmode must be disable on loopback until TLS is implemented")
	}
	user, err := matching("api.user", api.User)
	if err != nil {
		return Catalog{}, err
	}
	if c.User != nil && *c.User == user {
		return Catalog{}, errors.New("api.user must be isp-api's own login, not catalog.user (the writer's)")
	}
	passwordFile, err := matching("api.password_file", api.PasswordFile)
	if err != nil {
		return Catalog{}, err
	}
	return Catalog{
		Host: host, Port: uint16(*c.Port), Database: database, User: user, PasswordFile: passwordFile,
		MaxConnections: int(*api.DBMaxConnections),
	}, nil
}

// matching returns a required string key that matches its schema pattern.
func matching(key string, value *string) (string, error) {
	if value == nil {
		return "", fmt.Errorf("%s is missing", key)
	}
	if !regexp.MustCompile(Patterns[key]).MatchString(*value) {
		return "", fmt.Errorf("%s has a form the schema does not allow", key)
	}
	return *value, nil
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
		"db_max_connections": d.DBMaxConnections, "password_hashes_at_once": d.PasswordHashes,
		"session_idle_minutes": d.SessionIdleMinutes, "session_absolute_hours": d.SessionAbsoluteHrs,
		"sessions_per_user": d.SessionsPerUser, "sessions_max": d.SessionsMax,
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
	s.PasswordHashesAtOnce = int(*d.PasswordHashes)
	s.SessionIdle = time.Duration(*d.SessionIdleMinutes) * time.Minute
	s.SessionAbsolute = time.Duration(*d.SessionAbsoluteHrs) * time.Hour
	s.SessionsPerUser = int(*d.SessionsPerUser)
	s.SessionsMax = int(*d.SessionsMax)
	if s.ReadHeaderTimeout > s.ReadTimeout {
		return Settings{}, errors.New("api.read_header_timeout_ms must not exceed api.read_timeout_seconds")
	}
	if s.SessionIdle > s.SessionAbsolute {
		return Settings{}, errors.New("api.session_idle_minutes must not exceed api.session_absolute_hours")
	}
	if s.SessionsMax < s.SessionsPerUser {
		return Settings{}, errors.New("api.sessions_max must be at least api.sessions_per_user")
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
