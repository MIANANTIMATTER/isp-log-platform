package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

const example = "../../../../configs/platform.example.yaml"

// section is a valid api section; tests change one line of it.
const section = `api:
  listen: 127.0.0.1:9660
  metrics_listen: 127.0.0.1:9650
  max_connections: 64
  max_request_bytes: 65536
  max_header_bytes: 16384
  read_header_timeout_ms: 5000
  read_timeout_seconds: 30
  write_timeout_seconds: 60
  idle_timeout_seconds: 60
  shutdown_seconds: 20
  user: isp_api
  password_file: /run/isp-test/api-password
  db_max_connections: 8
  password_hashes_at_once: 4
  session_idle_minutes: 30
  session_absolute_hours: 8
  sessions_per_user: 3
  sessions_max: 30
  log_level: info
`

// catalogSection is the writer's catalog section; isp-api reads its server, never its login.
const catalogSection = `catalog:
  host: 127.0.0.1
  port: 5432
  database: isp_log_catalog
  user: isp_log_writer
  password_file: /etc/isp-log-platform/secrets/catalog-password
  sslmode: disable
  max_connections: 16
`

func with(old, replacement string) []byte {
	if !strings.Contains(section, old) {
		panic("test section has no " + old)
	}
	return []byte("other: {kept: for other services}\n" + strings.Replace(section, old, replacement, 1) + catalogSection)
}

func withCatalog(old, replacement string) []byte {
	if !strings.Contains(catalogSection, old) {
		panic("test catalog section has no " + old)
	}
	return []byte(section + strings.Replace(catalogSection, old, replacement, 1))
}

func TestTheExampleLoads(t *testing.T) {
	s, err := Load(example)
	if err != nil {
		t.Fatalf("the example config: %v", err)
	}
	if s.Listen.String() != "127.0.0.1:9660" || s.MetricsListen.String() != "127.0.0.1:9650" {
		t.Errorf("listeners %v %v", s.Listen, s.MetricsListen)
	}
	want := Settings{
		Listen: s.Listen, MetricsListen: s.MetricsListen, MaxConnections: 64, MaxRequestBytes: 65536,
		MaxHeaderBytes: 16384, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second, ShutdownTimeout: 20 * time.Second,
		LogLevel: "info", PasswordHashesAtOnce: 4, SessionIdle: 30 * time.Minute, SessionAbsolute: 8 * time.Hour,
		SessionsPerUser: 3, SessionsMax: 30,
		Catalog: Catalog{Host: "127.0.0.1", Port: 5432, Database: "isp_log_catalog", User: "isp_api",
			PasswordFile: "/etc/isp-log-platform/secrets/api-password", MaxConnections: 8},
	}
	if s != want {
		t.Errorf("got %+v, want %+v", s, want)
	}
}

func TestOtherSectionsAreLeftToTheirServices(t *testing.T) {
	if _, err := Parse(with("log_level: info", "log_level: warn")); err != nil {
		t.Fatal(err)
	}
}

func TestEveryKeyIsRequired(t *testing.T) {
	for _, line := range strings.Split(strings.TrimSpace(section), "\n")[1:] {
		key := strings.TrimSpace(strings.SplitN(line, ":", 2)[0])
		_, err := Parse(with(line+"\n", ""))
		if err == nil || !strings.Contains(err.Error(), "api."+key+" is missing") {
			t.Errorf("without %s: %v", key, err)
		}
	}
}

func TestRefused(t *testing.T) {
	cases := []struct{ name, old, replacement, want string }{
		{"unknown key", "log_level: info", "log_level: info\n  debug_endpoints: true", "debug_endpoints"},
		{"duplicate key", "log_level: info", "log_level: info\n  log_level: debug", "already defined"},
		{"wildcard listen", "listen: 127.0.0.1:9660", "listen: 0.0.0.0:9660", "api.listen must be a loopback"},
		{"IPv6 wildcard", "listen: 127.0.0.1:9660", "listen: '[::]:9660'", "api.listen must be a loopback"},
		{"public address", "metrics_listen: 127.0.0.1:9650", "metrics_listen: 192.0.2.1:9650", "api.metrics_listen must be a loopback"},
		{"a host name", "listen: 127.0.0.1:9660", "listen: localhost:9660", "api.listen must be a loopback"},
		{"no port", "listen: 127.0.0.1:9660", "listen: 127.0.0.1", "api.listen must be host:port"},
		{"port 0", "listen: 127.0.0.1:9660", "listen: 127.0.0.1:0", "port from 1 to 65535"},
		{"port 65536", "listen: 127.0.0.1:9660", "listen: 127.0.0.1:65536", "port from 1 to 65535"},
		{"one port twice", "metrics_listen: 127.0.0.1:9650", "metrics_listen: '[::1]:9660'", "different ports"},
		{"connections 0", "max_connections: 64", "max_connections: 0", "api.max_connections must be 1 to 10000"},
		{"connections 10001", "max_connections: 64", "max_connections: 10001", "api.max_connections must be 1 to 10000"},
		{"body 1023", "max_request_bytes: 65536", "max_request_bytes: 1023", "api.max_request_bytes must be 1024 to"},
		{"body 1 MiB + 1", "max_request_bytes: 65536", "max_request_bytes: 1048577", "api.max_request_bytes must be 1024 to"},
		{"headers 4095", "max_header_bytes: 16384", "max_header_bytes: 4095", "api.max_header_bytes"},
		{"header wait 99 ms", "read_header_timeout_ms: 5000", "read_header_timeout_ms: 99", "api.read_header_timeout_ms"},
		{"read 0 s", "read_timeout_seconds: 30", "read_timeout_seconds: 0", "api.read_timeout_seconds"},
		{"write 3601 s", "write_timeout_seconds: 60", "write_timeout_seconds: 3601", "api.write_timeout_seconds"},
		{"idle 0 s", "idle_timeout_seconds: 60", "idle_timeout_seconds: 0", "api.idle_timeout_seconds"},
		{"shutdown 301 s", "shutdown_seconds: 20", "shutdown_seconds: 301", "api.shutdown_seconds must be 1 to 300"},
		{"header wait above request", "read_timeout_seconds: 30", "read_timeout_seconds: 4", "must not exceed"},
		{"a negative number", "max_connections: 64", "max_connections: -1", "api.max_connections"},
		{"a string for a number", "max_connections: 64", "max_connections: many", "invalid api section"},
		{"unknown log level", "log_level: info", "log_level: trace", "api.log_level must be"},
		{"a login in capitals", "user: isp_api", "user: ISP_API", "api.user has a form"},
		{"a login with a quote", "user: isp_api", `user: "isp'api"`, "api.user has a form"},
		{"the writer's login", "user: isp_api", "user: isp_log_writer", "not catalog.user"},
		{"a relative secret", "password_file: /run/isp-test/api-password", "password_file: secrets/api", "api.password_file has a form"},
		{"a secret with a space", "password_file: /run/isp-test/api-password", "password_file: /run/a b", "api.password_file has a form"},
		{"a pool of 0", "db_max_connections: 8", "db_max_connections: 0", "api.db_max_connections must be 1 to 64"},
		{"a pool of 65", "db_max_connections: 8", "db_max_connections: 65", "api.db_max_connections must be 1 to 64"},
		{"no hash at once", "password_hashes_at_once: 4", "password_hashes_at_once: 0", "api.password_hashes_at_once must be 1 to 16"},
		{"17 hashes at once", "password_hashes_at_once: 4", "password_hashes_at_once: 17", "api.password_hashes_at_once must be 1 to 16"},
		{"idle 0 minutes", "session_idle_minutes: 30", "session_idle_minutes: 0", "api.session_idle_minutes must be 1 to 1440"},
		{"absolute 25 hours", "session_absolute_hours: 8", "session_absolute_hours: 25", "api.session_absolute_hours must be 1 to 24"},
		{"idle above absolute", "session_idle_minutes: 30", "session_idle_minutes: 481", "api.session_idle_minutes must not exceed"},
		{"no session per user", "sessions_per_user: 3", "sessions_per_user: 0", "api.sessions_per_user must be 1 to 20"},
		{"21 sessions per user", "sessions_per_user: 3", "sessions_per_user: 21", "api.sessions_per_user must be 1 to 20"},
		{"no session at all", "sessions_max: 30", "sessions_max: 0", "api.sessions_max must be 1 to 10000"},
		{"a cap below one user's", "sessions_max: 30", "sessions_max: 2", "api.sessions_max must be at least"},
	}
	for _, c := range cases {
		_, err := Parse(with(c.old, c.replacement))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error containing %q", c.name, err, c.want)
		}
	}
}

// TestTheCatalogServer: isp-api takes the server from the catalog section, under the rule every service's catalog
// connection follows (crates/catalog, config.rs): loopback with sslmode disable until TLS is built.
func TestTheCatalogServer(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "127.0.0.2", "localhost"} {
		s, err := Parse(withCatalog("host: 127.0.0.1", "host: "+host))
		if err != nil || s.Catalog.Host != host {
			t.Errorf("%s: %v", host, err)
		}
	}
	cases := []struct{ name, old, replacement, want string }{
		{"a public address", "host: 127.0.0.1", "host: 192.0.2.10", "catalog.host must be loopback"},
		{"a host name", "host: 127.0.0.1", "host: db.example", "catalog.host must be loopback"},
		{"the wildcard", "host: 127.0.0.1", "host: 0.0.0.0", "catalog.host must be loopback"},
		{"IPv6, which the schema refuses", "host: 127.0.0.1", "host: '::1'", "catalog.host has a form"},
		{"no host", "  host: 127.0.0.1\n", "", "catalog.host is missing"},
		{"port 0", "port: 5432", "port: 0", "catalog.port must be 1 to 65535"},
		{"no port", "  port: 5432\n", "", "catalog.port must be 1 to 65535"},
		{"a database with a dash", "database: isp_log_catalog", "database: isp-log", "catalog.database has a form"},
		{"TLS, not built yet", "sslmode: disable", "sslmode: verify-full", "catalog.sslmode must be disable"},
		{"no sslmode", "  sslmode: disable\n", "", "catalog.sslmode must be disable"},
		{"a string for the port", "port: 5432", "port: postgres", "the catalog section cannot be read"},
	}
	for _, c := range cases {
		_, err := Parse(withCatalog(c.old, c.replacement))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error containing %q", c.name, err, c.want)
		}
	}
	if _, err := Parse([]byte(section)); err == nil || !strings.Contains(err.Error(), "no catalog section") {
		t.Errorf("without a catalog section: %v", err)
	}
}

func TestNoUsableSection(t *testing.T) {
	cases := map[string]string{
		"no api section":   "search: {metrics_listen: '127.0.0.1:9640'}\n",
		"api is null":      "api:\n",
		"not a mapping":    "- a\n- list\n",
		"not YAML":         "api: [unclosed\n",
		"api is a list":    "api: [1, 2]\n",
		"empty file":       "",
		"api is a string":  "api: listen\n",
		"nested too deep":  "api: {listen: {host: 127.0.0.1}}\n",
		"anchor elsewhere": "x: &a {listen: 1}\napi: *a\n",
	}
	for name, doc := range cases {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLoadBoundsTheFile(t *testing.T) {
	dir := t.TempDir()
	big := filepath.Join(dir, "big.yaml")
	data := append(with("log_level: info", "log_level: info"), []byte("# "+strings.Repeat("x", MaxFileBytes)+"\n")...)
	if err := os.WriteFile(big, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(big); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Errorf("a file over %d bytes: %v", MaxFileBytes, err)
	}
	if _, err := Load(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("a missing file was accepted")
	}
}

// TestTheseChecksAreTheSchemasRules holds isp-api's own checks equal to the api section of the platform schema,
// which every Rust service, the deploy's preflight and `make validate-configs` apply to the whole file.
func TestTheseChecksAreTheSchemasRules(t *testing.T) {
	data, err := os.ReadFile("../../../../configs/schema/platform.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	type property struct {
		Type    string   `json:"type"`
		Minimum *int64   `json:"minimum"`
		Maximum *int64   `json:"maximum"`
		Pattern string   `json:"pattern"`
		Enum    []string `json:"enum"`
		Ref     string   `json:"$ref"`
	}
	var schema struct {
		Properties struct {
			API struct {
				AdditionalProperties *bool               `json:"additionalProperties"`
				Required             []string            `json:"required"`
				Properties           map[string]property `json:"properties"`
			} `json:"api"`
			Catalog struct {
				Required   []string            `json:"required"`
				Properties map[string]property `json:"properties"`
			} `json:"catalog"`
		} `json:"properties"`
		Definitions map[string]property `json:"definitions"`
		Required    []string            `json:"required"`
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	api := schema.Properties.API
	if api.AdditionalProperties == nil || *api.AdditionalProperties {
		t.Error("the schema allows keys isp-api refuses")
	}
	for _, key := range schema.Required {
		if key == "api" {
			t.Error("the schema requires the api section; it is optional for hosts without isp-api")
		}
	}
	keys := []string{"listen", "metrics_listen", "log_level", "user", "password_file"}
	for _, b := range Bounds {
		keys = append(keys, b.Key)
		p, ok := api.Properties[b.Key]
		if !ok || p.Type != "integer" || p.Minimum == nil || p.Maximum == nil {
			t.Errorf("%s: the schema has no integer range", b.Key)
			continue
		}
		if *p.Minimum != b.Min || *p.Maximum != b.Max {
			t.Errorf("%s: the schema says %d to %d, isp-api %d to %d", b.Key, *p.Minimum, *p.Maximum, b.Min, b.Max)
		}
	}
	sort.Strings(keys)
	required := append([]string(nil), api.Required...)
	sort.Strings(required)
	described := make([]string, 0, len(api.Properties))
	for k := range api.Properties {
		described = append(described, k)
	}
	sort.Strings(described)
	if strings.Join(required, ",") != strings.Join(keys, ",") || strings.Join(described, ",") != strings.Join(keys, ",") {
		t.Errorf("keys: the schema requires %v and describes %v, isp-api reads %v", required, described, keys)
	}
	if got := strings.Join(api.Properties["log_level"].Enum, ","); got != strings.Join(LogLevels, ",") {
		t.Errorf("log levels: the schema %s, isp-api %v", got, LogLevels)
	}
	// The string keys isp-api reads, in api and in catalog: the same patterns, following a $ref.
	catalog := schema.Properties.Catalog
	for place, want := range Patterns {
		section, key, _ := strings.Cut(place, ".")
		p, ok := api.Properties[key], true
		if section == "catalog" {
			p, ok = catalog.Properties[key]
			if !strings.Contains(","+strings.Join(catalog.Required, ",")+",", ","+key+",") {
				t.Errorf("%s: the schema does not require it", place)
			}
		}
		if ref, found := strings.CutPrefix(p.Ref, "#/definitions/"); found {
			p = schema.Definitions[ref]
		}
		if !ok || p.Pattern != want {
			t.Errorf("%s: the schema's pattern is %q, isp-api's %q", place, p.Pattern, want)
		}
	}
	for _, key := range []string{"port", "sslmode"} {
		if !strings.Contains(","+strings.Join(catalog.Required, ",")+",", ","+key+",") {
			t.Errorf("catalog.%s: the schema does not require it", key)
		}
	}
	if p := catalog.Properties["port"]; p.Minimum == nil || *p.Minimum != 1 || p.Maximum == nil || *p.Maximum != 65535 {
		t.Error("catalog.port: the schema's range is not 1 to 65535")
	}
	if !strings.Contains(","+strings.Join(catalog.Properties["sslmode"].Enum, ",")+",", ",disable,") {
		t.Error("catalog.sslmode: the schema no longer allows disable, the only mode isp-api accepts")
	}
	// The listeners: the schema's pattern, and isp-api accepting nothing it refuses.
	const pattern = `^(127\.0\.0\.1|\[::1\]):[0-9]{1,5}$`
	for _, key := range []string{"listen", "metrics_listen"} {
		if got := api.Properties[key].Pattern; got != pattern {
			t.Errorf("%s: the schema's pattern is now %q; review isp-api's loopback check", key, got)
		}
	}
	re := regexp.MustCompile(pattern)
	for _, value := range []string{"127.0.0.1:9660", "[::1]:9660", "127.0.0.2:9660", "[::ffff:127.0.0.1]:9660",
		"0.0.0.0:9660", "localhost:9660", "127.0.0.1:0", "127.0.0.1:99999", "127.0.0.1:080"} {
		v := value
		_, err := loopback("api.listen", &v)
		if err == nil && !re.MatchString(value) {
			t.Errorf("isp-api accepts %s, which the schema refuses", value)
		}
	}
}
