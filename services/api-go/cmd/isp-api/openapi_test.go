package main

import (
	"os"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"isp-log-platform/services/api-go/internal/server"
)

// TestOpenAPIMatchesTheServer: every route main serves and every monitoring path is described, nothing else is;
// each API operation's x-isp-permission is its route's, and a monitoring path has none (part 2.4c2); and every
// error code is listed.
func TestOpenAPIMatchesTheServer(t *testing.T) {
	data, err := os.ReadFile("../../openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		OpenAPI    string                    `yaml:"openapi"`
		Paths      map[string]map[string]any `yaml:"paths"`
		Components struct {
			Schemas struct {
				Error struct {
					Properties struct {
						Error struct {
							Properties struct {
								Code struct {
									Enum []string `yaml:"enum"`
								} `yaml:"code"`
							} `yaml:"properties"`
						} `yaml:"error"`
					} `yaml:"properties"`
				} `yaml:"Error"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Errorf("openapi %q", doc.OpenAPI)
	}
	verbs := map[string]bool{"get": true, "head": true, "post": true, "put": true, "patch": true, "delete": true, "options": true}
	described := map[string]bool{}
	permissions := map[string]string{}
	for path, item := range doc.Paths {
		listener, _ := item["x-isp-listener"].(string)
		if listener == "" {
			listener = "api"
		}
		for verb, op := range item {
			if verbs[verb] {
				key := listener + " " + strings.ToUpper(verb) + " " + path
				described[key] = true
				operation, _ := op.(map[string]any)
				permissions[key], _ = operation["x-isp-permission"].(string)
			}
		}
	}
	served := map[string]bool{}
	for _, r := range apiRoutes(nil, nil) {
		key := "api " + r.Method + " " + r.Path
		served[key] = true
		if permissions[key] != r.Permission {
			t.Errorf("%s: x-isp-permission %q, the route's %q", key, permissions[key], r.Permission)
		}
	}
	for _, p := range server.MonitoringPaths {
		if got := permissions["monitoring GET "+p]; got != "" {
			t.Errorf("monitoring GET %s: x-isp-permission %q", p, got)
		}
	}
	for _, p := range server.MonitoringPaths {
		served["monitoring GET "+p] = true
	}
	for k := range served {
		if !described[k] {
			t.Errorf("served but not in openapi.yaml: %s", k)
		}
	}
	for k := range described {
		if !served[k] {
			t.Errorf("in openapi.yaml but not served: %s", k)
		}
	}
	listed := map[string]bool{}
	for _, c := range doc.Components.Schemas.Error.Properties.Error.Properties.Code.Enum {
		listed[c] = true
	}
	for code := range server.Codes {
		if !listed[code] {
			t.Errorf("error code %s is not in openapi.yaml", code)
		}
	}
	if len(listed) != len(server.Codes) {
		t.Errorf("openapi.yaml lists %d error codes, the server has %d", len(listed), len(server.Codes))
	}
}
