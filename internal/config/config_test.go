/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package config

import "testing"

func TestParseGateway(t *testing.T) {
	raw := []byte(`
gateway:
  name: files
  namespace: gateway-system
  domain: files.example.com
  annotations:
    example.com/policy: auth
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if !cfg.Gateway.Published() || cfg.Gateway.Annotations["example.com/policy"] != "auth" {
		t.Fatalf("got gateway = %+v", cfg.Gateway)
	}
	if cfg.Gateway.Port != 443 || cfg.FileServer.HostPrefix != "files-" || cfg.FileServer.DefaultAuthMode != "Basic" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if got := cfg.Gateway.URL("files-a"); got != "https://files-a.files.example.com" {
		t.Fatalf("URL() = %q", got)
	}
}

func TestParseRejectsUnknownAuthMode(t *testing.T) {
	if _, err := Parse([]byte("fileServer: {defaultAuthMode: Digest}")); err == nil {
		t.Fatal("Parse() accepted an unknown defaultAuthMode")
	}
}

func TestUnpublishedWithoutGatewayName(t *testing.T) {
	cfg, err := Parse([]byte("gateway: {domain: files.example.com}"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Gateway.Published() {
		t.Fatal("a config without a Gateway name must not be published")
	}
}

func TestParseValidationRejectsUnsafeValues(t *testing.T) {
	invalid := []string{
		`gateway: {port: -1}`,
		`gateway: {port: 70000}`,
		`fileServer: {idleTimeout: -5s}`,
		`externalAuth: {verifyURL: "ftp://bad.local"}`,
		`externalAuth: {verifyURL: "http:///nohost"}`,
		`externalAuth: {verifyPath: "relative/path"}`,
		`externalAuth: {verifyPath: "/v1/../escape"}`,
		`externalAuth: {verifyPath: "/v1/auth\nX-Injected: 1"}`,
		`externalAuth: {audience: "fileserver bad"}`,
		`externalAuth: {scope: "files:rw\r\n"}`,
	}
	for _, raw := range invalid {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("Parse(%s) succeeded, want error", raw)
		}
	}
}
