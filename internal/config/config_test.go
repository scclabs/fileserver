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

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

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
	if cfg.Gateway.Port != 443 || cfg.Gateway.RoutingMode != RoutingModeSubdomain ||
		cfg.FileServer.HostPrefix != "files-" || cfg.FileServer.DefaultAuthMode != "Basic" ||
		cfg.ExternalAuth.Provider != ExternalAuthProviderAgentgateway ||
		cfg.NetworkPolicy.EgressPolicy != EgressPolicyDenyAll ||
		cfg.Activator.ServicePort != 8080 || cfg.Activator.WakeTimeout.Duration != 60*time.Second {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if got := cfg.Gateway.URL("files-a"); got != "https://files-a.files.example.com" {
		t.Fatalf("URL() = %q", got)
	}
}

func TestParseExtendedFeatures(t *testing.T) {
	raw := []byte(`
gateway:
  name: files
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
  allowCustomHostname: true
fileServer:
  mountAtRoot: true
  capabilities:
    allowArchive: false
    hidden: [".git", "*.secret"]
  pod:
    priorityClassName: storage-high
    terminationGracePeriodSeconds: 120
    securityContext:
      runAsUser: 2000
      runAsGroup: 2000
      fsGroup: 2000
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://auth.svc
networkPolicy:
  enabled: true
  egressPolicy: AllowAll
  allowSameNamespace: true
activator:
  enabled: true
  serviceName: fileserver-activator
  serviceNamespace: fileserver-system
  servicePort: 8082
  wakeTimeout: 45s
  proxyAllTraffic: true
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if cfg.Gateway.RoutingMode != RoutingModePath || cfg.Gateway.PathPrefix != "/files" {
		t.Fatalf("unexpected gateway path config: %+v", cfg.Gateway)
	}
	if !cfg.FileServer.MountAtRoot || cfg.FileServer.Capabilities.AllowArchive == nil || *cfg.FileServer.Capabilities.AllowArchive {
		t.Fatalf("unexpected capabilities/mountAtRoot: %+v", cfg.FileServer)
	}
	if cfg.ExternalAuth.Provider != ExternalAuthProviderEnvoyGateway {
		t.Fatalf("provider = %q, want EnvoyGateway", cfg.ExternalAuth.Provider)
	}
	if !cfg.NetworkPolicy.Enabled || !cfg.NetworkPolicy.AllowActivatorEnabled() || cfg.NetworkPolicy.EgressPolicy != EgressPolicyAllowAll {
		t.Fatalf("unexpected networkPolicy: %+v", cfg.NetworkPolicy)
	}
	if !cfg.Activator.Enabled || cfg.Activator.ServicePort != 8082 || cfg.Activator.WakeTimeout.Duration != 45*time.Second || !cfg.Activator.ProxyAllTraffic {
		t.Fatalf("unexpected activator: %+v", cfg.Activator)
	}

	fsDefault := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a"}}
	fsNamed := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-data", Namespace: "ns-a"}}
	fsCustomHost := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: "ns-a"},
		Spec:       v1.FileServerSpec{Hostname: "data.custom.org"},
	}
	if got := RoutePathPrefix(cfg, fsDefault); got != "/files/ns-a" {
		t.Fatalf("RoutePathPrefix(default) = %q, want /files/ns-a", got)
	}
	if got := RoutePathPrefix(cfg, fsNamed); got != "/files/ns-a/pvc-data" {
		t.Fatalf("RoutePathPrefix(named) = %q, want /files/ns-a/pvc-data", got)
	}
	if got := ExternalURL(cfg, fsNamed); got != "https://files.example.com/files/ns-a/pvc-data" {
		t.Fatalf("ExternalURL(named) = %q", got)
	}
	if got := ExternalURL(cfg, fsCustomHost); got != "https://data.custom.org/files/ns-a/custom" {
		t.Fatalf("ExternalURL(customHost) = %q", got)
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
		`gateway: {routingMode: Ingress}`,
		`gateway: {routingMode: Path, pathPrefix: "files"}`,
		`gateway: {routingMode: Path, pathPrefix: "/files/"}`,
		`gateway: {routingMode: Path, pathPrefix: "/files/../bad"}`,
		`fileServer: {idleTimeout: -5s}`,
		`fileServer: {capabilities: {hidden: ["a,b"]}}`,
		`fileServer: {capabilities: {hidden: ["$(DUFS_PASSWORD)"]}}`,
		`fileServer: {capabilities: {hidden: ["--allow-all"]}}`,
		`fileServer: {capabilities: {hidden: [""]}}`,
		`fileServer: {pod: {securityContext: {runAsUser: -1}}}`,
		`fileServer: {pod: {terminationGracePeriodSeconds: -5}}`,
		`externalAuth: {provider: Traefik}`,
		`externalAuth: {verifyURL: "ftp://bad.local"}`,
		`externalAuth: {verifyURL: "http:///nohost"}`,
		`externalAuth: {verifyPath: "relative/path"}`,
		`externalAuth: {verifyPath: "/v1/../escape"}`,
		`externalAuth: {verifyPath: "/v1/auth\nX-Injected: 1"}`,
		`externalAuth: {audience: "fileserver bad"}`,
		`externalAuth: {scope: "files:rw\r\n"}`,
		`networkPolicy: {egressPolicy: Block}`,
		`activator: {enabled: true}`,
		`activator: {servicePort: 70000}`,
		`activator: {wakeTimeout: -1s}`,
	}
	for _, raw := range invalid {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("Parse(%s) succeeded, want error", raw)
		}
	}
}

func TestCustomHostnameAndUnpublishedRouting(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a"},
		Spec:       v1.FileServerSpec{Hostname: "custom.example.com"},
	}

	unpublished, err := Parse([]byte("gateway: {domain: files.example.com, allowCustomHostname: true}"))
	if err != nil {
		t.Fatal(err)
	}
	if got := RouteHost(unpublished, fs); got != "" {
		t.Fatalf("RouteHost(unpublished) = %q, want empty", got)
	}

	disabledCustom, err := Parse([]byte("gateway: {name: gw, domain: files.example.com}"))
	if err != nil {
		t.Fatal(err)
	}
	if got := RouteHost(disabledCustom, fs); got != "files-ns-a.files.example.com" {
		t.Fatalf("RouteHost(allowCustomHostname=false) = %q, want default host", got)
	}
}
