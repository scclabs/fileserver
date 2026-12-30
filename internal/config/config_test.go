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
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte("gateway: {domain: files.example.com}"))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if !cfg.Gateway.Published() || cfg.Gateway.Port != 443 || cfg.Gateway.RoutingMode != RoutingModeSubdomain ||
		cfg.FileServer.HostPrefix != "files-" || cfg.FileServer.DefaultAuthMode != "Basic" ||
		cfg.NetworkPolicy.EgressPolicy != EgressPolicyDenyAll ||
		cfg.ExternalAuth.VerifyPath != "/" || cfg.ExternalAuth.Timeout.Duration != 5*time.Second ||
		cfg.ExternalAuth.CacheTTL.Duration != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if len(cfg.ExternalAuth.ForwardHeaders) == 0 || len(cfg.ExternalAuth.RequestHeaders) == 0 {
		t.Fatalf("missing externalAuth header defaults: %+v", cfg.ExternalAuth)
	}
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "ns-a"}}
	host := RouteHost(cfg, fs)
	if !strings.HasPrefix(host, "files-data-ns-a-") || !strings.HasSuffix(host, ".files.example.com") {
		t.Fatalf("RouteHost() = %q", host)
	}
	if got := ExternalURL(cfg, fs); got != "https://"+host+"/" {
		t.Fatalf("ExternalURL() = %q", got)
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	if _, err := Parse([]byte("activator: {enabled: true}")); err == nil {
		t.Fatal("Parse() accepted a removed field")
	}
}

func TestAutoProvisionConfig(t *testing.T) {
	// Disabled by default, lazy=true, name=default.
	cfg, err := Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil) error = %v", err)
	}
	if cfg.AutoProvision.Enabled || cfg.AutoProvision.Name != "default" || !cfg.AutoProvision.Lazy() {
		t.Fatalf("unexpected autoProvision defaults: %+v", cfg.AutoProvision)
	}

	// Default selector matches fileserver.scclabs.dev/auto-provision=true.
	enabledCfg, err := Parse([]byte(`
fileServer:
  defaultAuthMode: Kubernetes
autoProvision:
  enabled: true
  excludeNamespaces: [excluded-ns]
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	optIn := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{v1.LabelAutoProvision: "true"}}}
	if !enabledCfg.AutoProvision.MatchesNamespace(optIn, "fileserver-system") {
		t.Fatal("expected default selector to match opt-in namespace")
	}
	if enabledCfg.AutoProvision.MatchesNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", Labels: map[string]string{v1.LabelAutoProvision: "true"}}}, "fileserver-system") {
		t.Fatal("kube-system must always be excluded")
	}
	if enabledCfg.AutoProvision.MatchesNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fileserver-system", Labels: map[string]string{v1.LabelAutoProvision: "true"}}}, "fileserver-system") {
		t.Fatal("operator namespace must always be excluded")
	}
	if enabledCfg.AutoProvision.MatchesNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "excluded-ns", Labels: map[string]string{v1.LabelAutoProvision: "true"}}}, "fileserver-system") {
		t.Fatal("excludeNamespaces entry must be excluded")
	}

	// Custom selector (matchExpressions Exists) + explicit opt-out override.
	customCfg, err := Parse([]byte(`
autoProvision:
  enabled: true
  name: shared
  onlyWhenPVCsExist: false
  namespaceSelector:
    matchExpressions:
      - key: tenant.example.com/team
        operator: Exists
  template:
    authMode: Kubernetes
    executionMode: Auto
    idleTimeout: 15m
    mountAtRoot: false
`))
	if err != nil {
		t.Fatalf("Parse(custom) error = %v", err)
	}
	if customCfg.AutoProvision.Lazy() || customCfg.AutoProvision.Name != "shared" {
		t.Fatalf("unexpected custom autoProvision: %+v", customCfg.AutoProvision)
	}
	tenantNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "alpha", Labels: map[string]string{"tenant.example.com/team": "alpha"}}}
	if !customCfg.AutoProvision.MatchesNamespace(tenantNS, "fileserver-system") {
		t.Fatal("expected custom matchExpressions selector to match")
	}
	optOutNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "beta",
		Labels: map[string]string{"tenant.example.com/team": "beta", v1.LabelAutoProvision: "false"},
	}}
	if customCfg.AutoProvision.MatchesNamespace(optOutNS, "fileserver-system") {
		t.Fatal("explicit opt-out label must override namespaceSelector")
	}
	terminatingNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "gamma", Labels: map[string]string{"tenant.example.com/team": "gamma"}},
		Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating},
	}
	if customCfg.AutoProvision.MatchesNamespace(terminatingNS, "fileserver-system") {
		t.Fatal("terminating namespace must not match")
	}
	spec := customCfg.AutoProvision.BuildSpec(customCfg)
	if spec.AuthMode != v1.AuthModeKubernetes || spec.ExecutionMode != v1.ExecutionModeAuto ||
		spec.IdleTimeout == nil || spec.IdleTimeout.Duration != 15*time.Minute ||
		spec.MountAtRoot == nil || *spec.MountAtRoot {
		t.Fatalf("unexpected BuildSpec(): %+v", spec)
	}

	// Explicit empty selector {} matches all non-system namespaces except opt-out,
	// and null fields matching Helm default values parse cleanly.
	matchAllCfg, err := Parse([]byte(`
autoProvision:
  enabled: true
  name: default
  namespaceSelector: {}
  excludeNamespaces: []
  onlyWhenPVCsExist: true
  template:
    authMode: ""
    executionMode: ""
    idleTimeout: null
    mountAtRoot: null
`))
	if err != nil {
		t.Fatalf("Parse(matchAll) error = %v", err)
	}
	plainNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "plain"}}
	if !matchAllCfg.AutoProvision.MatchesNamespace(plainNS, "fileserver-system") {
		t.Fatal("empty selector {} should match plain namespace")
	}
	if matchAllCfg.AutoProvision.MatchesNamespace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}, "fileserver-system") {
		t.Fatal("empty selector {} must still exclude kube-system")
	}

	// Rejects invalid name, selector, authMode, non-positive idleTimeout, and mountAtRoot: true.
	for _, bad := range []string{
		"autoProvision: {enabled: true, name: Bad_Name}",
		"autoProvision: {enabled: true, namespaceSelector: {matchExpressions: [{key: a, operator: Bogus}]}}",
		"autoProvision: {enabled: true, template: {authMode: OAuth}}",
		"autoProvision: {enabled: true, template: {idleTimeout: 0s}}",
		"autoProvision: {enabled: true, template: {idleTimeout: -1s}}",
		"autoProvision: {enabled: true, template: {mountAtRoot: true}}",
		"autoProvision: {enabled: true, excludeNamespaces: [Invalid_NS]}",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("Parse(%s) succeeded, want error", bad)
		}
	}
}

func TestPathModeAndCustomHostname(t *testing.T) {
	cfg, err := Parse([]byte(`
gateway:
  domain: files.example.com
  port: 8443
  routingMode: Path
  pathPrefix: /files
  allowCustomHostname: true
`))
	if err != nil {
		t.Fatal(err)
	}
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-data", Namespace: "ns-a"}}
	if got := RoutePathPrefix(cfg, fs); got != "/files/ns-a/pvc-data" {
		t.Fatalf("RoutePathPrefix() = %q", got)
	}
	if got := ExternalURL(cfg, fs); got != "https://files.example.com:8443/files/ns-a/pvc-data/" {
		t.Fatalf("ExternalURL() = %q", got)
	}
	custom := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: "ns-a"},
		Spec:       v1.FileServerSpec{Hostname: "data.custom.org"},
	}
	if got := RoutePathPrefix(cfg, custom); got != "" {
		t.Fatalf("custom hostname path prefix = %q, want empty", got)
	}
	if got := RouteHost(cfg, custom); got != "data.custom.org" {
		t.Fatalf("custom RouteHost() = %q", got)
	}

	noCustom, _ := Parse([]byte("gateway: {domain: files.example.com}"))
	if got := RouteHost(noCustom, custom); got == "data.custom.org" {
		t.Fatal("custom hostname honoured although allowCustomHostname is false")
	}
	unpublished, _ := Parse(nil)
	if got := RouteHost(unpublished, custom); got != "" {
		t.Fatalf("RouteHost(unpublished) = %q, want empty", got)
	}
}

func TestHostLabelBoundedAndUnique(t *testing.T) {
	long := strings.Repeat("a", 63)
	a := HostLabel("files-", long, "ns-a")
	b := HostLabel("files-", long, "ns-b")
	if len(a) > 63 || len(b) > 63 || a == b {
		t.Fatalf("HostLabel() = %q / %q", a, b)
	}
	// "a-b" in "c" and "a" in "b-c" must not collide.
	if HostLabel("files-", "a-b", "c") == HostLabel("files-", "a", "b-c") {
		t.Fatal("HostLabel collision on dashed names")
	}
}

func TestVolumeFilter(t *testing.T) {
	cfg, err := Parse([]byte(`
volumeFilter:
  denyLabels: {example.com/trash: "true"}
  autoExcludeLabels: {example.com/auto-expose: "false"}
`))
	if err != nil {
		t.Fatal(err)
	}
	vf := cfg.VolumeFilter
	if !vf.Denied(map[string]string{"example.com/trash": "true"}) || vf.Denied(map[string]string{"example.com/trash": "false"}) {
		t.Fatal("denyLabels not applied")
	}
	if !vf.Denied(map[string]string{v1.LabelExclude: "true"}) {
		t.Fatal("exclude label must always deny")
	}
	if !vf.AutoExcluded(map[string]string{"example.com/auto-expose": "false"}) ||
		!vf.AutoExcluded(map[string]string{v1.LabelAutoExpose: "false"}) {
		t.Fatal("autoExcludeLabels not applied")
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
		`fileServer: {defaultAuthMode: Digest}`,
		`fileServer: {hostPrefix: "UPPER"}`,
		`fileServer: {capabilities: {hidden: ["a/b"]}}`,
		`fileServer: {capabilities: {hidden: [""]}}`,
		`fileServer: {capabilities: {hidden: ["["]}}`,
		`fileServer: {pod: {securityContext: {runAsUser: -1}}}`,
		`fileServer: {pod: {terminationGracePeriodSeconds: -5}}`,
		`dataPlane: {defaultExecutionMode: Lambda}`,
		`dataPlane: {sharedPools: [{name: a, mountPath: /mnt/a}]}`,
		`dataPlane: {sharedPools: [{name: a, csiDriver: x, mountPath: /}]}`,
		`dataPlane: {sharedPools: [{name: a, csiDriver: x, mountPath: /a}, {name: a, csiDriver: y, mountPath: /b}]}`,
		`externalAuth: {verifyURL: "ftp://bad.local"}`,
		`externalAuth: {verifyURL: "http:///nohost"}`,
		`externalAuth: {verifyPath: "relative/path"}`,
		`externalAuth: {verifyPath: "/v1/../escape"}`,
		`externalAuth: {verifyPath: "/v1/./dot"}`,
		`externalAuth: {verifyPath: "/v1/check?a=1"}`,
		`externalAuth: {verifyPath: "/v1/check#frag"}`,
		`externalAuth: {verifyPath: "/v1\\bad"}`,
		`externalAuth: {cacheTTL: 1h}`,
		`externalAuth: {forwardHeaders: ["Bad Header"]}`,
		`networkPolicy: {egressPolicy: Block}`,
		`networkPolicy: {enabled: true}`,
		`volumeFilter: {denyLabels: {"bad key!": "x"}}`,
	}
	for _, raw := range invalid {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("Parse(%s) succeeded, want error", raw)
		}
	}
}

func FuzzConfigParse(f *testing.F) {
	for _, s := range []string{"", "gateway: {domain: a.b}", "dataPlane: {sharedPools: [{name: a, csiDriver: x, mountPath: /a}]}",
		"externalAuth: {verifyURL: http://a, requestHeaders: {X-A: '${namespace}'}}"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		cfg, err := Parse([]byte(raw))
		if err != nil {
			return
		}
		// A valid config always yields bounded DNS labels and clean prefixes.
		if cfg.Gateway.RoutingMode == RoutingModePath && cfg.Gateway.PathPrefix != "" {
			if err := ValidatePathPrefix("p", cfg.Gateway.PathPrefix); err != nil {
				t.Fatalf("accepted invalid pathPrefix %q", cfg.Gateway.PathPrefix)
			}
		}
		if l := HostLabel(cfg.FileServer.HostPrefix, "name", "ns"); len(l) > 63 {
			t.Fatalf("HostLabel too long: %q", l)
		}
	})
}

func TestSecretNameUniform(t *testing.T) {
	if got := SecretName("default"); got != "fileserver-credentials-default" {
		t.Fatalf("SecretName(default) = %q", got)
	}
	if got := SecretName("data"); got != "fileserver-credentials-data" {
		t.Fatalf("SecretName(data) = %q", got)
	}
}

func TestLoaderCachingAndReload(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "fs-sys"},
		Data:       map[string]string{ConfigKey: "gateway: {domain: a.example.com}"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	loader := &Loader{Reader: cl, Namespace: "fs-sys"}

	c1, err := loader.Get(context.Background())
	if err != nil || c1.Gateway.Domain != "a.example.com" || c1.Version != 1 {
		t.Fatalf("first Get = (%+v, %v)", c1, err)
	}
	// Invalidate with unchanged content keeps Version.
	loader.Invalidate()
	c2, err := loader.Get(context.Background())
	if err != nil || c2.Version != 1 {
		t.Fatalf("unchanged reload = (%+v, %v), want Version=1", c2, err)
	}
	// Update ConfigMap content bumps Version after Invalidate.
	cm.Data[ConfigKey] = "gateway: {domain: b.example.com}"
	if err := cl.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	loader.Invalidate()
	c3, err := loader.Get(context.Background())
	if err != nil || c3.Gateway.Domain != "b.example.com" || c3.Version != 2 {
		t.Fatalf("changed reload = (%+v, %v), want b.example.com Version=2", c3, err)
	}
}

func TestParseV2ConfigOptions(t *testing.T) {
	okCfg := `
gateway:
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
  internalHosts:
    - Fileserver-Router.fileserver-system.svc.
    - 127.0.0.1
    - "*"
cors:
  allowedOrigins:
    - https://console.example.com
    - https://*.preview.example.com
  allowCredentials: true
  maxAge: 3600
fileServer:
  defaultAuthMode: Kubernetes
kubernetesAuth:
  cacheTTL: 30s
dataPlane:
  sharedPools:
    - name: ceph
      csiDriver: cephfs.csi.ceph.com
      pathAttribute: subvolumePath
      stripPathPrefix: /volumes/csi
      mountPath: /pools/ceph
`
	cfg, err := Parse([]byte(okCfg))
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if cfg.Gateway.InternalHosts[0] != "fileserver-router.fileserver-system.svc" {
		t.Errorf("internalHost not normalized: %v", cfg.Gateway.InternalHosts)
	}
	if !cfg.CORS.AllowCredentials || cfg.CORS.MaxAge != 3600 {
		t.Errorf("cors = %+v", cfg.CORS)
	}
	if cfg.KubernetesAuth.CacheTTL.Duration != 30*time.Second {
		t.Errorf("kube auth ttl = %v", cfg.KubernetesAuth.CacheTTL)
	}

	for name, bad := range map[string]string{
		"credentials without origins": "cors:\n  allowCredentials: true\n",
		"credentials with wildcard":   "cors:\n  allowCredentials: true\n  allowedOrigins: ['*']\n",
		"origin with path":            "cors:\n  allowedOrigins: ['https://a.com/x']\n",
		"bad internal host":           "gateway:\n  internalHosts: ['not valid host']\n",
		"bad strip prefix":            "dataPlane:\n  sharedPools:\n    - name: p\n      csiDriver: d\n      mountPath: /m\n      stripPathPrefix: rel\n",
		"kube auth ttl too high":      "kubernetesAuth:\n  cacheTTL: 10m\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(bad)); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}
