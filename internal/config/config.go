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

// Package config is the operator's own configuration, read from a ConfigMap.
// The Helm chart renders it from the chart values; see charts/fileserver.
package config

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8slabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

const (
	// ConfigKey is the key of the ConfigMap that holds the YAML document.
	ConfigKey = "config.yaml"
	// DefaultConfigMapName is the ConfigMap read when none is given.
	DefaultConfigMapName = "fileserver-config"
	// ImageEnv names the environment variable holding the operator's own image,
	// used for isolated backend Pods when fileServer.image is empty.
	ImageEnv = "OPERATOR_IMAGE"
	// reloadAfter bounds how stale the cached config can be. Changes of the
	// ConfigMap invalidate the cache at once, so this is only a backstop.
	reloadAfter = 15 * time.Second

	// RoutingModeSubdomain serves each file server on its own subdomain of gateway.domain.
	RoutingModeSubdomain = "Subdomain"
	// RoutingModePath serves each file server under /<pathPrefix>/<namespace>/<name>/ on gateway.domain.
	RoutingModePath = "Path"

	// EgressPolicyDenyAll blocks all egress of isolated backend Pods.
	EgressPolicyDenyAll = "DenyAll"
	// EgressPolicyAllowAll omits egress restrictions of isolated backend Pods.
	EgressPolicyAllowAll = "AllowAll"

	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// Template variables usable in externalAuth.requestHeaders values.
const (
	VarNamespace  = "${namespace}"
	VarName       = "${name}"
	VarAccessMode = "${accessMode}"
	VarHostname   = "${hostname}"
)

// Config is the operator configuration.
type Config struct {
	Gateway        Gateway             `json:"gateway"`
	CORS           CORS                `json:"cors,omitzero"`
	FileServer     FileServer          `json:"fileServer"`
	AutoProvision  AutoProvisionConfig `json:"autoProvision,omitzero"`
	VolumeFilter   VolumeFilter        `json:"volumeFilter,omitzero"`
	DataPlane      DataPlane           `json:"dataPlane,omitzero"`
	ExternalAuth   ExternalAuth        `json:"externalAuth,omitzero"`
	KubernetesAuth KubernetesAuth      `json:"kubernetesAuth,omitzero"`
	NetworkPolicy  NetworkPolicyConfig `json:"networkPolicy,omitzero"`
	Version        uint64              `json:"-"`
}

// AutoProvisionConfig configures automatic creation of a default FileServer CR
// in matching namespaces without hard-coding third-party labels.
type AutoProvisionConfig struct {
	// Enabled turns on automatic FileServer provisioning (defaults to false).
	Enabled bool `json:"enabled,omitempty"`
	// Name is the name of the auto-provisioned FileServer (defaults to "default").
	Name string `json:"name,omitempty"`
	// NamespaceSelector selects namespaces via standard Kubernetes LabelSelector
	// (matchLabels and matchExpressions). When nil, defaults to matching
	// fileserver.scclabs.dev/auto-provision=true.
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
	// ExcludeNamespaces lists extra namespaces excluded from auto-provisioning.
	// System namespaces (kube-system, kube-public, kube-node-lease) and the
	// operator's own config namespace are always excluded.
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`
	// OnlyWhenPVCsExist delays creation until at least one AutoServable PVC
	// exists in the matching namespace (defaults to true).
	OnlyWhenPVCsExist *bool `json:"onlyWhenPVCsExist,omitempty"`
	// Template defines the initial spec of newly created FileServers.
	// Existing FileServers are never overwritten (create-if-not-exists).
	Template AutoProvisionTemplate `json:"template,omitzero"`

	compiledSelector k8slabels.Selector `json:"-"`
}

// AutoProvisionTemplate holds the initial FileServerSpec fields applied when
// creating an auto-provisioned FileServer.
type AutoProvisionTemplate struct {
	AuthMode      v1.FileServerAuthMode `json:"authMode,omitempty"`
	ExecutionMode v1.ExecutionMode      `json:"executionMode,omitempty"`
	IdleTimeout   *metav1.Duration      `json:"idleTimeout,omitempty"`
	MountAtRoot   *bool                 `json:"mountAtRoot,omitempty"`
}

// Lazy reports whether provisioning waits until an AutoServable PVC exists.
func (a AutoProvisionConfig) Lazy() bool {
	return a.OnlyWhenPVCsExist == nil || *a.OnlyWhenPVCsExist
}

// MatchesNamespace reports whether ns is eligible for automatic FileServer
// provisioning under this configuration.
func (a AutoProvisionConfig) MatchesNamespace(ns *corev1.Namespace, operatorNamespace string) bool {
	if !a.Enabled || ns == nil {
		return false
	}
	if !ns.DeletionTimestamp.IsZero() || ns.Status.Phase == corev1.NamespaceTerminating {
		return false
	}
	switch ns.Name {
	case "kube-system", "kube-public", "kube-node-lease":
		return false
	}
	if operatorNamespace != "" && ns.Name == operatorNamespace {
		return false
	}
	if slices.Contains(a.ExcludeNamespaces, ns.Name) {
		return false
	}
	if ns.Labels[v1.LabelAutoProvision] == "false" {
		return false
	}
	if a.compiledSelector == nil {
		return false
	}
	return a.compiledSelector.Matches(k8slabels.Set(ns.Labels))
}

// BuildSpec constructs the initial FileServerSpec for a newly provisioned FileServer.
func (a AutoProvisionConfig) BuildSpec(cfg *Config) v1.FileServerSpec {
	authMode := a.Template.AuthMode
	if authMode == "" {
		authMode = v1.FileServerAuthMode(cfg.FileServer.DefaultAuthMode)
	}
	spec := v1.FileServerSpec{
		AuthMode:      authMode,
		ExecutionMode: a.Template.ExecutionMode,
		MountAtRoot:   a.Template.MountAtRoot,
	}
	if a.Template.IdleTimeout != nil && a.Template.IdleTimeout.Duration > 0 {
		d := *a.Template.IdleTimeout
		spec.IdleTimeout = &d
	}
	return spec
}

// CORS configures Cross-Origin Resource Sharing headers for browser UIs.
type CORS struct {
	// AllowedOrigins lists exact origins (e.g. "https://console.example.com")
	// or single-level wildcard subdomains ("https://*.example.com"). Empty with
	// AllowCredentials=false defaults to "*".
	AllowedOrigins []string `json:"allowedOrigins,omitempty"`
	// AllowCredentials emits Access-Control-Allow-Credentials: true for matched
	// origins. Requires non-empty AllowedOrigins without "*".
	AllowCredentials bool `json:"allowCredentials,omitempty"`
	// MaxAge sets Access-Control-Max-Age in seconds (defaults to 86400).
	MaxAge int `json:"maxAge,omitempty"`
}

// KubernetesAuth configures TokenReview + SubjectAccessReview authentication
// for authMode: Kubernetes.
type KubernetesAuth struct {
	// CacheTTL caches successful verifications per token, route and access level
	// (defaults to 15s; 0s disables caching, max 5m).
	CacheTTL *metav1.Duration `json:"cacheTTL,omitempty"`
}

// Gateway describes how the platform exposes the router: the Helm chart
// renders one HTTPRoute for the router Service from it, and the operator uses
// it to build the URLs of the file servers. The operator itself creates no
// Gateway API objects.
type Gateway struct {
	// Domain is the DNS suffix served by the Gateway listener, e.g.
	// files.example.com. Empty means no file server can be reached.
	Domain string `json:"domain,omitempty"`
	// Port is the external HTTPS port (443 is omitted from URLs).
	Port int `json:"port,omitempty"`
	// RoutingMode selects Subdomain (default) or Path routing.
	RoutingMode string `json:"routingMode,omitempty"`
	// PathPrefix is an optional base path in Path mode, e.g. "/files".
	PathPrefix string `json:"pathPrefix,omitempty"`
	// AllowCustomHostname honours spec.hostname. The hostnames must be routed
	// to the router too (chart httpRoute.extraHostnames).
	AllowCustomHostname bool `json:"allowCustomHostname,omitempty"`
	// InternalHosts lists additional Host header values (such as the in-cluster
	// router Service name, an IP literal, or "*" for any host) accepted for
	// Path-mode routing, enabling in-cluster clients, port-forward, and
	// Kubernetes API server Service proxy access.
	InternalHosts []string `json:"internalHosts,omitempty"`
}

// Published reports whether the config names a domain.
func (g Gateway) Published() bool { return g.Domain != "" }

// FileServer configures the file servers.
type FileServer struct {
	// Image is the image of isolated backend Pods. Empty means the operator image.
	Image string `json:"image,omitempty"`
	// IdleTimeout releases an isolated backend Pod after no activity for this long.
	IdleTimeout metav1.Duration `json:"idleTimeout,omitzero"`
	// HostPrefix prefixes the generated host label in Subdomain mode.
	HostPrefix string `json:"hostPrefix,omitempty"`
	// DefaultAuthMode is the authMode (Basic or External) of the virtual
	// per-claim file servers. Defaults to Basic.
	DefaultAuthMode string `json:"defaultAuthMode,omitempty"`
	// MountAtRoot serves a file server with exactly one volume at / by default.
	MountAtRoot bool `json:"mountAtRoot,omitempty"`
	// Capabilities are the default file operations and hidden patterns.
	Capabilities v1.FileServerCapabilities `json:"capabilities,omitzero"`
	// Pod is the default customization of isolated backend Pods.
	Pod v1.FileServerPodSpec `json:"pod,omitzero"`
}

// BackendImage returns the image of isolated backend Pods.
func (f FileServer) BackendImage() string {
	if f.Image != "" {
		return f.Image
	}
	return os.Getenv(ImageEnv)
}

// VolumeFilter configures which claims may be served, with platform labels
// instead of hard-coded third-party ones.
type VolumeFilter struct {
	// DenyLabels: a claim carrying any of these label key=value pairs is never
	// served, not even when listed explicitly (in addition to
	// fileserver.scclabs.dev/exclude=true).
	DenyLabels map[string]string `json:"denyLabels,omitempty"`
	// AutoExcludeLabels: a claim carrying any of these pairs is left out of
	// automatic discovery and virtual per-claim file servers (in addition to
	// fileserver.scclabs.dev/auto-expose=false).
	AutoExcludeLabels map[string]string `json:"autoExcludeLabels,omitempty"`
}

// Denied reports whether a claim with labels may never be served.
func (f VolumeFilter) Denied(labels map[string]string) bool {
	if labels[v1.LabelExclude] == "true" {
		return true
	}
	return anyLabelMatch(labels, f.DenyLabels)
}

// AutoExcluded reports whether a claim with labels stays out of automatic discovery.
func (f VolumeFilter) AutoExcluded(labels map[string]string) bool {
	if labels[v1.LabelAutoExpose] == "false" {
		return true
	}
	return anyLabelMatch(labels, f.AutoExcludeLabels)
}

func anyLabelMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if got, ok := labels[k]; ok && got == v {
			return true
		}
	}
	return false
}

// DataPlane configures where file servers are served.
type DataPlane struct {
	// DefaultExecutionMode applies to file servers without spec.executionMode
	// and to virtual per-claim file servers: Auto (default), Shared or IsolatedPod.
	DefaultExecutionMode v1.ExecutionMode `json:"defaultExecutionMode,omitempty"`
	// SharedPools are storage backends the router has mounted itself, so it
	// can serve their volumes in-process without starting a Pod.
	SharedPools []SharedPool `json:"sharedPools,omitempty"`
}

// SharedPool maps the PersistentVolumes of one storage backend into a
// directory mounted into the router Pods.
type SharedPool struct {
	// Name identifies the pool in logs and metrics.
	Name string `json:"name"`
	// CSIDriver matches spec.csi.driver of the PersistentVolume.
	CSIDriver string `json:"csiDriver"`
	// VolumeAttributes must all be equal in spec.csi.volumeAttributes of the
	// PersistentVolume, e.g. the NFS server and export.
	VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`
	// PathAttribute names the volumeAttribute holding the volume's directory
	// relative to MountPath (e.g. "subdir" or "subvolumePath"). Empty uses the
	// PersistentVolume name.
	PathAttribute string `json:"pathAttribute,omitempty"`
	// StripPathPrefix optionally strips a leading absolute prefix from the
	// PathAttribute value (e.g. "/volumes/csi" for CephFS subvolumes).
	StripPathPrefix string `json:"stripPathPrefix,omitempty"`
	// MountPath is where the router Pods mount the root of the pool.
	MountPath string `json:"mountPath"`
}

// ExternalAuth configures the HTTP forward-auth contract used for
// authMode: External. The router sends a GET to VerifyURL+VerifyPath with the
// ForwardHeaders of the client request and the templated RequestHeaders;
// 2xx allows the request, 401/403 are passed to the client, anything else
// fails closed with 503.
type ExternalAuth struct {
	// VerifyURL is the base URL of the auth service. Empty means External
	// file servers fail closed.
	VerifyURL string `json:"verifyURL,omitempty"`
	// VerifyPath is appended to VerifyURL (defaults to "/").
	VerifyPath string `json:"verifyPath,omitempty"`
	// Timeout bounds a verification (defaults to 5s).
	Timeout metav1.Duration `json:"timeout,omitzero"`
	// RequestHeaders are added to the verification request. Values may use
	// ${namespace}, ${name}, ${accessMode} (ro|rw) and ${hostname}. Client
	// copies of these headers are never forwarded.
	RequestHeaders map[string]string `json:"requestHeaders,omitempty"`
	// ForwardHeaders are copied from the client request (defaults to
	// Authorization, Cookie, X-Api-Key).
	ForwardHeaders []string `json:"forwardHeaders,omitempty"`
	// PassResponseHeaders are copied from a successful verification response
	// to the request sent to the backend, e.g. a user header. Client copies are removed.
	PassResponseHeaders []string `json:"passResponseHeaders,omitempty"`
	// CacheTTL caches successful verifications per credential and route
	// (defaults to 5s; 0s disables caching).
	CacheTTL *metav1.Duration `json:"cacheTTL,omitempty"`
}

// Configured reports whether external auth is configured.
func (e ExternalAuth) Configured() bool { return e.VerifyURL != "" }

// NetworkPolicyConfig controls the NetworkPolicy created for each isolated backend Pod.
type NetworkPolicyConfig struct {
	// Enabled creates a NetworkPolicy per backend Pod admitting only the router Pods.
	Enabled bool `json:"enabled,omitempty"`
	// RouterNamespace is the namespace of the router Pods.
	RouterNamespace string `json:"routerNamespace,omitempty"`
	// RouterPodLabels select the router Pods.
	RouterPodLabels map[string]string `json:"routerPodLabels,omitempty"`
	// EgressPolicy controls egress rules: DenyAll (default) or AllowAll.
	EgressPolicy string `json:"egressPolicy,omitempty"`
}

// Parse decodes the YAML document and fills in the defaults.
func Parse(data []byte) (*Config, error) {
	c := &Config{}
	if err := yaml.UnmarshalStrict(data, c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	for _, fn := range []func(*Config) error{
		validateGateway, validateCORS, validateFileServer, validateAutoProvision, validateVolumeFilter,
		validateDataPlane, validateExternalAuth, validateKubernetesAuth, validateNetworkPolicy,
	} {
		if err := fn(c); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func validateGateway(c *Config) error {
	g := &c.Gateway
	if g.Port == 0 {
		g.Port = 443
	} else if g.Port < 1 || g.Port > 65535 {
		return fmt.Errorf("parse config: gateway.port %d must be between 1 and 65535", g.Port)
	}
	switch g.RoutingMode {
	case "":
		g.RoutingMode = RoutingModeSubdomain
	case RoutingModeSubdomain, RoutingModePath:
	default:
		return fmt.Errorf("parse config: gateway.routingMode %q must be Subdomain or Path", g.RoutingMode)
	}
	g.Domain = strings.ToLower(strings.TrimSuffix(g.Domain, "."))
	if g.Domain != "" {
		if errs := validation.IsDNS1123Subdomain(g.Domain); len(errs) > 0 {
			return fmt.Errorf("parse config: gateway.domain %q: %s", g.Domain, strings.Join(errs, "; "))
		}
	}
	if g.PathPrefix != "" {
		if err := ValidatePathPrefix("gateway.pathPrefix", g.PathPrefix); err != nil {
			return err
		}
	}
	for i, h := range g.InternalHosts {
		nh := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(h), "."))
		if nh == "" {
			return fmt.Errorf("parse config: gateway.internalHosts[%d] must not be empty", i)
		}
		if nh != "*" {
			if _, ipErr := netip.ParseAddr(nh); ipErr != nil {
				if errs := validation.IsDNS1123Subdomain(nh); len(errs) > 0 {
					return fmt.Errorf("parse config: gateway.internalHosts[%d] %q: %s", i, h, strings.Join(errs, "; "))
				}
			}
		}
		g.InternalHosts[i] = nh
	}
	return nil
}

func validateCORS(c *Config) error {
	cors := &c.CORS
	if cors.MaxAge < 0 {
		return fmt.Errorf("parse config: cors.maxAge %d must not be negative", cors.MaxAge)
	}
	if cors.MaxAge == 0 {
		cors.MaxAge = 86400
	}
	if cors.AllowCredentials && len(cors.AllowedOrigins) == 0 {
		return fmt.Errorf("parse config: cors.allowCredentials requires non-empty cors.allowedOrigins")
	}
	for i, raw := range cors.AllowedOrigins {
		o := strings.TrimSpace(raw)
		if o == "*" {
			if cors.AllowCredentials {
				return fmt.Errorf("parse config: cors.allowedOrigins[%d] may not be '*' when cors.allowCredentials is true", i)
			}
			cors.AllowedOrigins[i] = "*"
			continue
		}
		check := o
		if scheme, rest, ok := strings.Cut(strings.ToLower(o), "://*."); ok {
			if (scheme != schemeHTTP && scheme != schemeHTTPS) || rest == "" {
				return fmt.Errorf("parse config: cors.allowedOrigins[%d] %q is invalid", i, raw)
			}
			check = scheme + "://x." + rest
		}
		u, err := url.Parse(check)
		if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) ||
			u.Host == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("parse config: cors.allowedOrigins[%d] %q must be an http(s) origin without path or query", i, raw)
		}
		cors.AllowedOrigins[i] = o
	}
	return nil
}

func validateKubernetesAuth(c *Config) error {
	k := &c.KubernetesAuth
	if k.CacheTTL == nil {
		k.CacheTTL = &metav1.Duration{Duration: 15 * time.Second}
	} else if k.CacheTTL.Duration < 0 || k.CacheTTL.Duration > 5*time.Minute {
		return fmt.Errorf("parse config: kubernetesAuth.cacheTTL must be between 0s and 5m")
	}
	return nil
}

// ValidatePathPrefix checks that a configured URL path prefix is a clean absolute path without a trailing slash.
func ValidatePathPrefix(field, prefix string) error {
	if err := validateHeaderSafe(field, prefix); err != nil {
		return err
	}
	if !strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") ||
		strings.Contains(prefix, "\\") || path.Clean(prefix) != prefix ||
		slices.Contains(strings.Split(prefix, "/"), "..") {
		return fmt.Errorf("parse config: %s %q must start with '/', not end with '/', and contain no dot segments or '//'", field, prefix)
	}
	return nil
}

var hostPrefixRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,15})?$`)

func validateFileServer(c *Config) error {
	f := &c.FileServer
	switch f.DefaultAuthMode {
	case "":
		f.DefaultAuthMode = string(v1.AuthModeBasic)
	case string(v1.AuthModeBasic), string(v1.AuthModeExternal), string(v1.AuthModeKubernetes):
	default:
		return fmt.Errorf("parse config: fileServer.defaultAuthMode %q must be Basic, External, or Kubernetes", f.DefaultAuthMode)
	}
	if f.HostPrefix == "" {
		f.HostPrefix = "files-"
	} else if !hostPrefixRE.MatchString(f.HostPrefix) {
		return fmt.Errorf("parse config: fileServer.hostPrefix %q must be at most 16 lowercase alphanumerics or '-' starting with an alphanumeric", f.HostPrefix)
	}
	if f.IdleTimeout.Duration < 0 {
		return fmt.Errorf("parse config: fileServer.idleTimeout %s must not be negative", f.IdleTimeout.Duration)
	}
	if f.IdleTimeout.Duration == 0 {
		f.IdleTimeout.Duration = 30 * time.Minute
	}
	if err := ValidateHiddenPatterns(f.Capabilities.Hidden); err != nil {
		return fmt.Errorf("parse config: fileServer.capabilities.hidden: %w", err)
	}
	if sc := f.Pod.SecurityContext; sc != nil {
		if (sc.RunAsUser != nil && *sc.RunAsUser < 0) ||
			(sc.RunAsGroup != nil && *sc.RunAsGroup < 0) ||
			(sc.FSGroup != nil && *sc.FSGroup < 0) {
			return fmt.Errorf("parse config: fileServer.pod.securityContext IDs must be non-negative")
		}
	}
	if f.Pod.TerminationGracePeriodSeconds != nil && *f.Pod.TerminationGracePeriodSeconds < 0 {
		return fmt.Errorf("parse config: fileServer.pod.terminationGracePeriodSeconds must be non-negative")
	}
	return nil
}

func validateAutoProvision(c *Config) error {
	a := &c.AutoProvision
	if a.Name == "" {
		a.Name = "default"
	} else if errs := validation.IsDNS1123Label(a.Name); len(errs) > 0 {
		return fmt.Errorf("parse config: autoProvision.name %q: %s", a.Name, strings.Join(errs, "; "))
	}
	if a.OnlyWhenPVCsExist == nil {
		t := true
		a.OnlyWhenPVCsExist = &t
	}
	for i, ns := range a.ExcludeNamespaces {
		trimmed := strings.TrimSpace(ns)
		if errs := validation.IsDNS1123Label(trimmed); len(errs) > 0 {
			return fmt.Errorf("parse config: autoProvision.excludeNamespaces[%d] %q: %s", i, ns, strings.Join(errs, "; "))
		}
		a.ExcludeNamespaces[i] = trimmed
	}
	selDef := a.NamespaceSelector
	if selDef == nil {
		selDef = &metav1.LabelSelector{
			MatchLabels: map[string]string{v1.LabelAutoProvision: "true"},
		}
	}
	compiled, err := metav1.LabelSelectorAsSelector(selDef)
	if err != nil {
		return fmt.Errorf("parse config: autoProvision.namespaceSelector: %w", err)
	}
	a.compiledSelector = compiled
	switch a.Template.AuthMode {
	case "", v1.AuthModeBasic, v1.AuthModeExternal, v1.AuthModeKubernetes:
	default:
		return fmt.Errorf("parse config: autoProvision.template.authMode %q must be Basic, External, or Kubernetes", a.Template.AuthMode)
	}
	switch a.Template.ExecutionMode {
	case "", v1.ExecutionModeAuto, v1.ExecutionModeShared, v1.ExecutionModeIsolatedPod:
	default:
		return fmt.Errorf("parse config: autoProvision.template.executionMode %q must be Auto, Shared, or IsolatedPod", a.Template.ExecutionMode)
	}
	if a.Template.IdleTimeout != nil && a.Template.IdleTimeout.Duration <= 0 {
		return fmt.Errorf("parse config: autoProvision.template.idleTimeout must be positive")
	}
	if a.Template.MountAtRoot != nil && *a.Template.MountAtRoot {
		return fmt.Errorf("parse config: autoProvision.template.mountAtRoot cannot be true (auto-provisioned FileServers use automatic volume discovery; set fileServer.mountAtRoot instead)")
	}
	return nil
}

// ValidateHiddenPatterns validates hidden glob patterns: single path segments
// without control characters.
func ValidateHiddenPatterns(patterns []string) error {
	for _, p := range patterns {
		if p == "" || len(p) > 256 {
			return fmt.Errorf("pattern %q length must be between 1 and 256", p)
		}
		if strings.ContainsRune(p, '/') {
			return fmt.Errorf("pattern %q must not contain '/'", p)
		}
		if _, err := path.Match(p, ""); err != nil {
			return fmt.Errorf("pattern %q: %w", p, err)
		}
		for i := range len(p) {
			if b := p[i]; b < 0x20 || b == 0x7f {
				return fmt.Errorf("pattern %q must not contain control characters", p)
			}
		}
	}
	return nil
}

func validateLabelMap(field string, m map[string]string) error {
	for k, v := range m {
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return fmt.Errorf("parse config: %s key %q: %s", field, k, strings.Join(errs, "; "))
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return fmt.Errorf("parse config: %s value %q: %s", field, v, strings.Join(errs, "; "))
		}
	}
	return nil
}

func validateVolumeFilter(c *Config) error {
	if err := validateLabelMap("volumeFilter.denyLabels", c.VolumeFilter.DenyLabels); err != nil {
		return err
	}
	return validateLabelMap("volumeFilter.autoExcludeLabels", c.VolumeFilter.AutoExcludeLabels)
}

func validateDataPlane(c *Config) error {
	d := &c.DataPlane
	switch d.DefaultExecutionMode {
	case "":
		d.DefaultExecutionMode = v1.ExecutionModeAuto
	case v1.ExecutionModeAuto, v1.ExecutionModeShared, v1.ExecutionModeIsolatedPod:
	default:
		return fmt.Errorf("parse config: dataPlane.defaultExecutionMode %q must be Auto, Shared or IsolatedPod", d.DefaultExecutionMode)
	}
	names := map[string]bool{}
	for i := range d.SharedPools {
		p := &d.SharedPools[i]
		field := fmt.Sprintf("dataPlane.sharedPools[%d]", i)
		if p.Name == "" || names[p.Name] {
			return fmt.Errorf("parse config: %s.name must be set and unique", field)
		}
		names[p.Name] = true
		if p.CSIDriver == "" {
			return fmt.Errorf("parse config: %s.csiDriver must be set", field)
		}
		if !path.IsAbs(p.MountPath) || path.Clean(p.MountPath) != p.MountPath || p.MountPath == "/" {
			return fmt.Errorf("parse config: %s.mountPath %q must be a clean absolute path other than /", field, p.MountPath)
		}
		if p.StripPathPrefix != "" && p.StripPathPrefix != "/" {
			if err := ValidatePathPrefix(field+".stripPathPrefix", p.StripPathPrefix); err != nil {
				return err
			}
		}
	}
	return nil
}

// DefaultForwardHeaders are the client headers sent to the auth service by default.
var DefaultForwardHeaders = []string{"Authorization", "Cookie", "X-Api-Key"}

func validateExternalAuth(c *Config) error {
	e := &c.ExternalAuth
	if e.VerifyURL != "" {
		u, err := url.Parse(e.VerifyURL)
		if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) ||
			u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("parse config: externalAuth.verifyURL %q must be an http(s) URL with a host and no query", e.VerifyURL)
		}
	}
	if e.VerifyPath == "" {
		e.VerifyPath = "/"
	} else if err := validateVerifyPath(e.VerifyPath); err != nil {
		return err
	}
	if e.Timeout.Duration < 0 {
		return fmt.Errorf("parse config: externalAuth.timeout must not be negative")
	}
	if e.Timeout.Duration == 0 {
		e.Timeout.Duration = 5 * time.Second
	}
	if e.CacheTTL == nil {
		e.CacheTTL = &metav1.Duration{Duration: 5 * time.Second}
	} else if e.CacheTTL.Duration < 0 || e.CacheTTL.Duration > 5*time.Minute {
		return fmt.Errorf("parse config: externalAuth.cacheTTL must be between 0s and 5m")
	}
	if e.RequestHeaders == nil {
		e.RequestHeaders = map[string]string{
			"X-Auth-Request-Namespace": VarNamespace,
			"X-Auth-Request-Name":      VarName,
			"X-Auth-Request-Access":    VarAccessMode,
		}
	}
	canon := make(map[string]string, len(e.RequestHeaders))
	for k, v := range e.RequestHeaders {
		if err := validateHeaderName("externalAuth.requestHeaders", k); err != nil {
			return err
		}
		for i := range len(v) {
			if b := v[i]; (b < 0x20 && b != '\t') || b == 0x7f {
				return fmt.Errorf("parse config: externalAuth.requestHeaders[%s] must not contain control characters", k)
			}
		}
		canon[http.CanonicalHeaderKey(k)] = v
	}
	e.RequestHeaders = canon
	if e.ForwardHeaders == nil {
		e.ForwardHeaders = slices.Clone(DefaultForwardHeaders)
	}
	for i, h := range e.ForwardHeaders {
		if err := validateHeaderName("externalAuth.forwardHeaders", h); err != nil {
			return err
		}
		e.ForwardHeaders[i] = http.CanonicalHeaderKey(h)
	}
	for i, h := range e.PassResponseHeaders {
		if err := validateHeaderName("externalAuth.passResponseHeaders", h); err != nil {
			return err
		}
		e.PassResponseHeaders[i] = http.CanonicalHeaderKey(h)
	}
	return nil
}

var headerNameRE = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

func validateVerifyPath(p string) error {
	if err := validateHeaderSafe("externalAuth.verifyPath", p); err != nil {
		return err
	}
	if !strings.HasPrefix(p, "/") || strings.ContainsAny(p, "\\?#") ||
		slices.ContainsFunc(strings.Split(p, "/"), func(s string) bool { return s == "." || s == ".." }) {
		return fmt.Errorf("parse config: externalAuth.verifyPath %q must be an absolute path without dot segments, query, or fragment", p)
	}
	return nil
}

func validateHeaderName(field, h string) error {
	if !headerNameRE.MatchString(h) {
		return fmt.Errorf("parse config: %s: invalid header name %q", field, h)
	}
	switch http.CanonicalHeaderKey(h) {
	case "Host", "Content-Length", "Transfer-Encoding", "Connection", "Upgrade", "Te", "Trailer":
		return fmt.Errorf("parse config: %s: header %q is not allowed", field, h)
	}
	return nil
}

func validateNetworkPolicy(c *Config) error {
	n := &c.NetworkPolicy
	switch n.EgressPolicy {
	case "":
		n.EgressPolicy = EgressPolicyDenyAll
	case EgressPolicyDenyAll, EgressPolicyAllowAll:
	default:
		return fmt.Errorf("parse config: networkPolicy.egressPolicy %q must be DenyAll or AllowAll", n.EgressPolicy)
	}
	if n.Enabled && (n.RouterNamespace == "" || len(n.RouterPodLabels) == 0) {
		return fmt.Errorf("parse config: networkPolicy.routerNamespace and routerPodLabels are required when networkPolicy.enabled is true")
	}
	return validateLabelMap("networkPolicy.routerPodLabels", n.RouterPodLabels)
}

func validateHeaderSafe(field, val string) error {
	for i := range len(val) {
		b := val[i]
		if b <= 0x20 || b == 0x7f {
			return fmt.Errorf("parse config: %s must not contain whitespace or control characters", field)
		}
	}
	return nil
}

type configSnapshot struct {
	cfg             *Config
	raw             string
	resourceVersion string
	loadedAt        time.Time
}

// Loader reads the configuration ConfigMap and caches it for a short time.
// Hot-path reads are lock-free via an atomic snapshot pointer.
type Loader struct {
	Reader    client.Reader
	Namespace string
	// Name is the ConfigMap; empty means DefaultConfigMapName.
	Name string

	snap atomic.Pointer[configSnapshot]
	mu   sync.Mutex
	ver  uint64
}

// ConfigMapName returns the ConfigMap the loader reads.
func (l *Loader) ConfigMapName() string {
	if l.Name == "" {
		return DefaultConfigMapName
	}
	return l.Name
}

// Get returns the cached config, reloading it after reloadAfter.
func (l *Loader) Get(ctx context.Context) (*Config, error) {
	if s := l.snap.Load(); s != nil && time.Since(s.loadedAt) < reloadAfter {
		return s.cfg, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	prev := l.snap.Load()
	if prev != nil && time.Since(prev.loadedAt) < reloadAfter {
		return prev.cfg, nil
	}
	cm := &corev1.ConfigMap{}
	if err := l.Reader.Get(ctx, types.NamespacedName{Namespace: l.Namespace, Name: l.ConfigMapName()}, cm); err != nil {
		return nil, fmt.Errorf("get config %s/%s: %w", l.Namespace, l.ConfigMapName(), err)
	}
	raw := cm.Data[ConfigKey]
	if prev != nil && ((cm.ResourceVersion != "" && cm.ResourceVersion == prev.resourceVersion) || raw == prev.raw) {
		// Unchanged content keeps its version, so consumers keyed on it stay converged.
		l.snap.Store(&configSnapshot{
			cfg:             prev.cfg,
			raw:             prev.raw,
			resourceVersion: cm.ResourceVersion,
			loadedAt:        time.Now(),
		})
		return prev.cfg, nil
	}
	cfg, err := Parse([]byte(raw))
	if err != nil {
		return nil, err
	}
	l.ver++
	cfg.Version = l.ver
	l.snap.Store(&configSnapshot{
		cfg:             cfg,
		raw:             raw,
		resourceVersion: cm.ResourceVersion,
		loadedAt:        time.Now(),
	})
	return cfg, nil
}

// Invalidate makes the next Get read the ConfigMap again.
func (l *Loader) Invalidate() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if prev := l.snap.Load(); prev != nil {
		l.snap.Store(&configSnapshot{
			cfg:             prev.cfg,
			raw:             prev.raw,
			resourceVersion: prev.resourceVersion,
		})
	}
}
