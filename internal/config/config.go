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
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

const (
	// ConfigKey is the key of the ConfigMap that holds the YAML document.
	ConfigKey = "config.yaml"
	// DefaultConfigMapName is the ConfigMap read when none is given.
	DefaultConfigMapName = "fileserver"
	// DefaultImage is the dufs image served when the config does not name one.
	DefaultImage = "docker.io/sigoden/dufs:v0.46.0"
	// reloadAfter bounds how stale the cached config can be. Changes of the
	// ConfigMap invalidate the cache at once, so this is only a backstop.
	reloadAfter = 15 * time.Second

	// RoutingModeSubdomain publishes each FileServer on its own subdomain (<hostPrefix><...>.<domain>).
	RoutingModeSubdomain = "Subdomain"
	// RoutingModePath publishes each FileServer under a path prefix on <domain>.
	RoutingModePath = "Path"

	// ExternalAuthProviderAgentgateway attaches AgentgatewayPolicy resources to HTTPRoutes.
	ExternalAuthProviderAgentgateway = "Agentgateway"
	// ExternalAuthProviderEnvoyGateway attaches Envoy Gateway SecurityPolicy resources to HTTPRoutes.
	ExternalAuthProviderEnvoyGateway = "EnvoyGateway"

	// EgressPolicyDenyAll blocks all pod egress traffic in generated NetworkPolicies.
	EgressPolicyDenyAll = "DenyAll"
	// EgressPolicyAllowAll omits egress restrictions in generated NetworkPolicies.
	EgressPolicyAllowAll = "AllowAll"
)

// Config is the operator configuration.
type Config struct {
	Gateway       Gateway             `json:"gateway"`
	FileServer    FileServer          `json:"fileServer"`
	ExternalAuth  ExternalAuth        `json:"externalAuth"`
	NetworkPolicy NetworkPolicyConfig `json:"networkPolicy,omitzero"`
	Activator     ActivatorConfig     `json:"activator,omitzero"`
	Version       uint64              `json:"-"`
}

// ExternalAuth configures gateway-enforced forward authentication for
// FileServers with authMode: External. When configured, Agentgateway attaches an
// AgentgatewayPolicy injecting static namespace, audience, scope, and
// require_namespace headers; EnvoyGateway attaches a SecurityPolicy forwarding
// Authorization/X-Api-Key and Host to extAuth.http.path (no static header
// injection). Without VerifyURL, External FileServers fail closed rather than
// exposing unauthenticated dufs.
type ExternalAuth struct {
	// Provider selects the gateway policy CRD to manage: Agentgateway (default) or EnvoyGateway.
	Provider string `json:"provider,omitempty"`
	// VerifyURL is the base URL of the ext-authz server, for example
	// "http://kp-kp-apiserver.kubeport-system.svc".
	VerifyURL string `json:"verifyURL,omitempty"`
	// VerifyPath is the path sent to VerifyURL (defaults to "/v1/auth/verify").
	VerifyPath string `json:"verifyPath,omitempty"`
	// Audience is the expected STS JWT audience (defaults to "fileserver").
	Audience string `json:"audience,omitempty"`
	// Scope is the required credential/STS scope (defaults to "files:rw").
	Scope string `json:"scope,omitempty"`
}

// Configured reports whether external auth is configured.
func (e ExternalAuth) Configured() bool { return e.VerifyURL != "" }

// Gateway is how the file servers are exposed: one Gateway API HTTPRoute per
// file server, attached to a shared Gateway that terminates TLS.
type Gateway struct {
	// Name of the parent Gateway. Empty means the file servers cannot be published.
	Name string `json:"name,omitempty"`
	// Namespace of the parent Gateway. Empty means the file server's namespace.
	Namespace string `json:"namespace,omitempty"`
	// SectionName optionally pins the routes to one listener of the Gateway.
	SectionName string `json:"sectionName,omitempty"`
	// Domain is the wildcard DNS suffix served by the Gateway listener, e.g.
	// dev1.example.com. Empty means the file servers cannot be published.
	Domain string `json:"domain,omitempty"`
	// Port is the external HTTPS port (443 is omitted from URLs).
	Port int `json:"port,omitempty"`
	// RoutingMode selects Subdomain (default) or Path routing.
	RoutingMode string `json:"routingMode,omitempty"`
	// PathPrefix sets an optional base URL path prefix when RoutingMode is Path (e.g. "/files").
	PathPrefix string `json:"pathPrefix,omitempty"`
	// AllowCustomHostname permits FileServers to override the host with spec.hostname.
	AllowCustomHostname bool `json:"allowCustomHostname,omitempty"`
	// Labels and Annotations are merged onto each HTTPRoute, e.g. to select
	// gateway policies such as external authentication.
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// Published reports whether the config names a Gateway and a domain.
func (g Gateway) Published() bool { return g.Name != "" && g.Domain != "" }

// URL returns the external URL of host <sub>.<domain>.
func (g Gateway) URL(sub string) string {
	u := "https://" + g.Host(sub)
	if g.Port != 0 && g.Port != 443 {
		u += fmt.Sprintf(":%d", g.Port)
	}
	return u
}

// Host returns <sub>.<domain>.
func (g Gateway) Host(sub string) string { return sub + "." + g.Domain }

// FileServer configures the on-demand file transfer service.
type FileServer struct {
	// Image is the dufs image.
	Image string `json:"image,omitempty"`
	// IdleTimeout stops a file server after no activity for this long.
	IdleTimeout metav1.Duration `json:"idleTimeout,omitzero"`
	// HostPrefix builds the host <prefix><namespace>.<gateway domain>.
	HostPrefix string `json:"hostPrefix,omitempty"`
	// DefaultAuthMode is the authMode (Basic or External) of the per-claim
	// file servers the operator creates. Defaults to Basic.
	DefaultAuthMode string `json:"defaultAuthMode,omitempty"`
	// MountAtRoot mounts single-volume servers directly at / when true.
	MountAtRoot bool `json:"mountAtRoot,omitempty"`
	// Capabilities configures default dufs operations and hidden patterns.
	Capabilities v1.FileServerCapabilities `json:"capabilities,omitzero"`
	// Pod configures default scheduling, security context, resources, and pull secrets for dufs Pods.
	Pod v1.FileServerPodSpec `json:"pod,omitzero"`
}

// NetworkPolicyConfig controls automatic NetworkPolicy generation for dufs Pods.
type NetworkPolicyConfig struct {
	// Enabled generates a per-FileServer NetworkPolicy restricting ingress to TCP 5000.
	Enabled bool `json:"enabled,omitempty"`
	// GatewayNamespaceSelector overrides the namespaceSelector matching Gateway pods.
	GatewayNamespaceSelector map[string]string `json:"gatewayNamespaceSelector,omitempty"`
	// GatewayPodSelector optionally restricts ingress to matching Gateway pods inside the selected namespace(s).
	GatewayPodSelector map[string]string `json:"gatewayPodSelector,omitempty"`
	// AllowActivator allows ingress from the operator's activator Pods when Activator is enabled (defaults to true).
	AllowActivator *bool `json:"allowActivator,omitempty"`
	// AllowSameNamespace permits Pods in the same namespace as the FileServer to reach TCP 5000.
	AllowSameNamespace bool `json:"allowSameNamespace,omitempty"`
	// EgressPolicy controls egress rules: DenyAll (default) or AllowAll.
	EgressPolicy string `json:"egressPolicy,omitempty"`
}

// AllowActivatorEnabled reports whether activator ingress should be permitted.
func (n NetworkPolicyConfig) AllowActivatorEnabled() bool {
	return n.AllowActivator == nil || *n.AllowActivator
}

// ActivatorConfig configures the scale-from-zero reverse proxy activator.
type ActivatorConfig struct {
	// Enabled routes idle (or all) HTTPRoute traffic through the operator activator Service.
	Enabled bool `json:"enabled,omitempty"`
	// ServiceName is the activator Kubernetes Service name. Required when Enabled is true.
	ServiceName string `json:"serviceName,omitempty"`
	// ServiceNamespace is the activator Service namespace (defaults to the operator namespace).
	ServiceNamespace string `json:"serviceNamespace,omitempty"`
	// ServicePort is the activator Service port (defaults to 8080).
	ServicePort int32 `json:"servicePort,omitempty"`
	// WakeTimeout is how long the activator waits for an idle FileServer to become Ready (defaults to 60s).
	WakeTimeout metav1.Duration `json:"wakeTimeout,omitzero"`
	// ProxyAllTraffic keeps HTTPRoutes pointing at the activator even when Ready,
	// tracking in-flight long uploads/downloads to prevent premature scale-down.
	ProxyAllTraffic bool `json:"proxyAllTraffic,omitempty"`
}

// Parse decodes the YAML document and fills in the defaults.
func Parse(data []byte) (*Config, error) {
	c := &Config{}
	if err := yaml.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := validateGateway(&c.Gateway); err != nil {
		return nil, err
	}
	if err := validateFileServer(&c.FileServer); err != nil {
		return nil, err
	}
	if err := validateExternalAuth(&c.ExternalAuth); err != nil {
		return nil, err
	}
	if err := validateNetworkPolicy(&c.NetworkPolicy); err != nil {
		return nil, err
	}
	if err := validateActivator(&c.Activator); err != nil {
		return nil, err
	}
	return c, nil
}

func validateGateway(g *Gateway) error {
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
	if g.PathPrefix != "" {
		if err := ValidatePathPrefix("gateway.pathPrefix", g.PathPrefix); err != nil {
			return err
		}
	}
	return nil
}

// ValidatePathPrefix checks that a configured URL path prefix is a clean absolute path without a trailing slash.
func ValidatePathPrefix(field, prefix string) error {
	if err := validateHeaderSafe(field, prefix); err != nil {
		return err
	}
	if !strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") ||
		strings.Contains(prefix, "..") || strings.Contains(prefix, "//") ||
		strings.Contains(prefix, "\\") || path.Clean(prefix) != prefix {
		return fmt.Errorf("parse config: %s %q must start with '/', not end with '/', and contain no dot segments or '//'", field, prefix)
	}
	return nil
}

func validateFileServer(f *FileServer) error {
	switch f.DefaultAuthMode {
	case "":
		f.DefaultAuthMode = "Basic"
	case "Basic", "External":
	default:
		return fmt.Errorf("parse config: fileServer.defaultAuthMode %q must be Basic or External", f.DefaultAuthMode)
	}
	if f.Image == "" {
		f.Image = DefaultImage
	}
	if f.HostPrefix == "" {
		f.HostPrefix = "files-"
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

// ValidateHiddenPatterns validates dufs --hidden patterns against empty values,
// commas, leading dashes, variable expansion ($), and control characters.
func ValidateHiddenPatterns(patterns []string) error {
	for _, p := range patterns {
		if p == "" || len(p) > 128 {
			return fmt.Errorf("pattern %q length must be between 1 and 128", p)
		}
		if strings.HasPrefix(p, "-") {
			return fmt.Errorf("pattern %q must not start with '-'", p)
		}
		if strings.ContainsAny(p, ",$") {
			return fmt.Errorf("pattern %q must not contain ',' or '$'", p)
		}
		for i := range len(p) {
			if b := p[i]; b < 0x20 || b == 0x7f {
				return fmt.Errorf("pattern %q must not contain control characters", p)
			}
		}
	}
	return nil
}

func validateExternalAuth(e *ExternalAuth) error {
	switch e.Provider {
	case "":
		e.Provider = ExternalAuthProviderAgentgateway
	case ExternalAuthProviderAgentgateway, ExternalAuthProviderEnvoyGateway:
	default:
		return fmt.Errorf("parse config: externalAuth.provider %q must be Agentgateway or EnvoyGateway", e.Provider)
	}
	if e.VerifyURL != "" {
		u, err := url.Parse(e.VerifyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("parse config: externalAuth.verifyURL %q must be an http(s) URL with a host", e.VerifyURL)
		}
	}
	if e.VerifyPath == "" {
		e.VerifyPath = "/v1/auth/verify"
	} else if err := validateHeaderSafe("externalAuth.verifyPath", e.VerifyPath); err != nil {
		return err
	} else if !strings.HasPrefix(e.VerifyPath, "/") || strings.Contains(e.VerifyPath, "..") || path.Clean(e.VerifyPath) == "." {
		return fmt.Errorf("parse config: externalAuth.verifyPath %q must be an absolute path without dot segments", e.VerifyPath)
	}
	if e.Audience == "" {
		e.Audience = "fileserver"
	} else if err := validateHeaderSafe("externalAuth.audience", e.Audience); err != nil {
		return err
	}
	if e.Scope == "" {
		e.Scope = "files:rw"
	} else if err := validateHeaderSafe("externalAuth.scope", e.Scope); err != nil {
		return err
	}
	return nil
}

func validateNetworkPolicy(n *NetworkPolicyConfig) error {
	switch n.EgressPolicy {
	case "":
		n.EgressPolicy = EgressPolicyDenyAll
	case EgressPolicyDenyAll, EgressPolicyAllowAll:
	default:
		return fmt.Errorf("parse config: networkPolicy.egressPolicy %q must be DenyAll or AllowAll", n.EgressPolicy)
	}
	return nil
}

func validateActivator(a *ActivatorConfig) error {
	if a.ServicePort == 0 {
		a.ServicePort = 8080
	} else if a.ServicePort < 1 || a.ServicePort > 65535 {
		return fmt.Errorf("parse config: activator.servicePort %d must be between 1 and 65535", a.ServicePort)
	}
	if a.WakeTimeout.Duration < 0 {
		return fmt.Errorf("parse config: activator.wakeTimeout %s must not be negative", a.WakeTimeout.Duration)
	}
	if a.WakeTimeout.Duration == 0 {
		a.WakeTimeout.Duration = 60 * time.Second
	}
	if a.ServiceName != "" {
		if err := validateHeaderSafe("activator.serviceName", a.ServiceName); err != nil {
			return err
		}
	}
	if a.ServiceNamespace != "" {
		if err := validateHeaderSafe("activator.serviceNamespace", a.ServiceNamespace); err != nil {
			return err
		}
	}
	if a.Enabled && a.ServiceName == "" {
		return fmt.Errorf("parse config: activator.serviceName is required when activator.enabled is true")
	}
	return nil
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

// Loader reads the configuration ConfigMap and caches it for a short time.
type Loader struct {
	Reader    client.Reader
	Namespace string
	// Name is the ConfigMap; empty means DefaultConfigMapName.
	Name string

	mu   sync.Mutex
	cfg  *Config
	time time.Time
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
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cfg != nil && time.Since(l.time) < reloadAfter {
		return l.cfg, nil
	}
	cm := &corev1.ConfigMap{}
	if err := l.Reader.Get(ctx, types.NamespacedName{Namespace: l.Namespace, Name: l.ConfigMapName()}, cm); err != nil {
		return nil, fmt.Errorf("get config %s/%s: %w", l.Namespace, l.ConfigMapName(), err)
	}
	cfg, err := Parse([]byte(cm.Data[ConfigKey]))
	if err != nil {
		return nil, err
	}
	l.ver++
	cfg.Version = l.ver
	l.cfg, l.time = cfg, time.Now()
	return cfg, nil
}

// Invalidate drops the cached config, so that the next Get reads the
// ConfigMap again. Controllers call it when the ConfigMap changes, so that a
// change takes effect at once instead of after the cache expires.
func (l *Loader) Invalidate() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cfg = nil
}
