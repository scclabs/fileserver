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
)

// Config is the operator configuration.
type Config struct {
	Gateway      Gateway      `json:"gateway"`
	FileServer   FileServer   `json:"fileServer"`
	ExternalAuth ExternalAuth `json:"externalAuth"`
	Version      uint64       `json:"-"`
}

// ExternalAuth configures gateway-enforced forward authentication for
// FileServers with authMode: External. When configured, the operator attaches
// an AgentgatewayPolicy to each External FileServer's HTTPRoute calling
// VerifyURL with namespace, audience, scope, and require_namespace pinned.
// Without VerifyURL, External FileServers fail closed rather than exposing
// unauthenticated dufs.
type ExternalAuth struct {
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
}

// Parse decodes the YAML document and fills in the defaults.
func Parse(data []byte) (*Config, error) {
	c := &Config{}
	if err := yaml.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if c.Gateway.Port == 0 {
		c.Gateway.Port = 443
	} else if c.Gateway.Port < 1 || c.Gateway.Port > 65535 {
		return nil, fmt.Errorf("parse config: gateway.port %d must be between 1 and 65535", c.Gateway.Port)
	}
	switch c.FileServer.DefaultAuthMode {
	case "":
		c.FileServer.DefaultAuthMode = "Basic"
	case "Basic", "External":
	default:
		return nil, fmt.Errorf("parse config: fileServer.defaultAuthMode %q must be Basic or External", c.FileServer.DefaultAuthMode)
	}
	if c.FileServer.Image == "" {
		c.FileServer.Image = DefaultImage
	}
	if c.FileServer.HostPrefix == "" {
		c.FileServer.HostPrefix = "files-"
	}
	if c.FileServer.IdleTimeout.Duration < 0 {
		return nil, fmt.Errorf("parse config: fileServer.idleTimeout %s must not be negative", c.FileServer.IdleTimeout.Duration)
	}
	if c.FileServer.IdleTimeout.Duration == 0 {
		c.FileServer.IdleTimeout.Duration = 30 * time.Minute
	}
	if c.ExternalAuth.VerifyURL != "" {
		u, err := url.Parse(c.ExternalAuth.VerifyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("parse config: externalAuth.verifyURL %q must be an http(s) URL with a host", c.ExternalAuth.VerifyURL)
		}
	}
	if c.ExternalAuth.VerifyPath == "" {
		c.ExternalAuth.VerifyPath = "/v1/auth/verify"
	} else if err := validateHeaderSafe("externalAuth.verifyPath", c.ExternalAuth.VerifyPath); err != nil {
		return nil, err
	} else if !strings.HasPrefix(c.ExternalAuth.VerifyPath, "/") || strings.Contains(c.ExternalAuth.VerifyPath, "..") || path.Clean(c.ExternalAuth.VerifyPath) == "." {
		return nil, fmt.Errorf("parse config: externalAuth.verifyPath %q must be an absolute path without dot segments", c.ExternalAuth.VerifyPath)
	}
	if c.ExternalAuth.Audience == "" {
		c.ExternalAuth.Audience = "fileserver"
	} else if err := validateHeaderSafe("externalAuth.audience", c.ExternalAuth.Audience); err != nil {
		return nil, err
	}
	if c.ExternalAuth.Scope == "" {
		c.ExternalAuth.Scope = "files:rw"
	} else if err := validateHeaderSafe("externalAuth.scope", c.ExternalAuth.Scope); err != nil {
		return nil, err
	}
	return c, nil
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
