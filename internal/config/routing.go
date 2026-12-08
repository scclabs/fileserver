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
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"strings"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

// BoundedName returns s, or when it is longer than limit, a prefix of s with
// an 8 character hash of s appended, so distinct long names stay distinct.
func BoundedName(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	prefix := strings.Trim(s[:limit-9], "-.")
	if prefix == "" {
		prefix = "x"
	}
	return prefix + "-" + hex.EncodeToString(sum[:])[:8]
}

// BoundedDNSLabel returns a valid lowercase DNS label (no '.', at most 63
// characters). Dot-free names within 63 chars are returned verbatim; names with
// '.' or exceeding 63 chars are sanitized and hash-disambiguated so dotted names
// never collide with hyphenated ones.
func BoundedDNSLabel(s string) string {
	const limit = 63
	if !strings.ContainsRune(s, '.') && len(s) <= limit {
		return s
	}
	sanitized := strings.ReplaceAll(s, ".", "-")
	sum := sha256.Sum256([]byte(s))
	prefix := sanitized
	if len(prefix) > limit-9 {
		prefix = prefix[:limit-9]
	}
	prefix = strings.Trim(prefix, "-")
	if prefix == "" {
		prefix = "x"
	}
	return prefix + "-" + hex.EncodeToString(sum[:])[:8]
}

// WorkloadName names the isolated backend Pod (and its token Secret and
// NetworkPolicy) of a file server. It is a DNS label of at most 63 characters.
func WorkloadName(fsName string) string { return BoundedDNSLabel("fileserver-files-" + fsName) }

// PodVolumeName names the pod volume of a claim (a DNS label).
func PodVolumeName(claim string) string { return BoundedDNSLabel("v-" + claim) }

// SecretName returns the credentials Secret name of a file server.
func SecretName(fsName string) string {
	if fsName == legacyDefaultName {
		// v0.x named the Secret of its "default" FileServer without a suffix;
		// keep it so upgrades keep the password.
		return legacySecretName
	}
	return BoundedName(v1.SecretNamePrefix+fsName, 253)
}

const (
	legacyDefaultName = "default"
	legacySecretName  = "fileserver-credentials"
)

var hostHash = base32.HexEncoding.WithPadding(base32.NoPadding)

// HostLabel returns the first DNS label of a file server's host in Subdomain
// mode: <prefix><name>-<namespace>-<hash>, where name and namespace are
// truncated so the label fits 63 characters and the 8 character hash of
// namespace and name keeps every pair distinct (dots become '-').
func HostLabel(prefix, fsName, namespace string) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + fsName))
	hash := strings.ToLower(hostHash.EncodeToString(sum[:]))[:8]
	budget := 63 - len(prefix) - len(hash) - 2
	name := strings.ReplaceAll(fsName, ".", "-")
	ns := namespace
	for len(name)+len(ns) > budget {
		if len(name) >= len(ns) {
			name = name[:len(name)-1]
		} else {
			ns = ns[:len(ns)-1]
		}
	}
	name = strings.Trim(name, "-")
	ns = strings.Trim(ns, "-")
	parts := []string{}
	for _, p := range []string{name, ns, hash} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return prefix + strings.Join(parts, "-")
}

// RouteHost returns the host a file server is served on, or "" when the
// config names no domain. A custom hostname wins when allowed.
func RouteHost(cfg *Config, fs *v1.FileServer) string {
	return routeHost(cfg, fs.Namespace, fs.Name, fs.Spec.Hostname)
}

func routeHost(cfg *Config, ns, name, custom string) string {
	if !cfg.Gateway.Published() {
		return ""
	}
	if custom != "" && cfg.Gateway.AllowCustomHostname {
		return custom
	}
	if cfg.Gateway.RoutingMode == RoutingModePath {
		return cfg.Gateway.Domain
	}
	return HostLabel(cfg.FileServer.HostPrefix, name, ns) + "." + cfg.Gateway.Domain
}

// PathBase returns the path every route shares in Path mode: the configured
// prefix, or "".
func (g Gateway) PathBase() string { return strings.TrimSuffix(g.PathPrefix, "/") }

// RoutePathPrefix returns the URL path prefix of a file server (without the
// trailing slash): /<pathPrefix>/<namespace>/<name> in Path mode, "" otherwise
// and for custom hostnames.
func RoutePathPrefix(cfg *Config, fs *v1.FileServer) string {
	return routePathPrefix(cfg, fs.Namespace, fs.Name, fs.Spec.Hostname)
}

func routePathPrefix(cfg *Config, ns, name, custom string) string {
	if cfg.Gateway.RoutingMode != RoutingModePath || (custom != "" && cfg.Gateway.AllowCustomHostname) {
		return ""
	}
	return cfg.Gateway.PathBase() + "/" + ns + "/" + name
}

// ExternalURL returns the full HTTPS URL of a file server (with a trailing
// slash), or "" when no host can be constructed.
func ExternalURL(cfg *Config, fs *v1.FileServer) string {
	return URLFor(cfg, fs.Namespace, fs.Name, fs.Spec.Hostname)
}

// URLFor returns the URL of the file server ns/name with an optional custom hostname.
func URLFor(cfg *Config, ns, name, custom string) string {
	host := routeHost(cfg, ns, name, custom)
	if host == "" {
		return ""
	}
	u := "https://" + host
	if cfg.Gateway.Port != 0 && cfg.Gateway.Port != 443 {
		u += fmt.Sprintf(":%d", cfg.Gateway.Port)
	}
	return u + routePathPrefix(cfg, ns, name, custom) + "/"
}
