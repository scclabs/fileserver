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

// WorkloadName names the Deployment, Service, HTTPRoute, and NetworkPolicy of a file server.
// It is also a label value and a DNS label, so it is at most 63 characters.
func WorkloadName(fsName string) string { return BoundedDNSLabel("fileserver-files-" + fsName) }

// PodVolumeName names the pod volume of a claim (a DNS label).
func PodVolumeName(claim string) string { return BoundedDNSLabel("v-" + claim) }

// SecretName returns the credentials Secret name of a FileServer.
// The default file server keeps the historic name; every other one gets its own Secret.
func SecretName(fsName string) string {
	if fsName == v1.DefaultName {
		return v1.SecretName
	}
	return BoundedName(v1.SecretName+"-"+fsName, 253)
}

// HostLabel returns the first DNS label of a file server's host in Subdomain mode:
// <prefix><namespace> for the default file server, <prefix><name>-<namespace>
// otherwise, bounded to 63 characters.
func HostLabel(prefix, fsName, namespace string) string {
	if fsName == v1.DefaultName {
		return BoundedDNSLabel(prefix + namespace)
	}
	return BoundedDNSLabel(prefix + fsName + "-" + namespace)
}

// RouteHost returns the hostname used in the HTTPRoute and external URL for fs.
// An unpublished Gateway returns ""; otherwise spec.hostname wins when
// allowCustomHostname is enabled, Path mode uses gateway.domain, and Subdomain
// mode prepends HostLabel.
func RouteHost(cfg *Config, fs *v1.FileServer) string {
	if !cfg.Gateway.Published() {
		return ""
	}
	if fs.Spec.Hostname != "" && cfg.Gateway.AllowCustomHostname {
		return fs.Spec.Hostname
	}
	if cfg.Gateway.RoutingMode == RoutingModePath {
		return cfg.Gateway.Domain
	}
	return cfg.Gateway.Host(HostLabel(cfg.FileServer.HostPrefix, fs.Name, fs.Namespace))
}

// RoutePathPrefix returns the HTTPRoute path prefix in Path routing mode, or "" in Subdomain mode.
func RoutePathPrefix(cfg *Config, fs *v1.FileServer) string {
	if cfg.Gateway.RoutingMode != RoutingModePath {
		return ""
	}
	base := strings.TrimSuffix(cfg.Gateway.PathPrefix, "/")
	if fs.Name == v1.DefaultName {
		return base + "/" + fs.Namespace
	}
	return base + "/" + fs.Namespace + "/" + fs.Name
}

// ExternalURL returns the full HTTPS URL for fs, or "" when no host can be constructed.
func ExternalURL(cfg *Config, fs *v1.FileServer) string {
	host := RouteHost(cfg, fs)
	if host == "" {
		return ""
	}
	u := "https://" + host
	if cfg.Gateway.Port != 0 && cfg.Gateway.Port != 443 {
		u += fmt.Sprintf(":%d", cfg.Gateway.Port)
	}
	u += RoutePathPrefix(cfg, fs)
	return u
}
