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

package fileserve

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	corsMethods       = "GET, HEAD, PUT, POST, PATCH, DELETE, OPTIONS"
	corsAllowHeaders  = "Authorization, Content-Type, X-Api-Key, Range, If-Match, If-None-Match, If-Modified-Since, If-Range, X-Destination, X-File-Mode, X-Checksum-SHA256, X-Expected-Offset"
	corsExposeHeaders = "ETag, Content-Range, Content-Length, Content-Disposition, Content-Type, X-Checksum-SHA256, Accept-Ranges, Retry-After"
	defaultCORSMaxAge = 86400
)

// CORSConfig controls Cross-Origin Resource Sharing headers.
type CORSConfig struct {
	AllowedOrigins   []string `json:"allowedOrigins,omitempty"`
	AllowCredentials bool     `json:"allowCredentials,omitempty"`
	MaxAge           int      `json:"maxAge,omitempty"`
}

// IsCORSPreflight reports whether r is a CORS preflight request.
func IsCORSPreflight(r *http.Request) bool {
	return r.Method == http.MethodOptions && r.Header.Get("Origin") != "" &&
		r.Header.Get("Access-Control-Request-Method") != ""
}

// ApplyCORS writes response CORS headers according to cfg. It returns true when
// the request Origin was accepted (or wildcard applies).
func ApplyCORS(w http.ResponseWriter, r *http.Request, cfg CORSConfig) bool {
	hdr := w.Header()
	if len(cfg.AllowedOrigins) == 0 {
		if cfg.AllowCredentials {
			return false
		}
		hdr.Set("Access-Control-Allow-Origin", "*")
		hdr.Set("Access-Control-Expose-Headers", corsExposeHeaders)
		return true
	}
	hdr.Add("Vary", "Origin")
	origin := r.Header.Get("Origin")
	if origin == "" || !originAllowed(origin, cfg.AllowedOrigins) {
		return false
	}
	hdr.Set("Access-Control-Allow-Origin", origin)
	hdr.Set("Access-Control-Expose-Headers", corsExposeHeaders)
	if cfg.AllowCredentials {
		hdr.Set("Access-Control-Allow-Credentials", "true")
	}
	return true
}

// WriteCORSPreflight answers a CORS preflight request without touching files.
func WriteCORSPreflight(w http.ResponseWriter, r *http.Request, cfg CORSConfig) {
	if !ApplyCORS(w, r, cfg) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	hdr := w.Header()
	hdr.Set("Access-Control-Allow-Methods", corsMethods)
	hdr.Set("Access-Control-Allow-Headers", corsAllowHeaders)
	maxAge := cfg.MaxAge
	if maxAge <= 0 {
		maxAge = defaultCORSMaxAge
	}
	hdr.Set("Access-Control-Max-Age", strconv.Itoa(maxAge))
	w.WriteHeader(http.StatusNoContent)
}

func originAllowed(origin string, allowed []string) bool {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	norm := strings.ToLower(u.Scheme + "://" + u.Host)
	for _, pattern := range allowed {
		p := strings.ToLower(strings.TrimSpace(pattern))
		if p == "*" {
			return true
		}
		if p == norm {
			return true
		}
		// Wildcard subdomain pattern: scheme://*.example.com[:port]
		scheme, rest, ok := strings.Cut(p, "://*.")
		if !ok || scheme != strings.ToLower(u.Scheme) || rest == "" {
			continue
		}
		host := strings.ToLower(u.Host)
		suffix := "." + rest
		if !strings.HasSuffix(host, suffix) {
			continue
		}
		label := strings.TrimSuffix(host, suffix)
		// Require a single non-empty DNS label before the suffix.
		if label != "" && !strings.ContainsRune(label, '.') && !strings.ContainsRune(label, ':') {
			return true
		}
	}
	return false
}
