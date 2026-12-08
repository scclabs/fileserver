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

package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/route"
)

// Access levels decided by authentication.
const (
	accessRO = "ro"
	accessRW = "rw"
)

// DefaultUser and DefaultReadOnlyUser are the usernames used when a
// credentials Secret does not name one.
const (
	DefaultUser         = "fileserver"
	DefaultReadOnlyUser = "fileserver-ro"
)

// Credentials are the parsed Basic users of a Secret.
type Credentials struct {
	User, ROUser     string
	PassHash, ROHash [32]byte
	HasRO            bool
}

// ParseCredentials validates a basic-auth credentials Secret.
func ParseCredentials(s *corev1.Secret) (*Credentials, error) {
	if s.Type != corev1.SecretTypeBasicAuth {
		return nil, fmt.Errorf("secret %s/%s must have type %s", s.Namespace, s.Name, corev1.SecretTypeBasicAuth)
	}
	pw := s.Data[corev1.BasicAuthPasswordKey]
	if !safeToken(pw, false) {
		return nil, fmt.Errorf("secret %s/%s has a missing or unsafe password", s.Namespace, s.Name)
	}
	c := &Credentials{User: DefaultUser, PassHash: sha256.Sum256(pw)}
	if u := s.Data[corev1.BasicAuthUsernameKey]; len(u) > 0 {
		if !safeToken(u, true) {
			return nil, fmt.Errorf("secret %s/%s has an unsafe username", s.Namespace, s.Name)
		}
		c.User = string(u)
	}
	if ro := s.Data[v1.SecretReadOnlyPasswordKey]; len(ro) > 0 {
		if !safeToken(ro, false) {
			return nil, fmt.Errorf("secret %s/%s has an unsafe read-only password", s.Namespace, s.Name)
		}
		c.HasRO, c.ROHash, c.ROUser = true, sha256.Sum256(ro), DefaultReadOnlyUser
		if u := s.Data[v1.SecretReadOnlyUsernameKey]; len(u) > 0 {
			if !safeToken(u, true) {
				return nil, fmt.Errorf("secret %s/%s has an unsafe read-only username", s.Namespace, s.Name)
			}
			c.ROUser = string(u)
		}
		if c.ROUser == c.User {
			return nil, fmt.Errorf("secret %s/%s uses the same username for both users", s.Namespace, s.Name)
		}
	}
	return c, nil
}

func safeToken(b []byte, username bool) bool {
	if len(b) == 0 || len(b) > 256 {
		return false
	}
	for _, c := range b {
		if c < 0x20 || c == 0x7f || (username && (c == ':' || c == ' ')) {
			return false
		}
	}
	return true
}

// Check returns the access granted to user/pass, or "".
func (c *Credentials) Check(user, pass string) string {
	h := sha256.Sum256([]byte(pass))
	if subtle.ConstantTimeCompare([]byte(user), []byte(c.User)) == 1 &&
		subtle.ConstantTimeCompare(h[:], c.PassHash[:]) == 1 {
		return accessRW
	}
	if c.HasRO && subtle.ConstantTimeCompare([]byte(user), []byte(c.ROUser)) == 1 &&
		subtle.ConstantTimeCompare(h[:], c.ROHash[:]) == 1 {
		return accessRO
	}
	return ""
}

// CredentialStore holds the parsed credentials Secrets the cache delivers
// (only Secrets labelled fileserver.scclabs.dev/allow-credentials=true).
type CredentialStore struct {
	m sync.Map // ns/name -> *Credentials (nil value: invalid)
}

// Set records a Secret (or removes it when s is nil).
func (cs *CredentialStore) Set(key string, s *corev1.Secret) {
	if s == nil {
		cs.m.Delete(key)
		return
	}
	c, err := ParseCredentials(s)
	if err != nil {
		cs.m.Store(key, (*Credentials)(nil))
		return
	}
	cs.m.Store(key, c)
}

// Get returns the credentials of ns/name.
func (cs *CredentialStore) Get(ns, name string) *Credentials {
	v, ok := cs.m.Load(ns + "/" + name)
	if !ok {
		return nil
	}
	return v.(*Credentials)
}

// failureLimiter throttles clients with repeated authentication failures.
type failureLimiter struct {
	mu    sync.Mutex
	limit int
	win   time.Duration
	hits  map[string]*window
}

type window struct {
	start time.Time
	n     int
}

func newFailureLimiter(limit int, win time.Duration) *failureLimiter {
	return &failureLimiter{limit: limit, win: win, hits: map[string]*window{}}
}

func (l *failureLimiter) blocked(ip string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.hits[ip]
	return w != nil && now.Sub(w.start) < l.win && w.n >= l.limit
}

func (l *failureLimiter) fail(ip string, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.hits[ip]
	if w == nil || now.Sub(w.start) >= l.win {
		if len(l.hits) > 100000 {
			for k, v := range l.hits {
				if now.Sub(v.start) >= l.win {
					delete(l.hits, k)
				}
			}
		}
		l.hits[ip] = &window{start: now, n: 1}
		return
	}
	w.n++
}

// clientIP returns the address the gateway saw: the last X-Forwarded-For
// hop it appended, or the peer address.
func clientIP(r *http.Request) string {
	if xff := r.Header.Values("X-Forwarded-For"); len(xff) > 0 {
		last := xff[len(xff)-1]
		if i := strings.LastIndexByte(last, ','); i >= 0 {
			last = last[i+1:]
		}
		if ip := strings.TrimSpace(last); ip != "" {
			return ip
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// forwardAuth verifies requests against the platform auth service.
type forwardAuth struct {
	client *http.Client
	mu     sync.Mutex
	cache  map[string]cachedVerdict
}

type cachedVerdict struct {
	until   time.Time
	headers http.Header
}

func newForwardAuth() *forwardAuth {
	return &forwardAuth{
		client: &http.Client{
			Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		cache: map[string]cachedVerdict{},
	}
}

func expand(tpl string, rt *route.Route, access string) string {
	if !strings.Contains(tpl, "${") {
		return tpl
	}
	return strings.NewReplacer(
		config.VarNamespace, rt.Namespace, config.VarName, rt.Name,
		config.VarAccessMode, access, config.VarHostname, rt.Host,
	).Replace(tpl)
}

// verify returns the response headers to pass on (status 0 = allowed), or
// the status to send to the client and a body.
func (f *forwardAuth) verify(ctx context.Context, cfgVer uint64, ea *config.ExternalAuth, rt *route.Route, r *http.Request, access string) (http.Header, int, []byte) {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d\x00%s\x00%s\x00%s\x00%s\x00%s", cfgVer, ea.VerifyURL, ea.VerifyPath, rt.Key, rt.Host, access)
	for _, name := range ea.ForwardHeaders {
		for _, v := range r.Header.Values(name) {
			_, _ = fmt.Fprintf(h, "\x00%s=%s", name, v)
		}
	}
	key := hex.EncodeToString(h.Sum(nil))
	ttl := ea.CacheTTL.Duration
	now := time.Now()
	if ttl > 0 {
		f.mu.Lock()
		v, ok := f.cache[key]
		f.mu.Unlock()
		if ok && now.Before(v.until) {
			return v.headers, 0, nil
		}
	}

	u, err := url.Parse(strings.TrimSuffix(ea.VerifyURL, "/") + ea.VerifyPath)
	if err != nil {
		return nil, http.StatusServiceUnavailable, []byte("auth service misconfigured\n")
	}
	ctx, cancel := context.WithTimeout(ctx, ea.Timeout.Duration)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, http.StatusServiceUnavailable, []byte("auth service misconfigured\n")
	}
	for _, name := range ea.ForwardHeaders {
		for _, v := range r.Header.Values(name) {
			req.Header.Add(name, v)
		}
	}
	for name, tpl := range ea.RequestHeaders {
		req.Header.Set(name, expand(tpl, rt, access))
	}
	req.Header.Set("X-Forwarded-Host", r.Host)
	req.Header.Set("X-Forwarded-Method", r.Method)
	req.Header.Set("X-Forwarded-Uri", r.URL.RequestURI())
	req.Header.Set("X-Forwarded-Proto", "https")
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, http.StatusServiceUnavailable, []byte("auth service unavailable\n")
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		pass := http.Header{}
		for _, name := range ea.PassResponseHeaders {
			for _, v := range resp.Header.Values(name) {
				pass.Add(name, v)
			}
		}
		if ttl > 0 {
			f.mu.Lock()
			if len(f.cache) > 50000 {
				for k, v := range f.cache {
					if now.After(v.until) {
						delete(f.cache, k)
					}
				}
			}
			f.cache[key] = cachedVerdict{until: now.Add(ttl), headers: pass}
			f.mu.Unlock()
		}
		return pass, 0, nil
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		if len(bytes.TrimSpace(body)) == 0 {
			body = []byte(http.StatusText(resp.StatusCode) + "\n")
		}
		deny := http.Header{}
		if v := resp.Header.Get("Www-Authenticate"); v != "" {
			deny.Set("Www-Authenticate", v)
		}
		return deny, resp.StatusCode, body
	default:
		return nil, http.StatusServiceUnavailable, []byte("auth service failed\n")
	}
}
