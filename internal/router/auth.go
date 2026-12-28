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
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/maphash"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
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
	User, ROUser           string
	userBytes, roUserBytes []byte
	PassHash, ROHash       [32]byte
	HasRO                  bool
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
	c.userBytes = []byte(c.User)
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
		c.roUserBytes = []byte(c.ROUser)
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
	ub := []byte(user)
	if subtle.ConstantTimeCompare(ub, c.userBytes) == 1 &&
		subtle.ConstantTimeCompare(h[:], c.PassHash[:]) == 1 {
		return accessRW
	}
	if c.HasRO && subtle.ConstantTimeCompare(ub, c.roUserBytes) == 1 &&
		subtle.ConstantTimeCompare(h[:], c.ROHash[:]) == 1 {
		return accessRO
	}
	return ""
}

// CredentialStore holds the parsed credentials Secrets the cache delivers
// (only Secrets labelled fileserver.scclabs.dev/allow-credentials=true).
type CredentialStore struct {
	mu sync.RWMutex
	m  map[route.Key]*Credentials
}

// Set records a Secret (or removes it when s is nil).
func (cs *CredentialStore) Set(key string, s *corev1.Secret) {
	ns, name, ok := strings.Cut(key, "/")
	if !ok {
		return
	}
	k := route.Key{Namespace: ns, Name: name}
	var c *Credentials
	if s != nil {
		var err error
		c, err = ParseCredentials(s)
		if err != nil {
			c = nil
		}
	}
	cs.mu.Lock()
	if s == nil {
		delete(cs.m, k)
	} else {
		if cs.m == nil {
			cs.m = make(map[route.Key]*Credentials)
		}
		cs.m[k] = c
	}
	cs.mu.Unlock()
}

// Get returns the credentials of ns/name.
func (cs *CredentialStore) Get(ns, name string) *Credentials {
	return cs.GetKey(route.Key{Namespace: ns, Name: name})
}

// GetKey returns the credentials of k with zero allocations.
func (cs *CredentialStore) GetKey(k route.Key) *Credentials {
	cs.mu.RLock()
	c := cs.m[k]
	cs.mu.RUnlock()
	return c
}

const (
	limiterShards   = 64
	maxHitsPerShard = 1024
)

// failureLimiter throttles clients with repeated authentication failures.
// It is sharded and hard-capped to prevent OOM and lock contention under attack.
type failureLimiter struct {
	limit  int
	win    time.Duration
	active atomic.Int64
	shards [limiterShards]limiterShard
}

type limiterShard struct {
	mu   sync.Mutex
	hits map[string]*window
}

type window struct {
	start time.Time
	n     int
}

func newFailureLimiter(limit int, win time.Duration) *failureLimiter {
	l := &failureLimiter{limit: limit, win: win}
	for i := range l.shards {
		l.shards[i].hits = make(map[string]*window)
	}
	return l
}

func (l *failureLimiter) shard(ip string) *limiterShard {
	return &l.shards[maphash.String(seed, ip)%limiterShards]
}

func (l *failureLimiter) blocked(ip string, now time.Time) bool {
	if l.active.Load() == 0 {
		return false
	}
	s := l.shard(ip)
	s.mu.Lock()
	w := s.hits[ip]
	if w == nil {
		s.mu.Unlock()
		return false
	}
	if now.Sub(w.start) >= l.win {
		delete(s.hits, ip)
		l.active.Add(-1)
		s.mu.Unlock()
		return false
	}
	blocked := w.n >= l.limit
	s.mu.Unlock()
	return blocked
}

func (l *failureLimiter) fail(ip string, now time.Time) {
	s := l.shard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()
	if w := s.hits[ip]; w != nil {
		if now.Sub(w.start) < l.win {
			w.n++
			return
		}
		w.start = now
		w.n = 1
		return
	}
	if len(s.hits) >= maxHitsPerShard {
		for k, v := range s.hits {
			if now.Sub(v.start) >= l.win {
				delete(s.hits, k)
				l.active.Add(-1)
			}
		}
		// Hard cap: evict an entry if all are still within the window.
		for len(s.hits) >= maxHitsPerShard {
			for k := range s.hits {
				delete(s.hits, k)
				l.active.Add(-1)
				break
			}
		}
	}
	s.hits[ip] = &window{start: now, n: 1}
	l.active.Add(1)
}

// clientIP returns the address the gateway saw: the last valid X-Forwarded-For
// IP it appended, or the peer address.
func clientIP(r *http.Request) string {
	if xff := r.Header.Values("X-Forwarded-For"); len(xff) > 0 {
		last := xff[len(xff)-1]
		if i := strings.LastIndexByte(last, ','); i >= 0 {
			last = last[i+1:]
		}
		if ip := strings.TrimSpace(last); ip != "" {
			if addr, err := netip.ParseAddr(ip); err == nil {
				return addr.String()
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

const (
	authCacheShards   = 64
	maxAuthPerShard   = 512
	maxAuthBodyDrain  = 64 << 10
	maxAuthBodySample = 4096
)

// forwardAuth verifies requests against the platform auth service.
type forwardAuth struct {
	client *http.Client
	sf     singleflight.Group
	shards [authCacheShards]authCacheShard
}

type authCacheShard struct {
	mu    sync.RWMutex
	cache map[[32]byte]cachedVerdict
}

type cachedVerdict struct {
	until   time.Time
	headers http.Header
}

type verifyResult struct {
	headers http.Header
	status  int
	body    []byte
}

func newForwardAuth() *forwardAuth {
	f := &forwardAuth{
		client: &http.Client{
			Transport: &http.Transport{
				DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 5 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	for i := range f.shards {
		f.shards[i].cache = make(map[[32]byte]cachedVerdict)
	}
	return f
}

func (f *forwardAuth) cacheShard(key [32]byte) *authCacheShard {
	return &f.shards[key[0]%authCacheShards]
}

func (f *forwardAuth) getCache(key [32]byte, now time.Time) (http.Header, bool) {
	s := f.cacheShard(key)
	s.mu.RLock()
	v, ok := s.cache[key]
	s.mu.RUnlock()
	if ok && now.Before(v.until) {
		return v.headers, true
	}
	return nil, false
}

func (f *forwardAuth) putCache(key [32]byte, v cachedVerdict, now time.Time) {
	s := f.cacheShard(key)
	s.mu.Lock()
	if len(s.cache) >= maxAuthPerShard {
		for k, existing := range s.cache {
			if !now.Before(existing.until) {
				delete(s.cache, k)
			}
		}
		for len(s.cache) >= maxAuthPerShard {
			for k := range s.cache {
				delete(s.cache, k)
				break
			}
		}
	}
	s.cache[key] = v
	s.mu.Unlock()
}

func (f *forwardAuth) expireAll() {
	past := time.Now().Add(-time.Second)
	for i := range f.shards {
		s := &f.shards[i]
		s.mu.Lock()
		for k, v := range s.cache {
			v.until = past
			s.cache[k] = v
		}
		s.mu.Unlock()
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

func writeHashField(h hash.Hash, s string) {
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = io.WriteString(h, s)
}

func (f *forwardAuth) cacheKey(cfgVer uint64, ea *config.ExternalAuth, rt *route.Route, r *http.Request, access string) [32]byte {
	h := sha256.New()
	var verBuf [8]byte
	binary.LittleEndian.PutUint64(verBuf[:], cfgVer)
	_, _ = h.Write(verBuf[:])
	writeHashField(h, ea.VerifyURL)
	writeHashField(h, ea.VerifyPath)
	writeHashField(h, rt.Namespace)
	writeHashField(h, rt.Name)
	writeHashField(h, rt.Host)
	writeHashField(h, access)
	writeHashField(h, r.Method)
	writeHashField(h, r.URL.RequestURI())
	for _, name := range ea.ForwardHeaders {
		for _, v := range forwardHeaderValues(r, name) {
			writeHashField(h, name)
			writeHashField(h, v)
		}
	}
	var key [32]byte
	h.Sum(key[:0])
	return key
}

// verify returns the response headers to pass on (status 0 = allowed), or
// the status to send to the client and a body.
func (f *forwardAuth) verify(ctx context.Context, cfgVer uint64, ea *config.ExternalAuth, rt *route.Route, r *http.Request, access string) (http.Header, int, []byte) {
	if !ea.Configured() {
		return nil, http.StatusServiceUnavailable, []byte("auth service unconfigured\n")
	}
	ttl := ea.CacheTTL.Duration
	now := time.Now()
	var key [32]byte
	if ttl > 0 {
		key = f.cacheKey(cfgVer, ea, rt, r, access)
		if hdrs, ok := f.getCache(key, now); ok {
			return hdrs, 0, nil
		}
		v, _, _ := f.sf.Do(string(key[:]), func() (any, error) {
			if hdrs, ok := f.getCache(key, time.Now()); ok {
				return verifyResult{headers: hdrs}, nil
			}
			hdrs, status, body := f.doVerify(context.WithoutCancel(ctx), ea, rt, r, access)
			if status == 0 {
				t := time.Now()
				f.putCache(key, cachedVerdict{until: t.Add(ttl), headers: hdrs}, t)
			}
			return verifyResult{headers: hdrs, status: status, body: body}, nil
		})
		res := v.(verifyResult)
		return res.headers, res.status, res.body
	}
	return f.doVerify(ctx, ea, rt, r, access)
}

func (f *forwardAuth) doVerify(ctx context.Context, ea *config.ExternalAuth, rt *route.Route, r *http.Request, access string) (http.Header, int, []byte) {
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
		for _, v := range forwardHeaderValues(r, name) {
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
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAuthBodyDrain))
		_ = resp.Body.Close()
	}()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxAuthBodySample))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		pass := http.Header{}
		for _, name := range ea.PassResponseHeaders {
			for _, v := range resp.Header.Values(name) {
				pass.Add(name, v)
			}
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

// kubeAuth verifies Bearer tokens via Kubernetes TokenReview and
// SubjectAccessReview against the mounted PVCs.
type kubeAuth struct {
	sf     singleflight.Group
	shards [authCacheShards]kubeAuthShard
}

type kubeAuthShard struct {
	mu    sync.RWMutex
	cache map[[32]byte]time.Time
}

type kubeVerifyResult struct {
	status int
	code   string
	msg    string
}

func newKubeAuth() *kubeAuth {
	k := &kubeAuth{}
	for i := range k.shards {
		k.shards[i].cache = make(map[[32]byte]time.Time)
	}
	return k
}

func (k *kubeAuth) cacheShard(key [32]byte) *kubeAuthShard {
	return &k.shards[key[0]%authCacheShards]
}

func (k *kubeAuth) getCache(key [32]byte, now time.Time) bool {
	s := k.cacheShard(key)
	s.mu.RLock()
	until, ok := s.cache[key]
	s.mu.RUnlock()
	return ok && now.Before(until)
}

func (k *kubeAuth) putCache(key [32]byte, until, now time.Time) {
	s := k.cacheShard(key)
	s.mu.Lock()
	if len(s.cache) >= maxAuthPerShard {
		for ck, exp := range s.cache {
			if !now.Before(exp) {
				delete(s.cache, ck)
			}
		}
		for len(s.cache) >= maxAuthPerShard {
			for ck := range s.cache {
				delete(s.cache, ck)
				break
			}
		}
	}
	s.cache[key] = until
	s.mu.Unlock()
}

func (k *kubeAuth) cacheKey(cfgVer uint64, rt *route.Route, access, token string) [32]byte {
	h := sha256.New()
	var verBuf [8]byte
	binary.LittleEndian.PutUint64(verBuf[:], cfgVer)
	_, _ = h.Write(verBuf[:])
	writeHashField(h, rt.Namespace)
	writeHashField(h, rt.Name)
	writeHashField(h, rt.Digest)
	writeHashField(h, access)
	writeHashField(h, token)
	var key [32]byte
	h.Sum(key[:0])
	return key
}

func authHeader(r *http.Request) string {
	if raw := strings.TrimSpace(r.Header.Get("Authorization")); raw != "" {
		return raw
	}
	return strings.TrimSpace(r.Header.Get(fileserve.HeaderProxyAuthorization))
}

func forwardHeaderValues(r *http.Request, name string) []string {
	if vals := r.Header.Values(name); len(vals) > 0 {
		return vals
	}
	if strings.EqualFold(name, "Authorization") {
		return r.Header.Values(fileserve.HeaderProxyAuthorization)
	}
	return nil
}

func basicAuth(r *http.Request) (username, password string, ok bool) {
	raw := authHeader(r)
	if len(raw) < 6 || !strings.EqualFold(raw[:6], "Basic ") {
		return "", "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw[6:]))
	if err != nil {
		return "", "", false
	}
	u, p, found := strings.Cut(string(decoded), ":")
	if !found {
		return "", "", false
	}
	return u, p, true
}

func bearerToken(r *http.Request) string {
	raw := authHeader(r)
	if len(raw) < 7 || !strings.EqualFold(raw[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(raw[7:])
}

func (k *kubeAuth) verify(ctx context.Context, cl client.Client, cfgVer uint64, ka *config.KubernetesAuth, rt *route.Route, token, access string) (int, string, string) {
	if token == "" {
		return http.StatusUnauthorized, fileserve.CodeUnauthorized, "missing bearer token"
	}
	if cl == nil {
		return http.StatusServiceUnavailable, fileserve.CodeAuthUnavailable, "kubernetes auth unavailable"
	}
	var ttl time.Duration
	if ka != nil && ka.CacheTTL != nil {
		ttl = ka.CacheTTL.Duration
	}
	if ttl > 0 {
		key := k.cacheKey(cfgVer, rt, access, token)
		if k.getCache(key, time.Now()) {
			return 0, "", ""
		}
		v, _, _ := k.sf.Do(string(key[:]), func() (any, error) {
			if k.getCache(key, time.Now()) {
				return kubeVerifyResult{}, nil
			}
			st, code, msg := k.doVerify(context.WithoutCancel(ctx), cl, rt, token, access)
			if st == 0 {
				now := time.Now()
				k.putCache(key, now.Add(ttl), now)
			}
			return kubeVerifyResult{status: st, code: code, msg: msg}, nil
		})
		res := v.(kubeVerifyResult)
		return res.status, res.code, res.msg
	}
	return k.doVerify(ctx, cl, rt, token, access)
}

func (k *kubeAuth) doVerify(ctx context.Context, cl client.Client, rt *route.Route, token, access string) (int, string, string) {
	vctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tr := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token},
	}
	if err := cl.Create(vctx, tr); err != nil {
		return http.StatusServiceUnavailable, fileserve.CodeAuthUnavailable, "token review unavailable"
	}
	if !tr.Status.Authenticated {
		return http.StatusUnauthorized, fileserve.CodeUnauthorized, "invalid bearer token"
	}
	var extra map[string]authorizationv1.ExtraValue
	if len(tr.Status.User.Extra) > 0 {
		extra = make(map[string]authorizationv1.ExtraValue, len(tr.Status.User.Extra))
		for ek, ev := range tr.Status.User.Extra {
			extra[ek] = authorizationv1.ExtraValue(ev)
		}
	}
	verb := "get"
	if access == accessRW {
		verb = "update"
	}
	claims := make([]string, 0, len(rt.Mounts))
	seen := map[string]bool{}
	for _, m := range rt.Mounts {
		if !seen[m.ClaimName] {
			seen[m.ClaimName] = true
			claims = append(claims, m.ClaimName)
		}
	}
	if len(claims) == 0 {
		claims = []string{""}
	}
	for _, claim := range claims {
		sar := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User:   tr.Status.User.Username,
				Groups: tr.Status.User.Groups,
				UID:    tr.Status.User.UID,
				Extra:  extra,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Namespace: rt.Namespace,
					Verb:      verb,
					Resource:  "persistentvolumeclaims",
					Name:      claim,
				},
			},
		}
		if err := cl.Create(vctx, sar); err != nil {
			return http.StatusServiceUnavailable, fileserve.CodeAuthUnavailable, "authorization review unavailable"
		}
		if !sar.Status.Allowed {
			return http.StatusForbidden, fileserve.CodeForbidden, "forbidden"
		}
	}
	return 0, "", ""
}
