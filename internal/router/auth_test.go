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
	"context"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/route"
)

func basicSecret(data map[string]string) *corev1.Secret {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "creds"},
		Type:       corev1.SecretTypeBasicAuth,
		Data:       map[string][]byte{},
	}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	return s
}

func TestParseCredentials(t *testing.T) {
	tests := []struct {
		name    string
		secret  *corev1.Secret
		wantErr bool
		user    string
		roUser  string
		hasRO   bool
	}{
		{name: "password only", secret: basicSecret(map[string]string{"password": "pw"}), user: DefaultUser},
		{name: "username and password", secret: basicSecret(map[string]string{"username": "alice", "password": "pw"}), user: "alice"},
		{
			name:   "read-only password",
			secret: basicSecret(map[string]string{"password": "pw", v1.SecretReadOnlyPasswordKey: "ro"}),
			user:   DefaultUser, roUser: DefaultReadOnlyUser, hasRO: true,
		},
		{
			name: "read-only user",
			secret: basicSecret(map[string]string{
				"username": "alice", "password": "pw", v1.SecretReadOnlyUsernameKey: "bob", v1.SecretReadOnlyPasswordKey: "ro",
			}),
			user: "alice", roUser: "bob", hasRO: true,
		},
		{
			name:   "read-only username without password is ignored",
			secret: basicSecret(map[string]string{"password": "pw", v1.SecretReadOnlyUsernameKey: "bob"}),
			user:   DefaultUser,
		},
		{name: "opaque type rejected", secret: func() *corev1.Secret {
			s := basicSecret(map[string]string{"password": "pw"})
			s.Type = corev1.SecretTypeOpaque
			return s
		}(), wantErr: true},
		{name: "missing password", secret: basicSecret(map[string]string{"username": "alice"}), wantErr: true},
		{name: "control char in password", secret: basicSecret(map[string]string{"password": "p\nw"}), wantErr: true},
		{name: "too long password", secret: basicSecret(map[string]string{"password": strings.Repeat("x", 257)}), wantErr: true},
		{name: "colon in username", secret: basicSecret(map[string]string{"username": "a:b", "password": "pw"}), wantErr: true},
		{name: "space in username", secret: basicSecret(map[string]string{"username": "a b", "password": "pw"}), wantErr: true},
		{name: "unsafe ro password", secret: basicSecret(map[string]string{"password": "pw", v1.SecretReadOnlyPasswordKey: "\x00"}), wantErr: true},
		{name: "unsafe ro user", secret: basicSecret(map[string]string{
			"password": "pw", v1.SecretReadOnlyPasswordKey: "ro", v1.SecretReadOnlyUsernameKey: "x:y",
		}), wantErr: true},
		{name: "same user twice", secret: basicSecret(map[string]string{
			"username": "alice", "password": "pw", v1.SecretReadOnlyUsernameKey: "alice", v1.SecretReadOnlyPasswordKey: "ro",
		}), wantErr: true},
		{name: "default ro name equals user", secret: basicSecret(map[string]string{
			"username": DefaultReadOnlyUser, "password": "pw", v1.SecretReadOnlyPasswordKey: "ro",
		}), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := ParseCredentials(tc.secret)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if err != nil {
				return
			}
			if c.User != tc.user || c.ROUser != tc.roUser || c.HasRO != tc.hasRO {
				t.Errorf("creds = %+v", c)
			}
		})
	}
}

func TestCredentialsCheck(t *testing.T) {
	c, err := ParseCredentials(basicSecret(map[string]string{
		"username": "alice", "password": "rw-pass", v1.SecretReadOnlyUsernameKey: "bob", v1.SecretReadOnlyPasswordKey: "ro-pass",
	}))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ user, pass, want string }{
		{"alice", "rw-pass", accessRW},
		{"bob", "ro-pass", accessRO},
		{"alice", "ro-pass", ""},
		{"bob", "rw-pass", ""},
		{"alice", "", ""},
		{"", "rw-pass", ""},
		{"Alice", "rw-pass", ""},
		{"alice", "rw-pass ", ""},
	}
	for _, tc := range tests {
		if got := c.Check(tc.user, tc.pass); got != tc.want {
			t.Errorf("Check(%q, %q) = %q, want %q", tc.user, tc.pass, got, tc.want)
		}
	}
	noRO, _ := ParseCredentials(basicSecret(map[string]string{"password": "pw"}))
	if got := noRO.Check(DefaultReadOnlyUser, ""); got != "" {
		t.Errorf("no read-only user configured but Check granted %q", got)
	}
}

func TestCredentialStore(t *testing.T) {
	var cs CredentialStore
	if cs.Get("ns", "creds") != nil {
		t.Error("empty store")
	}
	cs.Set("ns/creds", basicSecret(map[string]string{"password": "pw"}))
	if c := cs.Get("ns", "creds"); c == nil || c.Check(DefaultUser, "pw") != accessRW {
		t.Error("stored creds")
	}
	bad := basicSecret(map[string]string{"password": "pw"})
	bad.Type = corev1.SecretTypeOpaque
	cs.Set("ns/creds", bad)
	if cs.Get("ns", "creds") != nil {
		t.Error("invalid secret must yield no credentials")
	}
	cs.Set("ns/creds", basicSecret(map[string]string{"password": "pw"}))
	cs.Set("ns/creds", nil)
	if cs.Get("ns", "creds") != nil {
		t.Error("deleted secret must yield no credentials")
	}
}

func TestFailureLimiter(t *testing.T) {
	l := newFailureLimiter(10, time.Minute)
	now := time.Unix(1_000_000, 0)
	for i := range 10 {
		if l.blocked("1.2.3.4", now) {
			t.Fatalf("blocked after %d failures", i)
		}
		l.fail("1.2.3.4", now.Add(time.Duration(i)*time.Second))
	}
	if !l.blocked("1.2.3.4", now.Add(30*time.Second)) {
		t.Error("not blocked after 10 failures")
	}
	if l.blocked("5.6.7.8", now) {
		t.Error("other clients must not be blocked")
	}
	if l.blocked("1.2.3.4", now.Add(time.Minute)) {
		t.Error("still blocked after the window")
	}
	// A failure after the window starts a new window.
	l.fail("1.2.3.4", now.Add(2*time.Minute))
	if l.blocked("1.2.3.4", now.Add(2*time.Minute)) {
		t.Error("new window must start at 1")
	}
}

func TestClientIP(t *testing.T) {
	tests := []struct {
		name   string
		remote string
		xff    []string
		want   string
	}{
		{"peer", "10.0.0.1:1234", nil, "10.0.0.1"},
		{"peer v6", "[::1]:1234", nil, "::1"},
		{"peer without port", "10.0.0.1", nil, "10.0.0.1"},
		{"xff single", "10.0.0.1:1", []string{"1.1.1.1"}, "1.1.1.1"},
		{"xff chain uses last hop", "10.0.0.1:1", []string{"6.6.6.6, 1.1.1.1"}, "1.1.1.1"},
		{"xff multiple headers", "10.0.0.1:1", []string{"6.6.6.6", "7.7.7.7, 2.2.2.2"}, "2.2.2.2"},
		{"xff empty last hop", "10.0.0.1:1", []string{"1.1.1.1, "}, "10.0.0.1"},
		{"xff invalid ip falls back to peer", "10.0.0.1:1", []string{"not-an-ip"}, "10.0.0.1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.RemoteAddr = tc.remote
			for _, v := range tc.xff {
				r.Header.Add("X-Forwarded-For", v)
			}
			if got := clientIP(r); got != tc.want {
				t.Errorf("clientIP = %q, want %q", got, tc.want)
			}
		})
	}
}

type authCall struct {
	header http.Header
	path   string
}

type fakeAuthService struct {
	srv    *httptest.Server
	mu     sync.Mutex
	calls  []authCall
	status atomic.Int32
	hdr    http.Header
}

func newFakeAuthService(t *testing.T) *fakeAuthService {
	f := &fakeAuthService{hdr: http.Header{}}
	f.status.Store(http.StatusOK)
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls = append(f.calls, authCall{header: r.Header.Clone(), path: r.URL.Path})
		maps.Copy(w.Header(), f.hdr)
		f.mu.Unlock()
		w.WriteHeader(int(f.status.Load()))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAuthService) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeAuthService) last() authCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func externalConfig(t *testing.T, verifyURL, extra string) *config.ExternalAuth {
	t.Helper()
	cfg, err := config.Parse([]byte("gateway:\n  domain: files.example.com\nexternalAuth:\n  verifyURL: " + verifyURL + "\n" + extra))
	if err != nil {
		t.Fatal(err)
	}
	return &cfg.ExternalAuth
}

func newTestForwardAuth(t *testing.T) *forwardAuth {
	f := newForwardAuth()
	t.Cleanup(f.client.CloseIdleConnections)
	return f
}

func extRoute() *route.Route {
	return &route.Route{
		Key:      route.Key{Namespace: "team", Name: "docs"},
		Host:     "docs.files.example.com",
		AuthMode: v1.AuthModeExternal,
	}
}

func TestForwardAuthVerify(t *testing.T) {
	svc := newFakeAuthService(t)
	ea := externalConfig(t, svc.srv.URL, `  verifyPath: /check
  cacheTTL: 0s
  requestHeaders:
    X-Ns: ${namespace}
    X-Name: ${name}
    X-Access: ${accessMode}
    X-Host: ${hostname}
    X-Combo: ${namespace}/${name}:${accessMode}
    X-Static: fixed
  forwardHeaders: [Authorization, Cookie]
  passResponseHeaders: [X-User]
`)
	fa := newTestForwardAuth(t)
	rt := extRoute()

	r := httptest.NewRequest(http.MethodGet, "/data/file.txt?x=1", nil)
	r.Host = "docs.files.example.com"
	r.Header.Set("Authorization", "Bearer abc")
	r.Header.Add("Cookie", "a=1")
	r.Header.Add("Cookie", "b=2")
	r.Header.Set("X-Api-Key", "not-forwarded")
	r.Header.Set("X-Secret", "never")
	r.Header.Set("X-Ns", "spoofed")
	svc.hdr.Set("X-User", "alice")
	svc.hdr.Set("X-Other", "dropped")

	pass, status, _ := fa.verify(context.Background(), 1, ea, rt, r, accessRO)
	if status != 0 {
		t.Fatalf("status = %d", status)
	}
	if pass.Get("X-User") != "alice" || pass.Get("X-Other") != "" {
		t.Errorf("pass headers = %v", pass)
	}
	call := svc.last()
	if call.path != "/check" {
		t.Errorf("path = %q", call.path)
	}
	h := call.header
	want := map[string]string{
		"X-Ns": "team", "X-Name": "docs", "X-Access": "ro", "X-Host": "docs.files.example.com",
		"X-Combo": "team/docs:ro", "X-Static": "fixed", "Authorization": "Bearer abc",
		"X-Forwarded-Host": "docs.files.example.com", "X-Forwarded-Method": "GET",
		"X-Forwarded-Uri": "/data/file.txt?x=1", "X-Forwarded-Proto": "https",
	}
	for k, v := range want {
		if got := h.Get(k); got != v {
			t.Errorf("header %s = %q, want %q", k, got, v)
		}
	}
	if got := h.Values("Cookie"); len(got) != 2 {
		t.Errorf("cookies = %v", got)
	}
	if h.Get("X-Api-Key") != "" || h.Get("X-Secret") != "" {
		t.Errorf("non-allowed headers forwarded: %v", h)
	}
	if v := h.Values("X-Ns"); len(v) != 1 {
		t.Errorf("client copy of a request header leaked: %v", v)
	}

	// cacheTTL 0 disables caching.
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, r, accessRO)
	if svc.count() != 2 {
		t.Errorf("calls = %d, want 2 with caching disabled", svc.count())
	}
}

func TestForwardAuthDefaults(t *testing.T) {
	svc := newFakeAuthService(t)
	ea := externalConfig(t, svc.srv.URL+"/", "")
	fa := newTestForwardAuth(t)
	r := httptest.NewRequest(http.MethodPut, "/x", nil)
	r.Header.Set("X-Api-Key", "k")
	if _, status, _ := fa.verify(context.Background(), 1, ea, extRoute(), r, accessRW); status != 0 {
		t.Fatalf("status = %d", status)
	}
	c := svc.last()
	if c.path != "/" || c.header.Get("X-Auth-Request-Access") != "rw" || c.header.Get("X-Auth-Request-Namespace") != "team" ||
		c.header.Get("X-Auth-Request-Name") != "docs" || c.header.Get("X-Api-Key") != "k" {
		t.Errorf("default contract: path=%q headers=%v", c.path, c.header)
	}
}

func TestForwardAuthCache(t *testing.T) {
	svc := newFakeAuthService(t)
	ea := externalConfig(t, svc.srv.URL, "  cacheTTL: 1m\n  passResponseHeaders: [X-User]\n")
	fa := newTestForwardAuth(t)
	rt := extRoute()
	svc.hdr.Set("X-User", "alice")
	req := func(cred string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", cred)
		return r
	}
	for range 3 {
		pass, status, _ := fa.verify(context.Background(), 1, ea, rt, req("a"), accessRO)
		if status != 0 || pass.Get("X-User") != "alice" {
			t.Fatalf("status=%d pass=%v", status, pass)
		}
	}
	if svc.count() != 1 {
		t.Errorf("calls = %d, want 1 (cache hit)", svc.count())
	}
	// A different credential, access mode, route, config version, verifyPath, method, or URI misses the cache.
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, req("b"), accessRO)
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, req("a"), accessRW)
	other := extRoute()
	other.Name = "other"
	_, _, _ = fa.verify(context.Background(), 1, ea, other, req("a"), accessRO)
	_, _, _ = fa.verify(context.Background(), 2, ea, rt, req("a"), accessRO)
	ea2 := *ea
	ea2.VerifyPath = "/v2"
	_, _, _ = fa.verify(context.Background(), 2, &ea2, rt, req("a"), accessRO)
	rOtherPath := httptest.NewRequest(http.MethodGet, "/private/secret", nil)
	rOtherPath.Header.Set("Authorization", "a")
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, rOtherPath, accessRO)
	rOtherMethod := httptest.NewRequest(http.MethodHead, "/", nil)
	rOtherMethod.Header.Set("Authorization", "a")
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, rOtherMethod, accessRO)
	if svc.count() != 8 {
		t.Errorf("calls = %d, want 8", svc.count())
	}
	// Denials are not cached.
	svc.status.Store(http.StatusUnauthorized)
	for range 2 {
		if _, status, _ := fa.verify(context.Background(), 1, ea, rt, req("c"), accessRO); status != http.StatusUnauthorized {
			t.Errorf("status = %d", status)
		}
	}
	if svc.count() != 10 {
		t.Errorf("calls = %d, want 10 (denials uncached)", svc.count())
	}
	// Expired entries are re-verified.
	fa.expireAll()
	svc.status.Store(http.StatusOK)
	_, _, _ = fa.verify(context.Background(), 1, ea, rt, req("a"), accessRO)
	if svc.count() != 11 {
		t.Errorf("calls = %d, want 11 after expiry", svc.count())
	}
}

func TestForwardAuthUnconfiguredFailsClosed(t *testing.T) {
	fa := newTestForwardAuth(t)
	cfg, err := config.Parse([]byte("gateway:\n  domain: files.example.com\n"))
	if err != nil {
		t.Fatal(err)
	}
	_, status, _ := fa.verify(context.Background(), 1, &cfg.ExternalAuth, extRoute(), httptest.NewRequest(http.MethodGet, "/", nil), accessRO)
	if status != http.StatusServiceUnavailable {
		t.Errorf("unconfigured verify status = %d, want 503", status)
	}
}

func TestForwardAuthDenials(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		hdr        map[string]string
		wantStatus int
		wantHdr    string
	}{
		{"401 passes WWW-Authenticate", http.StatusUnauthorized, map[string]string{"WWW-Authenticate": `Bearer realm="x"`}, http.StatusUnauthorized, `Bearer realm="x"`},
		{"403", http.StatusForbidden, nil, http.StatusForbidden, ""},
		{"500 fails closed", http.StatusInternalServerError, nil, http.StatusServiceUnavailable, ""},
		{"302 fails closed", http.StatusFound, map[string]string{"Location": "https://login"}, http.StatusServiceUnavailable, ""},
		{"404 fails closed", http.StatusNotFound, nil, http.StatusServiceUnavailable, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := newFakeAuthService(t)
			svc.status.Store(int32(tc.status))
			for k, v := range tc.hdr {
				svc.hdr.Set(k, v)
			}
			ea := externalConfig(t, svc.srv.URL, "")
			fa := newTestForwardAuth(t)
			hdr, status, body := fa.verify(context.Background(), 1, ea, extRoute(), httptest.NewRequest(http.MethodGet, "/", nil), accessRO)
			if status != tc.wantStatus {
				t.Fatalf("status = %d, want %d", status, tc.wantStatus)
			}
			if len(body) == 0 {
				t.Error("empty body")
			}
			if got := hdr.Get("Www-Authenticate"); got != tc.wantHdr {
				t.Errorf("WWW-Authenticate = %q, want %q", got, tc.wantHdr)
			}
		})
	}
}

func TestForwardAuthUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	ea := externalConfig(t, "http://"+addr, "  timeout: 2s\n")
	fa := newTestForwardAuth(t)
	_, status, _ := fa.verify(context.Background(), 1, ea, extRoute(), httptest.NewRequest(http.MethodGet, "/", nil), accessRO)
	if status != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", status)
	}
}

func TestForwardAuthTimeout(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(block)
	ea := externalConfig(t, srv.URL, "  timeout: 100ms\n")
	fa := newTestForwardAuth(t)
	start := time.Now()
	_, status, _ := fa.verify(context.Background(), 1, ea, extRoute(), httptest.NewRequest(http.MethodGet, "/", nil), accessRO)
	if status != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", status)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("timeout not honored")
	}
}

func TestExpand(t *testing.T) {
	rt := extRoute()
	if got := expand("plain", rt, "ro"); got != "plain" {
		t.Error(got)
	}
	if got := expand("${namespace}.${name}.${accessMode}.${hostname}.${unknown}", rt, "rw"); got != "team.docs.rw.docs.files.example.com.${unknown}" {
		t.Error(got)
	}
}

func BenchmarkBasicAuth(b *testing.B) {
	var cs CredentialStore
	cs.Set("team/creds", basicSecret(map[string]string{
		"username": "alice", "password": "rw-password-12345",
		v1.SecretReadOnlyUsernameKey: "bob", v1.SecretReadOnlyPasswordKey: "ro-password-12345",
	}))
	limiter := newFailureLimiter(10, time.Minute)
	key := route.Key{Namespace: "team", Name: "creds"}
	now := time.Now()
	b.ReportAllocs()
	for b.Loop() {
		if limiter.blocked("10.0.0.1", now) {
			b.Fatal("unexpected block")
		}
		c := cs.GetKey(key)
		if c == nil || c.Check("alice", "rw-password-12345") != accessRW {
			b.Fatal("auth failed")
		}
	}
}
