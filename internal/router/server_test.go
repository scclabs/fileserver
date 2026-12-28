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
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
	"github.com/scclabs/fileserver/internal/route"
)

const (
	testDomain   = "files.example.com"
	opNamespace  = "fs-system"
	teamNS       = "team"
	sharedHost   = "docs." + testDomain
	rwUser       = "alice"
	rwPass       = "rw-secret"
	roUser       = "bob"
	roPass       = "ro-secret"
	credsSecret  = "creds"
	subdomainCfg = "gateway:\n  domain: " + testDomain + "\nfileServer:\n  image: example.com/fs:1\n"
	pathCfg      = "gateway:\n  domain: " + testDomain + "\n  routingMode: Path\n  pathPrefix: /files\nfileServer:\n  image: example.com/fs:1\n"
)

var testSeed = []byte("0123456789abcdef0123456789abcdef")

type harness struct {
	s   *Server
	c   client.Client
	cfg *config.Config
	dir string
}

func newHarness(t testing.TB, cfgYAML string, objs ...client.Object) *harness {
	t.Helper()
	sch := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: opNamespace, Name: config.DefaultConfigMapName},
		Data:       map[string]string{config.ConfigKey: cfgYAML},
	}
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(append(objs, cm)...).Build()
	loader := &config.Loader{Reader: c, Namespace: opNamespace}
	cfg, err := loader.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	creds := &CredentialStore{}
	creds.Set(teamNS+"/"+credsSecret, basicSecret(map[string]string{
		"username": rwUser, "password": rwPass,
		v1.SecretReadOnlyUsernameKey: roUser, v1.SecretReadOnlyPasswordKey: roPass,
	}))
	s := &Server{
		Index:       NewIndex(),
		Config:      loader,
		Reader:      c,
		Client:      c,
		Backends:    &backend.Manager{Client: c, Reader: c, Seed: testSeed},
		Credentials: creds,
		Log:         logr.Discard(),
	}
	s.Init()
	s.MarkReady()
	t.Cleanup(func() {
		s.auth.client.CloseIdleConnections()
		if tr, ok := s.proxy.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
		s.shared.closeAll()
	})

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("hello world"), 0o644); err != nil {
		t.Fatal(err)
	}
	return &harness{s: s, c: c, cfg: cfg, dir: dir}
}

func (h *harness) sharedRoute(name string) *route.Route {
	return &route.Route{
		Key:               route.Key{Namespace: teamNS, Name: name},
		Host:              name + "." + testDomain,
		AuthMode:          v1.AuthModeBasic,
		CredentialsSecret: credsSecret,
		Mode:              v1.ExecutionModeShared,
		Mounts:            []route.Mount{{Name: "data", ClaimName: "data", Dir: h.dir}},
		Caps:              route.Capabilities{AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true, EnableCORS: true},
		Digest:            "d-" + name,
	}
}

type reqOpt func(*http.Request)

func auth(user, pass string) reqOpt {
	return func(r *http.Request) { r.SetBasicAuth(user, pass) }
}

func header(k, v string) reqOpt { return func(r *http.Request) { r.Header.Set(k, v) } }

func remote(addr string) reqOpt { return func(r *http.Request) { r.RemoteAddr = addr } }

func (h *harness) do(method, host, target, body string, opts ...reqOpt) *httptest.ResponseRecorder {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	r := httptest.NewRequest(method, target, rd)
	r.Host = host
	for _, o := range opts {
		o(r)
	}
	w := httptest.NewRecorder()
	h.s.ServeHTTP(w, r)
	return w
}

func TestServerShared(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	t.Run("no credentials", func(t *testing.T) {
		w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "")
		if w.Code != http.StatusUnauthorized || !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Basic ") {
			t.Errorf("status=%d www-auth=%q", w.Code, w.Header().Get("WWW-Authenticate"))
		}
	})
	t.Run("rw GET", func(t *testing.T) {
		w := h.do(http.MethodGet, sharedHost+":443", "/data/hello.txt", "", auth(rwUser, rwPass))
		if w.Code != http.StatusOK || w.Body.String() != "hello world" {
			t.Errorf("status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("host is case-insensitive with trailing dot", func(t *testing.T) {
		w := h.do(http.MethodGet, "DOCS.Files.Example.com.", "/data/hello.txt", "", auth(rwUser, rwPass))
		if w.Code != http.StatusOK {
			t.Errorf("status=%d", w.Code)
		}
	})
	t.Run("rw PUT", func(t *testing.T) {
		w := h.do(http.MethodPut, sharedHost, "/data/new.txt", "new", auth(rwUser, rwPass))
		if w.Code/100 != 2 {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		if b, err := os.ReadFile(filepath.Join(h.dir, "new.txt")); err != nil || string(b) != "new" {
			t.Errorf("file = %q %v", b, err)
		}
	})
	t.Run("ro PUT forbidden", func(t *testing.T) {
		w := h.do(http.MethodPut, sharedHost, "/data/ro.txt", "x", auth(roUser, roPass))
		if w.Code != http.StatusForbidden {
			t.Errorf("status=%d", w.Code)
		}
		if _, err := os.Stat(filepath.Join(h.dir, "ro.txt")); err == nil {
			t.Error("read-only user wrote a file")
		}
		for _, m := range []string{http.MethodDelete, http.MethodPatch, http.MethodPost} {
			if w := h.do(m, sharedHost, "/data/hello.txt", "", auth(roUser, roPass)); w.Code != http.StatusForbidden {
				t.Errorf("%s by ro user: status=%d", m, w.Code)
			}
		}
		// Multi-select POST ?op=archive is read-only and allowed for ro users.
		if w := h.do(http.MethodPost, sharedHost, "/data/?op=archive", `{"paths":["hello.txt"]}`, auth(roUser, roPass)); w.Code != http.StatusOK {
			t.Errorf("POST ?op=archive by ro user: status=%d body=%s", w.Code, w.Body.String())
		}
	})
	t.Run("ro GET", func(t *testing.T) {
		w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(roUser, roPass))
		if w.Code != http.StatusOK || w.Body.String() != "hello world" {
			t.Errorf("status=%d", w.Code)
		}
	})
	t.Run("range", func(t *testing.T) {
		w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(roUser, roPass), header("Range", "bytes=6-10"))
		if w.Code != http.StatusPartialContent || w.Body.String() != "world" {
			t.Errorf("status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("unknown host", func(t *testing.T) {
		if w := h.do(http.MethodGet, "nope."+testDomain, "/", "", auth(rwUser, rwPass)); w.Code != http.StatusNotFound {
			t.Errorf("status=%d", w.Code)
		}
	})
	t.Run("CORS preflight without auth", func(t *testing.T) {
		w := h.do(http.MethodOptions, sharedHost, "/data/hello.txt", "",
			header("Origin", "https://app.example.com"), header("Access-Control-Request-Method", "PUT"))
		if w.Code/100 != 2 || w.Header().Get("Access-Control-Allow-Origin") == "" || w.Header().Get("Access-Control-Allow-Methods") == "" {
			t.Errorf("status=%d headers=%v", w.Code, w.Header())
		}
	})
	t.Run("wrong password", func(t *testing.T) {
		if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, "nope"), remote("10.9.9.9:1")); w.Code != http.StatusUnauthorized {
			t.Errorf("status=%d", w.Code)
		}
	})
}

func TestServerCORSDisabledRequiresAuth(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	rt.Caps.EnableCORS = false
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	w := h.do(http.MethodOptions, sharedHost, "/data/hello.txt", "",
		header("Origin", "https://app.example.com"), header("Access-Control-Request-Method", "PUT"))
	if w.Code != http.StatusUnauthorized {
		t.Errorf("status=%d", w.Code)
	}
}

func TestServerNotServing(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	sus := h.sharedRoute("sus")
	sus.Suspended = true
	failed := h.sharedRoute("bad")
	failed.Failure = &route.Failure{Reason: "X", Message: "broken spec"}
	empty := h.sharedRoute("empty")
	empty.Mounts = nil
	h.s.Index.Replace(teamNS, []*route.Route{sus, failed, empty})

	if w := h.do(http.MethodGet, sus.Host, "/", "", auth(rwUser, rwPass)); w.Code != http.StatusServiceUnavailable {
		t.Errorf("suspended: status=%d", w.Code)
	}
	if w := h.do(http.MethodGet, failed.Host, "/", "", auth(rwUser, rwPass)); w.Code != http.StatusServiceUnavailable ||
		!strings.Contains(w.Body.String(), "broken spec") {
		t.Errorf("failed: status=%d body=%q", w.Code, w.Body.String())
	}
	// Suspended/failed routes answer before authentication.
	if w := h.do(http.MethodGet, sus.Host, "/", ""); w.Code != http.StatusServiceUnavailable {
		t.Errorf("suspended without auth: status=%d", w.Code)
	}
	if w := h.do(http.MethodGet, empty.Host, "/", "", auth(rwUser, rwPass)); w.Code != http.StatusNotFound {
		t.Errorf("no mounts: status=%d", w.Code)
	}
}

func TestServerNotReady(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.ready.Store(false)
	if err := h.s.Ready(nil); err == nil {
		t.Error("Ready() = nil before MarkReady")
	}
	if w := h.do(http.MethodGet, sharedHost, "/", ""); w.Code != http.StatusServiceUnavailable {
		t.Errorf("status=%d", w.Code)
	}
	h.s.MarkReady()
	if err := h.s.Ready(nil); err != nil {
		t.Error(err)
	}
}

func TestServerMissingCredentialsSecret(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	rt.CredentialsSecret = "missing"
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusUnauthorized {
		t.Errorf("status=%d", w.Code)
	}
}

func TestServerThrottlesFailures(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.Index.Replace(teamNS, []*route.Route{h.sharedRoute("docs")})
	const attacker = "10.1.1.1:5555"
	for i := range 10 {
		if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, "wrong"), remote(attacker)); w.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: status=%d", i, w.Code)
		}
	}
	w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass), remote(attacker))
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Errorf("status=%d retry-after=%q", w.Code, w.Header().Get("Retry-After"))
	}
	// Other clients are unaffected.
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass), remote("10.2.2.2:1")); w.Code != http.StatusOK {
		t.Errorf("other client: status=%d", w.Code)
	}
	// Requests without credentials never count as failures.
	for range 20 {
		h.do(http.MethodGet, sharedHost, "/", "", remote("10.3.3.3:1"))
	}
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass), remote("10.3.3.3:1")); w.Code != http.StatusOK {
		t.Errorf("anonymous probes throttled: status=%d", w.Code)
	}
}

func TestServerPathMode(t *testing.T) {
	h := newHarness(t, pathCfg)
	rt := h.sharedRoute("docs")
	rt.Host = testDomain
	rt.PathPrefix = "/files/" + teamNS + "/docs"
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodGet, testDomain, "/files/team/docs?x=1", "")
	if w.Code != http.StatusPermanentRedirect || w.Header().Get("Location") != "/files/team/docs/?x=1" {
		t.Errorf("redirect: status=%d location=%q", w.Code, w.Header().Get("Location"))
	}
	w = h.do(http.MethodGet, testDomain, "/files/team/docs/data/hello.txt", "", auth(rwUser, rwPass))
	if w.Code != http.StatusOK || w.Body.String() != "hello world" {
		t.Errorf("GET under prefix: status=%d body=%q", w.Code, w.Body.String())
	}
	w = h.do(http.MethodGet, testDomain, "/files/team/docs/data", "", auth(rwUser, rwPass))
	if w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != "/files/team/docs/data/" {
		t.Errorf("dir redirect: status=%d location=%q", w.Code, w.Header().Get("Location"))
	}
	for _, p := range []string{"/files/team/other/", "/files/team/", "/files/", "/other/team/docs/", "/files//docs/"} {
		if w := h.do(http.MethodGet, testDomain, p, "", auth(rwUser, rwPass)); w.Code != http.StatusNotFound {
			t.Errorf("%s: status=%d", p, w.Code)
		}
	}
	// The subdomain host of the same name does not route in Path mode.
	if w := h.do(http.MethodGet, "docs."+testDomain, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusNotFound {
		t.Errorf("subdomain in Path mode: status=%d", w.Code)
	}
}

// backendRecorder is a fake isolated backend Pod.
type backendRecorder struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []*http.Request
}

func newBackendRecorder(t *testing.T) *backendRecorder {
	b := &backendRecorder{}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.reqs = append(b.reqs, r.Clone(context.Background()))
		b.mu.Unlock()
		_, _ = io.WriteString(w, "from-backend")
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *backendRecorder) last(t *testing.T) *http.Request {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.reqs) == 0 {
		t.Fatal("backend not reached")
	}
	return b.reqs[len(b.reqs)-1]
}

// routeProxyTo makes the router dial the fake backend whatever Pod IP it targets.
func (h *harness) routeProxyTo(addr string) {
	d := &net.Dialer{Timeout: 2 * time.Second}
	h.s.proxy.Transport = &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return d.DialContext(ctx, network, addr)
		},
	}
}

func readyPod(name, owner, hash, nonce string) *corev1.Pod {
	const ns = teamNS
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: ns, Labels: backend.Labels(name),
			Annotations: map[string]string{
				backend.AnnotationOwner: owner, backend.AnnotationConfigHash: hash, backend.AnnotationNonce: nonce,
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "127.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func isolatedRoute(name, host, prefix string) *route.Route {
	return &route.Route{
		Key:               route.Key{Namespace: teamNS, Name: name},
		UID:               types.UID("uid-" + name),
		Host:              host,
		PathPrefix:        prefix,
		AuthMode:          v1.AuthModeBasic,
		CredentialsSecret: credsSecret,
		Mode:              v1.ExecutionModeIsolatedPod,
		Mounts:            []route.Mount{{Name: "data", ClaimName: "data"}},
		BackendHash:       "hash-1",
		Digest:            "d-" + name,
	}
}

func TestServerIsolatedProxy(t *testing.T) {
	podName := config.WorkloadName("iso")
	h := newHarness(t, subdomainCfg, readyPod(podName, "iso", "hash-1", "nonce-1"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodPut, rt.Host, "/data/x.txt", "body", auth(rwUser, rwPass),
		header(backend.HeaderToken, "evil"), header(backend.HeaderAccess, "rw"), header(backend.HeaderPrefix, "/evil"),
		header("Cookie", "c=1"))
	if w.Code != http.StatusOK || w.Body.String() != "from-backend" {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
	got := be.last(t)
	wantToken := backend.Token(testSeed, teamNS, podName, "nonce-1")
	if got.Header.Get(backend.HeaderToken) != wantToken {
		t.Errorf("token = %q, want %q", got.Header.Get(backend.HeaderToken), wantToken)
	}
	if v := got.Header.Values(backend.HeaderToken); len(v) != 1 {
		t.Errorf("token values = %v", v)
	}
	if got.Header.Get(backend.HeaderAccess) != "rw" {
		t.Errorf("access = %q", got.Header.Get(backend.HeaderAccess))
	}
	if v, ok := got.Header[backend.HeaderPrefix]; ok {
		t.Errorf("client prefix forwarded: %v", v)
	}
	if got.Header.Get("Authorization") != "" {
		t.Error("Authorization forwarded to the backend")
	}
	if got.Header.Get("Cookie") != "c=1" {
		t.Error("ordinary headers must be forwarded")
	}
	if got.URL.Path != "/data/x.txt" || got.Method != http.MethodPut || got.Host != rt.Host {
		t.Errorf("forwarded %s %s host=%s", got.Method, got.URL.Path, got.Host)
	}
	if got.Header.Get("X-Forwarded-Host") != rt.Host {
		t.Errorf("X-Forwarded-Host = %q", got.Header.Get("X-Forwarded-Host"))
	}

	// A read-only user is forwarded with ro access.
	w = h.do(http.MethodGet, rt.Host, "/data/x.txt", "", auth(roUser, roPass), header(backend.HeaderAccess, "rw"))
	if w.Code != http.StatusOK {
		t.Fatalf("ro GET status=%d", w.Code)
	}
	if a := be.last(t).Header.Get(backend.HeaderAccess); a != "ro" {
		t.Errorf("ro access header = %q", a)
	}
	h.s.actMu.Lock()
	act, ok := h.s.activity[rt.Key]
	h.s.actMu.Unlock()
	if !ok || act.inflight.Load() != 0 || act.last.Load() == 0 {
		t.Error("activity not recorded")
	}
}

func TestServerIsolatedPathPrefix(t *testing.T) {
	podName := config.WorkloadName("iso")
	h := newHarness(t, pathCfg, readyPod(podName, "iso", "hash-1", "n"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	rt := isolatedRoute("iso", testDomain, "/files/team/iso")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodGet, testDomain, "/files/team/iso/data/a%20b.txt", "", auth(rwUser, rwPass))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	got := be.last(t)
	if got.Header.Get(backend.HeaderPrefix) != "/files/team/iso" {
		t.Errorf("prefix = %q", got.Header.Get(backend.HeaderPrefix))
	}
	if got.URL.Path != "/data/a b.txt" {
		t.Errorf("path = %q", got.URL.Path)
	}
	if got.Header.Get(backend.HeaderAccess) != "rw" {
		t.Errorf("rw user access = %q", got.Header.Get(backend.HeaderAccess))
	}
}

func TestServerIsolatedStalePod(t *testing.T) {
	podName := config.WorkloadName("iso")
	// The Pod serves an outdated configuration, so the router must not proxy to it.
	h := newHarness(t, subdomainCfg, readyPod(podName, "iso", "old-hash", "n"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	h.s.WakeTimeout = 300 * time.Millisecond
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodGet, rt.Host, "/", "", auth(rwUser, rwPass))
	if w.Code/100 != 5 || w.Header().Get("Retry-After") == "" {
		t.Errorf("status=%d", w.Code)
	}
	be.mu.Lock()
	n := len(be.reqs)
	be.mu.Unlock()
	if n != 0 {
		t.Error("request proxied to a stale Pod")
	}
}

func TestServerIsolatedWake(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.WakeTimeout = 400 * time.Millisecond
	cfg := h.cfg
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	rt.BackendHash = rt.Backend(cfg).Hash()
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodGet, rt.Host, "/", "", auth(rwUser, rwPass))
	if w.Code != http.StatusGatewayTimeout {
		t.Errorf("status=%d, want 504 while the Pod starts", w.Code)
	}
	pod := &corev1.Pod{}
	if err := h.c.Get(context.Background(), backend.PodKey(rt.Key), pod); err != nil {
		t.Fatalf("backend Pod not created: %v", err)
	}
	if pod.Annotations[backend.AnnotationConfigHash] != rt.BackendHash || pod.Annotations[backend.AnnotationNonce] == "" {
		t.Errorf("pod annotations = %v", pod.Annotations)
	}
	secrets := &corev1.SecretList{}
	if err := h.c.List(context.Background(), secrets, client.InNamespace(teamNS)); err != nil || len(secrets.Items) != 1 {
		t.Fatalf("token secrets = %d %v", len(secrets.Items), err)
	}
	want := backend.Token(testSeed, teamNS, pod.Name, pod.Annotations[backend.AnnotationNonce])
	if string(secrets.Items[0].Data["token"]) != want {
		t.Error("token secret does not match the router's token")
	}
}

func TestServerExternalAuth(t *testing.T) {
	svc := newFakeAuthService(t)
	cfgYAML := subdomainCfg + "externalAuth:\n  verifyURL: " + svc.srv.URL + "\n  cacheTTL: 0s\n  passResponseHeaders: [X-User]\n"
	podName := config.WorkloadName("ext")
	h := newHarness(t, cfgYAML, readyPod(podName, "ext", "hash-1", "n"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	rt := isolatedRoute("ext", "ext."+testDomain, "")
	rt.AuthMode = v1.AuthModeExternal
	rt.CredentialsSecret = ""
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	svc.hdr.Set("X-User", "alice")
	w := h.do(http.MethodPut, rt.Host, "/data/x", "b", header("Authorization", "Bearer t"), header("X-User", "spoofed"))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if a := svc.last().header.Get("X-Auth-Request-Access"); a != "rw" {
		t.Errorf("verify access = %q", a)
	}
	got := be.last(t)
	if got.Header.Get("X-User") != "alice" || len(got.Header.Values("X-User")) != 1 {
		t.Errorf("X-User = %v", got.Header.Values("X-User"))
	}
	if got.Header.Get("Authorization") != "" {
		t.Error("Authorization forwarded to the backend")
	}
	if got.Header.Get(backend.HeaderAccess) != "rw" {
		t.Errorf("access = %q", got.Header.Get(backend.HeaderAccess))
	}

	w = h.do(http.MethodGet, rt.Host, "/data/x", "")
	if w.Code != http.StatusOK || svc.last().header.Get("X-Auth-Request-Access") != "ro" {
		t.Errorf("GET: status=%d access=%q", w.Code, svc.last().header.Get("X-Auth-Request-Access"))
	}

	svc.status.Store(http.StatusUnauthorized)
	svc.hdr.Set("WWW-Authenticate", `Bearer realm="sso"`)
	w = h.do(http.MethodGet, rt.Host, "/data/x", "")
	if w.Code != http.StatusUnauthorized || w.Header().Get("WWW-Authenticate") != `Bearer realm="sso"` {
		t.Errorf("denied: status=%d www-auth=%q", w.Code, w.Header().Get("WWW-Authenticate"))
	}
	svc.status.Store(http.StatusInternalServerError)
	if w := h.do(http.MethodGet, rt.Host, "/data/x", ""); w.Code != http.StatusServiceUnavailable {
		t.Errorf("auth service error: status=%d", w.Code)
	}

	// A read-only route verifies writes as ro, and the router still refuses them.
	svc.status.Store(http.StatusOK)
	ro := isolatedRoute("ext", "ext."+testDomain, "")
	ro.AuthMode = v1.AuthModeExternal
	ro.Mounts[0].ReadOnly = true
	ro.Digest = "ro"
	h.s.Index.Replace(teamNS, []*route.Route{ro})
	w = h.do(http.MethodPut, ro.Host, "/data/x", "b")
	if w.Code != http.StatusForbidden {
		t.Errorf("PUT on read-only External route: status=%d", w.Code)
	}
	if a := svc.last().header.Get("X-Auth-Request-Access"); a != "ro" {
		t.Errorf("verify access for read-only route = %q", a)
	}
}

func TestOnRemoveClosesSharedHandler(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if !h.s.shared.has(rt.Key) {
		t.Fatal("shared handler not cached")
	}
	// Same digest reuses the handler.
	e1, err := h.s.acquireSharedHandler(rt)
	if err != nil {
		t.Fatal(err)
	}
	e2, err := h.s.acquireSharedHandler(rt)
	if err != nil {
		t.Fatal(err)
	}
	if e1.h != e2.h {
		t.Error("handler not reused for the same digest")
	}
	e1.release()
	e2.release()
	// A changed route drops the cached handler.
	changed := h.sharedRoute("docs")
	changed.Digest = "new"
	h.s.Index.Replace(teamNS, []*route.Route{changed})
	if h.s.shared.has(rt.Key) {
		t.Error("handler of a changed route still cached")
	}
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	h.s.Index.Replace(teamNS, nil)
	if h.s.shared.has(rt.Key) {
		t.Error("handler of a removed route still cached")
	}
}

func TestSharedCacheLRUEvictionAndRefCount(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.shared = newSharedCache(2)
	r1 := h.sharedRoute("a")
	r2 := h.sharedRoute("b")
	r3 := h.sharedRoute("c")
	h.s.Index.Replace(teamNS, []*route.Route{r1, r2, r3})

	// Hold a reference on r1 while evicting it via r2 and r3.
	e1, err := h.s.acquireSharedHandler(r1)
	if err != nil {
		t.Fatal(err)
	}
	if w := h.do(http.MethodGet, r2.Host, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("r2 status=%d", w.Code)
	}
	if w := h.do(http.MethodGet, r3.Host, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("r3 status=%d", w.Code)
	}
	if h.s.shared.has(r1.Key) {
		t.Error("r1 should have been evicted by LRU cap")
	}
	// Evicted handler remains usable while referenced, then closes on release.
	req := httptest.NewRequest(http.MethodGet, "/data/hello.txt", nil)
	rec := httptest.NewRecorder()
	e1.h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("in-flight evicted handler failed: status=%d", rec.Code)
	}
	e1.release()
	if !e1.dead.Load() || e1.refs.Load() != 0 {
		t.Errorf("unexpected refcount state: dead=%v refs=%d", e1.dead.Load(), e1.refs.Load())
	}
}

func TestExternalAuthPassHeadersSurviveConnectionSmuggling(t *testing.T) {
	svc := newFakeAuthService(t)
	cfgYAML := subdomainCfg + "externalAuth:\n  verifyURL: " + svc.srv.URL + "\n  cacheTTL: 0s\n  passResponseHeaders: [X-User]\n"
	podName := config.WorkloadName("ext")
	h := newHarness(t, cfgYAML, readyPod(podName, "ext", "hash-1", "n"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	rt := isolatedRoute("ext", "ext."+testDomain, "")
	rt.AuthMode = v1.AuthModeExternal
	rt.CredentialsSecret = ""
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	svc.hdr.Set("X-User", "alice")
	w := h.do(http.MethodGet, rt.Host, "/data/x", "", header("Connection", "X-User"))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if got := be.last(t).Header.Get("X-User"); got != "alice" {
		t.Errorf("X-User stripped by Connection smuggling: got %q", got)
	}
}

func TestPathModeEncodedPrefixRawPath(t *testing.T) {
	podName := config.WorkloadName("iso")
	h := newHarness(t, pathCfg, readyPod(podName, "iso", "hash-1", "n"))
	be := newBackendRecorder(t)
	h.routeProxyTo(be.srv.Listener.Addr().String())
	rt := isolatedRoute("iso", testDomain, "/files/team/iso")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	w := h.do(http.MethodGet, testDomain, "/%66iles/team/iso/data/hello.txt", "", auth(rwUser, rwPass))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if got := be.last(t).URL.Path; got != "/data/hello.txt" {
		t.Errorf("backend path = %q, want /data/hello.txt", got)
	}
}

func TestCompilerPredicates(t *testing.T) {
	pvOld := &corev1.PersistentVolume{
		Spec:   corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "ns-a", Name: "pvc-1", UID: "u1"}},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	pvSame := pvOld.DeepCopy()
	if pvChanged(pvOld, pvSame) {
		t.Error("identical PV should not trigger update")
	}
	pvUnbound := pvOld.DeepCopy()
	pvUnbound.Spec.ClaimRef = nil
	if !pvChanged(pvOld, pvUnbound) {
		t.Error("unbound PV must trigger update")
	}

	pvcOld := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.AnnotationLastActive: "t1"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pvcHeartbeat := pvcOld.DeepCopy()
	pvcHeartbeat.Annotations[v1.AnnotationLastActive] = "t2"
	if pvcChanged(pvcOld, pvcHeartbeat) {
		t.Error("last-active-only PVC update should be ignored")
	}
	pvcSub := pvcOld.DeepCopy()
	pvcSub.Annotations[v1.AnnotationSubPath] = "sub"
	if !pvcChanged(pvcOld, pvcSub) {
		t.Error("subpath annotation change must trigger update")
	}

	nsOld := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "t", Labels: map[string]string{v1.LabelAutoFileServer: "true"}}}
	nsSame := nsOld.DeepCopy()
	if namespaceChanged(nsOld, nsSame) {
		t.Error("identical namespace should not trigger update")
	}
	nsTerm := nsOld.DeepCopy()
	now := metav1.Now()
	nsTerm.DeletionTimestamp = &now
	if !namespaceChanged(nsOld, nsTerm) {
		t.Error("terminating namespace must trigger route recompilation")
	}
}

func TestSharedHandlerOpenError(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	rt.Mounts[0].Dir = filepath.Join(h.dir, "does-not-exist")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusServiceUnavailable {
		t.Errorf("status=%d", w.Code)
	}
}

func TestReadRequests(t *testing.T) {
	for _, tc := range []struct {
		method, target string
		want           bool
	}{
		{"GET", "/data/", true},
		{"HEAD", "/data/hello.txt", true},
		{"OPTIONS", "/data/", true},
		{"POST", "/data/?op=archive", true},
		{"GET", "/data/a.txt?op=upload-status&id=abc", false},
		{"PUT", "/data/a.txt", false},
		{"POST", "/data/a?op=mkdir", false},
		{"PATCH", "/data/a.txt?op=append", false},
		{"DELETE", "/data/a.txt", false},
		{"POST", "/?op=release", false},
	} {
		r := httptest.NewRequest(tc.method, "http://example.com"+tc.target, nil)
		if got := fileserve.IsReadRequest(r); got != tc.want {
			t.Errorf("IsReadRequest(%s %s) = %v, want %v", tc.method, tc.target, got, tc.want)
		}
	}
}

func TestNormalizeHost(t *testing.T) {
	for in, want := range map[string]string{
		"A.Example.COM": "a.example.com", "a.example.com:8443": "a.example.com", "a.example.com.": "a.example.com",
		"[::1]:80": "::1", "": "",
	} {
		if got := normalizeHost(in); got != want {
			t.Errorf("normalizeHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestReadyPodFailsFastOnRouteChange(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.WakeTimeout = 5 * time.Second
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	rt.BackendHash = rt.Backend(h.cfg).Hash()
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	// Switch the route to Shared shortly after the wakeup begins; readyPod must
	// return 503 promptly instead of spinning for the full 5s WakeTimeout.
	go func() {
		time.Sleep(150 * time.Millisecond)
		shared := h.sharedRoute("iso")
		shared.Digest = "d-iso-shared"
		h.s.Index.Replace(teamNS, []*route.Route{shared})
	}()
	start := time.Now()
	w := h.do(http.MethodGet, rt.Host, "/", "", auth(rwUser, rwPass))
	elapsed := time.Since(start)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503 on route change", w.Code)
	}
	if elapsed > 2*time.Second {
		t.Errorf("readyPod waited %v instead of failing fast on route change", elapsed)
	}
}

func TestActivityFlushRaceSafe(t *testing.T) {
	podName := config.WorkloadName("iso")
	h := newHarness(t, subdomainCfg, readyPod(podName, "iso", "hash-1", "n"))
	h.s.FlushInterval = 5 * time.Millisecond
	key := route.Key{Namespace: teamNS, Name: "iso"}

	// Seed a stale flushed activity, then race beginActivity against flushOnce.
	act := h.s.beginActivity(key)
	h.s.endActivity(act)
	stale := time.Now().Add(-time.Hour).UnixNano()
	act.last.Store(stale)
	act.flushed.Store(stale)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				h.s.flushOnce(context.Background())
			}
		}
	})
	for range 50 {
		a := h.s.beginActivity(key)
		// While inflight > 0, the activity must remain tracked in s.activity.
		h.s.actMu.Lock()
		cur := h.s.activity[key]
		h.s.actMu.Unlock()
		if cur != a {
			t.Errorf("in-flight activity evicted from map")
		}
		h.s.endActivity(a)
	}
	close(stop)
	wg.Wait()
}

func TestAcquireSharedHandlerUnderLRUChurn(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	h.s.shared = newSharedCache(1)
	routes := []*route.Route{h.sharedRoute("a"), h.sharedRoute("b"), h.sharedRoute("c"), h.sharedRoute("d")}
	h.s.Index.Replace(teamNS, routes)

	var wg sync.WaitGroup
	for _, rt := range routes {
		wg.Go(func() {
			for range 25 {
				e, err := h.s.acquireSharedHandler(rt)
				if err != nil {
					t.Errorf("acquireSharedHandler(%s) failed under LRU churn: %v", rt.Name, err)
					return
				}
				e.release()
			}
		})
	}
	wg.Wait()
}

func TestServerRunClosesSharedHandlersOnShutdown(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.sharedRoute("docs")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if !h.s.shared.has(rt.Key) {
		t.Fatal("expected cached shared handler")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.s.Run(ctx, "127.0.0.1:0") }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.s.shared.has(rt.Key) {
		t.Error("shared handler not closed on Run shutdown")
	}
}

func BenchmarkSharedServe(b *testing.B) {
	h := newHarness(b, subdomainCfg)
	rt := h.sharedRoute("docs")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	// Warm the shared handler cache.
	if w := h.do(http.MethodGet, sharedHost, "/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		b.Fatalf("warmup status=%d", w.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/data/hello.txt", nil)
	req.Host = sharedHost
	req.SetBasicAuth(rwUser, rwPass)
	b.ReportAllocs()
	for b.Loop() {
		w := httptest.NewRecorder()
		h.s.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status=%d", w.Code)
		}
	}
}
