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

package activator

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	rt "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/metrics"
)

func testScheme() *rt.Scheme {
	s := rt.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	return s
}

func makeConfigMap(ns, raw string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: ns},
		Data:       map[string]string{config.ConfigKey: raw},
	}
}

func TestInFlightTrackerConcurrencyAndHeartbeat(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.NewCollector(reg)
	var touches atomic.Int32
	tracker := NewInFlightTracker(m.ActivatorInFlightRequests, func(_ context.Context, _ types.NamespacedName) error {
		touches.Add(1)
		return nil
	}, 20*time.Millisecond)

	key := types.NamespacedName{Namespace: "ns-a", Name: "default"}
	ctx := t.Context()
	go tracker.RunHeartbeat(ctx)

	started := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			rel := tracker.Acquire(key)
			started <- struct{}{}
			time.Sleep(45 * time.Millisecond)
			rel()
			rel() // idempotent second call
		})
	}
	for range 8 {
		<-started
	}
	if !tracker.IsActive("ns-a", "default") {
		t.Fatal("expected IsActive to be true while goroutines hold references")
	}
	wg.Wait()
	if tracker.IsActive("ns-a", "default") || tracker.Count(key) != 0 {
		t.Fatalf("expected 0 active requests after releases, got %d", tracker.Count(key))
	}
	if got := testutil.ToFloat64(m.ActivatorInFlightRequests); got != 0 {
		t.Fatalf("ActivatorInFlightRequests gauge = %v, want 0", got)
	}
	if touches.Load() == 0 {
		t.Fatal("expected periodic TouchFunc to run while requests were in flight")
	}
}

func TestActivatorRoutingAndWakeFromZero(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Seen-Method", r.Method)
		w.Header().Set("X-Seen-Auth", r.Header.Get("Authorization"))
		w.Header().Set("X-Seen-Host", r.Host)
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = io.WriteString(w, "proxied:"+r.URL.Path)
	}))
	defer backend.Close()

	const opNS = "fileserver-system"
	cm := makeConfigMap(opNS, `
gateway:
  name: files
  domain: files.example.com
  allowCustomHostname: true
activator:
  enabled: true
  serviceName: fileserver-activator
  wakeTimeout: 2s
`)
	fsIdle := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "tenant-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle, Volumes: []string{"data"}},
	}
	fsCustom := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: "tenant-a"},
		Spec:       v1.FileServerSpec{Hostname: "custom.data.org"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerReady, Volumes: []string{"data"}},
	}
	fsSuspended := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "paused", Namespace: "tenant-a"},
		Spec:       v1.FileServerSpec{Suspend: true},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle, Volumes: []string{"data"}},
	}
	fsFailed := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "broken", Namespace: "tenant-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerFailed, Volumes: []string{"data"}},
	}

	cl := fake.NewClientBuilder().WithScheme(testScheme()).
		WithObjects(cm, fsIdle, fsCustom, fsSuspended, fsFailed).
		WithStatusSubresource(&v1.FileServer{}).Build()
	m := metrics.NewCollector(prometheus.NewRegistry())
	srv := NewServer(Options{
		Client:       cl,
		Config:       &config.Loader{Reader: cl, Namespace: opNS},
		Metrics:      m,
		BindAddress:  "127.0.0.1:0",
		TargetURL:    func(*v1.FileServer) string { return backend.URL },
		PollInterval: 20 * time.Millisecond,
	})
	h := srv.Handler()

	// 1. Unknown host -> 404.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://unknown.example.com/", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown host status = %d, want 404", rec.Code)
	}

	// 2. Suspended -> 503 with Retry-After.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "http://files-paused-tenant-a.files.example.com/", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "30" {
		t.Fatalf("suspended status=%d retry=%q", rec.Code, rec.Header().Get("Retry-After"))
	}

	// 3. Failed -> 503.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "http://files-broken-tenant-a.files.example.com/", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("failed status = %d, want 503", rec.Code)
	}

	// 4. Custom Hostname -> immediate proxy preserving WebDAV method and Authorization.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest("PROPFIND", "http://custom.data.org:8443/dir", nil)
	req.Header.Set("Authorization", "Basic dXNlcjpwYXNz")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus || rec.Header().Get("X-Seen-Method") != "PROPFIND" ||
		rec.Header().Get("X-Seen-Auth") != "Basic dXNlcjpwYXNz" ||
		rec.Header().Get("X-Seen-Host") != "custom.data.org:8443" {
		t.Fatalf("custom hostname proxy failed: code=%d headers=%v", rec.Code, rec.Header())
	}

	// 5. Idle -> patched annotation, transitions to Ready asynchronously, proxies request.
	go func() {
		time.Sleep(50 * time.Millisecond)
		var cur v1.FileServer
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fsIdle), &cur); err == nil {
			cur.Status.Phase = v1.FileServerReady
			_ = cl.Status().Update(context.Background(), &cur)
		}
	}()
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "http://files-tenant-a.files.example.com/hello.txt", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus || rec.Body.String() != "proxied:/hello.txt" {
		t.Fatalf("wake proxy failed: code=%d body=%q", rec.Code, rec.Body.String())
	}
	var updated v1.FileServer
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fsIdle), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[v1.AnnotationLastActive] == "" {
		t.Fatal("expected activator to patch last-active annotation on wakeup")
	}
}

func TestActivatorPathRoutingAndTimeoutResponses(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "hit:"+r.URL.Path)
	}))
	defer backend.Close()

	const opNS = "fileserver-system"
	cm := makeConfigMap(opNS, `
gateway:
  name: files
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
activator:
  enabled: true
  serviceName: fileserver-activator
  wakeTimeout: 80ms
`)
	fsDefault := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerReady, Volumes: []string{"data"}},
	}
	fsNamed := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-data", Namespace: "ns-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle, Volumes: []string{"data"}},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).
		WithObjects(cm, fsDefault, fsNamed).
		WithStatusSubresource(&v1.FileServer{}).Build()
	m := metrics.NewCollector(prometheus.NewRegistry())
	srv := NewServer(Options{
		Client:       cl,
		Config:       &config.Loader{Reader: cl, Namespace: opNS},
		Metrics:      m,
		BindAddress:  "127.0.0.1:0",
		TargetURL:    func(*v1.FileServer) string { return backend.URL },
		PollInterval: 20 * time.Millisecond,
	})
	h := srv.Handler()

	// Ready default server via Path mode.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://files.example.com/files/ns-a/sub/file.bin", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "hit:/files/ns-a/sub/file.bin" {
		t.Fatalf("path proxy = (%d, %q)", rec.Code, rec.Body.String())
	}

	// Longest-prefix match picks pvc-data (Idle -> times out): browser gets 503 HTML wait page.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "http://files.example.com/files/ns-a/pvc-data/doc", nil)
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `http-equiv="refresh"`) {
		t.Fatalf("browser timeout response = (%d, %q)", rec.Code, rec.Body.String())
	}

	// Non-browser client gets 504 Gateway Timeout.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "http://files.example.com/files/ns-a/pvc-data/doc", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("non-browser timeout status = %d, want 504", rec.Code)
	}
	if got := testutil.ToFloat64(m.ActivatorWakeupsTotal.WithLabelValues("timeout")); got != 2 {
		t.Fatalf("timeout wakeup metric = %v, want 2", got)
	}
}

func TestActivatorExternalAuthFailClosedAndHardening(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend-Saw-Auth", r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, "ok:"+r.URL.Path)
	}))
	defer backend.Close()

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/auth/verify" ||
			r.Header.Get("X-Kubeport-Namespace") != "tenant-a" ||
			r.Header.Get("X-Kubeport-Require-Namespace") != "true" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("Authorization") == "Bearer valid-tok" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer realm="fileserver"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer authSrv.Close()

	const opNS = "fileserver-system"
	cm := makeConfigMap(opNS, `
gateway:
  name: files
  domain: files.example.com
externalAuth:
  provider: Agentgateway
  verifyURL: `+authSrv.URL+`
activator:
  enabled: true
  serviceName: fileserver-activator
  wakeTimeout: 2s
`)
	fsExtIdle := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "tenant-a"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle, Volumes: []string{"vol"}},
	}
	fsEmptyIdle := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "empty", Namespace: "tenant-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle},
	}
	fsReadyHealthzFile := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "root", Namespace: "tenant-a"},
		Spec:       v1.FileServerSpec{MountAtRoot: new(true)},
		Status:     v1.FileServerStatus{Phase: v1.FileServerReady, Volumes: []string{"vol"}},
	}
	fsBadBackend := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "badbe", Namespace: "tenant-a"},
		Status:     v1.FileServerStatus{Phase: v1.FileServerReady, Volumes: []string{"vol"}},
	}
	badLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = badLn.Close() }()
	go func() {
		for {
			c, acceptErr := badLn.Accept()
			if acceptErr != nil {
				return
			}
			_ = c.Close() // tcpReachable succeeds, HTTP RoundTrip gets immediate EOF -> 502!
		}
	}()
	badBackendURL := "http://" + badLn.Addr().String()
	cl := fake.NewClientBuilder().WithScheme(testScheme()).
		WithObjects(cm, fsExtIdle, fsEmptyIdle, fsReadyHealthzFile, fsBadBackend).
		WithStatusSubresource(&v1.FileServer{}).Build()
	m := metrics.NewCollector(prometheus.NewRegistry())
	srv := NewServer(Options{
		Client:       cl,
		Config:       &config.Loader{Reader: cl, Namespace: opNS},
		Metrics:      m,
		BindAddress:  "127.0.0.1:0",
		PollInterval: 10 * time.Millisecond,
		TargetURL: func(fs *v1.FileServer) string {
			if fs.Name == "badbe" {
				return badBackendURL
			}
			return backend.URL
		},
	})
	h := srv.Handler()

	// 1. /healthz on unknown host works; /healthz on matched Ready FileServer proxies user file!
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://fileserver-activator.svc/healthz", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("direct /healthz = (%d, %q)", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://files-root-tenant-a.files.example.com/healthz", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:/healthz" {
		t.Fatalf("matched FileServer /healthz should proxy user file, got (%d, %q)", rec.Code, rec.Body.String())
	}
	if got := testutil.ToFloat64(m.ActivatorWakeupsTotal.WithLabelValues("success")); got != 0 {
		t.Fatalf("Ready FileServer proxy must not increment wakeup counter, got %v", got)
	}

	// 2. Empty Idle FileServer fast-fails 503 without writing last-active annotation.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://files-empty-tenant-a.files.example.com/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("empty idle status = %d, want 503", rec.Code)
	}
	var emptyCheck v1.FileServer
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsEmptyIdle), &emptyCheck)
	if emptyCheck.Annotations[v1.AnnotationLastActive] != "" {
		t.Fatal("empty idle FileServer must not be touched")
	}

	// 3. External auth without token -> 401 and MUST NOT wake or patch last-active.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://files-tenant-a.files.example.com/secret.txt", nil))
	if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") == "" {
		t.Fatalf("unauthenticated External request = (%d, %q)", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	var extCheck v1.FileServer
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsExtIdle), &extCheck)
	if extCheck.Annotations[v1.AnnotationLastActive] != "" {
		t.Fatal("unauthenticated External request must NOT wake FileServer")
	}

	// 4. External auth with valid token -> wakes and proxies.
	go func() {
		time.Sleep(30 * time.Millisecond)
		var cur v1.FileServer
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fsExtIdle), &cur); err == nil {
			cur.Status.Phase = v1.FileServerReady
			_ = cl.Status().Update(context.Background(), &cur)
		}
	}()
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://files-tenant-a.files.example.com/ok.txt", nil)
	req.Header.Set("Authorization", "Bearer valid-tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:/ok.txt" || rec.Header().Get("X-Backend-Saw-Auth") != "" {
		t.Fatalf("authorized External wake failed: (%d, %q, sawAuth=%q)", rec.Code, rec.Body.String(), rec.Header().Get("X-Backend-Saw-Auth"))
	}
	if got := testutil.ToFloat64(m.ActivatorWakeupsTotal.WithLabelValues("success")); got != 1 {
		t.Fatalf("cold wakeup success metric = %v, want 1", got)
	}

	// 5. Proxy error returns generic 502 without leaking internal host/IP/error details.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://files-badbe-tenant-a.files.example.com/", nil))
	if rec.Code != http.StatusBadGateway || strings.Contains(rec.Body.String(), "127.0.0.1") || strings.Contains(rec.Body.String(), "EOF") {
		t.Fatalf("502 leaked internal error: (%d, %q)", rec.Code, rec.Body.String())
	}

	// 6. Unpublished gateway returns 503.
	cm.Data[config.ConfigKey] = "activator: {enabled: true, serviceName: fileserver-activator}"
	_ = cl.Update(context.Background(), cm)
	srv.opts.Config.Invalidate()
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://files-root-tenant-a.files.example.com/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unpublished activator status = %d, want 503", rec.Code)
	}
}
