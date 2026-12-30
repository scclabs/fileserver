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
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	goruntime "runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
	"github.com/scclabs/fileserver/internal/route"
)

// TestCustomHostnameCannotTakeOverGeneratedHost: with
// gateway.allowCustomHostname, a FileServer in another namespace that was
// created earlier must not be able to claim the generated host of a
// different FileServer by setting spec.hostname to it.
func TestCustomHostnameCannotTakeOverGeneratedHost(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	cfg := *h.cfg
	cfg.Gateway.AllowCustomHostname = true

	victim := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{
		Namespace: "victim", Name: "files", CreationTimestamp: metav1.NewTime(time.Unix(2000, 0)),
	}}
	vr, err := route.Compile(context.Background(), &cfg, h.c, victim)
	if err != nil {
		t.Fatal(err)
	}
	attacker := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Namespace: "attacker", Name: "x", CreationTimestamp: metav1.NewTime(time.Unix(1000, 0))},
		Spec:       v1.FileServerSpec{Hostname: vr.Host},
	}
	ar, err := route.Compile(context.Background(), &cfg, h.c, attacker)
	if err != nil {
		t.Fatal(err)
	}
	ix := NewIndex()
	ix.Replace("victim", []*route.Route{vr})
	ix.Replace("attacker", []*route.Route{ar})
	if got := ix.Lookup(HostKey(vr.Host)); got == nil || got.Key != vr.Key {
		t.Errorf("generated host %s served by %v, want %v", vr.Host, got.Key, vr.Key)
	}
	if ar.Serving() || ar.Host == vr.Host {
		t.Errorf("attacker route must fail without claiming the host: %+v", ar)
	}
	// The bare domain (the Path-mode host) is reserved too.
	attacker.Spec.Hostname = cfg.Gateway.Domain
	if ar, _ = route.Compile(context.Background(), &cfg, h.c, attacker); ar.Serving() {
		t.Error("custom hostname equal to gateway.domain accepted")
	}

	// A prior spec failure (e.g. disallowed allowSymlink or unconfigured External auth)
	// must NOT bypass hostname validation or let a failed route claim the victim's host.
	tr := true
	for _, tc := range []struct {
		name string
		spec v1.FileServerSpec
	}{
		{"invalid capabilities", v1.FileServerSpec{Hostname: vr.Host, Capabilities: &v1.FileServerCapabilities{AllowSymlink: &tr}}},
		{"external auth unconfigured", v1.FileServerSpec{Hostname: vr.Host, AuthMode: v1.AuthModeExternal}},
		{"invalid pod spec", v1.FileServerSpec{Hostname: vr.Host, Pod: &v1.FileServerPodSpec{PriorityClassName: "system-node-critical"}}},
		{"trailing dot on generated host", v1.FileServerSpec{Hostname: vr.Host + ".", AuthMode: v1.AuthModeExternal}},
		{"bare domain with prior failure", v1.FileServerSpec{Hostname: cfg.Gateway.Domain, AuthMode: v1.AuthModeExternal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			att := &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Namespace: "attacker", Name: "x", CreationTimestamp: metav1.NewTime(time.Unix(1000, 0))},
				Spec:       tc.spec,
			}
			ar, err := route.Compile(context.Background(), &cfg, h.c, att)
			if err != nil {
				t.Fatal(err)
			}
			if ar.Host == vr.Host || ar.Host == cfg.Gateway.Domain {
				t.Fatalf("failed attacker route still claimed forbidden host %q: %+v", ar.Host, ar)
			}
			ix2 := NewIndex()
			ix2.Replace("victim", []*route.Route{vr})
			ix2.Replace("attacker", []*route.Route{ar})
			if got := ix2.Lookup(HostKey(vr.Host)); got == nil || got.Key != vr.Key {
				t.Errorf("victim host hijacked by failed attacker route: got %+v", got)
			}
		})
	}
}

// TestExternalAuthVerifiesDestination checks that a move or copy is authorized
// for the path it writes to, not only for its source.
func TestExternalAuthVerifiesDestination(t *testing.T) {
	var uris []string
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uri := r.Header.Get("X-Forwarded-Uri")
		uris = append(uris, uri)
		if strings.Contains(uri, "/secret") {
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer svc.Close()
	for _, ttl := range []string{"0s", "1m"} {
		cfgYAML := pathCfg + "externalAuth:\n  verifyURL: " + svc.URL + "\n  cacheTTL: " + ttl + "\n"
		h := newHarness(t, cfgYAML, readyPod(config.WorkloadName("ext"), "ext", "hash-1", "n"))
		be := newBackendRecorder(t)
		h.routeProxyTo(be.srv.Listener.Addr().String())
		const prefix = "/files/team/ext"
		rt := isolatedRoute("ext", testDomain, prefix)
		rt.AuthMode = v1.AuthModeExternal
		h.s.Index.Replace(teamNS, []*route.Route{rt})

		const src = prefix + "/data/a?op=copy"
		tests := []struct {
			name, body, wantURI string
			opts                []reqOpt
			want                int
		}{
			{"allowed header", "", prefix + "/data/b%20c?op=copy", []reqOpt{header("X-Destination", "/data/b c")}, 200},
			{"denied header", "", prefix + "/data/secret/x?op=copy", []reqOpt{header("X-Destination", prefix+"/data//./secret/x")}, 403},
			{"denied body", `{"destination":"/data/secret/x"}`, prefix + "/data/secret/x?op=copy", nil, 403},
			{"denied URL", "", prefix + "/data/secret/x?op=copy", []reqOpt{header("X-Destination", "https://"+testDomain+prefix+"/data/secret/x")}, 403},
			{"header wins over body", `{"destination":"/data/secret/x"}`, prefix + "/data/ok?op=copy",
				[]reqOpt{header("X-Destination", "/data/ok"), header("Connection", "X-Destination")}, 200},
		}
		for _, tc := range tests {
			t.Run(ttl+"/"+tc.name, func(t *testing.T) {
				uris = nil
				w := h.do(http.MethodPost, testDomain, src, tc.body, tc.opts...)
				if w.Code != tc.want {
					t.Fatalf("status = %d, want %d: %s", w.Code, tc.want, w.Body)
				}
				if !slices.Contains(uris, tc.wantURI) {
					t.Errorf("verified URIs = %q, want %q", uris, tc.wantURI)
				}
				if tc.want == 200 {
					if got := be.last(t).Header.Get("X-Destination"); got == "" {
						t.Error("verified X-Destination did not reach the backend")
					}
				} else if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") || !strings.Contains(w.Body.String(), fileserve.CodeForbidden) {
					t.Errorf("denial is not a JSON error: %s %s", ct, w.Body)
				}
			})
		}
	}
}

// TestPeekedBodyReachesBackend moves a file with a JSON destination, which the
// router reads for authorization before the backend does.
func TestPeekedBodyReachesBackend(t *testing.T) {
	svc := newFakeAuthService(t)
	h := newHarness(t, subdomainCfg+"externalAuth:\n  verifyURL: "+svc.srv.URL+"\n")
	rt := h.servedRoute("docs")
	rt.AuthMode = v1.AuthModeExternal
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodPost, docsHost, "/data/hello.txt?op=move", `{"destination":"/data/new/x.txt","mkdirs":true}`); w.Code != http.StatusOK {
		t.Fatalf("move: %d %s", w.Code, w.Body)
	}
	if w := h.do(http.MethodGet, docsHost, "/data/new/x.txt", ""); w.Body.String() != "hello world" {
		t.Errorf("GET: %d %s", w.Code, w.Body)
	}
}

// TestRouterErrorsCarryCORS checks that browsers can read router errors and
// that proxied responses do not carry duplicate CORS headers.
func TestRouterErrorsCarryCORS(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	origin := "https://console.example.com"
	cors := config.CORS{AllowedOrigins: []string{origin}, AllowCredentials: true}
	rt := h.servedRoute("docs")
	rt.CORS = cors
	fh, err := fileserve.New(backend.FileserveOptions(rt.Mounts, rt.MountAtRoot, rt.Caps, rt.CORS))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	tok := backend.Token(testSeed, teamNS, config.WorkloadName("docs"), "nonce-docs")
	h.beMu.Lock()
	h.beByTk[tok] = backend.Handler(tok, fh)
	h.beMu.Unlock()
	sus := isolatedRoute("sus", "sus."+testDomain, "")
	sus.Suspended, sus.Caps.EnableCORS, sus.CORS = true, true, cors
	h.s.Index.Replace(teamNS, []*route.Route{rt, sus})

	for _, tc := range []struct {
		name, host string
		want       int
		opts       []reqOpt
	}{
		{"401", docsHost, 401, nil},
		{"suspended", sus.Host, 503, nil},
		{"proxied", docsHost, 200, []reqOpt{auth(rwUser, rwPass)}},
	} {
		w := h.do(http.MethodGet, tc.host, "/data/hello.txt", "", append(tc.opts, header("Origin", origin))...)
		if w.Code != tc.want {
			t.Errorf("%s: status = %d", tc.name, w.Code)
		}
		for k, v := range map[string]string{"Access-Control-Allow-Origin": origin, "Access-Control-Allow-Credentials": "true", "Vary": "Origin"} {
			if got := w.Header().Values(k); !slices.Equal(got, []string{v}) {
				t.Errorf("%s: %s = %q", tc.name, k, got)
			}
		}
	}
	w := h.do(http.MethodOptions, sus.Host, "/", "", header("Origin", origin), header("Access-Control-Request-Method", "PUT"))
	if w.Code != http.StatusNoContent {
		t.Errorf("preflight of a suspended server: %d", w.Code)
	}
}

// TestReleaseSeesOtherReplicas checks that release asks the backend for
// transfers that another router replica proxies.
func TestReleaseSeesOtherReplicas(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	rt := h.servedRoute("docs")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	started, finish := make(chan struct{}), make(chan struct{})
	tok := backend.Token(testSeed, teamNS, config.WorkloadName("docs"), "nonce-docs")
	be := backend.Handler(tok, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-finish
	}))
	h.beMu.Lock()
	h.beByTk[tok] = be
	h.beMu.Unlock()
	done := make(chan struct{})
	go func() { // another replica's transfer: this router does not know about it
		defer close(done)
		r := httptest.NewRequest(http.MethodGet, "/data/hello.txt", nil)
		r.Header.Set(backend.HeaderToken, tok)
		be.ServeHTTP(httptest.NewRecorder(), r)
	}()
	<-started
	if w := h.do(http.MethodPost, docsHost, "/?op=release", "", auth(rwUser, rwPass)); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), fileserve.CodeBusy) {
		t.Errorf("release during a transfer: %d %s", w.Code, w.Body)
	}
	close(finish)
	<-done
	if w := h.do(http.MethodPost, docsHost, "/?op=release", "", auth(rwUser, rwPass)); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "true") {
		t.Errorf("release when idle: %d %s", w.Code, w.Body)
	}
}

// TestRWOCheckFailsClosed checks that no backend is started when the Pods
// using a ReadWriteOnce claim cannot be listed.
func TestRWOCheckFailsClosed(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	sch := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	h.s.APIReader = fake.NewClientBuilder().WithScheme(sch).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("apiserver down")
		},
	}).Build()
	rt := isolatedRoute("rwo", "rwo."+testDomain, "")
	rt.Mounts[0].RWO = true
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, rt.Host, "/", "", auth(rwUser, rwPass)); w.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", w.Code)
	}
	if err := h.c.Get(context.Background(), backend.PodKey(rt.Key), &corev1.Pod{}); err == nil {
		t.Error("backend Pod created without knowing who uses the claim")
	}
}

// TestActivityRenewedBeforeIdleReclaim checks that a request to a nearly idle
// Pod records its activity before it is proxied, and that activity is flushed
// often enough for a short idleTimeout.
func TestActivityRenewedBeforeIdleReclaim(t *testing.T) {
	old := time.Now().Add(-40 * time.Second)
	pod := readyPod(config.WorkloadName("iso"), "iso", "hash-1", "n")
	pod.CreationTimestamp = metav1.NewTime(old)
	pod.Annotations[v1.AnnotationLastActive] = old.UTC().Format(time.RFC3339)
	h := newHarness(t, subdomainCfg, pod)
	lastActive := func() time.Time {
		p := &corev1.Pod{}
		if err := h.c.Get(context.Background(), client.ObjectKeyFromObject(pod), p); err != nil {
			t.Fatal(err)
		}
		return route.ParseTime(p.Annotations[v1.AnnotationLastActive])
	}
	var during time.Time
	be := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { during = lastActive() }))
	defer be.Close()
	h.routeProxyTo(be.Listener.Addr().String())
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	rt.IdleTimeout = time.Minute
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	if w := h.do(http.MethodGet, rt.Host, "/data/", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	if time.Since(during) > 10*time.Second {
		t.Errorf("activity while proxying = %v, want it renewed", during)
	}

	rt.IdleTimeout = 6 * time.Second
	act := h.s.beginActivity(rt.Key)
	defer h.s.endActivity(act)
	h.do(http.MethodGet, rt.Host, "/data/", "", auth(rwUser, rwPass))
	if got := time.Duration(act.interval.Load()); got != 2*time.Second {
		t.Errorf("flush interval = %v, want a third of idleTimeout", got)
	}
	recent := time.Now().Add(-time.Second).UnixNano()
	act.flushed.Store(recent)
	h.s.flushOnce(context.Background())
	if act.flushed.Load() != recent {
		t.Error("flushed again before the interval passed")
	}
	act.flushed.Store(time.Now().Add(-3 * time.Second).UnixNano())
	h.s.flushOnce(context.Background())
	if time.Since(time.Unix(0, act.flushed.Load())) > time.Second {
		t.Error("due activity not flushed")
	}
}

func TestBackendUnavailableIsJSON(t *testing.T) {
	h := newHarness(t, subdomainCfg, readyPod(config.WorkloadName("iso"), "iso", "hash-1", "n"))
	dead := httptest.NewServer(nil)
	addr := dead.Listener.Addr().String()
	dead.Close()
	h.routeProxyTo(addr)
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	h.s.Index.Replace(teamNS, []*route.Route{rt})
	w := h.do(http.MethodGet, rt.Host, "/data/", "", auth(rwUser, rwPass))
	if w.Code != http.StatusBadGateway || !strings.Contains(w.Body.String(), fileserve.CodeBackendUnavailable) {
		t.Errorf("status = %d body = %s", w.Code, w.Body)
	}
}

// TestDrainKeepsRecordingActivity checks that a transfer in flight during
// shutdown still protects its backend from idle reclaim.
func TestDrainKeepsRecordingActivity(t *testing.T) {
	pod := readyPod(config.WorkloadName("iso"), "iso", "hash-1", "n")
	h := newHarness(t, subdomainCfg, pod)
	h.s.FlushInterval = 20 * time.Millisecond
	started, finish := make(chan struct{}), make(chan struct{})
	be := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-finish
	}))
	defer be.Close()
	h.routeProxyTo(be.Listener.Addr().String())
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran, got := make(chan error, 1), make(chan error, 1)
	go func() { ran <- h.s.Run(ctx, addr) }()
	for range 100 {
		if c, err := net.Dial("tcp", addr); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	go func() {
		r, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/data/", nil)
		r.Host = rt.Host
		r.SetBasicAuth(rwUser, rwPass)
		resp, err := http.DefaultClient.Do(r)
		if err == nil {
			_ = resp.Body.Close()
		}
		got <- err
	}()
	<-started
	cancel()
	time.Sleep(50 * time.Millisecond)
	h.s.actMu.Lock()
	act := h.s.activity[rt.Key]
	h.s.actMu.Unlock()
	before := act.flushed.Load()
	time.Sleep(200 * time.Millisecond)
	if act.flushed.Load() <= before {
		t.Error("activity not recorded while draining")
	}
	close(finish)
	if err := errors.Join(<-got, <-ran); err != nil {
		t.Error(err)
	}
}

// TestDrainDeliversBufferedTail checks that Run does not return while the
// kernel still holds response data the client has not received: the Pod's
// network goes away with the process, truncating the download.
func TestDrainDeliversBufferedTail(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("only Linux blocks close on SO_LINGER for non-blocking sockets")
	}
	pod := readyPod(config.WorkloadName("iso"), "iso", "hash-1", "n")
	h := newHarness(t, subdomainCfg, pod)
	h.s.DrainTimeout = 20 * time.Second
	const size = 1 << 20
	served := make(chan struct{})
	be := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, size))
		close(served)
	}))
	defer be.Close()
	h.routeProxyTo(be.Listener.Addr().String())
	rt := isolatedRoute("iso", "iso."+testDomain, "")
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan error, 1)
	go func() { ran <- h.s.Run(ctx, addr) }()

	// A small receive window keeps the tail in the router's send buffer.
	d := net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
	}}
	var conn net.Conn
	for range 100 {
		if conn, err = d.Dial("tcp", addr); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	r, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/data/", nil)
	r.Host = rt.Host
	r.SetBasicAuth(rwUser, rwPass)
	if err := r.Write(conn); err != nil {
		t.Fatal(err)
	}
	<-served
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case err := <-ran:
		t.Fatalf("Run returned (%v) before the client received the response", err)
	case <-time.After(time.Second):
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), r)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, resp.Body); err != nil || n != size {
		t.Fatalf("received %d of %d bytes: %v", n, size, err)
	}
	_ = conn.Close()
	select {
	case err := <-ran:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the client received everything")
	}
}
