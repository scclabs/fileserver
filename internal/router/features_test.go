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
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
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

func TestPathModeInternalHosts(t *testing.T) {
	cfg := `
gateway:
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
  internalHosts:
    - fileserver-router
    - fileserver-router.fs-system.svc
fileServer:
  image: example.com/fs:1
`
	h := newHarness(t, cfg)
	rt := h.servedRoute("docs")
	rt.Host = testDomain
	rt.PathPrefix = "/files/" + teamNS + "/docs"
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	// External domain works.
	if w := h.do(http.MethodGet, testDomain, "/files/team/docs/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("external domain status=%d", w.Code)
	}
	// Internal cluster Service host works too.
	if w := h.do(http.MethodGet, "fileserver-router.fs-system.svc:80", "/files/team/docs/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusOK {
		t.Fatalf("internal host status=%d body=%s", w.Code, w.Body.String())
	}
	// Unlisted foreign host rejected 404.
	if w := h.do(http.MethodGet, "evil.example.com", "/files/team/docs/data/hello.txt", "", auth(rwUser, rwPass)); w.Code != http.StatusNotFound {
		t.Fatalf("foreign host status=%d", w.Code)
	}
	// Wildcard internalHosts allows apiserver-proxy / pod IP / port-forward hosts,
	// and X-Fileserver-Authorization authenticates when Authorization is absent.
	cfgWild := `
gateway:
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
  internalHosts:
    - "*"
fileServer:
  image: example.com/fs:1
`
	hw := newHarness(t, cfgWild)
	rtw := hw.servedRoute("docs")
	rtw.Host = testDomain
	rtw.PathPrefix = "/files/" + teamNS + "/docs"
	hw.s.Index.Replace(teamNS, []*route.Route{rtw})
	req := httptest.NewRequest(http.MethodGet, "http://10.0.0.1:6443/files/team/docs/data/hello.txt", nil)
	req.Host = "10.0.0.1:6443"
	req.Header.Set(fileserve.HeaderProxyAuthorization, "Basic "+base64.StdEncoding.EncodeToString([]byte(rwUser+":"+rwPass)))
	rec := httptest.NewRecorder()
	hw.s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("wildcard + proxy auth status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestKubernetesAuthMode(t *testing.T) {
	sch := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: opNamespace, Name: config.DefaultConfigMapName},
		Data:       map[string]string{config.ConfigKey: subdomainCfg + "kubernetesAuth:\n  cacheTTL: 5s\n"},
	}
	var trCalls, sarCalls atomic.Int32
	var forceErr atomic.Bool
	podName := config.WorkloadName("docs")
	pod := readyPod(podName, "docs", "hash-kube", "nonce-kube")
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(cm, pod).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			if forceErr.Load() {
				return errors.New("apiserver down")
			}
			switch o := obj.(type) {
			case *authenticationv1.TokenReview:
				trCalls.Add(1)
				switch o.Spec.Token {
				case "rw-tok":
					o.Status = authenticationv1.TokenReviewStatus{
						Authenticated: true,
						User:          authenticationv1.UserInfo{Username: "agent-rw", Groups: []string{"devs"}},
					}
				case "ro-tok":
					o.Status = authenticationv1.TokenReviewStatus{
						Authenticated: true,
						User:          authenticationv1.UserInfo{Username: "agent-ro"},
					}
				default:
					o.Status = authenticationv1.TokenReviewStatus{Authenticated: false}
				}
				return nil
			case *authorizationv1.SubjectAccessReview:
				sarCalls.Add(1)
				ra := o.Spec.ResourceAttributes
				if o.Spec.User == "agent-rw" && ra.Namespace == teamNS && ra.Resource == "persistentvolumeclaims" && ra.Name == "data" {
					o.Status.Allowed = true
				}
				if o.Spec.User == "agent-ro" && ra.Verb == "get" && ra.Namespace == teamNS && ra.Name == "data" {
					o.Status.Allowed = true
				}
				return nil
			}
			return nil
		},
	}).Build()

	loader := &config.Loader{Reader: c, Namespace: opNamespace}
	s := &Server{
		Index:       NewIndex(),
		Config:      loader,
		Reader:      c,
		Client:      c,
		Backends:    &backend.Manager{Client: c, Reader: c, Seed: testSeed},
		Credentials: &CredentialStore{},
		Log:         logr.Discard(),
	}
	s.Init()
	s.MarkReady()
	dir := t.TempDir()
	rt := &route.Route{
		Key:         route.Key{Namespace: teamNS, Name: "docs"},
		Host:        docsHost,
		AuthMode:    v1.AuthModeKubernetes,
		Mounts:      []route.Mount{{Name: "data", ClaimName: "data", Dir: dir}},
		Caps:        route.Capabilities{AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true},
		BackendHash: "hash-kube",
		Digest:      "d-kube",
	}
	fh, err := fileserve.New(backend.FileserveOptions(rt.Mounts, rt.MountAtRoot, rt.Caps, rt.CORS))
	if err != nil {
		t.Fatal(err)
	}
	tok := backend.Token(testSeed, teamNS, podName, "nonce-kube")
	beSrv := httptest.NewServer(backend.Handler(tok, fh))
	d := &net.Dialer{Timeout: 2 * time.Second}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return d.DialContext(ctx, network, beSrv.Listener.Addr().String())
		},
	}
	s.proxy.Transport = tr
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		beSrv.Close()
		_ = fh.Close()
	})
	s.Index.Replace(teamNS, []*route.Route{rt})

	doReq := func(method, path, body, tok string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "http://"+docsHost+path, strings.NewReader(body))
		r.Host = docsHost
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}

	// Missing token -> 401 + Bearer challenge.
	if w := doReq(http.MethodGet, "/data/?format=json", "", ""); w.Code != http.StatusUnauthorized || !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Bearer") {
		t.Fatalf("missing token: %d %q", w.Code, w.Header().Get("WWW-Authenticate"))
	}
	// Bad token -> 401.
	if w := doReq(http.MethodGet, "/data/?format=json", "", "bad-tok"); w.Code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d", w.Code)
	}
	// RO agent can GET via X-Fileserver-Authorization (apiserver-proxy fallback).
	{
		r := httptest.NewRequest(http.MethodGet, "http://"+docsHost+"/data/?format=json", nil)
		r.Host = docsHost
		r.Header.Set(fileserve.HeaderProxyAuthorization, "Bearer ro-tok")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("ro proxy-auth GET: %d %s", w.Code, w.Body.String())
		}
	}
	// RO agent can GET, cannot PUT.
	if w := doReq(http.MethodGet, "/data/?format=json", "", "ro-tok"); w.Code != http.StatusOK {
		t.Fatalf("ro GET: %d %s", w.Code, w.Body.String())
	}
	if w := doReq(http.MethodPut, "/data/x.txt", "hi", "ro-tok"); w.Code != http.StatusForbidden {
		t.Fatalf("ro PUT: %d", w.Code)
	}
	// RW agent can PUT; second PUT hits cache.
	if w := doReq(http.MethodPut, "/data/x.txt", "hi", "rw-tok"); w.Code != http.StatusCreated {
		t.Fatalf("rw PUT: %d %s", w.Code, w.Body.String())
	}
	before := trCalls.Load()
	if w := doReq(http.MethodPut, "/data/y.txt", "hi", "rw-tok"); w.Code != http.StatusCreated {
		t.Fatalf("rw PUT cached: %d", w.Code)
	}
	if trCalls.Load() != before {
		t.Errorf("expected cached TokenReview, calls went %d -> %d", before, trCalls.Load())
	}
	// API server error fails closed with 503.
	forceErr.Store(true)
	if w := doReq(http.MethodGet, "/data/?format=json", "", "other-tok"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("apiserver error status=%d want 503", w.Code)
	}
}

func TestRWOConflictCheckAndRelease(t *testing.T) {
	workloadPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: teamNS, Name: "training-job-1"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "vol",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rwo-data"}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	h := newHarness(t, subdomainCfg, workloadPod)
	h.s.APIReader = h.c
	h.s.WakeTimeout = 2 * time.Second

	rt := &route.Route{
		Key:               route.Key{Namespace: teamNS, Name: "rwofs"},
		Host:              "rwofs." + testDomain,
		AuthMode:          v1.AuthModeBasic,
		CredentialsSecret: credsSecret,
		Mounts:            []route.Mount{{Name: "rwo-data", ClaimName: "rwo-data", RWO: true}},
		Caps:              route.Capabilities{AllowUpload: true, AllowDelete: true},
		Digest:            "d-rwo",
	}
	rt.BackendHash = rt.Backend(h.cfg).Hash()
	h.s.Index.Replace(teamNS, []*route.Route{rt})

	// While training-job-1 holds rwo-data, request immediately fails 409 VOLUME_IN_USE.
	w := h.do(http.MethodGet, rt.Host, "/rwo-data/", "", auth(rwUser, rwPass))
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), fileserve.CodeVolumeInUse) {
		t.Fatalf("occupied RWO status=%d body=%s", w.Code, w.Body.String())
	}

	// Simulate an existing backend pod and call POST /?op=release.
	bpod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: teamNS,
			Name:      config.WorkloadName("rwofs"),
			Labels:    backend.Labels(config.WorkloadName("rwofs")),
		},
	}
	if err := h.c.Create(context.Background(), bpod); err != nil {
		t.Fatal(err)
	}
	// RO user cannot release.
	if w := h.do(http.MethodPost, rt.Host, "/?op=release", "", auth(roUser, roPass)); w.Code != http.StatusForbidden {
		t.Fatalf("ro release status=%d", w.Code)
	}
	// Busy in-flight transfer blocks non-forced release with 409 BUSY.
	act := h.s.beginActivity(rt.Key)
	if w := h.do(http.MethodPost, rt.Host, "/?op=release", "", auth(rwUser, rwPass)); w.Code != http.StatusConflict {
		t.Fatalf("busy release status=%d body=%s", w.Code, w.Body.String())
	}
	h.s.endActivity(act)
	// Idle release deletes the backend pod.
	w = h.do(http.MethodPost, rt.Host, "/?op=release", "", auth(rwUser, rwPass))
	if w.Code != http.StatusOK {
		t.Fatalf("release status=%d body=%s", w.Code, w.Body.String())
	}
	var res struct {
		Released bool `json:"released"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || !res.Released {
		t.Fatalf("release body=%s", w.Body.String())
	}
	// Second release when pod is already gone returns released=false.
	w = h.do(http.MethodPost, rt.Host, "/?op=release", "", auth(rwUser, rwPass))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"not_running"`) {
		t.Fatalf("second release status=%d body=%s", w.Code, w.Body.String())
	}
}
