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

package backend

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.uber.org/goleak"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
	"github.com/scclabs/fileserver/internal/route"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte("gateway:\n  domain: files.example.com\nfileServer:\n  image: example.com/fs:1\n"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func testRoute(cfg *config.Config) *route.Route {
	r := &route.Route{
		Key: route.Key{Namespace: "team", Name: "docs"},
		UID: "uid-docs",
		Mounts: []route.Mount{
			{Name: "data", ClaimName: "data", SubPath: "sub/dir", Dir: "/ignored/sub/dir"},
			{Name: "data-ro", ClaimName: "data", ReadOnly: true},
			{Name: "logs", ClaimName: "logs"},
		},
		Caps: route.Capabilities{AllowUpload: true, AllowSearch: true, Hidden: []string{".git"}},
	}
	r.BackendHash = r.Backend(cfg).Hash()
	return r
}

func findEnv(c corev1.Container, name string) *corev1.EnvVar {
	for i := range c.Env {
		if c.Env[i].Name == name {
			return &c.Env[i]
		}
	}
	return nil
}

func TestPodFor(t *testing.T) {
	cfg := testConfig(t)
	r := testRoute(cfg)
	pod, hash := PodFor(cfg, r)

	if hash != r.BackendHash || pod.Annotations[AnnotationConfigHash] != hash {
		t.Errorf("hash = %q annotation %q, want %q", hash, pod.Annotations[AnnotationConfigHash], r.BackendHash)
	}
	if pod.Name != config.WorkloadName("docs") || pod.Namespace != "team" {
		t.Errorf("pod = %s/%s", pod.Namespace, pod.Name)
	}
	for k, v := range Labels(pod.Name) {
		if pod.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, pod.Labels[k], v)
		}
	}
	if pod.Annotations[AnnotationOwner] != "docs" {
		t.Errorf("owner annotation = %q", pod.Annotations[AnnotationOwner])
	}
	if _, ok := pod.Annotations[AnnotationVirtual]; ok {
		t.Error("explicit route marked virtual")
	}
	if _, ok := pod.Annotations[AnnotationNonce]; ok {
		t.Error("PodFor must not set a nonce")
	}
	if k, ok := Key(pod); !ok || k != r.Key {
		t.Errorf("Key(pod) = %v %v", k, ok)
	}
	if PodKey(r.Key).Name != pod.Name {
		t.Error("PodKey mismatch")
	}

	ps := pod.Spec
	if ps.AutomountServiceAccountToken == nil || *ps.AutomountServiceAccountToken {
		t.Error("service account token must not be mounted")
	}
	if ps.EnableServiceLinks == nil || *ps.EnableServiceLinks {
		t.Error("service links must be disabled")
	}
	sc := ps.SecurityContext
	if sc == nil || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot || *sc.RunAsUser != 1000 || *sc.RunAsGroup != 1000 || *sc.FSGroup != 1000 {
		t.Errorf("pod security context = %+v", sc)
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Error("seccomp RuntimeDefault expected")
	}
	if len(ps.Containers) != 1 {
		t.Fatalf("containers = %d", len(ps.Containers))
	}
	c := ps.Containers[0]
	if c.Image != "example.com/fs:1" || len(c.Args) != 1 || c.Args[0] != "serve" {
		t.Errorf("image=%q args=%v", c.Image, c.Args)
	}
	csc := c.SecurityContext
	if csc == nil || csc.ReadOnlyRootFilesystem == nil || !*csc.ReadOnlyRootFilesystem ||
		csc.AllowPrivilegeEscalation == nil || *csc.AllowPrivilegeEscalation ||
		csc.Capabilities == nil || len(csc.Capabilities.Drop) != 1 || csc.Capabilities.Drop[0] != "ALL" {
		t.Errorf("container security context = %+v", csc)
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet.Port.IntValue() != HealthPort {
		t.Error("readiness probe on the health port expected")
	}
	if findEnv(c, EnvToken) != nil {
		t.Error("PodFor must not reference the token secret (Ensure does)")
	}

	// Volumes: one per claim plus the root emptyDir.
	if len(ps.Volumes) != 3 {
		t.Fatalf("volumes = %+v", ps.Volumes)
	}
	claims := map[string]bool{}
	for _, v := range ps.Volumes {
		if v.PersistentVolumeClaim != nil {
			claims[v.PersistentVolumeClaim.ClaimName] = true
			if v.Name != config.PodVolumeName(v.PersistentVolumeClaim.ClaimName) {
				t.Errorf("volume name %q", v.Name)
			}
		} else if v.Name != "root" || v.EmptyDir == nil {
			t.Errorf("unexpected volume %+v", v)
		}
	}
	if !claims["data"] || !claims["logs"] {
		t.Errorf("claims = %v", claims)
	}
	wantMounts := map[string]corev1.VolumeMount{
		DataDir + "/data":    {Name: config.PodVolumeName("data"), SubPath: "sub/dir"},
		DataDir + "/data-ro": {Name: config.PodVolumeName("data"), ReadOnly: true},
		DataDir + "/logs":    {Name: config.PodVolumeName("logs")},
		DataDir:              {Name: "root"},
	}
	if len(c.VolumeMounts) != len(wantMounts) {
		t.Errorf("volume mounts = %+v", c.VolumeMounts)
	}
	for _, m := range c.VolumeMounts {
		w, ok := wantMounts[m.MountPath]
		if !ok || w.Name != m.Name || w.SubPath != m.SubPath || w.ReadOnly != m.ReadOnly {
			t.Errorf("mount %+v, want %+v", m, w)
		}
	}

	// The spec env lists local dirs without subPath.
	env := findEnv(c, EnvSpec)
	if env == nil {
		t.Fatal("no spec env")
	}
	var spec Spec
	if err := json.Unmarshal([]byte(env.Value), &spec); err != nil {
		t.Fatal(err)
	}
	if len(spec.Mounts) != 3 {
		t.Fatalf("spec mounts = %+v", spec.Mounts)
	}
	for _, m := range spec.Mounts {
		if m.Dir != DataDir+"/"+m.Name || m.SubPath != "" {
			t.Errorf("spec mount %+v", m)
		}
	}
	if !spec.Caps.AllowUpload || spec.Caps.AllowDelete || len(spec.Caps.Hidden) != 1 {
		t.Errorf("spec caps = %+v", spec.Caps)
	}

	// PodFor must not mutate the route.
	if r.Mounts[0].Dir != "/ignored/sub/dir" || r.Mounts[0].SubPath != "sub/dir" {
		t.Errorf("route mutated: %+v", r.Mounts[0])
	}
}

func TestPodForCustomization(t *testing.T) {
	cfg := testConfig(t)
	r := testRoute(cfg)
	uid, grace := int64(4242), int64(7)
	policy := corev1.FSGroupChangeAlways
	r.Virtual = true
	r.Pod = v1.FileServerPodSpec{
		Resources: &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}},
		SecurityContext: &v1.FileServerSecurityContext{
			RunAsUser: &uid, FSGroupChangePolicy: &policy,
		},
		NodeSelector:                  map[string]string{"zone": "a"},
		Tolerations:                   []corev1.Toleration{{Key: "k"}},
		PriorityClassName:             "low",
		ImagePullSecrets:              []corev1.LocalObjectReference{{Name: "reg"}},
		TerminationGracePeriodSeconds: &grace,
	}
	pod, _ := PodFor(cfg, r)
	if pod.Annotations[AnnotationVirtual] != "true" {
		t.Error("virtual annotation missing")
	}
	ps := pod.Spec
	if *ps.SecurityContext.RunAsUser != 4242 || *ps.SecurityContext.RunAsGroup != 1000 || *ps.SecurityContext.FSGroupChangePolicy != policy {
		t.Errorf("security context = %+v", ps.SecurityContext)
	}
	if ps.NodeSelector["zone"] != "a" || len(ps.Tolerations) != 1 || ps.PriorityClassName != "low" ||
		len(ps.ImagePullSecrets) != 1 || *ps.TerminationGracePeriodSeconds != 7 {
		t.Errorf("pod spec = %+v", ps)
	}
	if got := ps.Containers[0].Resources.Limits.Memory().String(); got != "1Gi" {
		t.Errorf("memory limit = %s", got)
	}
	// Per-key merge preserves unspecified default requests and limits.
	if got := ps.Containers[0].Resources.Requests.Cpu().String(); got != "50m" {
		t.Errorf("default cpu request dropped: %s", got)
	}
	if got := ps.Containers[0].Resources.Requests.Memory().String(); got != "64Mi" {
		t.Errorf("default memory request dropped: %s", got)
	}
	if got := ps.Containers[0].Resources.Limits.Cpu().String(); got != "2" {
		t.Errorf("default cpu limit dropped: %s", got)
	}
	// Mutating the pod must not change the route.
	ps.NodeSelector["zone"] = "b"
	if r.Pod.NodeSelector["zone"] != "a" {
		t.Error("PodFor aliases the route's node selector")
	}
}

func TestTokenDeterminism(t *testing.T) {
	seed := []byte("0123456789abcdef0123456789abcdef")
	a := Token(seed, "ns", "pod", "n1")
	if a != Token(seed, "ns", "pod", "n1") {
		t.Fatal("token not deterministic")
	}
	if len(a) != 64 {
		t.Errorf("token length %d", len(a))
	}
	for _, other := range []string{
		Token(seed, "ns", "pod", "n2"),
		Token(seed, "ns2", "pod", "n1"),
		Token(seed, "ns", "pod2", "n1"),
		Token([]byte("another seed another seed another"), "ns", "pod", "n1"),
	} {
		if other == a {
			t.Error("token collision across inputs")
		}
	}
}

func TestValidPrefix(t *testing.T) {
	good := []string{"", "/a", "/a/b", "/files/ns/name", "/a.b", "/..a"}
	bad := []string{"a", "/", "/a/", "//a", "/a//b", "/a/../b", "/..", "/.", "/a/.", "/a b", "/a\\b", "/a?b", "/a#b", "/a%2fb", "/a\x00", "/a\x7f"}
	for _, p := range good {
		if !ValidPrefix(p) {
			t.Errorf("ValidPrefix(%q) = false", p)
		}
	}
	for _, p := range bad {
		if ValidPrefix(p) {
			t.Errorf("ValidPrefix(%q) = true", p)
		}
	}
}

func TestFileserveOptions(t *testing.T) {
	caps := route.Capabilities{AllowUpload: true, AllowDelete: false, AllowSearch: true, AllowArchive: false, AllowSymlink: true, EnableCORS: true, Hidden: []string{"*.env"}}
	one := []route.Mount{{Name: "data", Dir: "/d", ReadOnly: true}}
	opts := FileserveOptions(one, true, caps, config.CORS{})
	if len(opts.Mounts) != 1 || opts.Mounts[0].Name != "" || opts.Mounts[0].Dir != "/d" || !opts.Mounts[0].ReadOnly {
		t.Errorf("atRoot single mount = %+v", opts.Mounts)
	}
	c := opts.Caps
	if !c.AllowUpload || c.AllowDelete || !c.AllowSearch || c.AllowArchive || !c.AllowSymlink || !c.EnableCORS || len(c.Hidden) != 1 {
		t.Errorf("caps = %+v", c)
	}
	opts = FileserveOptions(one, false, caps, config.CORS{})
	if opts.Mounts[0].Name != "data" {
		t.Errorf("not at root: %+v", opts.Mounts)
	}
	two := []route.Mount{{Name: "a", Dir: "/a"}, {Name: "b", Dir: "/b"}}
	opts = FileserveOptions(two, true, caps, config.CORS{})
	if opts.Mounts[0].Name != "a" || opts.Mounts[1].Name != "b" {
		t.Errorf("atRoot must be ignored with two mounts: %+v", opts.Mounts)
	}
}

func TestReady(t *testing.T) {
	ready := func() *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		}}
	}
	if addr, ok := Ready(ready()); !ok || addr != "10.0.0.1:5000" {
		t.Errorf("Ready = %q %v", addr, ok)
	}
	v6 := ready()
	v6.Status.PodIP = "fd00::1"
	if addr, ok := Ready(v6); !ok || addr != "[fd00::1]:5000" {
		t.Errorf("Ready IPv6 = %q %v", addr, ok)
	}
	for name, mut := range map[string]func(*corev1.Pod){
		"nil-ip":      func(p *corev1.Pod) { p.Status.PodIP = "" },
		"pending":     func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending },
		"not-ready":   func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse },
		"no-cond":     func(p *corev1.Pod) { p.Status.Conditions = nil },
		"terminating": func(p *corev1.Pod) { now := metav1.Now(); p.DeletionTimestamp = &now },
	} {
		p := ready()
		mut(p)
		if _, ok := Ready(p); ok {
			t.Errorf("%s: Ready = true", name)
		}
	}
	if _, ok := Ready(nil); ok {
		t.Error("Ready(nil)")
	}
	if _, ok := Key(&corev1.Pod{}); ok {
		t.Error("Key of a foreign pod")
	}
}

func TestIsReplacing(t *testing.T) {
	if !IsReplacing(errReplacing) || IsReplacing(io.EOF) || IsReplacing(nil) {
		t.Error("IsReplacing")
	}
}

type captured struct {
	header http.Header
	path   string
}

func TestHandlerAuth(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef0123456789abcdef"
	var got *captured
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = &captured{header: r.Header.Clone(), path: r.URL.Path}
		w.WriteHeader(http.StatusTeapot)
	})
	h := Handler(token, inner)

	tests := []struct {
		name   string
		token  string
		prefix string
		want   int
	}{
		{"missing token", "", "", http.StatusForbidden},
		{"wrong token", strings.Repeat("x", len(token)), "", http.StatusForbidden},
		{"token prefix", token[:10], "", http.StatusForbidden},
		{"token with suffix", token + "x", "", http.StatusForbidden},
		{"good token", token, "", http.StatusTeapot},
		{"bad prefix", token, "/a/../b", http.StatusBadRequest},
		{"good prefix", token, "/files/ns/name", http.StatusTeapot},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got = nil
			req := httptest.NewRequest(http.MethodGet, "/x", nil)
			if tc.token != "" {
				req.Header.Set(HeaderToken, tc.token)
			}
			if tc.prefix != "" {
				req.Header.Set(HeaderPrefix, tc.prefix)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
			if tc.want != http.StatusTeapot && got != nil {
				t.Error("inner handler reached")
			}
			if tc.want == http.StatusTeapot && got.header.Get(HeaderToken) != "" {
				t.Error("token header leaked to the file handler")
			}
		})
	}

	// An empty configured token never authenticates.
	empty := Handler("", inner)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	empty.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("empty token: status %d", rec.Code)
	}
}

// TestHandlerAccessAndPrefix runs the real file engine behind Handler.
func TestHandlerAccessAndPrefix(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef0123456789abcdef"
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	caps := route.Capabilities{AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true}
	fh, err := fileserve.New(FileserveOptions([]route.Mount{{Name: "data", Dir: dir}}, false, caps, config.CORS{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	h := Handler(token, fh)

	do := func(method, target, access, prefix, body string) *httptest.ResponseRecorder {
		var rd io.Reader
		if body != "" {
			rd = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, rd)
		req.Header.Set(HeaderToken, token)
		if access != "" {
			req.Header.Set(HeaderAccess, access)
		}
		if prefix != "" {
			req.Header.Set(HeaderPrefix, prefix)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := do(http.MethodGet, "/data/hello.txt", "", "", ""); rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Errorf("GET: %d %q", rec.Code, rec.Body.String())
	}
	// No access header is read-only.
	if rec := do(http.MethodPut, "/data/new.txt", "", "", "x"); rec.Code != http.StatusForbidden {
		t.Errorf("PUT without access: %d", rec.Code)
	}
	if rec := do(http.MethodPut, "/data/new.txt", "ro", "", "x"); rec.Code != http.StatusForbidden {
		t.Errorf("PUT ro: %d", rec.Code)
	}
	if rec := do(http.MethodPut, "/data/new.txt", "RW", "", "x"); rec.Code != http.StatusForbidden {
		t.Errorf("PUT with non-canonical access value: %d", rec.Code)
	}
	if rec := do(http.MethodPut, "/data/new.txt", "rw", "", "x"); rec.Code/100 != 2 {
		t.Errorf("PUT rw: %d", rec.Code)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "new.txt")); err != nil || string(b) != "x" {
		t.Errorf("uploaded file = %q %v", b, err)
	}
	// The prefix shows up in redirects/listing links.
	rec := do(http.MethodGet, "/data/sub", "", "/files/ns/name", "")
	if loc := rec.Header().Get("Location"); rec.Code != http.StatusMovedPermanently || loc != "/files/ns/name/data/sub/" {
		t.Errorf("redirect %d to %q does not honor the prefix", rec.Code, loc)
	}
	rec = do(http.MethodGet, "/", "", "/files/ns/name", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/files/ns/name/") {
		t.Errorf("root listing does not use the prefix: %s", rec.Body.String())
	}
}

func TestManagerEnsureOrderAndRollback(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse([]byte(`
gateway:
  domain: files.example.com
fileServer:
  image: example.com/fs:1
networkPolicy:
  enabled: true
  routerNamespace: fileserver-system
  routerPodLabels:
    control-plane: controller-manager
`))
	if err != nil {
		t.Fatal(err)
	}
	rt := testRoute(cfg)
	seed := []byte("0123456789abcdef0123456789abcdef")

	var order []string
	cl := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			switch obj.(type) {
			case *corev1.Pod:
				order = append(order, "Pod")
			case *networkingv1.NetworkPolicy:
				order = append(order, "NetworkPolicy")
			case *corev1.Secret:
				order = append(order, "Secret")
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	mgr := &Manager{Client: cl, Reader: cl, Seed: seed}
	pod, err := mgr.Ensure(context.Background(), cfg, rt)
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	if !slices.Equal(order, []string{"Pod", "NetworkPolicy", "Secret"}) {
		t.Fatalf("creation order = %v, want [Pod NetworkPolicy Secret]", order)
	}
	if pod.Annotations[AnnotationNonce] == "" {
		t.Fatal("expected nonce on created pod")
	}

	boom := errors.New("boom")
	for _, failKind := range []string{"NetworkPolicy", "Secret"} {
		t.Run("rollback_on_"+failKind+"_error", func(t *testing.T) {
			c2 := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					switch obj.(type) {
					case *networkingv1.NetworkPolicy:
						if failKind == "NetworkPolicy" {
							return boom
						}
					case *corev1.Secret:
						if failKind == "Secret" {
							return boom
						}
					}
					return c.Create(ctx, obj, opts...)
				},
			}).Build()
			m2 := &Manager{Client: c2, Reader: c2, Seed: seed}
			if _, err := m2.Ensure(context.Background(), cfg, rt); !errors.Is(err, boom) {
				t.Fatalf("err = %v, want boom", err)
			}
			gotPod := &corev1.Pod{}
			if err := c2.Get(context.Background(), PodKey(rt.Key), gotPod); !apierrors.IsNotFound(err) {
				t.Fatalf("expected pod rollback on %s failure, got err=%v", failKind, err)
			}
		})
	}

	t.Run("rollback_succeeds_when_caller_ctx_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c3 := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
			Create: func(cctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Secret); ok {
					cancel()
					return context.Canceled
				}
				return c.Create(cctx, obj, opts...)
			},
			Delete: func(cctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if err := cctx.Err(); err != nil {
					return err
				}
				return c.Delete(cctx, obj, opts...)
			},
		}).Build()
		m3 := &Manager{Client: c3, Reader: c3, Seed: seed}
		if _, err := m3.Ensure(ctx, cfg, rt); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if err := c3.Get(context.Background(), PodKey(rt.Key), &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected pod rollback with uncanceled context, got err=%v", err)
		}
	})
}

func TestManagerEnsureReplacesTerminatedPod(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	rt := testRoute(cfg)
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		t.Run(string(phase), func(t *testing.T) {
			pod, _ := PodFor(cfg, rt)
			pod.Status.Phase = phase
			cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pod).Build()
			mgr := &Manager{Client: cl, Reader: cl, Seed: []byte("0123456789abcdef0123456789abcdef")}
			if _, err := mgr.Ensure(context.Background(), cfg, rt); !IsReplacing(err) {
				t.Fatalf("Ensure on %s pod: err = %v, want replacingError", phase, err)
			}
			got := &corev1.Pod{}
			if err := cl.Get(context.Background(), PodKey(rt.Key), got); !apierrors.IsNotFound(err) {
				t.Fatalf("terminated pod not deleted: err = %v", err)
			}
		})
	}
}

func TestDeleteUnchanged(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	rt := testRoute(cfg)
	pod, _ := PodFor(cfg, rt)
	var rv *string
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pod).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			o := (&client.DeleteOptions{}).ApplyOptions(opts)
			rv = nil
			if o.Preconditions != nil {
				rv = o.Preconditions.ResourceVersion
			}
			return apierrors.NewConflict(corev1.Resource("pods"), obj.GetName(), errors.New("changed"))
		},
	}).Build()
	m := &Manager{Client: cl, Reader: cl}
	pod.ResourceVersion = "7"
	if err := m.DeleteUnchanged(context.Background(), pod); !apierrors.IsConflict(err) || rv == nil || *rv != "7" {
		t.Errorf("DeleteUnchanged: err = %v, resourceVersion = %v", err, rv)
	}
	if err := m.Delete(context.Background(), pod); err != nil || rv != nil {
		t.Errorf("Delete: err = %v, resourceVersion = %v", err, rv)
	}
}
