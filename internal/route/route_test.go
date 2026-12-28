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

package route

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

const (
	testNS     = "team-a"
	nfsDriver  = "nfs.csi.k8s.io"
	poolMount  = "/pools/nfs"
	baseConfig = `
gateway:
  domain: files.example.com
fileServer:
  image: example.com/fileserver:test
dataPlane:
  sharedPools:
  - name: nfs
    csiDriver: nfs.csi.k8s.io
    volumeAttributes:
      server: nfs1
      share: /export
    pathAttribute: subdir
    mountPath: /pools/nfs
volumeFilter:
  denyLabels:
    trash: "true"
  autoExcludeLabels:
    scratch: "true"
`
)

func mustConfig(t testing.TB, extra string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(baseConfig + extra))
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	return cfg
}

func mustConfigRaw(t testing.TB, doc string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	return cfg
}

type pvcOpt func(*corev1.PersistentVolumeClaim)

func withLabels(kv ...string) pvcOpt {
	return func(p *corev1.PersistentVolumeClaim) {
		if p.Labels == nil {
			p.Labels = map[string]string{}
		}
		for i := 0; i+1 < len(kv); i += 2 {
			p.Labels[kv[i]] = kv[i+1]
		}
	}
}

func withAnnotations(kv ...string) pvcOpt {
	return func(p *corev1.PersistentVolumeClaim) {
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		for i := 0; i+1 < len(kv); i += 2 {
			p.Annotations[kv[i]] = kv[i+1]
		}
	}
}

func withVolume(pv string) pvcOpt {
	return func(p *corev1.PersistentVolumeClaim) { p.Spec.VolumeName = pv }
}

func rwo() pvcOpt {
	return func(p *corev1.PersistentVolumeClaim) {
		p.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
}

func terminating() pvcOpt {
	return func(p *corev1.PersistentVolumeClaim) {
		now := metav1.Now()
		p.DeletionTimestamp = &now
		p.Finalizers = []string{"kubernetes.io/pvc-protection"}
	}
}

func pvc(name string, opts ...pvcOpt) *corev1.PersistentVolumeClaim {
	p := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: testNS, UID: types.UID("uid-" + name),
			CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

// pv returns a PersistentVolume on the NFS pool bound to claim (or to boundTo when set).
func pv(name, claimNS, claim, driver string, attrs map[string]string) *corev1.PersistentVolume {
	v := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: driver, VolumeHandle: name, VolumeAttributes: attrs},
			},
		},
	}
	if claim != "" {
		v.Spec.ClaimRef = &corev1.ObjectReference{Namespace: claimNS, Name: claim, UID: types.UID("uid-" + claim)}
		v.Status.Phase = corev1.VolumeBound
	}
	return v
}

func poolAttrs(subdir string) map[string]string {
	return map[string]string{"server": "nfs1", "share": "/export", "subdir": subdir}
}

func newReader(t testing.TB, objs ...client.Object) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
}

func fileServer(name string, spec v1.FileServerSpec) *v1.FileServer {
	return &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: testNS, UID: types.UID("fs-" + name), Generation: 3,
			CreationTimestamp: metav1.NewTime(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)),
		},
		Spec: spec,
	}
}

func mountNames(r *Route) []string {
	out := make([]string, 0, len(r.Mounts))
	for _, m := range r.Mounts {
		out = append(out, m.Name)
	}
	return out
}

// sameList treats nil and empty as equal.
func sameList[T comparable](a, b []T) bool {
	return (len(a) == 0 && len(b) == 0) || slices.Equal(a, b)
}

func failureReason(r *Route) string {
	if r.Failure == nil {
		return ""
	}
	return r.Failure.Reason
}

func TestCompileExplicitMounts(t *testing.T) {
	objs := []client.Object{
		pvc("data", withVolume("pv-data")),
		pv("pv-data", testNS, "data", nfsDriver, poolAttrs("vols/data")),
		pvc("logs", withVolume("pv-logs"), withAnnotations(v1.AnnotationReadOnly, "true", v1.AnnotationSubPath, "app/logs")),
		pv("pv-logs", testNS, "logs", nfsDriver, poolAttrs("vols/logs")),
		pvc("local", withVolume("pv-local")),
		pv("pv-local", testNS, "local", "ebs.csi.aws.com", nil),
		pvc("trash", withLabels("trash", "true")),
		pvc("excluded", withLabels(v1.LabelExclude, "true")),
		pvc("autoexcluded", withLabels(v1.LabelAutoExpose, "false"), withVolume("pv-ae")),
		pv("pv-ae", testNS, "autoexcluded", nfsDriver, poolAttrs("vols/ae")),
		pvc("dying", terminating()),
		pvc("single", rwo(), withVolume("pv-single")),
		pv("pv-single", testNS, "single", nfsDriver, poolAttrs("vols/single")),
		// stolen: the PV is bound to another claim, so it is not served from a pool.
		pvc("stolen", withVolume("pv-stolen")),
		pv("pv-stolen", "other-ns", "stolen", nfsDriver, poolAttrs("vols/stolen")),
		// unbound PV claimRef
		pvc("unbound", withVolume("pv-unbound")),
		pv("pv-unbound", "", "", nfsDriver, poolAttrs("vols/unbound")),
		// attribute mismatch
		pvc("otherexport", withVolume("pv-otherexport")),
		pv("pv-otherexport", testNS, "otherexport", nfsDriver, map[string]string{"server": "nfs2", "share": "/export", "subdir": "x"}),
		// missing PV object
		pvc("ghostpv", withVolume("pv-ghost")),
	}
	rd := newReader(t, objs...)
	cfg := mustConfig(t, "")

	tests := []struct {
		name        string
		spec        v1.FileServerSpec
		wantMounts  []string
		wantSkipped []v1.SkippedVolume
		wantMode    v1.ExecutionMode
		wantFailure string
		check       func(t *testing.T, r *Route)
	}{
		{
			name:       "pool claim served Shared in Auto mode",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data"}}},
			wantMounts: []string{"data"},
			wantMode:   v1.ExecutionModeShared,
			check: func(t *testing.T, r *Route) {
				m := r.Mounts[0]
				if m.Pool != "nfs" || m.PoolRoot != poolMount || m.PVRel != "vols/data" || m.Dir != poolMount+"/vols/data" || m.ReadOnly || m.SubPath != "" {
					t.Errorf("mount = %+v", m)
				}
			},
		},
		{
			name:       "annotations make mount read-only with subPath",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "logs", Name: "l"}}},
			wantMounts: []string{"l"},
			wantMode:   v1.ExecutionModeShared,
			check: func(t *testing.T, r *Route) {
				m := r.Mounts[0]
				if !m.ReadOnly || m.SubPath != "app/logs" || m.Dir != poolMount+"/vols/logs/app/logs" || m.ClaimName != "logs" {
					t.Errorf("mount = %+v", m)
				}
				if !r.ReadOnly() {
					t.Error("route with only read-only mounts must be ReadOnly")
				}
			},
		},
		{
			name:       "spec subPath and readOnly",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data", SubPath: "a//b/", ReadOnly: true}}},
			wantMounts: []string{"data"},
			check: func(t *testing.T, r *Route) {
				m := r.Mounts[0]
				if !m.ReadOnly || m.SubPath != "a/b" || m.Dir != poolMount+"/vols/data/a/b" {
					t.Errorf("mount = %+v", m)
				}
			},
		},
		{
			name:        "invalid subPath fails",
			spec:        v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data", SubPath: "../etc"}}},
			wantFailure: "InvalidMount",
		},
		{
			name:        "invalid mount name fails",
			spec:        v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data", Name: "Bad_Name"}}},
			wantFailure: "InvalidMount",
		},
		{
			name: "duplicate mount names fail",
			spec: v1.FileServerSpec{Mounts: []v1.FileServerMount{
				{ClaimName: "data", Name: "x"}, {ClaimName: "logs", Name: "x"},
			}},
			wantMounts:  []string{"x"},
			wantFailure: "InvalidMount",
		},
		{
			name: "missing, denied, excluded and terminating claims are skipped",
			spec: v1.FileServerSpec{Mounts: []v1.FileServerMount{
				{ClaimName: "nope"}, {ClaimName: "trash"}, {ClaimName: "excluded"}, {ClaimName: "dying"}, {ClaimName: "data"},
			}},
			wantMounts: []string{"data"},
			wantSkipped: []v1.SkippedVolume{
				{Name: "dying", Reason: v1.SkippedReasonTerminating},
				{Name: "excluded", Reason: v1.SkippedReasonExcluded},
				{Name: "nope", Reason: v1.SkippedReasonNotFound},
				{Name: "trash", Reason: v1.SkippedReasonExcluded},
			},
			wantMode: v1.ExecutionModeShared,
		},
		{
			name:       "auto-excluded and ReadWriteOnce claims may be listed explicitly",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "autoexcluded"}, {ClaimName: "single"}}},
			wantMounts: []string{"autoexcluded", "single"},
			wantMode:   v1.ExecutionModeShared,
		},
		{
			name:       "claim of a PV bound elsewhere is not on a pool",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "stolen"}}},
			wantMounts: []string{"stolen"},
			wantMode:   v1.ExecutionModeIsolatedPod,
			check: func(t *testing.T, r *Route) {
				if r.Mounts[0].Dir != "" || r.Mounts[0].Pool != "" {
					t.Errorf("claimRef mismatch must not resolve a pool dir: %+v", r.Mounts[0])
				}
			},
		},
		{
			name:       "PV without claimRef is not on a pool",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "unbound"}}},
			wantMounts: []string{"unbound"},
			wantMode:   v1.ExecutionModeIsolatedPod,
		},
		{
			name:       "volume attribute mismatch is not on a pool",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "otherexport"}}},
			wantMounts: []string{"otherexport"},
			wantMode:   v1.ExecutionModeIsolatedPod,
		},
		{
			name:       "missing PV is not on a pool",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "ghostpv"}}},
			wantMounts: []string{"ghostpv"},
			wantMode:   v1.ExecutionModeIsolatedPod,
		},
		{
			name:       "mixed pool and non-pool claims resolve IsolatedPod in Auto",
			spec:       v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data"}, {ClaimName: "local"}}},
			wantMounts: []string{"data", "local"},
			wantMode:   v1.ExecutionModeIsolatedPod,
		},
		{
			name:        "Shared with a non-pool claim fails",
			spec:        v1.FileServerSpec{ExecutionMode: v1.ExecutionModeShared, Mounts: []v1.FileServerMount{{ClaimName: "local"}}},
			wantMounts:  []string{"local"},
			wantMode:    v1.ExecutionModeShared,
			wantFailure: "NotOnSharedPool",
		},
		{
			name:       "IsolatedPod is honored for pool claims",
			spec:       v1.FileServerSpec{ExecutionMode: v1.ExecutionModeIsolatedPod, Mounts: []v1.FileServerMount{{ClaimName: "data"}}},
			wantMounts: []string{"data"},
			wantMode:   v1.ExecutionModeIsolatedPod,
		},
		{
			name:       "explicit Auto behaves like the default",
			spec:       v1.FileServerSpec{ExecutionMode: v1.ExecutionModeAuto, Mounts: []v1.FileServerMount{{ClaimName: "data"}}},
			wantMounts: []string{"data"},
			wantMode:   v1.ExecutionModeShared,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Compile(context.Background(), cfg, rd, fileServer("fs", tc.spec))
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if got := mountNames(r); !sameList(got, tc.wantMounts) {
				t.Errorf("mounts = %v, want %v", got, tc.wantMounts)
			}
			if !sameList(r.Skipped, tc.wantSkipped) {
				t.Errorf("skipped = %v, want %v", r.Skipped, tc.wantSkipped)
			}
			if tc.wantMode != "" && r.Mode != tc.wantMode {
				t.Errorf("mode = %q, want %q", r.Mode, tc.wantMode)
			}
			if got := failureReason(r); got != tc.wantFailure {
				t.Errorf("failure = %q (%v), want %q", got, r.Failure, tc.wantFailure)
			}
			if r.Serving() != (tc.wantFailure == "") {
				t.Errorf("Serving() = %v with failure %q", r.Serving(), tc.wantFailure)
			}
			if r.Digest == "" || (r.Mode == v1.ExecutionModeIsolatedPod && r.BackendHash == "") {
				t.Error("route is not sealed")
			}
			if tc.check != nil && len(r.Mounts) > 0 {
				tc.check(t, r)
			}
		})
	}
}

func TestCompileDiscovery(t *testing.T) {
	other := pvc("other")
	other.Namespace = "elsewhere"
	objs := []client.Object{
		pvc("a", withLabels("tier", "gold"), withVolume("pv-a")),
		pv("pv-a", testNS, "a", nfsDriver, poolAttrs("a")),
		pvc("b", withLabels("tier", "silver"), withVolume("pv-b")),
		pv("pv-b", testNS, "b", nfsDriver, poolAttrs("b")),
		pvc("c-rwo", rwo()),
		pvc("d-trash", withLabels("trash", "true")),
		pvc("e-excluded", withLabels(v1.LabelExclude, "true")),
		pvc("f-scratch", withLabels("scratch", "true")),
		pvc("g-noauto", withLabels(v1.LabelAutoExpose, "false")),
		pvc("h-dying", terminating()),
		pvc("i-gold-local", withLabels("tier", "gold")),
		other,
	}
	rd := newReader(t, objs...)
	cfg := mustConfig(t, "")

	tests := []struct {
		name        string
		sel         *metav1.LabelSelector
		wantMounts  []string
		wantMode    v1.ExecutionMode
		wantFailure string
	}{
		{name: "all eligible", wantMounts: []string{"a", "b", "i-gold-local"}, wantMode: v1.ExecutionModeIsolatedPod},
		{
			name:       "selector narrows",
			sel:        &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "silver"}},
			wantMounts: []string{"b"}, wantMode: v1.ExecutionModeShared,
		},
		{
			name: "selector cannot select excluded claims",
			sel: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
				{Key: "trash", Operator: metav1.LabelSelectorOpExists},
			}},
			wantMounts: nil,
		},
		{
			name: "invalid selector fails",
			sel: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
				{Key: "tier", Operator: "Bogus"},
			}},
			wantFailure: "InvalidVolumeSelector",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Compile(context.Background(), cfg, rd, fileServer("auto", v1.FileServerSpec{VolumeSelector: tc.sel}))
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if got := mountNames(r); !sameList(got, tc.wantMounts) {
				t.Errorf("mounts = %v, want %v", got, tc.wantMounts)
			}
			if len(r.Skipped) != 0 {
				t.Errorf("discovery must not report skipped claims: %v", r.Skipped)
			}
			if tc.wantMode != "" && r.Mode != tc.wantMode {
				t.Errorf("mode = %q, want %q", r.Mode, tc.wantMode)
			}
			if got := failureReason(r); got != tc.wantFailure {
				t.Errorf("failure = %q, want %q", got, tc.wantFailure)
			}
		})
	}
}

func TestCompileReaderErrors(t *testing.T) {
	boom := errors.New("boom")
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	rd := fake.NewClientBuilder().WithScheme(s).WithObjects(pvc("data", withVolume("pv-data"))).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.PersistentVolume); ok {
					return boom
				}
				return c.Get(ctx, key, obj, opts...)
			},
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return boom },
		}).Build()
	cfg := mustConfig(t, "")
	if _, err := Compile(context.Background(), cfg, rd, fileServer("x", v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data"}}})); !errors.Is(err, boom) {
		t.Errorf("explicit: err = %v, want boom", err)
	}
	if _, err := Compile(context.Background(), cfg, rd, fileServer("x", v1.FileServerSpec{})); !errors.Is(err, boom) {
		t.Errorf("discovery: err = %v, want boom", err)
	}
}

func TestCompileSettings(t *testing.T) {
	rd := newReader(t,
		pvc("data", withVolume("pv-data")), pv("pv-data", testNS, "data", nfsDriver, poolAttrs("d")),
		pvc("logs", withVolume("pv-logs")), pv("pv-logs", testNS, "logs", nfsDriver, poolAttrs("l")),
	)
	one := []v1.FileServerMount{{ClaimName: "data"}}
	two := []v1.FileServerMount{{ClaimName: "data"}, {ClaimName: "logs"}}
	tr, fa := true, false

	tests := []struct {
		name        string
		extra       string
		raw         string
		spec        v1.FileServerSpec
		wantFailure string
		check       func(t *testing.T, r *Route)
	}{
		{
			name: "Basic defaults to managed credentials",
			spec: v1.FileServerSpec{Mounts: one},
			check: func(t *testing.T, r *Route) {
				if r.AuthMode != v1.AuthModeBasic || r.CredentialsSecret != config.SecretName("fs") || !r.ManagedCredentials {
					t.Errorf("auth = %s %q managed=%v", r.AuthMode, r.CredentialsSecret, r.ManagedCredentials)
				}
				if r.Host == "" || r.PathPrefix != "" || !strings.HasPrefix(r.URL, "https://") {
					t.Errorf("publish: host=%q prefix=%q url=%q", r.Host, r.PathPrefix, r.URL)
				}
				if r.Host != strings.ToLower(r.Host) {
					t.Errorf("host %q must be lowercase", r.Host)
				}
				if r.IdleTimeout != 30*time.Minute || r.Generation != 3 || r.UID != "fs-fs" {
					t.Errorf("idle=%v gen=%d uid=%s", r.IdleTimeout, r.Generation, r.UID)
				}
			},
		},
		{
			name: "credentials secret ref",
			spec: v1.FileServerSpec{Mounts: one, CredentialsSecretRef: &corev1.LocalObjectReference{Name: "mine"}},
			check: func(t *testing.T, r *Route) {
				if r.CredentialsSecret != "mine" || r.ManagedCredentials {
					t.Errorf("secret = %q managed=%v", r.CredentialsSecret, r.ManagedCredentials)
				}
			},
		},
		{
			name:        "External without verifyURL fails closed",
			spec:        v1.FileServerSpec{Mounts: one, AuthMode: v1.AuthModeExternal},
			wantFailure: "ExternalAuthUnconfigured",
			check: func(t *testing.T, r *Route) {
				if r.CredentialsSecret != "" {
					t.Errorf("External must not use a credentials secret, got %q", r.CredentialsSecret)
				}
			},
		},
		{
			name:  "External with verifyURL serves",
			extra: "externalAuth:\n  verifyURL: http://auth.example.com\n",
			spec:  v1.FileServerSpec{Mounts: one, AuthMode: v1.AuthModeExternal},
		},
		{
			name:        "custom hostname not allowed",
			spec:        v1.FileServerSpec{Mounts: one, Hostname: "custom.example.org"},
			wantFailure: "CustomHostnameNotAllowed",
		},
		{
			name: "custom hostname allowed is lowercased",
			raw: strings.Replace(baseConfig, "  domain: files.example.com\n",
				"  domain: files.example.com\n  allowCustomHostname: true\n", 1),
			spec: v1.FileServerSpec{Mounts: one, Hostname: "Custom.Example.ORG"},
			check: func(t *testing.T, r *Route) {
				if r.Host != "custom.example.org" {
					t.Errorf("host = %q", r.Host)
				}
			},
		},
		{
			name:        "no gateway domain",
			raw:         strings.Replace(baseConfig, "  domain: files.example.com\n", "", 1),
			spec:        v1.FileServerSpec{Mounts: one},
			wantFailure: "GatewayUnconfigured",
			check: func(t *testing.T, r *Route) {
				if r.Host != "" || r.URL != "" {
					t.Errorf("unpublished route has host=%q url=%q", r.Host, r.URL)
				}
			},
		},
		{
			name: "path mode",
			raw: strings.Replace(baseConfig, "  domain: files.example.com\n",
				"  domain: files.example.com\n  routingMode: Path\n  pathPrefix: /files\n", 1),
			spec: v1.FileServerSpec{Mounts: one},
			check: func(t *testing.T, r *Route) {
				if r.Host != "files.example.com" || r.PathPrefix != "/files/"+testNS+"/fs" {
					t.Errorf("host=%q prefix=%q", r.Host, r.PathPrefix)
				}
			},
		},
		{
			name:        "hidden pattern with slash is invalid",
			spec:        v1.FileServerSpec{Mounts: one, Capabilities: &v1.FileServerCapabilities{Hidden: []string{"a/b"}}},
			wantFailure: "InvalidCapabilities",
		},
		{
			name:        "malformed hidden glob is invalid",
			spec:        v1.FileServerSpec{Mounts: one, Capabilities: &v1.FileServerCapabilities{Hidden: []string{"[x"}}},
			wantFailure: "InvalidCapabilities",
		},
		{
			name:        "symlink requires platform permission",
			spec:        v1.FileServerSpec{Mounts: one, Capabilities: &v1.FileServerCapabilities{AllowSymlink: &tr}},
			wantFailure: "InvalidCapabilities",
		},
		{
			name:  "capabilities merge platform and spec",
			extra: "  capabilities:\n    allowSymlink: true\n    allowDelete: false\n    hidden: [\".git\"]\n",
			spec: v1.FileServerSpec{Mounts: one, Capabilities: &v1.FileServerCapabilities{
				AllowSymlink: &tr, AllowUpload: &fa, Hidden: []string{".git", "*.env"},
			}},
			check: func(t *testing.T, r *Route) {
				c := r.Caps
				if !c.AllowSymlink || c.AllowUpload || c.AllowDelete || !c.AllowSearch || !c.EnableCORS {
					t.Errorf("caps = %+v", c)
				}
				if !slices.Equal(c.Hidden, []string{".git", "*.env"}) {
					t.Errorf("hidden = %v", c.Hidden)
				}
			},
		},
		{
			name:        "pod spec rejects root",
			spec:        v1.FileServerSpec{Mounts: one, Pod: &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{RunAsUser: new(int64)}}},
			wantFailure: "InvalidPodSpec",
		},
		{
			name:        "pod spec rejects runAsGroup 0",
			spec:        v1.FileServerSpec{Mounts: one, Pod: &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{RunAsGroup: new(int64)}}},
			wantFailure: "InvalidPodSpec",
		},
		{
			name:        "pod spec rejects fsGroup 0",
			spec:        v1.FileServerSpec{Mounts: one, Pod: &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{FSGroup: new(int64)}}},
			wantFailure: "InvalidPodSpec",
		},
		{
			name:        "pod spec rejects runAsNonRoot=false",
			spec:        v1.FileServerSpec{Mounts: one, Pod: &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{RunAsNonRoot: &fa}}},
			wantFailure: "InvalidPodSpec",
		},
		{
			name:        "pod spec rejects system priority class",
			spec:        v1.FileServerSpec{Mounts: one, Pod: &v1.FileServerPodSpec{PriorityClassName: "system-node-critical"}},
			wantFailure: "InvalidPodSpec",
		},
		{
			name:  "mountAtRoot from platform applies to one mount only",
			extra: "  mountAtRoot: true\n",
			spec:  v1.FileServerSpec{Mounts: two},
			check: func(t *testing.T, r *Route) {
				if r.MountAtRoot {
					t.Error("mountAtRoot must not apply with two mounts")
				}
			},
		},
		{
			name: "spec mountAtRoot with one mount",
			spec: v1.FileServerSpec{Mounts: one, MountAtRoot: &tr},
			check: func(t *testing.T, r *Route) {
				if !r.MountAtRoot {
					t.Error("mountAtRoot expected")
				}
			},
		},
		{
			name: "spec mountAtRoot with two mounts is ignored",
			spec: v1.FileServerSpec{Mounts: two, MountAtRoot: &tr},
			check: func(t *testing.T, r *Route) {
				if r.MountAtRoot {
					t.Error("mountAtRoot must not apply with two mounts")
				}
			},
		},
		{
			name: "suspend, alwaysOn and idleTimeout",
			spec: v1.FileServerSpec{Mounts: one, Suspend: true, AlwaysOn: true, IdleTimeout: &metav1.Duration{Duration: time.Minute}},
			check: func(t *testing.T, r *Route) {
				if !r.Suspended || !r.AlwaysOn || r.IdleTimeout != time.Minute || r.Serving() {
					t.Errorf("suspended=%v alwaysOn=%v idle=%v serving=%v", r.Suspended, r.AlwaysOn, r.IdleTimeout, r.Serving())
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var cfg *config.Config
			switch {
			case tc.raw != "":
				cfg = mustConfigRaw(t, tc.raw)
			case strings.HasPrefix(tc.extra, "  "):
				cfg = mustConfigRaw(t, strings.Replace(baseConfig, "  image: example.com/fileserver:test\n",
					"  image: example.com/fileserver:test\n"+tc.extra, 1))
			default:
				cfg = mustConfig(t, tc.extra)
			}
			r, err := Compile(context.Background(), cfg, rd, fileServer("fs", tc.spec))
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if got := failureReason(r); got != tc.wantFailure {
				t.Errorf("failure = %q (%v), want %q", got, r.Failure, tc.wantFailure)
			}
			if tc.check != nil {
				tc.check(t, r)
			}
		})
	}
}

func TestCompileHeartbeat(t *testing.T) {
	rd := newReader(t)
	cfg := mustConfig(t, "")
	fs := fileServer("hb", v1.FileServerSpec{})
	fs.Annotations = map[string]string{v1.AnnotationLastActive: "2026-03-04T05:06:07Z"}
	r, err := Compile(context.Background(), cfg, rd, fs)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC); !r.Heartbeat.Equal(want) {
		t.Errorf("heartbeat = %v, want %v", r.Heartbeat, want)
	}
	fs.Annotations[v1.AnnotationLastActive] = "garbage"
	r, _ = Compile(context.Background(), cfg, rd, fs)
	if !r.Heartbeat.IsZero() {
		t.Errorf("invalid heartbeat parsed as %v", r.Heartbeat)
	}
	if !ParseTime("").IsZero() || ParseTime("2026-01-01T00:00:00Z").IsZero() {
		t.Error("ParseTime")
	}
}

func TestCompileBackendImage(t *testing.T) {
	t.Setenv(config.ImageEnv, "")
	rd := newReader(t, pvc("local"))
	cfg := mustConfigRaw(t, strings.Replace(baseConfig, "  image: example.com/fileserver:test\n", "", 1))
	r, err := Compile(context.Background(), cfg, rd, fileServer("fs", v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "local"}}}))
	if err != nil {
		t.Fatal(err)
	}
	if failureReason(r) != "BackendImageUnconfigured" {
		t.Errorf("failure = %v", r.Failure)
	}
	t.Setenv(config.ImageEnv, "operator:1")
	r, _ = Compile(context.Background(), cfg, rd, fileServer("fs", v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "local"}}}))
	if r.Failure != nil {
		t.Errorf("failure = %v with OPERATOR_IMAGE set", r.Failure)
	}
}

func TestCompileDigestStability(t *testing.T) {
	rd := newReader(t, pvc("data", withVolume("pv-data")), pv("pv-data", testNS, "data", nfsDriver, poolAttrs("d")))
	cfg := mustConfig(t, "")
	spec := v1.FileServerSpec{ExecutionMode: v1.ExecutionModeIsolatedPod, Mounts: []v1.FileServerMount{{ClaimName: "data"}}}
	a, _ := Compile(context.Background(), cfg, rd, fileServer("fs", spec))
	b, _ := Compile(context.Background(), cfg, rd, fileServer("fs", spec))
	if a.Digest != b.Digest || a.BackendHash != b.BackendHash {
		t.Fatal("compiling the same input twice must give the same digest")
	}
	spec.Mounts[0].ReadOnly = true
	c, _ := Compile(context.Background(), cfg, rd, fileServer("fs", spec))
	if c.Digest == a.Digest || c.BackendHash == a.BackendHash {
		t.Error("read-only change must change digest and backend hash")
	}
	// Backend hash ignores pool locations; only the backend spec counts.
	be := a.Backend(cfg)
	for _, m := range be.Mounts {
		if m.Pool != "" || m.PoolRoot != "" || m.PVRel != "" || m.Dir != "" {
			t.Errorf("backend spec leaks pool location: %+v", m)
		}
	}
	if a.Mounts[0].Dir == "" {
		t.Error("Backend must not mutate the route's mounts")
	}
	sus := fileServer("fs", v1.FileServerSpec{Mounts: []v1.FileServerMount{{ClaimName: "data"}}, Suspend: true})
	d, _ := Compile(context.Background(), cfg, rd, sus)
	if d.Digest == a.Digest {
		t.Error("suspend must change the digest")
	}
}

func TestCompileVirtual(t *testing.T) {
	cfg := mustConfig(t, "")
	bound := pv("pv-v", testNS, "vol", nfsDriver, poolAttrs("vols/v"))

	r := CompileVirtual(cfg, pvc("vol", withVolume("pv-v")), bound)
	if r == nil {
		t.Fatal("eligible claim produced no route")
	}
	if !r.Virtual || r.Name != "pvc-vol" || r.Namespace != testNS || r.UID != "uid-vol" {
		t.Errorf("route = %+v", r.Key)
	}
	if r.Mode != v1.ExecutionModeShared || r.Mounts[0].Dir != poolMount+"/vols/v" || r.Mounts[0].Name != "vol" {
		t.Errorf("mode=%s mounts=%+v", r.Mode, r.Mounts)
	}
	if r.AuthMode != v1.AuthModeBasic || r.CredentialsSecret != config.SecretName("pvc-vol") || !r.ManagedCredentials {
		t.Errorf("auth = %s %q", r.AuthMode, r.CredentialsSecret)
	}
	if r.Host == "" || r.Failure != nil || r.Digest == "" {
		t.Errorf("host=%q failure=%v", r.Host, r.Failure)
	}
	if r.Mounts[0].PoolRoot != poolMount || r.Mounts[0].PVRel != "vols/v" {
		t.Errorf("pool fields = %+v", r.Mounts[0])
	}

	if r := CompileVirtual(cfg, pvc("vol"), nil); r == nil || r.Mode != v1.ExecutionModeIsolatedPod || r.BackendHash == "" {
		t.Errorf("unbound claim should be IsolatedPod with BackendHash: %+v", r)
	}

	// Unpublished gateway fails virtual routes cleanly.
	unpub := mustConfigRaw(t, strings.Replace(baseConfig, "  domain: files.example.com\n", "", 1))
	if r := CompileVirtual(unpub, pvc("vol"), nil); failureReason(r) != "GatewayUnconfigured" {
		t.Errorf("unpublished virtual: failure=%v", r.Failure)
	}
	// Empty DefaultAuthMode defaults to Basic.
	emptyAuth := mustConfig(t, "")
	emptyAuth.FileServer.DefaultAuthMode = ""
	if r := CompileVirtual(emptyAuth, pvc("vol"), nil); r.AuthMode != v1.AuthModeBasic || r.CredentialsSecret == "" {
		t.Errorf("empty DefaultAuthMode: auth=%s secret=%q", r.AuthMode, r.CredentialsSecret)
	}

	for name, p := range map[string]*corev1.PersistentVolumeClaim{
		"rwo":          pvc("x", rwo()),
		"terminating":  pvc("x", terminating()),
		"denied":       pvc("x", withLabels("trash", "true")),
		"exclude":      pvc("x", withLabels(v1.LabelExclude, "true")),
		"autoExcluded": pvc("x", withLabels("scratch", "true")),
		"autoExpose":   pvc("x", withLabels(v1.LabelAutoExpose, "false")),
	} {
		if CompileVirtual(cfg, p, nil) != nil {
			t.Errorf("%s: ineligible claim produced a route", name)
		}
		if AutoServable(cfg, p) {
			t.Errorf("%s: AutoServable = true", name)
		}
	}

	ext := mustConfig(t, "")
	ext.FileServer.DefaultAuthMode = string(v1.AuthModeExternal)
	r = CompileVirtual(ext, pvc("vol"), nil)
	if failureReason(r) != "ExternalAuthUnconfigured" || r.CredentialsSecret != "" {
		t.Errorf("External virtual: failure=%v secret=%q", r.Failure, r.CredentialsSecret)
	}

	bad := pvc("vol", withAnnotations(v1.AnnotationSubPath, "/abs"))
	if r := CompileVirtual(cfg, bad, nil); failureReason(r) != "InvalidMount" {
		t.Errorf("bad annotation subPath: failure=%v", r.Failure)
	}
	ro := pvc("vol", withAnnotations(v1.AnnotationReadOnly, "true"))
	if r := CompileVirtual(cfg, ro, nil); !r.ReadOnly() {
		t.Error("read-only annotation ignored")
	}
}

func TestCompileVirtualSharedPoolEdgeCases(t *testing.T) {
	cfg := mustConfig(t, "")
	tests := []struct {
		name    string
		pv      *corev1.PersistentVolume
		wantDir string
	}{
		{"matching", pv("p", testNS, "vol", nfsDriver, poolAttrs("a/b")), poolMount + "/a/b"},
		{"other driver", pv("p", testNS, "vol", "other", poolAttrs("a")), ""},
		{"missing path attribute", pv("p", testNS, "vol", nfsDriver, map[string]string{"server": "nfs1", "share": "/export"}), ""},
		{"escaping path attribute", pv("p", testNS, "vol", nfsDriver, poolAttrs("../../etc")), ""},
		{"absolute path attribute", pv("p", testNS, "vol", nfsDriver, poolAttrs("/etc")), ""},
		{"no csi", &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "p"}}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := CompileVirtual(cfg, pvc("vol"), tc.pv)
			if got := r.Mounts[0].Dir; got != tc.wantDir {
				t.Errorf("dir = %q, want %q", got, tc.wantDir)
			}
		})
	}

	// Without pathAttribute the PV name is the directory.
	noAttr := mustConfigRaw(t, strings.Replace(baseConfig, "    pathAttribute: subdir\n", "", 1))
	r := CompileVirtual(noAttr, pvc("vol"), pv("pvc-1234", testNS, "vol", nfsDriver, poolAttrs("")))
	if r.Mounts[0].Dir != poolMount+"/pvc-1234" {
		t.Errorf("dir = %q", r.Mounts[0].Dir)
	}

	// CephFS-style stripPathPrefix matches /volumes/csi/<subvol> and rejects paths outside prefix.
	cephCfg := mustConfigRaw(t, `
gateway:
  domain: files.example.com
dataPlane:
  sharedPools:
  - name: cephfs
    csiDriver: cephfs.csi.ceph.com
    volumeAttributes:
      fsName: cephfs
    pathAttribute: subvolumePath
    stripPathPrefix: /volumes/csi
    mountPath: /pools/cephfs
`)
	cephPV := pv("p-ceph", testNS, "vol", "cephfs.csi.ceph.com", map[string]string{
		"fsName": "cephfs", "subvolumePath": "/volumes/csi/csi-vol-1/uuid",
	})
	if r := CompileVirtual(cephCfg, pvc("vol"), cephPV); r.Mounts[0].Dir != "/pools/cephfs/csi-vol-1/uuid" || r.Mode != v1.ExecutionModeShared {
		t.Errorf("cephfs stripPathPrefix: mode=%s dir=%q", r.Mode, r.Mounts[0].Dir)
	}
	outsidePV := pv("p-out", testNS, "vol", "cephfs.csi.ceph.com", map[string]string{
		"fsName": "cephfs", "subvolumePath": "/etc/passwd",
	})
	if r := CompileVirtual(cephCfg, pvc("vol"), outsidePV); r.Mounts[0].Dir != "" {
		t.Errorf("cephfs outside prefix matched: dir=%q", r.Mounts[0].Dir)
	}

	// RWO claims are skipped by virtual compilation unless opted in via allow-rwo=true.
	if r := CompileVirtual(cfg, pvc("rwo-no", rwo()), nil); r != nil {
		t.Errorf("unannotated RWO should not compile virtually, got %+v", r)
	}
	rwoYes := CompileVirtual(cfg, pvc("rwo-yes", rwo(), withAnnotations(v1.AnnotationAllowRWO, "true")), nil)
	if rwoYes == nil || !rwoYes.HasRWO() {
		t.Fatalf("opted-in RWO should compile virtually with HasRWO=true, got %+v", rwoYes)
	}
}

func TestCleanSubPath(t *testing.T) {
	tests := []struct {
		in, want string
		wantErr  bool
	}{
		{"", "", false},
		{"   ", "", false},
		{"a", "a", false},
		{"a/b", "a/b", false},
		{"a//b/", "a/b", false},
		{"a/b/", "a/b", false},
		{"..a/b..", "..a/b..", false},
		{"/a", "", true},
		{" a", "", true},
		{"a ", "", true},
		{"a\\b", "", true},
		{"a/../b", "", true},
		{"./a", "", true},
		{"a/.", "", true},
		{"..", "", true},
		{".", "", true},
		{"a\x00b", "", true},
		{"a\nb", "", true},
		{"a\x7fb", "", true},
		{"//", "", true},
	}
	for _, tc := range tests {
		got, err := CleanSubPath(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("CleanSubPath(%q) = %q, %v; want %q, err=%v", tc.in, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestValidMountName(t *testing.T) {
	for _, n := range []string{"a", "data", "a-b", "a.b", "pvc-123", strings.Repeat("a", 253)} {
		if !ValidMountName(n) {
			t.Errorf("ValidMountName(%q) = false", n)
		}
	}
	for _, n := range []string{"", "A", "a_b", "a/b", "..", ".", "-a", "a-", "a b", strings.Repeat("a", 254), "%2e"} {
		if ValidMountName(n) {
			t.Errorf("ValidMountName(%q) = true", n)
		}
	}
}

func TestRouteHelpers(t *testing.T) {
	r := &Route{Key: Key{"ns", "n"}}
	if r.String() != "ns/n" || VirtualName("c") != "pvc-c" {
		t.Error("key helpers")
	}
	if !r.ReadOnly() {
		t.Error("route without mounts is read-only")
	}
	r.Mounts = []Mount{{ReadOnly: true}, {ReadOnly: false}}
	if r.ReadOnly() {
		t.Error("route with a writable mount is not read-only")
	}
	if !r.Serving() {
		t.Error("Serving")
	}
	r.fail("A", "a")
	r.fail("B", "b")
	if r.Failure.Reason != "A" {
		t.Error("first failure must win")
	}
}

func TestResolvePodMerge(t *testing.T) {
	cfg := mustConfig(t, "")
	uid, gid := int64(2000), int64(3000)
	cfg.FileServer.Pod = v1.FileServerPodSpec{
		NodeSelector: map[string]string{"a": "b"},
		Tolerations:  []corev1.Toleration{{Key: "platform"}},
		SecurityContext: &v1.FileServerSecurityContext{
			RunAsUser: &uid,
		},
	}
	out, err := resolvePod(cfg, &v1.FileServerPodSpec{
		Tolerations:     []corev1.Toleration{{Key: "spec"}},
		SecurityContext: &v1.FileServerSecurityContext{RunAsGroup: &gid},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Tolerations) != 2 || *out.SecurityContext.RunAsUser != 2000 || *out.SecurityContext.RunAsGroup != 3000 || out.NodeSelector["a"] != "b" {
		t.Errorf("merged = %+v", out)
	}
	// The platform defaults must not be mutated by merging.
	if cfg.FileServer.Pod.SecurityContext.RunAsGroup != nil || len(cfg.FileServer.Pod.Tolerations) != 1 {
		t.Error("resolvePod mutated the platform config")
	}

	// A platform that allows root lets the spec opt out of runAsNonRoot.
	fa := false
	cfg.FileServer.Pod.SecurityContext.RunAsNonRoot = &fa
	if _, err := resolvePod(cfg, &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{RunAsUser: new(int64)}}); err != nil {
		t.Errorf("platform allowing root: %v", err)
	}

	// Per-key resource merging keeps platform limits when only one request changes.
	cfg.FileServer.Pod.Resources = &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
	}
	resOut, err := resolvePod(cfg, &v1.FileServerPodSpec{
		Resources: &corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resOut.Resources.Requests.Cpu().String(); got != "250m" {
		t.Errorf("merged cpu request = %s", got)
	}
	if got := resOut.Resources.Requests.Memory().String(); got != "128Mi" {
		t.Errorf("merged mem request = %s", got)
	}
	if got := resOut.Resources.Limits.Memory().String(); got != "1Gi" {
		t.Errorf("merged mem limit = %s", got)
	}
	if got := cfg.FileServer.Pod.Resources.Requests.Cpu().String(); got != "100m" {
		t.Errorf("resolvePod mutated platform cpu request to %s", got)
	}
}

func TestBoundPVValidation(t *testing.T) {
	pvcBound := pvc("data", withVolume("pv-data"))
	pvcBound.Status.Phase = corev1.ClaimBound
	pvUIDMatch := pv("pv-data", testNS, "data", nfsDriver, poolAttrs("vols/data"))
	pvUIDMatch.Spec.ClaimRef.UID = pvcBound.UID

	pvUIDMismatch := pv("pv-stale", testNS, "data", nfsDriver, poolAttrs("vols/stale"))
	pvUIDMismatch.Spec.ClaimRef.UID = "old-pvc-uid"

	pvReleased := pv("pv-released", testNS, "data", nfsDriver, poolAttrs("vols/rel"))
	pvReleased.Spec.ClaimRef.UID = pvcBound.UID
	pvReleased.Status.Phase = corev1.VolumeReleased

	pvEmptyUID := pv("pv-nouid", testNS, "data", nfsDriver, poolAttrs("vols/nouid"))
	pvEmptyUID.Spec.ClaimRef.UID = ""

	pvcPending := pvc("pending", withVolume("pv-pending"))
	pvcPending.Status.Phase = corev1.ClaimPending
	pvPending := pv("pv-pending", testNS, "pending", nfsDriver, poolAttrs("vols/pending"))
	pvPending.Spec.ClaimRef.UID = pvcPending.UID

	pvcEmptyPhase := pvc("empty-phase", withVolume("pv-empty-phase"))
	pvcEmptyPhase.Status.Phase = ""
	pvEmptyPhase := pv("pv-empty-phase", testNS, "empty-phase", nfsDriver, poolAttrs("vols/ep"))
	pvEmptyPhase.Spec.ClaimRef.UID = pvcEmptyPhase.UID

	rd := newReader(t, pvcBound, pvcPending, pvcEmptyPhase, pvUIDMatch, pvUIDMismatch, pvReleased, pvEmptyUID, pvPending, pvEmptyPhase)
	if got, err := BoundPV(context.Background(), rd, pvcBound); err != nil || got == nil {
		t.Fatalf("expected matching bound PV, got (%v, %v)", got, err)
	}
	if got, err := BoundPV(context.Background(), rd, pvcPending); err != nil || got != nil {
		t.Fatalf("expected nil PV for pending PVC, got (%v, %v)", got, err)
	}
	if got, err := BoundPV(context.Background(), rd, pvcEmptyPhase); err != nil || got != nil {
		t.Fatalf("expected nil PV for empty-phase PVC, got (%v, %v)", got, err)
	}
	pvcWrongUID := pvc("data", withVolume("pv-stale"))
	if got, err := BoundPV(context.Background(), rd, pvcWrongUID); err != nil || got != nil {
		t.Fatalf("expected nil PV on claimRef.UID mismatch, got (%v, %v)", got, err)
	}
	pvcRel := pvc("data", withVolume("pv-released"))
	if got, err := BoundPV(context.Background(), rd, pvcRel); err != nil || got != nil {
		t.Fatalf("expected nil PV for Released PV, got (%v, %v)", got, err)
	}
	pvcNoUID := pvc("data", withVolume("pv-nouid"))
	if got, err := BoundPV(context.Background(), rd, pvcNoUID); err != nil || got != nil {
		t.Fatalf("expected nil PV for empty claimRef.UID, got (%v, %v)", got, err)
	}
}

func FuzzCleanSubPath(f *testing.F) {
	for _, s := range []string{"", "a", "a/b", "../a", "a/../../b", "/abs", "a//b", "a\\b", " a", "a/./b", "....", "a/..b", "\x00", "é/ü"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, err := CleanSubPath(raw)
		if err != nil {
			if got != "" {
				t.Fatalf("error with non-empty result %q", got)
			}
			return
		}
		if got == "" {
			return
		}
		if strings.HasPrefix(got, "/") {
			t.Fatalf("CleanSubPath(%q) = %q is absolute", raw, got)
		}
		if strings.HasSuffix(got, "/") || strings.Contains(got, "//") || strings.Contains(got, "\\") {
			t.Fatalf("CleanSubPath(%q) = %q is not clean", raw, got)
		}
		for seg := range strings.SplitSeq(got, "/") {
			if seg == ".." || seg == "." || seg == "" {
				t.Fatalf("CleanSubPath(%q) = %q has segment %q", raw, got, seg)
			}
		}
		again, err := CleanSubPath(got)
		if err != nil || again != got {
			t.Fatalf("CleanSubPath not idempotent: %q -> %q -> %q (%v)", raw, got, again, err)
		}
	})
}
