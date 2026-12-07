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

package controller

import (
	"bufio"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

func TestSecurityExternalAuthHeaderSpoofingAndScopeEnforcement(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "tenant-a"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
	}

	// Even if config specifies files:ro, writable mounts MUST escalate required scope to files:rw.
	cfg, err := config.Parse([]byte("externalAuth:\n  verifyURL: http://kp-apiserver.kubeport-system.svc\n  scope: files:ro\n"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	rwMounts := []resolvedMount{
		{Name: "ro-dir", ClaimName: "pvc1", ReadOnly: true},
		{Name: "rw-dir", ClaimName: "pvc2", ReadOnly: false},
	}
	pol := fileServerExternalAuthPolicy(fs, cfg, "fileserver-files-default", map[string]string{labelManagedBy: managedBy}, rwMounts)

	reqHdrs, _, _ := unstructured.NestedStringSlice(pol.Object, "spec", "traffic", "extAuth", "http", "allowedRequestHeaders")
	if slices.Contains(reqHdrs, "X-Kubeport-Namespace") || slices.Contains(reqHdrs, "X-Kubeport-Required-Scope") || slices.Contains(reqHdrs, "X-Kubeport-User") {
		t.Fatalf("client-spoofable X-Kubeport-* headers must never be forwarded in allowedRequestHeaders: %v", reqHdrs)
	}
	if !slices.Equal(reqHdrs, []string{"Authorization", "X-Api-Key"}) {
		t.Fatalf("unexpected allowedRequestHeaders: %v", reqHdrs)
	}

	scopeHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Required-Scope")
	if scopeHdr != `"files:rw"` {
		t.Fatalf("writable mounts with files:ro config got scope %s, want %q", scopeHdr, `"files:rw"`)
	}
	nsHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Namespace")
	reqNSHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Require-Namespace")
	if nsHdr != `"tenant-a"` || reqNSHdr != `"true"` {
		t.Fatalf("namespace binding headers not pinned: ns=%s reqNS=%s", nsHdr, reqNSHdr)
	}

	// All read-only mounts may keep files:ro when explicitly configured.
	roOnly := []resolvedMount{{Name: "ro-dir", ClaimName: "pvc1", ReadOnly: true}}
	roPol := fileServerExternalAuthPolicy(fs, cfg, "fileserver-files-default", map[string]string{labelManagedBy: managedBy}, roOnly)
	roScopeHdr, _, _ := unstructured.NestedString(roPol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Required-Scope")
	if roScopeHdr != `"files:ro"` {
		t.Fatalf("read-only mounts got scope %s, want %q", roScopeHdr, `"files:ro"`)
	}
}

func TestSecurityFailClosedExternalAuthAndInvalidAuthMode(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-b"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data:       map[string]string{config.ConfigKey: testConfig},
	}

	t.Run("ExternalAuthUnconfigured deletes HTTPRoute and scales Deployment to 0", func(t *testing.T) {
		fs := &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:        v1.DefaultName,
				Namespace:   ns,
				Annotations: map[string]string{v1.AnnotationLastActive: time.Now().UTC().Format(time.RFC3339)},
			},
			Spec: v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
		}
		name := config.WorkloadName(fs.Name)
		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       appsv1.DeploymentSpec{Replicas: new(int32(1))},
		}
		route := &gwv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
		cl := fake.NewClientBuilder().WithScheme(s).
			WithObjects(cm, pvc, fs, dep, route).
			WithStatusSubresource(&v1.FileServer{}).Build()
		r := &FileServerReconciler{
			Client: cl, Scheme: s, Config: &config.Loader{Reader: cl, Namespace: configNamespace},
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		gotFS := &v1.FileServer{}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), gotFS); err != nil {
			t.Fatal(err)
		}
		if gotFS.Status.Phase != v1.FileServerFailed {
			t.Fatalf("Phase = %s, want Failed", gotFS.Status.Phase)
		}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(dep), dep); err != nil || *dep.Spec.Replicas != 0 {
			t.Fatalf("Deployment replicas = %v (err=%v), want 0", dep.Spec.Replicas, err)
		}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(route), route); !apierrors.IsNotFound(err) {
			t.Fatalf("HTTPRoute still exists (err=%v), want deleted", err)
		}
	})

	t.Run("InvalidAuthMode fails closed and deletes HTTPRoute and AgentgatewayPolicy", func(t *testing.T) {
		fs := &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "bad-auth",
				Namespace:   ns,
				Annotations: map[string]string{v1.AnnotationLastActive: time.Now().UTC().Format(time.RFC3339)},
			},
			Spec: v1.FileServerSpec{AuthMode: v1.FileServerAuthMode("None")},
		}
		name := config.WorkloadName(fs.Name)
		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       appsv1.DeploymentSpec{Replicas: new(int32(1))},
		}
		route := &gwv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
		pol := agentgatewayPolicyRef(ns, name)
		cl := fake.NewClientBuilder().WithScheme(s).
			WithObjects(cm, pvc, fs, dep, route, pol).
			WithStatusSubresource(&v1.FileServer{}).Build()
		r := &FileServerReconciler{
			Client: cl, Scheme: s, Config: &config.Loader{Reader: cl, Namespace: configNamespace},
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		gotFS := &v1.FileServer{}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), gotFS); err != nil {
			t.Fatal(err)
		}
		if gotFS.Status.Phase != v1.FileServerFailed {
			t.Fatalf("Phase = %s, want Failed", gotFS.Status.Phase)
		}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(dep), dep); err != nil || *dep.Spec.Replicas != 0 {
			t.Fatalf("Deployment replicas = %v (err=%v), want 0", dep.Spec.Replicas, err)
		}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(route), route); !apierrors.IsNotFound(err) {
			t.Fatalf("HTTPRoute still exists (err=%v), want deleted", err)
		}
		if err := cl.Get(context.Background(), client.ObjectKeyFromObject(pol), agentgatewayPolicyRef(ns, name)); !apierrors.IsNotFound(err) {
			t.Fatalf("AgentgatewayPolicy still exists (err=%v), want deleted", err)
		}
	})
}

func TestSecurityCrossNamespaceIsolationAndTrashEnforcement(t *testing.T) {
	s := benchScheme()
	pvcVictim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-pvc", Namespace: "victim-ns"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	pvcTrashed := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trashed-pvc",
			Namespace: "attacker-ns",
			Labels:    map[string]string{v1.LabelTrash: "true"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pvcVictim, pvcTrashed).Build()
	r := &FileServerReconciler{Client: cl, Scheme: s}

	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "attacker-ns"},
		Spec: v1.FileServerSpec{
			Volumes: []string{"secret-pvc", "trashed-pvc"},
		},
	}
	mounts, skipped, _, err := r.resolveMounts(context.Background(), fs)
	if err != nil {
		t.Fatalf("resolveMounts() error = %v", err)
	}
	if len(mounts) != 0 {
		t.Fatalf("got mounts %+v, want none (cross-ns and trashed PVCs must never be mounted)", mounts)
	}
	wantSkipped := []v1.SkippedVolume{
		{Name: "secret-pvc", Reason: v1.SkippedReasonNotFound},
		{Name: "trashed-pvc", Reason: v1.SkippedReasonTrashed},
	}
	if !slices.Equal(skipped, wantSkipped) {
		t.Fatalf("skipped = %+v, want %+v", skipped, wantSkipped)
	}
}

func TestSecurityDufsInjectionGuardsAndSecretOwnership(t *testing.T) {
	// 1. SubPath control-char / traversal rejection.
	for _, bad := range []string{"../etc", "/abs", `a\b`, "a\x00b", "a\nb", ".", "a/./b"} {
		if _, err := cleanSubPath(bad); err == nil {
			t.Errorf("cleanSubPath(%q) succeeded, want error", bad)
		}
	}

	// 2. Mount name injection rejection (dufs --auth delimiters / path traversal).
	for _, bad := range []string{"", ".", "..", "a,b", "a:rw", "a@b", "a/b", `a\b`, "a\nb", "Upper", "-lead", "trail-", "a..b"} {
		if isValidMountName(bad) {
			t.Errorf("isValidMountName(%q) = true, want false", bad)
		}
	}
	for _, good := range []string{"data", "a", "my-pvc-1", "data.v1"} {
		if !isValidMountName(good) {
			t.Errorf("isValidMountName(%q) = false, want true", good)
		}
	}

	// 3. BoundedName never starts with '-' or '.'.
	if got := config.BoundedName(strings.Repeat("-", 80), 63); strings.HasPrefix(got, "-") {
		t.Errorf("BoundedName produced leading dash: %q", got)
	}
	if got := config.BoundedName("-."+strings.Repeat("a", 80), 63); strings.HasPrefix(got, "-") || strings.HasPrefix(got, ".") {
		t.Errorf("BoundedName did not trim leading -/.: %q", got)
	}

	// 4. ensureManagedSecret refuses foreign-controlled secret (even when unlabelled / hidden from filtered cache).
	s := benchScheme()
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a", UID: "uid-fs"}}
	foreignSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      v1.SecretName,
			Namespace: "ns-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "uid-other", Controller: new(true),
			}},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{corev1.BasicAuthPasswordKey: []byte("hijacked")},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, foreignSecret).Build()
	r := &FileServerReconciler{Client: cl, Scheme: s}
	if _, err := r.ensureManagedSecret(context.Background(), fs); err == nil {
		t.Fatal("ensureManagedSecret adopted a Secret controlled by another object")
	}

	// Simulate filtered cache (empty) + APIReader seeing an unlabelled foreign/opaque Secret.
	emptyCache := fake.NewClientBuilder().WithScheme(s).WithObjects(fs).Build()
	apiWithForeign := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, foreignSecret).Build()
	rFiltered := &FileServerReconciler{Client: emptyCache, APIReader: apiWithForeign, Scheme: s}
	if _, err := rFiltered.ensureManagedSecret(context.Background(), fs); err == nil {
		t.Fatal("ensureManagedSecret bypassed foreign-controller guard when filtered cache returned NotFound")
	}

	opaqueSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: v1.SecretName, Namespace: "ns-a"},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"token": []byte("unrelated")},
	}
	apiWithOpaque := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, opaqueSecret).Build()
	rOpaque := &FileServerReconciler{Client: emptyCache, APIReader: apiWithOpaque, Scheme: s}
	if _, err := rOpaque.ensureManagedSecret(context.Background(), fs); err == nil {
		t.Fatal("ensureManagedSecret overwrote an unlabelled Opaque Secret")
	}

	if isSafePassword([]byte("bad@/:rw")) || isSafePassword([]byte("bad,pass")) || isSafePassword([]byte("bad\npass")) || isSafePassword(nil) {
		t.Fatal("isSafePassword accepted unsafe password characters")
	}
	if !isSafePassword([]byte("0123456789abcdef")) {
		t.Fatal("isSafePassword rejected valid hex password")
	}
}

func TestSecurityPodHardeningAndNoAllowSymlink(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "tenant-a"}}
	cfg := &config.Config{}
	cfg.FileServer.Image = config.DefaultImage
	creds := &resolvedCredentials{SecretName: v1.SecretName, Username: fileServerUser}
	mounts := []resolvedMount{{Name: "data", ClaimName: "data"}}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, mounts)
	dep := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, mounts, creds, false, caps, podCfg, prefix, fp, 1)

	podSpec := dep.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatalf("AutomountServiceAccountToken = %v, want false", podSpec.AutomountServiceAccountToken)
	}
	if podSpec.EnableServiceLinks == nil || *podSpec.EnableServiceLinks {
		t.Fatalf("EnableServiceLinks = %v, want false", podSpec.EnableServiceLinks)
	}
	psc := podSpec.SecurityContext
	if psc == nil || psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot ||
		psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("PodSecurityContext not hardened: %+v", psc)
	}
	csc := podSpec.Containers[0].SecurityContext
	if csc == nil || csc.AllowPrivilegeEscalation == nil || *csc.AllowPrivilegeEscalation ||
		csc.ReadOnlyRootFilesystem == nil || !*csc.ReadOnlyRootFilesystem ||
		csc.Capabilities == nil || !slices.Equal(csc.Capabilities.Drop, []corev1.Capability{"ALL"}) {
		t.Fatalf("Container SecurityContext not hardened: %+v", csc)
	}
	if slices.Contains(podSpec.Containers[0].Args, "--allow-symlink") {
		t.Fatalf("dufs args must not contain --allow-symlink: %v", podSpec.Containers[0].Args)
	}
}

func TestLastRequestLongLinesAndHealthCheckFilter(t *testing.T) {
	longPath := strings.Repeat("a", 80*1024)
	logs := strings.Join([]string{
		`2026-12-06T10:00:00Z fileserver "GET /data/` + longPath + ` HTTP/1.1" 200`,
		`2026-12-06T10:05:00Z - "GET /__dufs__/health HTTP/1.1" 200`,
		`2026-12-06T10:06:00Z - "GET /files/ns-a/__dufs__/health HTTP/1.1" 200`,
		`2026-12-06T10:03:00Z fileserver "GET /vol/__dufs__/health-report.txt HTTP/1.1" 200`,
	}, "\n")
	sc := bufio.NewScanner(strings.NewReader(logs))
	sc.Buffer(make([]byte, 4096), 256*1024)
	got := lastRequest(sc)
	if sc.Err() != nil {
		t.Fatalf("scanner error: %v", sc.Err())
	}
	want := time.Date(2026, 12, 6, 10, 3, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("lastRequest() = %v, want %v", got, want)
	}
}

func TestCacheTransformsAndFieldIndexes(t *testing.T) {
	opts := CacheOptions(configNamespace)
	if len(opts.ByObject) != 10 {
		t.Fatalf("CacheOptions.ByObject len = %d, want 10", len(opts.ByObject))
	}

	// Pod transform strips Spec, Annotations, ManagedFields, heavy Status, keeps Phase and Labels.
	pods := makeBenchPods("ns1", 1)
	out, err := podCacheTransform(pods[0])
	if err != nil {
		t.Fatal(err)
	}
	pod := out.(*corev1.Pod)
	if len(pod.Spec.Containers) != 0 || pod.Annotations != nil || pod.ManagedFields != nil || len(pod.Status.Conditions) != 0 {
		t.Fatalf("Pod transform left heavy fields: %+v", pod)
	}
	if pod.Status.Phase != corev1.PodRunning || pod.Labels[labelInstance] == "" {
		t.Fatalf("Pod transform dropped required fields: %+v", pod)
	}

	// PVC transform preserves fileserver annotations & user labels, keeps only Status.Phase, strips Resources and kubectl annotations.
	pvcs := makeBenchPVCs("ns1", 1)
	pvc := pvcs[0].(*corev1.PersistentVolumeClaim)
	pvc.Annotations[v1.AnnotationReadOnly] = "true"
	out, err = pvcCacheTransform(pvc)
	if err != nil {
		t.Fatal(err)
	}
	tpvc := out.(*corev1.PersistentVolumeClaim)
	if tpvc.ManagedFields != nil || tpvc.Status.Phase != corev1.ClaimBound || len(tpvc.Status.Capacity) != 0 ||
		tpvc.Spec.StorageClassName != nil || tpvc.Annotations[corev1.LastAppliedConfigAnnotation] != "" ||
		tpvc.Annotations["pv.kubernetes.io/bind-completed"] != "" {
		t.Fatalf("PVC transform left heavy fields: %+v", tpvc)
	}
	if tpvc.Annotations[v1.AnnotationReadOnly] != "true" || tpvc.Labels["team"] != "train" || len(tpvc.Spec.AccessModes) != 1 {
		t.Fatalf("PVC transform dropped required fields: %+v", tpvc)
	}

	// FieldIndex O(1) PVC watch fan-out.
	s := benchScheme()
	fss := makeBenchFileServers("ns1", 10)
	autoFS := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns1"}}
	all := append(fss, autoFS)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.FileServer{}, idxFileServerClaim, fileServerClaimIndexKeys).
		WithObjects(all...).Build()
	reqs := fileServerRequestsForPVC(context.Background(), cl, "ns1", "claim-00003")
	if len(reqs) != 2 {
		t.Fatalf("got %d enqueued FileServers for 1 PVC, want 2 (pvc-claim-00003 + default): %+v", len(reqs), reqs)
	}
	gotNames := []types.NamespacedName{reqs[0].NamespacedName, reqs[1].NamespacedName}
	if !slices.Contains(gotNames, types.NamespacedName{Namespace: "ns1", Name: "pvc-claim-00003"}) ||
		!slices.Contains(gotNames, types.NamespacedName{Namespace: "ns1", Name: v1.DefaultName}) {
		t.Fatalf("unexpected enqueued FileServers: %+v", gotNames)
	}
}

func TestSecurityHTTPRouteDriftHealingAndCacheTransform(t *testing.T) {
	route := &gwv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "fileserver-files-default",
			Namespace:   "tenant-a",
			Generation:  1,
			Labels:      map[string]string{labelManagedBy: managedBy, "policy": "ext-auth"},
			Annotations: map[string]string{"example.com/auth": "external", corev1.LastAppliedConfigAnnotation: `{"big":"json"}`},
		},
		Spec: gwv1.HTTPRouteSpec{
			Hostnames: []gwv1.Hostname{"files-tenant-a.example.com"},
		},
		Status: gwv1.HTTPRouteStatus{
			RouteStatus: gwv1.RouteStatus{
				Parents: []gwv1.RouteParentStatus{{
					ControllerName: "gateway.example.com",
					Conditions: []metav1.Condition{
						{Type: string(gwv1.RouteConditionAccepted), Status: metav1.ConditionTrue, Reason: "Accepted"},
						{Type: "UnrelatedCustomCondition", Status: metav1.ConditionTrue},
					},
				}},
			},
		},
	}

	out, err := httpRouteCacheTransform(route.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	tr := out.(*gwv1.HTTPRoute)
	if tr.Annotations["example.com/auth"] != "external" || tr.Labels["policy"] != "ext-auth" {
		t.Fatalf("httpRouteCacheTransform dropped policy metadata: labels=%v annotations=%v", tr.Labels, tr.Annotations)
	}
	if tr.Annotations[corev1.LastAppliedConfigAnnotation] != "" || len(tr.Spec.Hostnames) != 0 {
		t.Fatalf("httpRouteCacheTransform kept heavy fields: %+v", tr)
	}
	if len(tr.Status.Parents) != 1 || len(tr.Status.Parents[0].Conditions) != 1 ||
		tr.Status.Parents[0].Conditions[0].Type != string(gwv1.RouteConditionAccepted) {
		t.Fatalf("httpRouteCacheTransform did not keep minimal Accepted condition: %+v", tr.Status.Parents)
	}

	pred := httpRouteWatchPredicate()
	// Identical Accepted/ResolvedRefs conditions (e.g. timestamp-only status update) are ignored.
	tsOnly := route.DeepCopy()
	tsOnly.Status.Parents[0].Conditions[0].LastTransitionTime = metav1.Now()
	if pred.Update(event.UpdateEvent{ObjectOld: route, ObjectNew: tsOnly}) {
		t.Fatal("httpRouteWatchPredicate fired on timestamp-only status update")
	}
	// Accepted condition status change triggers FileServer status sync.
	acceptedChanged := route.DeepCopy()
	acceptedChanged.Status.Parents[0].Conditions[0].Status = metav1.ConditionFalse
	if !pred.Update(event.UpdateEvent{ObjectOld: route, ObjectNew: acceptedChanged}) {
		t.Fatal("httpRouteWatchPredicate ignored RouteConditionAccepted change")
	}
	// Label tampering triggers heal.
	labelTampered := route.DeepCopy()
	delete(labelTampered.Labels, "policy")
	if !pred.Update(event.UpdateEvent{ObjectOld: route, ObjectNew: labelTampered}) {
		t.Fatal("httpRouteWatchPredicate ignored label drift")
	}
	// Annotation tampering triggers heal.
	annTampered := route.DeepCopy()
	delete(annTampered.Annotations, "example.com/auth")
	if !pred.Update(event.UpdateEvent{ObjectOld: route, ObjectNew: annTampered}) {
		t.Fatal("httpRouteWatchPredicate ignored annotation drift")
	}
	// Delete triggers recreate.
	if !pred.Delete(event.DeleteEvent{Object: route}) {
		t.Fatal("httpRouteWatchPredicate ignored delete")
	}
}

func TestDNSLabelSanitizesDotsWithoutCollision(t *testing.T) {
	wDot := config.WorkloadName("data.v1")
	wDash := config.WorkloadName("data-v1")
	if strings.Contains(wDot, ".") || len(wDot) > 63 {
		t.Fatalf("WorkloadName(data.v1) invalid DNS label: %q", wDot)
	}
	if wDot == wDash {
		t.Fatalf("dotted and hyphenated workload names collided: %q", wDot)
	}
	vDot := config.PodVolumeName("pvc.v1")
	if strings.Contains(vDot, ".") || len(vDot) > 63 {
		t.Fatalf("PodVolumeName(pvc.v1) invalid DNS label: %q", vDot)
	}
	fsDot := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "fs.v1", Namespace: "team-a"}}
	hDot := config.HostLabel("files-", fsDot.Name, fsDot.Namespace)
	if strings.Contains(hDot, ".") || len(hDot) > 63 {
		t.Fatalf("HostLabel(fs.v1) invalid DNS label: %q", hDot)
	}
}

func TestStaleExternalAuthPolicyDeletedAfterRestart(t *testing.T) {
	s := benchScheme()
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a", UID: "uid-fs"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
	}
	name := config.WorkloadName(fs.Name)
	stalePolicy := agentgatewayPolicyRef(fs.Namespace, name)
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, stalePolicy).Build()
	r := &FileServerReconciler{Client: cl, Scheme: s}

	cfg := &config.Config{
		Gateway: config.Gateway{
			Name: "gw", Namespace: "gw-ns", Domain: "files.example.com",
			Labels: map[string]string{"ext": "gateway-managed"},
		},
	}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, nil)
	if err := r.reconcileWorkloads(
		context.Background(), client.ObjectKeyFromObject(fs), fs, cfg, name,
		config.RouteHost(cfg, fs), prefix, nil, nil, false, caps, podCfg, "", fp, "", nil, false, false, false,
	); err != nil {
		t.Fatalf("reconcileWorkloads: %v", err)
	}
	got := agentgatewayPolicyRef(fs.Namespace, name)
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(got), got); err == nil {
		t.Fatal("expected stale AgentgatewayPolicy to be deleted even when r.applied is cold after restart")
	}
}

func TestDottedFileServerDeletesOwnedLegacyDeploymentOnly(t *testing.T) {
	s := benchScheme()
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "data.v1", Namespace: "ns-a", UID: "uid-dotted"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeBasic},
	}
	legacyName := config.BoundedName("fileserver-files-"+fs.Name, 63)
	newName := config.WorkloadName(fs.Name)
	if legacyName == newName {
		t.Fatalf("expected legacyName %q != newName %q", legacyName, newName)
	}

	// Case 1: owned legacy Deployment must be removed on reconcile.
	ownedLegacy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: legacyName, Namespace: fs.Namespace},
	}
	if err := ctrl.SetControllerReference(fs, ownedLegacy, s); err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, ownedLegacy).Build()
	r := &FileServerReconciler{Client: cl, Scheme: s}
	cfg := &config.Config{}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, nil)
	if err := r.reconcileWorkloads(
		context.Background(), client.ObjectKeyFromObject(fs), fs, cfg, newName,
		config.RouteHost(cfg, fs), prefix, nil, nil, false, caps, podCfg, "", fp, "", nil, false, false, false,
	); err != nil {
		t.Fatalf("reconcileWorkloads (owned legacy): %v", err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(ownedLegacy), &appsv1.Deployment{}); err == nil {
		t.Fatalf("expected owned legacy Deployment %q to be deleted", legacyName)
	}

	// Case 2: unowned Deployment with the legacy name must NOT be deleted.
	unowned := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: legacyName, Namespace: fs.Namespace},
	}
	cl2 := fake.NewClientBuilder().WithScheme(s).WithObjects(fs, unowned).Build()
	r2 := &FileServerReconciler{Client: cl2, Scheme: s}
	if err := r2.reconcileWorkloads(
		context.Background(), client.ObjectKeyFromObject(fs), fs, cfg, newName,
		config.RouteHost(cfg, fs), prefix, nil, nil, false, caps, podCfg, "", fp, "", nil, false, false, false,
	); err != nil {
		t.Fatalf("reconcileWorkloads (unowned legacy): %v", err)
	}
	if err := cl2.Get(context.Background(), client.ObjectKeyFromObject(unowned), &appsv1.Deployment{}); err != nil {
		t.Fatalf("unowned Deployment %q should not have been deleted: %v", legacyName, err)
	}
}
