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
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	rt "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/metrics"
)

type stubInFlight struct {
	active map[types.NamespacedName]bool
}

func (s stubInFlight) IsActive(ns, name string) bool {
	return s.active[types.NamespacedName{Namespace: ns, Name: name}]
}

func TestPodCustomizationPVCSecurityContextAndConflictWarning(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-pod"
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gateway-system, domain: example.com}
fileServer:
  pod:
    priorityClassName: storage-low
    imagePullSecrets: [{name: reg-pull}]
    nodeSelector: {disk: nvme}
`},
	}
	pvc1 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-a", Namespace: ns,
			Annotations: map[string]string{
				v1.AnnotationRunAsUser:  "2001",
				v1.AnnotationRunAsGroup: "2002",
				v1.AnnotationFSGroup:    "2003",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	pvc2 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-b", Namespace: ns,
			Annotations: map[string]string{
				v1.AnnotationRunAsUser: "3001", // conflicts with pvc-a
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: v1.DefaultName, Namespace: ns,
			Annotations: map[string]string{v1.AnnotationLastActive: time.Now().UTC().Format(time.RFC3339)},
		},
		Spec: v1.FileServerSpec{
			Volumes: []string{"pvc-a", "pvc-b"},
			Pod: &v1.FileServerPodSpec{
				TerminationGracePeriodSeconds: new(int64(90)),
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")},
				},
			},
		},
	}
	rec := events.NewFakeRecorder(16)
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc1, pvc2, fs).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:   &config.Loader{Reader: cl, Namespace: configNamespace},
		Recorder: rec,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fs.Name)}, dep); err != nil {
		t.Fatal(err)
	}
	ps := dep.Spec.Template.Spec
	if ps.PriorityClassName != "storage-low" || len(ps.ImagePullSecrets) != 1 || ps.NodeSelector["disk"] != "nvme" {
		t.Fatalf("pod scheduling/pull settings missing: %+v", ps)
	}
	if ps.TerminationGracePeriodSeconds == nil || *ps.TerminationGracePeriodSeconds != 90 {
		t.Fatalf("terminationGracePeriodSeconds = %v, want 90", ps.TerminationGracePeriodSeconds)
	}
	// RunAsUser conflicted across pvc-a (2001) and pvc-b (3001), so it fell back to default 1000 while GID/FSGroup took pvc-a values.
	if *ps.SecurityContext.RunAsUser != 1000 || *ps.SecurityContext.RunAsGroup != 2002 || *ps.SecurityContext.FSGroup != 2003 {
		t.Fatalf("SecurityContext = uid=%d gid=%d fsg=%d", *ps.SecurityContext.RunAsUser, *ps.SecurityContext.RunAsGroup, *ps.SecurityContext.FSGroup)
	}
	c := ps.Containers[0]
	if c.LivenessProbe == nil || c.ReadinessProbe == nil || c.LivenessProbe.HTTPGet.Path != "/__dufs__/health" {
		t.Fatalf("missing probes: live=%+v ready=%+v", c.LivenessProbe, c.ReadinessProbe)
	}
	var sawConflict bool
	close(rec.Events)
	for ev := range rec.Events {
		if strings.Contains(ev, "SecurityContextConflict") {
			sawConflict = true
		}
	}
	if !sawConflict {
		t.Fatal("expected SecurityContextConflict Warning event")
	}
}

func TestNetworkPolicyAndCleanup(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-np"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: example.com}
networkPolicy:
  enabled: true
  allowSameNamespace: true
  egressPolicy: DenyAll
activator:
  enabled: true
  serviceName: fileserver-activator
`},
	}
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns}}
	cl := fake.NewClientBuilder().WithScheme(s).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(cm, pvc, fs).
		WithStatusSubresource(&v1.FileServer{}, &gwv1.HTTPRoute{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:            &config.Loader{Reader: cl, Namespace: configNamespace},
		OperatorNamespace: configNamespace,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	np := &networkingv1.NetworkPolicy{}
	npKey := types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fs.Name)}
	if err := cl.Get(context.Background(), npKey, np); err != nil {
		t.Fatalf("expected NetworkPolicy created: %v", err)
	}
	if len(np.Spec.Ingress) != 1 || len(np.Spec.Ingress[0].From) != 3 {
		t.Fatalf("expected 3 ingress peers (gateway, activator, same-ns), got %+v", np.Spec.Ingress)
	}
	if !slices.Contains(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress) || len(np.Spec.Egress) != 0 {
		t.Fatalf("expected DenyAll egress policy, got types=%v egress=%v", np.Spec.PolicyTypes, np.Spec.Egress)
	}

	// Disable NetworkPolicy -> owned policy is deleted.
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: example.com}
networkPolicy: {enabled: false}
`
	if err := cl.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	r.Config.Invalidate()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), npKey, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NetworkPolicy deleted when disabled, got err=%v", err)
	}
}

func TestCredentialsRotationExternalSecretAndROAccount(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-creds"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data:       map[string]string{config.ConfigKey: testConfig},
	}
	extSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-auth", Namespace: ns},
		Type:       corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey:  []byte("admin"),
			corev1.BasicAuthPasswordKey:  []byte("pass1"),
			v1.SecretReadOnlyUsernameKey: []byte("viewer"),
			v1.SecretReadOnlyPasswordKey: []byte("ropass1"),
		},
	}
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns},
		Spec:       v1.FileServerSpec{CredentialsSecretRef: &corev1.LocalObjectReference{Name: "custom-auth"}},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, extSec, fs).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config: &config.Loader{Reader: cl, Namespace: configNamespace},
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	dep := &appsv1.Deployment{}
	depKey := types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fs.Name)}
	if err := cl.Get(context.Background(), depKey, dep); err != nil {
		t.Fatal(err)
	}
	hash1 := dep.Spec.Template.Annotations[annotationCredentialsHash]
	argsJoined := strings.Join(dep.Spec.Template.Spec.Containers[0].Args, " ")
	if hash1 == "" || !strings.Contains(argsJoined, "admin:$(DUFS_PASSWORD)@/:ro,/vol:rw") ||
		!strings.Contains(argsJoined, "viewer:$(DUFS_RO_PASSWORD)@/:ro") {
		t.Fatalf("unexpected multi-auth deployment: hash=%q args=%q", hash1, argsJoined)
	}

	// Rotate password in Secret -> Pod template hash changes automatically.
	extSec.Data[corev1.BasicAuthPasswordKey] = []byte("pass2")
	if err := cl.Update(context.Background(), extSec); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), depKey, dep); err != nil {
		t.Fatal(err)
	}
	if dep.Spec.Template.Annotations[annotationCredentialsHash] == hash1 {
		t.Fatal("expected credentials-hash annotation to rotate when password changed")
	}

	// Missing credentialsSecretRef fails closed with InvalidCredentialsSecret.
	fsMissing := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-sec", Namespace: ns},
		Spec:       v1.FileServerSpec{CredentialsSecretRef: &corev1.LocalObjectReference{Name: "nope"}},
	}
	if err := cl.Create(context.Background(), fsMissing); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsMissing)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fsMissing), fsMissing); err != nil {
		t.Fatal(err)
	}
	if fsMissing.Status.Phase != v1.FileServerFailed {
		t.Fatalf("expected Failed phase on missing secret, got %s", fsMissing.Status.Phase)
	}
	cond := meta.FindStatusCondition(fsMissing.Status.Conditions, v1.ConditionReady)
	if cond == nil || cond.Reason != "InvalidCredentialsSecret" {
		t.Fatalf("unexpected Ready condition: %+v", cond)
	}
}

func TestCapabilitiesMountAtRootPathModeAndEnvoyPolicy(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-feat"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	pvc2 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol2", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway:
  name: files
  namespace: gw-ns
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
  allowCustomHostname: true
fileServer:
  capabilities:
    allowSymlink: true
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
  verifyPath: /check
activator:
  enabled: true
  serviceName: fileserver-activator
  serviceNamespace: ` + configNamespace + `
  servicePort: 8082
`},
	}
	staleAGW := agentgatewayPolicyRef(ns, config.WorkloadName(v1.DefaultName))
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns},
		Spec: v1.FileServerSpec{
			Volumes:     []string{"vol"},
			AuthMode:    v1.AuthModeExternal,
			AlwaysOn:    true,
			Hostname:    "custom.example.org",
			MountAtRoot: new(true),
			Capabilities: &v1.FileServerCapabilities{
				AllowArchive: new(false),
				AllowDelete:  new(false),
				AllowSymlink: new(true),
				EnableCORS:   new(false),
				Hidden:       []string{".git", "*.secret"},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, pvc2, staleAGW, fs).WithStatusSubresource(&v1.FileServer{}).Build()
	m := metrics.NewCollector(prometheus.NewRegistry())
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:            &config.Loader{Reader: cl, Namespace: configNamespace},
		Metrics:           m,
		OperatorNamespace: configNamespace,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}

	name := config.WorkloadName(fs.Name)
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, dep); err != nil {
		t.Fatal(err)
	}
	if *dep.Spec.Replicas != 1 {
		t.Fatalf("alwaysOn replicas = %d, want 1", *dep.Spec.Replicas)
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if slices.Contains(c.Args, "--allow-all") || slices.Contains(c.Args, "--allow-archive") ||
		slices.Contains(c.Args, "--allow-delete") || slices.Contains(c.Args, "--enable-cors") {
		t.Fatalf("disabled capability flags present in %v", c.Args)
	}
	if !slices.Contains(c.Args, "--allow-upload") || !slices.Contains(c.Args, "--allow-search") ||
		!slices.Contains(c.Args, "--allow-symlink") || !slices.Contains(c.Args, "--hidden=.git,*.secret") ||
		argValue(c.Args, "--path-prefix") != "/files/"+ns {
		t.Fatalf("expected capability/prefix args missing in %v", c.Args)
	}
	if c.ReadinessProbe.HTTPGet.Path != "/files/"+ns+"/__dufs__/health" {
		t.Fatalf("readiness path = %q", c.ReadinessProbe.HTTPGet.Path)
	}
	if argValue(c.Args, "--auth") != "@/:rw" || len(c.VolumeMounts) != 1 || c.VolumeMounts[0].MountPath != "/data" {
		t.Fatalf("mountAtRoot layout invalid: auth=%q mounts=%+v", argValue(c.Args, "--auth"), c.VolumeMounts)
	}

	route := &gwv1.HTTPRoute{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, route); err != nil {
		t.Fatal(err)
	}
	if string(route.Spec.Hostnames[0]) != "custom.example.org" ||
		*route.Spec.Rules[0].Matches[0].Path.Value != "/files/"+ns ||
		string(route.Spec.Rules[0].BackendRefs[0].Name) != "fileserver-activator" ||
		len(route.Spec.Rules[0].Filters) != 0 {
		t.Fatalf("unexpected HTTPRoute: %+v", route.Spec)
	}
	rg := &gwv1.ReferenceGrant{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: configNamespace, Name: referenceGrantName(ns)}, rg); err != nil {
		t.Fatalf("expected ReferenceGrant in activator namespace: %v", err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(staleAGW), agentgatewayPolicyRef(ns, name)); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale AgentgatewayPolicy deleted when switching to EnvoyGateway, err=%v", err)
	}
	secPol := envoySecurityPolicyRef(ns, name)
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(secPol), secPol); err != nil {
		t.Fatalf("expected Envoy SecurityPolicy created: %v", err)
	}
	failOpen, _, _ := unstructured.NestedBool(secPol.Object, "spec", "extAuth", "failOpen")
	if failOpen {
		t.Fatal("Envoy SecurityPolicy failOpen must be false")
	}
	headersToBackend, foundHeaders, _ := unstructured.NestedStringSlice(secPol.Object, "spec", "extAuth", "http", "headersToBackend")
	if !foundHeaders || !slices.Contains(headersToBackend, "X-Kubeport-User") {
		t.Fatalf("expected headersToBackend inside spec.extAuth.http, got found=%v vals=%v", foundHeaders, headersToBackend)
	}
	envoyRG := &gwv1.ReferenceGrant{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "auth-ns", Name: extAuthReferenceGrantName(ns)}, envoyRG); err != nil {
		t.Fatalf("expected cross-ns Envoy ReferenceGrant in auth-ns: %v", err)
	}

	// Verify metric incremented on phase update.
	if got := testutil.ToFloat64(m.Instances.WithLabelValues("Starting")); got != 1 {
		t.Fatalf("Starting instances metric = %v, want 1", got)
	}

	// Suspend overrides AlwaysOn and scales back to 0.
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs); err != nil {
		t.Fatal(err)
	}
	fs.Spec.Suspend = true
	if err := cl.Update(context.Background(), fs); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	// Spec.Suspend + AlwaysOn both true -> InvalidSpec fail closed.
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs); err != nil {
		t.Fatal(err)
	}
	if fs.Status.Phase != v1.FileServerFailed {
		t.Fatalf("suspend+alwaysOn phase = %s, want Failed", fs.Status.Phase)
	}

	// Clear AlwaysOn while Suspend=true -> Idle with Suspended reason.
	fs.Spec.AlwaysOn = false
	if err := cl.Update(context.Background(), fs); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady)
	if fs.Status.Phase != v1.FileServerIdle || cond == nil || cond.Reason != "Suspended" {
		t.Fatalf("suspended status=%s cond=%+v", fs.Status.Phase, cond)
	}

	// mountAtRoot with 2 volumes fails closed.
	fsMulti := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "multi", Namespace: ns},
		Spec:       v1.FileServerSpec{Volumes: []string{"vol", "vol2"}, MountAtRoot: new(true)},
	}
	if err := cl.Create(context.Background(), fsMulti); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsMulti)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fsMulti), fsMulti); err != nil {
		t.Fatal(err)
	}
	if cond := meta.FindStatusCondition(fsMulti.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != "InvalidMountAtRoot" {
		t.Fatalf("multi mountAtRoot cond = %+v, want InvalidMountAtRoot", cond)
	}
}

func TestExternalAuthPolicyDriftHealingAndInFlightAndStatus(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-heal"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: Agentgateway
  verifyURL: http://ext-auth.svc
`},
	}
	// Stale last-active (> 30m ago), kept up by InFlightTracker!
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: v1.DefaultName, Namespace: ns,
			Annotations: map[string]string{v1.AnnotationLastActive: "2020-01-01T00:00:00Z"},
		},
		Spec: v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, fs).
		WithStatusSubresource(&v1.FileServer{}, &gwv1.HTTPRoute{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:   &config.Loader{Reader: cl, Namespace: configNamespace},
		InFlight: stubInFlight{active: map[types.NamespacedName]bool{{Namespace: ns, Name: v1.DefaultName}: true}},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}

	name := config.WorkloadName(fs.Name)
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, dep); err != nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("expected InFlight to keep replicas=1, got %v (err=%v)", dep.Spec.Replicas, err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs); err != nil {
		t.Fatal(err)
	}
	readyCond := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady)
	if readyCond == nil || !strings.Contains(readyCond.Message, "waiting for PVC vol to bind") {
		t.Fatalf("expected PVC binding diagnostic message, got %+v", readyCond)
	}

	// Simulate Gateway setting HTTPRoute parent Accepted=True.
	route := &gwv1.HTTPRoute{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, route); err != nil {
		t.Fatal(err)
	}
	if len(route.Spec.Rules[0].Filters) != 1 ||
		route.Spec.Rules[0].Filters[0].Type != gwv1.HTTPRouteFilterRequestHeaderModifier ||
		route.Spec.Rules[0].Filters[0].RequestHeaderModifier == nil ||
		!slices.Contains(route.Spec.Rules[0].Filters[0].RequestHeaderModifier.Remove, "Authorization") {
		t.Fatalf("expected External HTTPRoute without activator to remove Authorization upstream, got %+v", route.Spec.Rules[0].Filters)
	}
	route.Status.Parents = []gwv1.RouteParentStatus{{
		ParentRef:      gwv1.ParentReference{Name: "files", Namespace: new(gwv1.Namespace("gw-ns"))},
		ControllerName: "agentgateway.dev/agentgateway",
		Conditions: []metav1.Condition{
			{Type: string(gwv1.RouteConditionAccepted), Status: metav1.ConditionTrue, Reason: "Accepted"},
			{Type: string(gwv1.RouteConditionResolvedRefs), Status: metav1.ConditionTrue, Reason: "ResolvedRefs"},
		},
	}}
	if err := cl.Status().Update(context.Background(), route); err != nil {
		t.Fatal(err)
	}

	// Delete AgentgatewayPolicy out-of-band -> Reconcile MUST detect drift via isConverged and heal it!
	pol := agentgatewayPolicyRef(ns, name)
	if err := cl.Delete(context.Background(), pol); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(pol), agentgatewayPolicyRef(ns, name)); err != nil {
		t.Fatalf("expected deleted AgentgatewayPolicy to be self-healed on reconcile: %v", err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs); err != nil {
		t.Fatal(err)
	}
	routeCond := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionRouteAccepted)
	if routeCond == nil || routeCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected RouteAccepted=True condition, got %+v", routeCond)
	}
}

var _ = Describe("FileServer CRD CEL validation", func() {
	BeforeEach(func() {
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: testNS},
		}))).To(Succeed())
	})

	It("rejects invalid combinations at API admission", func() {
		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-suspend-alwayson", Namespace: testNS},
			Spec:       v1.FileServerSpec{Suspend: true, AlwaysOn: true},
		})).To(MatchError(ContainSubstring("suspend and alwaysOn")))

		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-neg-idle", Namespace: testNS},
			Spec:       v1.FileServerSpec{IdleTimeout: &metav1.Duration{Duration: -5 * time.Second}},
		})).To(MatchError(ContainSubstring("idleTimeout")))

		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-zero-idle", Namespace: testNS},
			Spec:       v1.FileServerSpec{IdleTimeout: &metav1.Duration{Duration: 0}},
		})).To(MatchError(ContainSubstring("idleTimeout must be positive")))

		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-ws-subpath", Namespace: testNS},
			Spec: v1.FileServerSpec{
				VolumeMounts: []v1.FileServerVolumeMount{{Name: "a", ClaimName: "keep", SubPath: " ../etc"}},
			},
		})).To(MatchError(ContainSubstring("subPath")))

		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-multi-root", Namespace: testNS},
			Spec:       v1.FileServerSpec{Volumes: []string{"a", "b"}, MountAtRoot: new(true)},
		})).To(MatchError(ContainSubstring("mountAtRoot")))

		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-ext-secret", Namespace: testNS},
			Spec: v1.FileServerSpec{
				AuthMode:             v1.AuthModeExternal,
				CredentialsSecretRef: &corev1.LocalObjectReference{Name: "sec"},
			},
		})).To(MatchError(ContainSubstring("credentialsSecretRef")))
	})

	It("creates and deletes NetworkPolicy via SSA on real API server when enabled", func() {
		cfgKey := client.ObjectKey{Namespace: configNamespace, Name: config.DefaultConfigMapName}
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, cfgKey, cm)).To(Succeed())
		origCfg := cm.Data[config.ConfigKey]
		DeferCleanup(func() {
			latest := &corev1.ConfigMap{}
			if k8sClient.Get(ctx, cfgKey, latest) == nil {
				latest.Data[config.ConfigKey] = origCfg
				Expect(k8sClient.Update(ctx, latest)).To(Succeed())
			}
		})
		cm.Data[config.ConfigKey] = origCfg + "\nnetworkPolicy: {enabled: true, egressPolicy: DenyAll}\n"
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())

		npFS := &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "np-real", Namespace: testNS},
			Spec:       v1.FileServerSpec{Volumes: []string{"keep"}},
		}
		Expect(k8sClient.Create(ctx, npFS)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, npFS))).To(Succeed())
		})

		npName := config.WorkloadName("np-real")
		Eventually(func(g Gomega) {
			np := &networkingv1.NetworkPolicy{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNS, Name: npName}, np)).To(Succeed())
			g.Expect(np.Spec.PolicyTypes).To(ContainElements(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress))
		}, specTimeout, specInterval).Should(Succeed())

		// Disable NetworkPolicy -> deleted on real API server.
		Expect(k8sClient.Get(ctx, cfgKey, cm)).To(Succeed())
		cm.Data[config.ConfigKey] = origCfg
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNS, Name: npName}, &networkingv1.NetworkPolicy{}))
		}, specTimeout, specInterval).Should(BeTrue())
	})
})

func TestWorkloadConfigFingerprintDeterministic(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-fp"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data:       map[string]string{config.ConfigKey: testConfig},
	}
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: v1.DefaultName, Namespace: ns,
			Annotations: map[string]string{v1.AnnotationLastActive: time.Now().UTC().Format(time.RFC3339)},
		},
		Spec: v1.FileServerSpec{
			AlwaysOn: true,
			Pod: &v1.FileServerPodSpec{
				TerminationGracePeriodSeconds: new(int64(90)),
				Tolerations: []corev1.Toleration{{
					Key:               "node-role",
					Operator:          corev1.TolerationOpExists,
					Effect:            corev1.TaintEffectNoSchedule,
					TolerationSeconds: new(int64(30)),
				}},
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1.5Gi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.5")},
				},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, fs).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config: &config.Loader{Reader: cl, Namespace: configNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	dep1 := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fs.Name)}, dep1); err != nil {
		t.Fatal(err)
	}
	// Simulate cache loss on restart; second reconcile with fresh pointer allocations must produce identical hash and 0 Deployment updates.
	r.applied.Delete(req.NamespacedName)
	fsFresh := &v1.FileServer{}
	if err := cl.Get(context.Background(), req.NamespacedName, fsFresh); err != nil {
		t.Fatal(err)
	}
	fsFresh.Spec.Pod = fs.Spec.Pod.DeepCopy()
	podA, _, err := resolvePodSettings(&config.Config{}, fs, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	podB, _, err := resolvePodSettings(&config.Config{}, fsFresh, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	fpA := workloadConfigFingerprint(&config.Config{}, fs, false, resolvedCapabilities{}, podA, "")
	fpB := workloadConfigFingerprint(&config.Config{}, fsFresh, false, resolvedCapabilities{}, podB, "")
	if fpA == "" || fpA != fpB {
		t.Fatalf("expected deterministic workloadConfigFingerprint across deep copies: %q vs %q", fpA, fpB)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	dep2 := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fs.Name)}, dep2); err != nil {
		t.Fatal(err)
	}
	if dep2.Spec.Template.Annotations[annotationWorkloadConfig] != dep1.Spec.Template.Annotations[annotationWorkloadConfig] {
		t.Fatalf("config-hash drifted across reconciles: %q vs %q",
			dep1.Spec.Template.Annotations[annotationWorkloadConfig], dep2.Spec.Template.Annotations[annotationWorkloadConfig])
	}
}

func TestCustomHostnameRestrictionsAndConflict(t *testing.T) {
	s := benchScheme()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data:       map[string]string{config.ConfigKey: `gateway: {name: files, namespace: gw-ns, domain: files.example.com}`},
	}
	pvcA := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: "ns-a"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	pvcB := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: "ns-b"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	fsDisallowed := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-a"},
		Spec:       v1.FileServerSpec{Hostname: "custom.other.org"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvcA, pvcB, fsDisallowed).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{Client: cl, APIReader: cl, Scheme: s, Config: &config.Loader{Reader: cl, Namespace: configNamespace}}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsDisallowed)}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsDisallowed), fsDisallowed)
	if cond := meta.FindStatusCondition(fsDisallowed.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != "HostnameNotAllowed" {
		t.Fatalf("expected HostnameNotAllowed when disabled, got %+v", cond)
	}

	// Enable custom hostnames: reserved prefix must fail, duplicate across namespaces keeps older owner and fails younger.
	cm.Data[config.ConfigKey] = `gateway: {name: files, namespace: gw-ns, domain: files.example.com, allowCustomHostname: true}`
	_ = cl.Update(context.Background(), cm)
	r.Config.Invalidate()

	fsDisallowed.Spec.Hostname = "files-ns-b.files.example.com"
	_ = cl.Update(context.Background(), fsDisallowed)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsDisallowed)}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsDisallowed), fsDisallowed)
	if cond := meta.FindStatusCondition(fsDisallowed.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != "HostnameReserved" {
		t.Fatalf("expected HostnameReserved on foreign prefix spoof, got %+v", cond)
	}

	tOlder := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	tNewer := metav1.NewTime(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	fsOlder := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "winner", Namespace: "ns-a", CreationTimestamp: tOlder},
		Spec:       v1.FileServerSpec{Hostname: "shared.files.example.com"},
	}
	fsNewer := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "ns-b", CreationTimestamp: tNewer},
		Spec:       v1.FileServerSpec{Hostname: "shared.files.example.com"},
	}
	if err := cl.Create(context.Background(), fsOlder); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(context.Background(), fsNewer); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsOlder)}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsNewer)}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsOlder), fsOlder)
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsNewer), fsNewer)
	if fsOlder.Status.Phase == v1.FileServerFailed {
		t.Fatalf("older hostname owner should not fail: %+v", fsOlder.Status)
	}
	if cond := meta.FindStatusCondition(fsNewer.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != "HostnameConflict" {
		t.Fatalf("younger hostname contender should fail HostnameConflict, got %+v", cond)
	}
}

func TestExternalAuthSwitchFailClosed(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-switch"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: Agentgateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
`},
	}
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal, AlwaysOn: true},
	}
	var failSecPolicy, failAGW bool
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(cm, pvc, fs).
		WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{Client: cl, APIReader: cl, Scheme: s, Config: &config.Loader{Reader: cl, Namespace: configNamespace}}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}

	// Switch to EnvoyGateway while SecurityPolicy apply fails -> AgentgatewayPolicy MUST stay untouched!
	name := config.WorkloadName(fs.Name)
	failSecPolicy = true
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
`
	if err := cl.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	rFailEnvoy := &FileServerReconciler{
		Client: interceptor.NewClient(cl, interceptor.Funcs{
			Apply: func(ctx context.Context, c client.WithWatch, obj rt.ApplyConfiguration, opts ...client.ApplyOption) error {
				if failSecPolicy {
					if co, ok := any(obj).(client.Object); ok && co.GetObjectKind().GroupVersionKind().Kind == "SecurityPolicy" {
						return errors.New("injected SecurityPolicy apply error")
					}
				}
				if failAGW {
					if co, ok := any(obj).(client.Object); ok && co.GetObjectKind().GroupVersionKind().Kind == "AgentgatewayPolicy" {
						return errors.New("injected AgentgatewayPolicy apply error")
					}
				}
				return c.Apply(ctx, obj, opts...)
			},
		}),
		APIReader: cl, Scheme: s,
		Config: &config.Loader{Reader: cl, Namespace: configNamespace},
	}
	rFailEnvoy.Config.Invalidate()
	if _, err := rFailEnvoy.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err == nil {
		t.Fatal("expected SecurityPolicy apply failure to fail reconcile")
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(agentgatewayPolicyRef(ns, name)), agentgatewayPolicyRef(ns, name)); err != nil {
		t.Fatalf("existing AgentgatewayPolicy must NOT be deleted when new SecurityPolicy apply fails: %v", err)
	}

	// Basic -> External with failing AgentgatewayPolicy apply -> Deployment must still require DUFS_PASSWORD!
	failSecPolicy = false
	fsBasic := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "basic-switch", Namespace: ns},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeBasic, AlwaysOn: true},
	}
	if err := cl.Create(context.Background(), fsBasic); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsBasic)}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fsBasic), fsBasic)
	fsBasic.Spec.AuthMode = v1.AuthModeExternal
	_ = cl.Update(context.Background(), fsBasic)
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: Agentgateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
`
	_ = cl.Update(context.Background(), cm)
	rFailEnvoy.Config.Invalidate()
	failAGW = true
	if _, err := rFailEnvoy.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsBasic)}); err == nil {
		t.Fatal("expected AgentgatewayPolicy apply failure to fail Basic->External switch")
	}
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fsBasic.Name)}, dep); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(argValue(dep.Spec.Template.Spec.Containers[0].Args, "--auth"), "$(DUFS_PASSWORD)") {
		t.Fatalf("Deployment switched away from Basic auth before External policy succeeded! args=%v", dep.Spec.Template.Spec.Containers[0].Args)
	}
}

func TestCredentialValidationAndDuplicateRO(t *testing.T) {
	cases := []struct {
		name string
		data map[string][]byte
	}{
		{"dollar in username", map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte("$(DUFS_PASSWORD)"),
			corev1.BasicAuthPasswordKey: []byte("pass1234"),
		}},
		{"control char in password", map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte("admin"),
			corev1.BasicAuthPasswordKey: []byte("bad\x07pass"),
		}},
		{"duplicate ro username", map[string][]byte{
			corev1.BasicAuthUsernameKey:  []byte("viewer"),
			corev1.BasicAuthPasswordKey:  []byte("pass1"),
			v1.SecretReadOnlyUsernameKey: []byte("viewer"),
			v1.SecretReadOnlyPasswordKey: []byte("pass2"),
		}},
		{"default ro username collision", map[string][]byte{
			corev1.BasicAuthUsernameKey:  []byte("fileserver-ro"),
			corev1.BasicAuthPasswordKey:  []byte("pass1"),
			v1.SecretReadOnlyPasswordKey: []byte("pass2"),
		}},
	}
	for _, tc := range cases {
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns"},
			Type:       corev1.SecretTypeBasicAuth,
			Data:       tc.data,
		}
		if _, err := extractCredentials(sec); err == nil {
			t.Errorf("%s: extractCredentials succeeded, want error", tc.name)
		}
	}
}

func TestPodHardeningAndResourceMerge(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-harden"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
fileServer:
  capabilities:
    hidden: [".git"]
`},
	}
	fsMerge := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "merge", Namespace: ns},
		Spec: v1.FileServerSpec{
			AlwaysOn:     true,
			Capabilities: &v1.FileServerCapabilities{Hidden: []string{"*.tmp", ".git"}},
			Pod: &v1.FileServerPodSpec{
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
				},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, fsMerge).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{Client: cl, APIReader: cl, Scheme: s, Config: &config.Loader{Reader: cl, Namespace: configNamespace}}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fsMerge)}); err != nil {
		t.Fatal(err)
	}
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: config.WorkloadName(fsMerge.Name)}, dep); err != nil {
		t.Fatal(err)
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Resources.Requests.Cpu().String() != "50m" || c.Resources.Requests.Memory().String() != "128Mi" ||
		c.Resources.Limits.Cpu().String() != "1" || c.Resources.Limits.Memory().String() != "2Gi" {
		t.Fatalf("partial resources dropped defaults: req=%v lim=%v", c.Resources.Requests, c.Resources.Limits)
	}
	if !slices.Contains(c.Args, "--hidden=.git,*.tmp") {
		t.Fatalf("expected merged hidden patterns .git,*.tmp in %v", c.Args)
	}

	for _, tc := range []struct {
		name   string
		fs     *v1.FileServer
		reason string
	}{
		{
			name:   "symlink-blocked",
			reason: "InvalidCapabilities",
			fs: &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: "symlink-blocked", Namespace: ns},
				Spec:       v1.FileServerSpec{Capabilities: &v1.FileServerCapabilities{AllowSymlink: new(true)}},
			},
		},
		{
			name:   "uid0-blocked",
			reason: "InvalidSecurityContext",
			fs: &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: "uid0-blocked", Namespace: ns},
				Spec:       v1.FileServerSpec{Pod: &v1.FileServerPodSpec{SecurityContext: &v1.FileServerSecurityContext{RunAsUser: new(int64(0))}}},
			},
		},
		{
			name:   "system-prio-blocked",
			reason: "InvalidSecurityContext",
			fs: &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: "system-prio-blocked", Namespace: ns},
				Spec:       v1.FileServerSpec{Pod: &v1.FileServerPodSpec{PriorityClassName: "system-cluster-critical"}},
			},
		},
	} {
		if err := cl.Create(context.Background(), tc.fs); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(tc.fs)}); err != nil {
			t.Fatal(err)
		}
		_ = cl.Get(context.Background(), client.ObjectKeyFromObject(tc.fs), tc.fs)
		if cond := meta.FindStatusCondition(tc.fs.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != tc.reason {
			t.Errorf("%s: expected Ready reason %s, got %+v", tc.name, tc.reason, cond)
		}
	}
}

func TestEnvoyGatewayBadVerifyURLAndReferenceGrantCleanup(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-rg"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://10.0.0.5:9002
activator:
  enabled: true
  serviceName: fileserver-activator
`},
	}
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal, AlwaysOn: true},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, fs).WithStatusSubresource(&v1.FileServer{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:            &config.Loader{Reader: cl, Namespace: configNamespace},
		OperatorNamespace: configNamespace,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs)
	if cond := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady); cond == nil || cond.Reason != "ExternalAuthUnconfigured" {
		t.Fatalf("expected IP verifyURL rejected for EnvoyGateway, got %+v", cond)
	}

	// Fix verifyURL to valid cross-ns Service -> both ReferenceGrants created.
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
activator:
  enabled: true
  serviceName: fileserver-activator
  proxyAllTraffic: true
`
	_ = cl.Update(context.Background(), cm)
	r.Config.Invalidate()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: configNamespace, Name: referenceGrantName(ns)}, &gwv1.ReferenceGrant{}); err != nil {
		t.Fatalf("expected Activator ReferenceGrant created: %v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "auth-ns", Name: extAuthReferenceGrantName(ns)}, &gwv1.ReferenceGrant{}); err != nil {
		t.Fatalf("expected Envoy ExtAuth ReferenceGrant created: %v", err)
	}

	// Disable Activator AND clear serviceName -> Activator ReferenceGrant MUST be deleted!
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
activator:
  enabled: false
  serviceName: ""
`
	_ = cl.Update(context.Background(), cm)
	r.Config.Invalidate()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: configNamespace, Name: referenceGrantName(ns)}, &gwv1.ReferenceGrant{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Activator ReferenceGrant deleted when disabled with cleared serviceName, err=%v", err)
	}

	// failAndStop on the last External instance cleans up Envoy ReferenceGrant too.
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://10.0.0.5:9002
`
	// Re-create Envoy ReferenceGrant manually or test via mountAtRoot failure with valid verifyURL:
	cm.Data[config.ConfigKey] = `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
externalAuth:
  provider: EnvoyGateway
  verifyURL: http://ext-auth.auth-ns.svc:9002
`
	_ = cl.Update(context.Background(), cm)
	r.Config.Invalidate()
	_ = cl.Get(context.Background(), client.ObjectKeyFromObject(fs), fs)
	fs.Spec.Suspend = true
	fs.Spec.AlwaysOn = true
	_ = cl.Update(context.Background(), fs)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "auth-ns", Name: extAuthReferenceGrantName(ns)}, &gwv1.ReferenceGrant{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Envoy ReferenceGrant deleted after failAndStop on last External instance, err=%v", err)
	}
}

func TestScaleDownHandsBackToActivatorImmediately(t *testing.T) {
	s := benchScheme()
	const ns = "tenant-scaledown"
	name := config.WorkloadName(v1.DefaultName)
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
		Data: map[string]string{config.ConfigKey: `
gateway: {name: files, namespace: gw-ns, domain: files.example.com}
activator:
  enabled: true
  serviceName: fileserver-activator
  proxyAllTraffic: false
`},
	}
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: v1.DefaultName, Namespace: ns,
			Annotations: map[string]string{v1.AnnotationLastActive: now.Format(time.RFC3339)},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, pvc, fs).
		WithStatusSubresource(&v1.FileServer{}, &appsv1.Deployment{}).Build()
	r := &FileServerReconciler{
		Client: cl, APIReader: cl, Scheme: s,
		Config:            &config.Loader{Reader: cl, Namespace: configNamespace},
		OperatorNamespace: configNamespace,
		Now:               func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fs)}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	dep := &appsv1.Deployment{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, dep); err != nil {
		t.Fatal(err)
	}
	dep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: dep.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1,
	}
	if err := cl.Status().Update(context.Background(), dep); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	route := &gwv1.HTTPRoute{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, route); err != nil {
		t.Fatal(err)
	}
	if len(route.Spec.Rules[0].Filters) != 0 {
		t.Fatalf("Basic mode must not strip Authorization filter, got %+v", route.Spec.Rules[0].Filters)
	}
	if string(route.Spec.Rules[0].BackendRefs[0].Name) != name {
		t.Fatalf("expected direct backend while Ready, got %s", route.Spec.Rules[0].BackendRefs[0].Name)
	}

	// Advance clock past 30m idleTimeout while ReadyReplicas=1 (pod still terminating) -> wantUp=false must immediately hand HTTPRoute back to Activator!
	now = now.Add(31 * time.Minute)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, route); err != nil {
		t.Fatal(err)
	}
	if string(route.Spec.Rules[0].BackendRefs[0].Name) != "fileserver-activator" {
		t.Fatalf("expected immediate Activator backend on scale-down, got %s", route.Spec.Rules[0].BackendRefs[0].Name)
	}
}
