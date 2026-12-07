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
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	klabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

const (
	fileServerPort     = 5000
	fileServerPortName = "http"
	// fileServerServicePort is the port of the file server Service.
	fileServerServicePort = 80
	fileServerUser        = "fileserver"
	// labelInstance identifies the file server pods and service.
	labelInstance = "app.kubernetes.io/instance"
	// labelManagedBy and labelComponent mark the objects of a file server.
	labelManagedBy      = "app.kubernetes.io/managed-by"
	managedBy           = "fileserver"
	labelComponent      = "app.kubernetes.io/component"
	componentFileServer = "fileserver"
	kindSecret          = "Secret"
	// labelTrue is the "true" value of boolean labels and annotations.
	labelTrue = "true"
	// annotationServedVolumes on the pod template restarts dufs when volumes change.
	annotationServedVolumes = "fileserver.scclabs.dev/volumes"
	// rootVolumeName is the scratch emptyDir at /data; the volumes are mounted under it.
	rootVolumeName = "root"
	// fileServerContainer is the dufs container, also the name of its binary.
	fileServerContainer = "dufs"
	// activityProbeInterval is how often a running server's access log is read.
	activityProbeInterval = time.Minute
	// podLogTimeout bounds kubelet log reads so a wedged node cannot stall workers.
	podLogTimeout = 5 * time.Second
	// defaultMaxConcurrentReconciles tunes parallel controller worker throughput.
	defaultMaxConcurrentReconciles = 16
)

// ActivityFunc returns the time of the latest request served by a running
// file server pod (zero when unknown). It reads the dufs access log.
type ActivityFunc func(ctx context.Context, namespace, pod string, since time.Time) (time.Time, error)

type appliedSnapshot struct {
	fsUID       types.UID
	fsGen       int64
	authMode    v1.FileServerAuthMode
	cfgVer      uint64
	mountsFP    string
	replicas    int32
	published   bool
	extPolicy   bool
	secretRV    string
	depRV       string
	depReplicas int32
	svcRV       string
	routeRV     string
}

// FileServerReconciler runs dufs for the volumes of a namespace while it is
// in use and scales it to zero after idleTimeout.
type FileServerReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Config    *config.Loader
	Activity  ActivityFunc
	Now       func() time.Time

	indexed bool
	applied sync.Map // types.NamespacedName -> appliedSnapshot
}

// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=services;secrets,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=agentgateway.dev,resources=agentgatewaypolicies,verbs=create;patch;delete

func (r *FileServerReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func lastActive(fs *v1.FileServer) time.Time {
	var t time.Time
	if s := fs.Annotations[v1.AnnotationLastActive]; s != "" {
		t, _ = time.Parse(time.RFC3339, s)
	}
	if st := fs.Status.LastActiveTime; st != nil && st.After(t) {
		t = st.Time
	}
	return t
}

func (r *FileServerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	fs := &v1.FileServer{}
	if err := r.Get(ctx, req.NamespacedName, fs); err != nil {
		if apierrors.IsNotFound(err) {
			r.applied.Delete(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !fs.DeletionTimestamp.IsZero() {
		r.applied.Delete(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	orig := fs.DeepCopy()
	name := workloadName(fs.Name)

	if fs.Spec.AuthMode != "" && fs.Spec.AuthMode != v1.AuthModeBasic && fs.Spec.AuthMode != v1.AuthModeExternal {
		recordFailed(fs, orig, "InvalidAuthMode", fmt.Sprintf("unsupported authMode %q", fs.Spec.AuthMode), log)
		return ctrl.Result{}, r.failAndStop(ctx, fs, orig, name)
	}

	mounts, err := r.resolveMounts(ctx, fs)
	if err != nil {
		return ctrl.Result{}, r.handleMountError(ctx, fs, orig, name, err, log)
	}
	secret, failed, err := r.reconcileAuth(ctx, fs, orig, cfg, name, log)
	if err != nil || failed {
		return ctrl.Result{}, err
	}

	now := r.now()
	dep, depFound, active, running, err := r.reconcileActivity(ctx, fs, name, log)
	if err != nil {
		return ctrl.Result{}, err
	}
	idle := idleTimeoutFor(fs, cfg)
	wantUp := !active.IsZero() && idle > 0 && now.Sub(active) < idle && len(mounts) > 0

	sub := hostLabel(cfg.FileServer.HostPrefix, fs)
	if err := r.reconcileWorkloads(ctx, req.NamespacedName, fs, cfg, name, sub, mounts, secret, dep, depFound, wantUp); err != nil {
		return ctrl.Result{}, err
	}

	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	fp := servedMountsFingerprint(mounts, externalAuth)
	updateFileServerStatus(fs, orig, cfg, sub, mounts, secret, dep, depFound, running, wantUp, fp, log)
	if !statusEqual(orig.Status, fs.Status) {
		if err := r.Status().Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
			return ctrl.Result{}, err
		}
	}
	return nextReconcileResult(wantUp, running, r.Activity != nil, idle, now, active), nil
}

func idleTimeoutFor(fs *v1.FileServer, cfg *config.Config) time.Duration {
	if fs.Spec.IdleTimeout != nil {
		return fs.Spec.IdleTimeout.Duration
	}
	return cfg.FileServer.IdleTimeout.Duration
}

func nextReconcileResult(wantUp, running, hasActivity bool, idle time.Duration, now, active time.Time) ctrl.Result {
	if !wantUp {
		return ctrl.Result{}
	}
	remaining := max(idle-now.Sub(active)+10*time.Millisecond, time.Millisecond)
	if running && hasActivity {
		return ctrl.Result{RequeueAfter: min(remaining, activityProbeInterval)}
	}
	return ctrl.Result{RequeueAfter: remaining}
}

func (r *FileServerReconciler) handleMountError(
	ctx context.Context, fs, orig *v1.FileServer, name string, err error, log logr.Logger,
) error {
	if spe, ok := errors.AsType[*invalidSubPathError](err); ok {
		recordFailed(fs, orig, "InvalidSubPath", spe.Error(), log)
		return r.failAndStop(ctx, fs, orig, name)
	}
	if mne, ok := errors.AsType[*invalidMountNameError](err); ok {
		recordFailed(fs, orig, "InvalidMountName", mne.Error(), log)
		return r.failAndStop(ctx, fs, orig, name)
	}
	if selErr, ok := errors.AsType[*invalidVolumeSelectorError](err); ok {
		recordFailed(fs, orig, "InvalidVolumeSelector", selErr.Error(), log)
		return r.failAndStop(ctx, fs, orig, name)
	}
	return err
}

func (r *FileServerReconciler) reconcileAuth(
	ctx context.Context, fs, orig *v1.FileServer, cfg *config.Config, name string, log logr.Logger,
) (*corev1.Secret, bool, error) {
	if fs.Spec.AuthMode == v1.AuthModeExternal {
		externalProtected := cfg.ExternalAuth.Configured() || len(cfg.Gateway.Labels) > 0 || len(cfg.Gateway.Annotations) > 0
		if !externalProtected {
			recordFailed(fs, orig, "ExternalAuthUnconfigured",
				"authMode is External but neither externalAuth.verifyURL nor gateway policy labels/annotations are configured", log)
			return nil, true, r.failAndStop(ctx, fs, orig, name)
		}
		return nil, false, nil
	}
	secret, err := r.ensureSecret(ctx, fs)
	if err != nil {
		return nil, false, err
	}
	if orig.Status.Phase != "" && orig.Status.Secret == "" {
		if err := deleteIfExists(ctx, r.Client, externalAuthPolicyRef(fs.Namespace, name)); err != nil {
			return nil, false, err
		}
	}
	return secret, false, nil
}

func (r *FileServerReconciler) reconcileWorkloads(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, sub string, mounts []resolvedMount, secret *corev1.Secret,
	dep *appsv1.Deployment, depFound, wantUp bool,
) error {
	replicas := int32(0)
	if wantUp {
		replicas = 1
	}
	// Without a Gateway and a domain the hosts are invalid, so no HTTPRoute is applied.
	published := cfg.Gateway.Published()
	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	extPolicy := published && externalAuth && cfg.ExternalAuth.Configured()
	if !published {
		if err := r.deleteRouteAndPolicy(ctx, fs.Namespace, name, externalAuth); err != nil {
			return err
		}
	} else if externalAuth && !cfg.ExternalAuth.Configured() {
		if prev, ok := r.applied.Load(key); !ok || prev.(appliedSnapshot).extPolicy {
			if err := deleteIfExists(ctx, r.Client, externalAuthPolicyRef(fs.Namespace, name)); err != nil {
				return err
			}
		}
	}

	// Upgrade hygiene: dotted FileServer names previously produced a dotted
	// Deployment name (while Service creation failed). Remove any owned legacy
	// Deployment before creating the DNS-label-safe Deployment so they never
	// race on ReadWriteOnce claims.
	if legacyName := boundedName("fileserver-files-"+fs.Name, 63); legacyName != name {
		legacyDep := &appsv1.Deployment{}
		err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: legacyName}, legacyDep)
		if err == nil && metav1.IsControlledBy(legacyDep, fs) {
			if delErr := r.Delete(ctx, legacyDep); delErr != nil && !apierrors.IsNotFound(delErr) {
				return fmt.Errorf("delete legacy deployment %s: %w", legacyName, delErr)
			}
		} else if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("get legacy deployment %s: %w", legacyName, err)
		}
	}

	fp := servedMountsFingerprint(mounts, externalAuth)
	if r.isConverged(ctx, key, fs, cfg, name, fp, replicas, published, extPolicy, secret, dep, depFound) {
		return nil
	}
	lbls := map[string]string{
		labelManagedBy: managedBy, labelComponent: componentFileServer,
		labelInstance: name,
	}
	objs := make([]client.Object, 0, 4)
	objs = append(objs,
		fileServerDeployment(fs, cfg, name, lbls, mounts, secret, replicas),
		fileServerService(fs, name, lbls),
	)
	if published {
		if extPolicy {
			objs = append(objs, fileServerExternalAuthPolicy(fs, cfg, name, lbls, mounts))
		}
		objs = append(objs, fileServerHTTPRoute(fs, cfg, name, cfg.Gateway.Host(sub), lbls))
	}
	for _, o := range objs {
		if err := ctrl.SetControllerReference(fs, o, r.Scheme); err != nil {
			return err
		}
		if err := apply(ctx, r.Client, o); err != nil {
			return fmt.Errorf("apply %T: %w", o, err)
		}
	}
	r.recordConverged(ctx, key, fs, cfg, name, fp, replicas, published, extPolicy, secret)
	return nil
}

func updateFileServerStatus(
	fs, orig *v1.FileServer, cfg *config.Config, sub string,
	mounts []resolvedMount, secret *corev1.Secret,
	dep *appsv1.Deployment, depFound, running, wantUp bool, fp string, log logr.Logger,
) {
	if secret != nil {
		fs.Status.Secret = secret.Name
	} else {
		fs.Status.Secret = ""
	}
	volNames := make([]string, len(mounts))
	for i, m := range mounts {
		volNames[i] = m.Name
	}
	fs.Status.Volumes = volNames
	ready := running && depFound &&
		dep.Status.UpdatedReplicas == dep.Status.Replicas &&
		dep.Generation == dep.Status.ObservedGeneration &&
		dep.Spec.Template.Annotations[annotationServedVolumes] == fp
	recordPhase(fs, orig, cfg.Gateway.Published(), wantUp, ready, len(mounts) == 0,
		cfg.Gateway.URL(sub), log)
}

func (r *FileServerReconciler) reconcileActivity(
	ctx context.Context, fs *v1.FileServer, name string, log logr.Logger,
) (*appsv1.Deployment, bool, time.Time, bool, error) {
	active := lastActive(fs)
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, false, time.Time{}, false, err
	}
	depFound := err == nil
	running := depFound && dep.Status.ReadyReplicas > 0
	if running && r.Activity != nil {
		if t, err := r.podActivity(ctx, fs.Namespace, name, active); err != nil {
			log.V(1).Info("Could not read file server activity", "error", err.Error())
		} else if t.After(active) {
			active = t
		}
	}
	if !active.IsZero() {
		fs.Status.LastActiveTime = &metav1.Time{Time: active.UTC().Truncate(time.Second)}
	}
	return dep, depFound, active, running, nil
}

// recordPhase sets the file server phase, the address and the Ready
// condition. The address is empty while the server cannot be published.
func recordPhase(fs *v1.FileServer, orig *v1.FileServer, published, wantUp, ready, noVolumes bool,
	url string, log logr.Logger) {
	fs.Status.URL = ""
	if published {
		fs.Status.URL = url
	}
	switch {
	case !published:
		fs.Status.Phase = v1.FileServerFailed
	case !wantUp:
		fs.Status.Phase = v1.FileServerIdle
	case ready:
		fs.Status.Phase = v1.FileServerReady
	default:
		fs.Status.Phase = v1.FileServerStarting
	}
	msg := ""
	switch {
	case !published:
		msg = "the operator config sets no gateway (gateway.name and gateway.domain), so the file server has no address"
	case noVolumes:
		msg = "no ReadWriteMany volumes to serve"
	}
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: conditionStatus(fs.Status.Phase == v1.FileServerReady),
		Reason: string(fs.Status.Phase), Message: msg, ObservedGeneration: fs.Generation,
	})
	if fs.Status.Phase != orig.Status.Phase {
		log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	}
}

func conditionStatus(b bool) metav1.ConditionStatus {
	if b {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// resolvedMount describes one PVC path exposed under /data/<Name>.
type resolvedMount struct {
	Name      string
	ClaimName string
	SubPath   string
	ReadOnly  bool
}

type invalidSubPathError struct {
	mount string
	err   error
}

func (e *invalidSubPathError) Error() string {
	return fmt.Sprintf("mount %s has invalid subPath: %s", e.mount, e.err)
}

type invalidMountNameError struct {
	mount string
}

func (e *invalidMountNameError) Error() string {
	return fmt.Sprintf("mount name %q must be a lowercase alphanumeric path segment", e.mount)
}

// invalidVolumeSelectorError reports a spec.volumeSelector that cannot be
// compiled into a label selector.
type invalidVolumeSelectorError struct {
	err error
}

func (e *invalidVolumeSelectorError) Error() string {
	return "spec.volumeSelector is invalid: " + e.err.Error()
}

func cleanSubPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	for i := range len(trimmed) {
		if b := trimmed[i]; b < 0x20 || b == 0x7f {
			return "", fmt.Errorf("%q must not contain control characters", raw)
		}
	}
	if strings.HasPrefix(trimmed, "/") || strings.Contains(trimmed, "\\") {
		return "", fmt.Errorf("%q must be a relative path without backslashes", raw)
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "." || seg == ".." {
			return "", fmt.Errorf("%q must not contain dot segments", raw)
		}
	}
	cleaned := strings.Trim(path.Clean(trimmed), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("%q resolves outside the claim root", raw)
	}
	return cleaned, nil
}

// isValidMountName rejects empty, dot segments, and any character that could
// alter dufs --auth rules (',', ':', '@', '/', '\', control characters).
func isValidMountName(name string) bool {
	if len(name) == 0 || len(name) > 253 || strings.Contains(name, "..") {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(name)-1 {
			if !isAlnum {
				return false
			}
			continue
		}
		if !isAlnum && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

// recordFailed marks the file server Failed with a typed condition so clients
// see the configuration problem instead of an endless reconcile retry.
func recordFailed(fs, orig *v1.FileServer, reason, msg string, log logr.Logger) {
	fs.Status.URL = ""
	fs.Status.Phase = v1.FileServerFailed
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: metav1.ConditionFalse,
		Reason: reason, Message: msg, ObservedGeneration: fs.Generation,
	})
	if fs.Status.Phase != orig.Status.Phase {
		log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	}
}

// trashed reports whether voltrash moved the claim to the trash.
func trashed(pvc *corev1.PersistentVolumeClaim) bool { return pvc.Labels[v1.LabelTrash] == labelTrue }

// autoServable reports whether automatic discovery may serve the claim: a live
// ReadWriteMany claim that is neither trashed nor opted out.
func autoServable(pvc *corev1.PersistentVolumeClaim) bool {
	return pvc.DeletionTimestamp.IsZero() && !trashed(pvc) &&
		slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) &&
		pvc.Labels[v1.LabelExposeFileServer] != "false"
}

func mountFromPVC(name string, pvc *corev1.PersistentVolumeClaim, subPath string, readOnly bool) (resolvedMount, error) {
	if !isValidMountName(name) {
		return resolvedMount{}, &invalidMountNameError{mount: name}
	}
	ro := readOnly || pvc.Annotations[v1.AnnotationReadOnly] == labelTrue
	spRaw := subPath
	if spRaw == "" {
		spRaw = pvc.Annotations[v1.AnnotationSubPath]
	}
	sp, err := cleanSubPath(spRaw)
	if err != nil {
		return resolvedMount{}, &invalidSubPathError{mount: name, err: err}
	}
	return resolvedMount{Name: name, ClaimName: pvc.Name, SubPath: sp, ReadOnly: ro}, nil
}

// resolveMounts returns the PVC mounts to serve: explicit volumeMounts first,
// then listed volumes, or every live ReadWriteMany PVC when both are empty.
func (r *FileServerReconciler) resolveMounts(ctx context.Context, fs *v1.FileServer) ([]resolvedMount, error) {
	if len(fs.Spec.VolumeMounts) == 0 && len(fs.Spec.Volumes) == 0 {
		return r.resolveAutoMounts(ctx, fs)
	}

	// Explicit lists use O(K) cached Get calls rather than listing all PVCs in
	// the namespace, avoiding O(N^2) work in dense namespaces.
	pvcs := make(map[string]*corev1.PersistentVolumeClaim, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	fetchPVC := func(claimName string) (*corev1.PersistentVolumeClaim, bool, error) {
		if pvc, cached := pvcs[claimName]; cached {
			return pvc, pvc != nil, nil
		}
		pvc := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: claimName}, pvc)
		if err != nil {
			if apierrors.IsNotFound(err) {
				pvcs[claimName] = nil
				return nil, false, nil
			}
			return nil, false, err
		}
		if trashed(pvc) || !pvc.DeletionTimestamp.IsZero() {
			pvcs[claimName] = nil
			return nil, false, nil
		}
		pvcs[claimName] = pvc
		return pvc, true, nil
	}

	out := make([]resolvedMount, 0, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	seen := make(map[string]struct{}, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	addMount := func(name, claimName, subPath string, readOnly bool) error {
		if _, dup := seen[name]; dup {
			return nil
		}
		if !isValidMountName(name) {
			return &invalidMountNameError{mount: name}
		}
		pvc, ok, err := fetchPVC(claimName)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		m, err := mountFromPVC(name, pvc, subPath, readOnly)
		if err != nil {
			return err
		}
		seen[name] = struct{}{}
		out = append(out, m)
		return nil
	}

	for i := range fs.Spec.VolumeMounts {
		vm := &fs.Spec.VolumeMounts[i]
		if err := addMount(vm.Name, vm.ClaimName, vm.SubPath, vm.ReadOnly); err != nil {
			return nil, err
		}
	}
	for _, v := range fs.Spec.Volumes {
		if err := addMount(v, v, "", false); err != nil {
			return nil, err
		}
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b resolvedMount) int { return cmp.Compare(a.Name, b.Name) })
	}
	return out, nil
}

func (r *FileServerReconciler) resolveAutoMounts(ctx context.Context, fs *v1.FileServer) ([]resolvedMount, error) {
	selector, err := automaticVolumeSelector(fs)
	if err != nil {
		return nil, err
	}
	list := &corev1.PersistentVolumeClaimList{}
	if r.indexed {
		if err := r.List(ctx, list, client.MatchingFields{idxPVCAutoServable: fs.Namespace}); err != nil {
			return nil, err
		}
	} else {
		if err := r.List(ctx, list, client.InNamespace(fs.Namespace)); err != nil {
			return nil, err
		}
	}
	out := make([]resolvedMount, 0, len(list.Items))
	for i := range list.Items {
		pvc := &list.Items[i]
		if !autoServable(pvc) {
			continue
		}
		if selector != nil && !selector.Matches(klabels.Set(pvc.Labels)) {
			continue
		}
		m, err := mountFromPVC(pvc.Name, pvc, "", false)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b resolvedMount) int { return cmp.Compare(a.Name, b.Name) })
	}
	return out, nil
}

// automaticVolumeSelector compiles spec.volumeSelector once for discovery.
// A nil selector means "match every eligible claim"; an invalid selector is a
// configuration error the reconciler reports as InvalidVolumeSelector.
func automaticVolumeSelector(fs *v1.FileServer) (klabels.Selector, error) {
	if fs.Spec.VolumeSelector == nil {
		return nil, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(fs.Spec.VolumeSelector)
	if err != nil {
		return nil, &invalidVolumeSelectorError{err: err}
	}
	return selector, nil
}

func isSafePassword(pw []byte) bool {
	return len(pw) > 0 && !bytes.ContainsAny(pw, "@:,\r\n\x00")
}

func (r *FileServerReconciler) ensureSecret(ctx context.Context, fs *v1.FileServer) (*corev1.Secret, error) {
	key := types.NamespacedName{Namespace: fs.Namespace, Name: secretName(fs)}
	s := &corev1.Secret{}
	err := r.Get(ctx, key, s)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		// Secret cache is filtered by managed-by label, so fall back to an
		// uncached read on cold creation to detect foreign-owned or unlabelled Secrets.
		err = r.APIReader.Get(ctx, key, s)
	}
	if err == nil {
		ref := metav1.GetControllerOf(s)
		if ref != nil && (ref.Kind != "FileServer" || ref.Name != fs.Name) {
			return nil, fmt.Errorf("secret %s/%s is controlled by %s/%s", fs.Namespace, s.Name, ref.Kind, ref.Name)
		}
		if ref == nil && s.Type != corev1.SecretTypeBasicAuth {
			return nil, fmt.Errorf("secret %s/%s already exists with type %q", fs.Namespace, s.Name, s.Type)
		}
		if (ref == nil || metav1.IsControlledBy(s, fs)) && s.Type == corev1.SecretTypeBasicAuth && isSafePassword(s.Data[corev1.BasicAuthPasswordKey]) {
			return s, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	s = &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: kindSecret},
		ObjectMeta: metav1.ObjectMeta{
			Name: secretName(fs), Namespace: fs.Namespace,
			Labels: map[string]string{labelManagedBy: managedBy, labelComponent: componentFileServer},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte(fileServerUser),
			corev1.BasicAuthPasswordKey: []byte(hex.EncodeToString(b)),
		},
	}
	if err := ctrl.SetControllerReference(fs, s, r.Scheme); err != nil {
		return nil, err
	}
	return s, apply(ctx, r.Client, s)
}

func servedMountsFingerprint(mounts []resolvedMount, externalAuth bool) string {
	parts := make([]string, 0, len(mounts))
	for _, m := range mounts {
		entry := m.Name
		if m.ClaimName != m.Name {
			entry += "=" + m.ClaimName
		}
		if m.SubPath != "" {
			entry += ":" + m.SubPath
		}
		if m.ReadOnly {
			entry += ":ro"
		}
		parts = append(parts, entry)
	}
	fp := strings.Join(parts, ",")
	if externalAuth {
		fp += "|auth=external"
	}
	return fp
}

func fileServerDeployment(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string,
	mounts []resolvedMount, secret *corev1.Secret, replicas int32) *appsv1.Deployment {
	var podVols []corev1.Volume
	var volMounts []corev1.VolumeMount
	seenClaims := make(map[string]bool, len(mounts))
	for _, m := range mounts {
		volName := podVolumeName(m.ClaimName)
		if !seenClaims[m.ClaimName] {
			seenClaims[m.ClaimName] = true
			podVols = append(podVols, corev1.Volume{Name: volName, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ClaimName},
			}})
		}
		volMounts = append(volMounts, corev1.VolumeMount{
			Name:      volName,
			MountPath: "/data/" + m.Name,
			SubPath:   m.SubPath,
			ReadOnly:  m.ReadOnly,
		})
	}
	// dufs serves /data, but only writable mounts allow uploads: every other
	// path (including /:ro and explicit readOnly mounts) stays read-only.
	rules := make([]string, 0, 1+len(mounts))
	rules = append(rules, "/:ro")
	for _, m := range mounts {
		if !m.ReadOnly {
			rules = append(rules, "/"+m.Name+":rw")
		}
	}

	var env []corev1.EnvVar
	var auth string
	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	if externalAuth {
		auth = "@" + strings.Join(rules, ",")
	} else {
		secretName := secretName(fs)
		if secret != nil {
			secretName = secret.Name
		}
		// The password is part of the auth rule; it is passed through the env from
		// the Secret so it never shows in the pod spec.
		env = []corev1.EnvVar{
			{Name: "DUFS_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName}, Key: corev1.BasicAuthPasswordKey,
			}}},
		}
		auth = fileServerUser + ":$(DUFS_PASSWORD)@" + strings.Join(rules, ",")
	}
	args := []string{
		"/data", "--bind", "0.0.0.0", "--port", strconv.Itoa(fileServerPort),
		"--allow-all", "--enable-cors", "--auth", auth,
		"--log-format", `$time_iso8601 $remote_user "$request" $status`,
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}
	return &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{labelInstance: name}},
			// Only one pod may hold the volumes at a time.
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{
					annotationServedVolumes: servedMountsFingerprint(mounts, externalAuth),
				}},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: new(false),
					EnableServiceLinks:           new(false),
					SecurityContext: &corev1.PodSecurityContext{
						// Files keep the ownership training jobs use (fsGroup 1000 in the past).
						RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
						RunAsNonRoot: new(true), SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						FSGroupChangePolicy: new(corev1.FSGroupChangeOnRootMismatch),
					},
					Containers: []corev1.Container{{
						Name: fileServerContainer, Image: cfg.FileServer.Image,
						Command: []string{fileServerContainer},
						Args:    args,
						Env:     env,
						Ports:   []corev1.ContainerPort{{Name: fileServerPortName, ContainerPort: fileServerPort}},
						ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
							Path: "/__dufs__/health", Port: intstr.FromString(fileServerPortName),
						}}, PeriodSeconds: 5},
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi"),
						}, Limits: res},
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
							Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						// The volumes nest under root, so runc creates their mountpoints
						// in it; root is writable at the mount level and dufs' rules
						// keep it read-only.
						VolumeMounts: append(volMounts, corev1.VolumeMount{Name: rootVolumeName, MountPath: "/data"}),
					}},
					Volumes: append(podVols, corev1.Volume{Name: rootVolumeName, VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: new(resource.MustParse("1Mi"))},
					}}),
				},
			},
		},
	}
}

func fileServerService(fs *v1.FileServer, name string, labels map[string]string) *corev1.Service {
	return &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{labelInstance: name},
			Ports:    []corev1.ServicePort{{Name: fileServerPortName, Port: fileServerServicePort, TargetPort: intstr.FromString(fileServerPortName)}},
		},
	}
}

// fileServerHTTPRoute routes host on the configured Gateway to the file
// server Service. The Gateway terminates TLS. Request timeouts are disabled so
// large uploads and downloads can stream for as long as they take.
func fileServerHTTPRoute(fs *v1.FileServer, cfg *config.Config, name, host string, labels map[string]string) *gwv1.HTTPRoute {
	routeLabels := maps.Clone(cfg.Gateway.Labels)
	if routeLabels == nil {
		routeLabels = make(map[string]string, len(labels))
	}
	maps.Copy(routeLabels, labels) // the operator labels select its own cache
	parent := gwv1.ParentReference{Name: gwv1.ObjectName(cfg.Gateway.Name)}
	if cfg.Gateway.Namespace != "" {
		parent.Namespace = new(gwv1.Namespace(cfg.Gateway.Namespace))
	}
	if cfg.Gateway.SectionName != "" {
		parent.SectionName = new(gwv1.SectionName(cfg.Gateway.SectionName))
	}
	var annotations map[string]string
	if len(cfg.Gateway.Annotations) > 0 {
		annotations = maps.Clone(cfg.Gateway.Annotations)
	}
	return &gwv1.HTTPRoute{
		TypeMeta: metav1.TypeMeta{APIVersion: gwv1.GroupVersion.String(), Kind: "HTTPRoute"},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: fs.Namespace, Labels: routeLabels, Annotations: annotations,
		},
		Spec: gwv1.HTTPRouteSpec{
			CommonRouteSpec: gwv1.CommonRouteSpec{ParentRefs: []gwv1.ParentReference{parent}},
			Hostnames:       []gwv1.Hostname{gwv1.Hostname(host)},
			Rules: []gwv1.HTTPRouteRule{{
				Matches: []gwv1.HTTPRouteMatch{{Path: &gwv1.HTTPPathMatch{
					Type: new(gwv1.PathMatchPathPrefix), Value: new("/"),
				}}},
				BackendRefs: []gwv1.HTTPBackendRef{{BackendRef: gwv1.BackendRef{
					BackendObjectReference: gwv1.BackendObjectReference{
						Name: gwv1.ObjectName(name), Port: new(gwv1.PortNumber(fileServerServicePort)),
					},
				}}},
				Timeouts: &gwv1.HTTPRouteTimeouts{Request: new(gwv1.Duration("0s"))},
			}},
		},
	}
}

// effectiveExternalAuthScope prevents privilege downgrade: if any mount is
// writable, a configured "files:ro" scope is escalated to "files:rw".
func effectiveExternalAuthScope(configured string, mounts []resolvedMount) string {
	scope := configured
	if scope == "" {
		scope = "files:rw"
	}
	if scope == "files:ro" {
		for _, m := range mounts {
			if !m.ReadOnly {
				return "files:rw"
			}
		}
	}
	return scope
}

func externalAuthPolicyRef(ns, name string) *unstructured.Unstructured {
	pol := &unstructured.Unstructured{}
	pol.SetAPIVersion("agentgateway.dev/v1alpha1")
	pol.SetKind("AgentgatewayPolicy")
	pol.SetNamespace(ns)
	pol.SetName(name)
	return pol
}

// fileServerExternalAuthPolicy attaches an AgentgatewayPolicy to the
// FileServer's HTTPRoute so every request is verified fail-closed by
// kp-apiserver /v1/auth/verify with namespace, audience, scope, and
// require_namespace pinned by the gateway.
func fileServerExternalAuthPolicy(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string, mounts []resolvedMount) *unstructured.Unstructured {
	const (
		fieldGroup = "group"
		fieldKind  = "kind"
		fieldName  = "name"
	)
	scope := effectiveExternalAuthScope(cfg.ExternalAuth.Scope, mounts)
	pol := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"targetRefs": []any{
					map[string]any{
						fieldGroup: gwv1.GroupName,
						fieldKind:  "HTTPRoute",
						fieldName:  name,
					},
				},
				"traffic": map[string]any{
					"extAuth": map[string]any{
						"url":         cfg.ExternalAuth.VerifyURL,
						"failureMode": "FailClosed",
						"http": map[string]any{
							"path":                   strconv.Quote(cfg.ExternalAuth.VerifyPath),
							"allowedRequestHeaders":  []any{"Authorization", "X-Api-Key"},
							"allowedResponseHeaders": []any{"X-Kubeport-User", "X-Kubeport-Namespace"},
							"addRequestHeaders": map[string]any{
								"X-Kubeport-Namespace":         strconv.Quote(fs.Namespace),
								"X-Kubeport-Expected-Audience": strconv.Quote(cfg.ExternalAuth.Audience),
								"X-Kubeport-Required-Scope":    strconv.Quote(scope),
								"X-Kubeport-Require-Namespace": strconv.Quote("true"),
							},
						},
					},
				},
			},
		},
	}
	pol.SetAPIVersion("agentgateway.dev/v1alpha1")
	pol.SetKind("AgentgatewayPolicy")
	pol.SetName(name)
	pol.SetNamespace(fs.Namespace)
	pol.SetLabels(labels)
	return pol
}

func deleteIfExists(ctx context.Context, c client.Client, obj client.Object) error {
	err := c.Delete(ctx, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	return err
}

func (r *FileServerReconciler) deleteRouteAndPolicy(ctx context.Context, ns, name string, withPolicy bool) error {
	route := &gwv1.HTTPRoute{}
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, route)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil {
		if err := deleteIfExists(ctx, r.Client, route); err != nil {
			return err
		}
	}
	if withPolicy {
		if err := deleteIfExists(ctx, r.Client, externalAuthPolicyRef(ns, name)); err != nil {
			return err
		}
	}
	return nil
}

func (r *FileServerReconciler) isConverged(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, fp string, replicas int32, published, extPolicy bool,
	secret *corev1.Secret, dep *appsv1.Deployment, depFound bool,
) bool {
	if !depFound || dep.Spec.Replicas == nil || *dep.Spec.Replicas != replicas {
		return false
	}
	raw, ok := r.applied.Load(key)
	if !ok {
		return false
	}
	snap := raw.(appliedSnapshot)
	if snap.fsUID != fs.UID || snap.fsGen != fs.Generation || snap.authMode != fs.Spec.AuthMode ||
		snap.cfgVer != cfg.Version || snap.mountsFP != fp || snap.replicas != replicas ||
		snap.published != published || snap.extPolicy != extPolicy ||
		snap.depRV != dep.ResourceVersion || snap.depReplicas != replicas {
		return false
	}
	if secret != nil && snap.secretRV != secret.ResourceVersion {
		return false
	}
	svc := &corev1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, svc); err != nil || svc.ResourceVersion != snap.svcRV {
		return false
	}
	if published {
		route := &gwv1.HTTPRoute{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, route); err != nil || route.ResourceVersion != snap.routeRV {
			return false
		}
	}
	return true
}

func (r *FileServerReconciler) recordConverged(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, fp string, replicas int32, published, extPolicy bool,
	secret *corev1.Secret,
) {
	dep := &appsv1.Deployment{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep); err != nil {
		return
	}
	svc := &corev1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, svc); err != nil {
		return
	}
	var routeRV string
	if published {
		route := &gwv1.HTTPRoute{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, route); err != nil {
			return
		}
		routeRV = route.ResourceVersion
	}
	var secretRV string
	if secret != nil {
		latestSec := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: secret.Name}, latestSec); err != nil {
			return
		}
		secretRV = latestSec.ResourceVersion
	}
	r.applied.Store(key, appliedSnapshot{
		fsUID:       fs.UID,
		fsGen:       fs.Generation,
		authMode:    fs.Spec.AuthMode,
		cfgVer:      cfg.Version,
		mountsFP:    fp,
		replicas:    replicas,
		published:   published,
		extPolicy:   extPolicy,
		secretRV:    secretRV,
		depRV:       dep.ResourceVersion,
		depReplicas: replicas,
		svcRV:       svc.ResourceVersion,
		routeRV:     routeRV,
	})
}

func statusEqual(a, b v1.FileServerStatus) bool {
	if (a.LastActiveTime == nil) != (b.LastActiveTime == nil) {
		return false
	}
	if a.LastActiveTime != nil && !a.LastActiveTime.Time.Equal(b.LastActiveTime.Time) {
		return false
	}
	aCopy := a
	bCopy := b
	aCopy.LastActiveTime = nil
	bCopy.LastActiveTime = nil
	return equality.Semantic.DeepEqual(aCopy, bCopy)
}

// failAndStop records a Failed status and scales a running file server down:
// it serves an invalid spec otherwise.
func (r *FileServerReconciler) failAndStop(ctx context.Context, fs, orig *v1.FileServer, name string) error {
	r.applied.Delete(client.ObjectKeyFromObject(fs))
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return err
	case dep.Spec.Replicas == nil || *dep.Spec.Replicas > 0:
		before := dep.DeepCopy()
		dep.Spec.Replicas = new(int32(0))
		if err := r.Patch(ctx, dep, client.MergeFrom(before)); err != nil {
			return err
		}
	}
	if err := r.deleteRouteAndPolicy(ctx, fs.Namespace, name, true); err != nil {
		return err
	}
	if statusEqual(orig.Status, fs.Status) {
		return nil
	}
	return r.Status().Patch(ctx, fs, client.MergeFrom(orig))
}

// boundedName returns s, or when it is longer than limit, a prefix of s with
// an 8 character hash of s appended, so distinct long names stay distinct.
func boundedName(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	prefix := strings.Trim(s[:limit-9], "-.")
	if prefix == "" {
		prefix = "x"
	}
	return prefix + "-" + hex.EncodeToString(sum[:])[:8]
}

// boundedDNSLabel returns a valid lowercase DNS label (no '.', at most 63
// characters). Dot-free names within 63 chars are returned verbatim; names with
// '.' or exceeding 63 chars are sanitized and hash-disambiguated so dotted names
// never collide with hyphenated ones.
func boundedDNSLabel(s string) string {
	const limit = 63
	if !strings.ContainsRune(s, '.') && len(s) <= limit {
		return s
	}
	sanitized := strings.ReplaceAll(s, ".", "-")
	sum := sha256.Sum256([]byte(s))
	prefix := sanitized
	if len(prefix) > limit-9 {
		prefix = prefix[:limit-9]
	}
	prefix = strings.Trim(prefix, "-")
	if prefix == "" {
		prefix = "x"
	}
	return prefix + "-" + hex.EncodeToString(sum[:])[:8]
}

// workloadName names the Deployment, Service and HTTPRoute of a file server.
// It is also a label value and a DNS label, so it is at most 63 characters.
func workloadName(fsName string) string { return boundedDNSLabel("fileserver-files-" + fsName) }

// podVolumeName names the pod volume of a claim (a DNS label).
func podVolumeName(claim string) string { return boundedDNSLabel("v-" + claim) }

// secretName is the credentials Secret of a file server. The default file
// server keeps the historic name; every other one gets its own Secret.
func secretName(fs *v1.FileServer) string {
	if fs.Name == v1.DefaultName {
		return v1.SecretName
	}
	return boundedName(v1.SecretName+"-"+fs.Name, 253)
}

// hostLabel is the first DNS label of a file server's host:
// <prefix><namespace> for the default file server, <prefix><name>-<namespace>
// otherwise, bounded to 63 characters.
func hostLabel(prefix string, fs *v1.FileServer) string {
	if fs.Name == v1.DefaultName {
		return boundedDNSLabel(prefix + fs.Namespace)
	}
	return boundedDNSLabel(prefix + fs.Name + "-" + fs.Namespace)
}

func (r *FileServerReconciler) podActivity(ctx context.Context, ns, name string, since time.Time) (time.Time, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{labelInstance: name}); err != nil {
		return time.Time{}, err
	}
	actCtx, cancel := context.WithTimeout(ctx, podLogTimeout)
	defer cancel()
	var latest time.Time
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		t, err := r.Activity(actCtx, ns, p.Name, since)
		if err != nil {
			return latest, err
		}
		if t.After(latest) {
			latest = t
		}
	}
	return latest, nil
}

func fileServerRequestsForPVC(ctx context.Context, c client.Reader, ns, claim string) []reconcile.Request {
	explicit := &v1.FileServerList{}
	if err := c.List(ctx, explicit, client.MatchingFields{idxFileServerClaim: claimIndexKey(ns, claim)}); err != nil {
		return nil
	}
	auto := &v1.FileServerList{}
	if err := c.List(ctx, auto, client.MatchingFields{idxFileServerClaim: claimIndexKey(ns, "*")}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(explicit.Items)+len(auto.Items))
	seen := make(map[types.NamespacedName]struct{}, len(explicit.Items)+len(auto.Items))
	for i := range explicit.Items {
		key := client.ObjectKeyFromObject(&explicit.Items[i])
		seen[key] = struct{}{}
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	for i := range auto.Items {
		key := client.ObjectKeyFromObject(&auto.Items[i])
		if _, dup := seen[key]; dup {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	return out
}

// SetupWithManager sets up the controller with the Manager.
func (r *FileServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ctx := context.Background()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1.FileServer{}, idxFileServerClaim, fileServerClaimIndexKeys); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.PersistentVolumeClaim{}, idxPVCAutoServable, pvcAutoServableIndexKey); err != nil {
		return err
	}
	r.indexed = true

	// Volume changes only enqueue FileServers referencing the claim or using auto-discovery.
	byPVC := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		return fileServerRequestsForPVC(ctx, mgr.GetClient(), o.GetNamespace(), o.GetName())
	})
	// A changed operator config publishes or unpublishes every file server at once.
	platformConfigChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	})

	deploymentPredicate := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldDep, ok1 := e.ObjectOld.(*appsv1.Deployment)
			newDep, ok2 := e.ObjectNew.(*appsv1.Deployment)
			if !ok1 || !ok2 {
				return false
			}
			if oldDep.Generation != newDep.Generation ||
				oldDep.Status.ReadyReplicas != newDep.Status.ReadyReplicas ||
				oldDep.Status.UpdatedReplicas != newDep.Status.UpdatedReplicas ||
				oldDep.Status.Replicas != newDep.Status.Replicas ||
				oldDep.Status.ObservedGeneration != newDep.Status.ObservedGeneration {
				return true
			}
			oldRep := int32(-1)
			if oldDep.Spec.Replicas != nil {
				oldRep = *oldDep.Spec.Replicas
			}
			newRep := int32(-1)
			if newDep.Spec.Replicas != nil {
				newRep = *newDep.Spec.Replicas
			}
			return oldRep != newRep
		},
	}
	servicePredicate := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSvc, ok1 := e.ObjectOld.(*corev1.Service)
			newSvc, ok2 := e.ObjectNew.(*corev1.Service)
			if !ok1 || !ok2 {
				return false
			}
			return !maps.Equal(oldSvc.Labels, newSvc.Labels) ||
				!equality.Semantic.DeepEqual(oldSvc.Spec.Ports, newSvc.Spec.Ports) ||
				!maps.Equal(oldSvc.Spec.Selector, newSvc.Spec.Selector)
		},
	}
	secretPredicate := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSec, ok1 := e.ObjectOld.(*corev1.Secret)
			newSec, ok2 := e.ObjectNew.(*corev1.Secret)
			if !ok1 || !ok2 {
				return false
			}
			return oldSec.Type != newSec.Type ||
				!bytes.Equal(oldSec.Data[corev1.BasicAuthPasswordKey], newSec.Data[corev1.BasicAuthPasswordKey])
		},
	}
	pvcPredicate := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return false
			}
			return oldPVC.Generation != newPVC.Generation ||
				oldPVC.DeletionTimestamp.IsZero() != newPVC.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldPVC.Labels, newPVC.Labels) ||
				oldPVC.Annotations[v1.AnnotationReadOnly] != newPVC.Annotations[v1.AnnotationReadOnly] ||
				oldPVC.Annotations[v1.AnnotationSubPath] != newPVC.Annotations[v1.AnnotationSubPath]
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.FileServer{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(deploymentPredicate)).
		Owns(&corev1.Service{}, builder.WithPredicates(servicePredicate)).
		Owns(&gwv1.HTTPRoute{}, builder.WithPredicates(httpRouteWatchPredicate())).
		Owns(&corev1.Secret{}, builder.WithPredicates(secretPredicate)).
		Watches(&corev1.PersistentVolumeClaim{}, byPVC, builder.WithPredicates(pvcPredicate)).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(
			configMapChangedPredicate(r.Config.Namespace, r.Config.ConfigMapName()))).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: defaultMaxConcurrentReconciles}).
		Named("fileserver").
		Complete(r)
}

func httpRouteWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRoute, ok1 := e.ObjectOld.(*gwv1.HTTPRoute)
			newRoute, ok2 := e.ObjectNew.(*gwv1.HTTPRoute)
			if !ok1 || !ok2 {
				return false
			}
			return oldRoute.Generation != newRoute.Generation ||
				!maps.Equal(oldRoute.Labels, newRoute.Labels) ||
				!maps.Equal(oldRoute.Annotations, newRoute.Annotations)
		},
	}
}
