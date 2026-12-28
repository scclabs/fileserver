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

// Package controller reconciles FileServer status, credentials and the
// lifecycle of isolated backend Pods. Serving is done by the router.
package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/metrics"
	"github.com/scclabs/fileserver/internal/route"
	"github.com/scclabs/fileserver/internal/router"
)

const (
	idxFileServerHostname = "spec.hostname"
	idxFileServerSecret   = "spec.credentialsSecretRef"
	idxFileServerClaim    = "spec.mounts.claimName"
	claimIndexWildcard    = "*"
	// lastActiveGranularity throttles status.lastActiveTime updates from Pod activity.
	lastActiveGranularity = time.Minute
	maxConcurrent         = 16
)

// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers,verbs=get;list;watch
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete;patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims;persistentvolumes;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=create
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create

// Shard selects the namespaces one controller replica owns.
type Shard struct {
	Count, Index int
}

// Owns reports whether namespace ns belongs to the shard.
func (s Shard) Owns(ns string) bool {
	if s.Count <= 1 {
		return true
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(ns))
	return int(h.Sum32()%uint32(s.Count)) == s.Index
}

func (s Shard) predicate() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(o client.Object) bool {
		if o.GetNamespace() == "" { // cluster-scoped: namespaces and volumes
			return true
		}
		return s.Owns(o.GetNamespace())
	})
}

// labelTrue is the value of the operator's boolean labels and annotations.
const (
	labelTrue                = "true"
	reasonInvalidCredentials = "InvalidCredentialsSecret"
	reasonHostnameConflict   = "HostnameConflict"
)

// FileServerReconciler maintains FileServer status, the managed credentials
// Secret, and wakes isolated backend Pods on client heartbeats.
type FileServerReconciler struct {
	client.Client
	APIReader client.Reader
	Config    *config.Loader
	Backends  *backend.Manager
	Recorder  events.EventRecorder
	Metrics   *metrics.Collector
	Shard     Shard
	Now       func() time.Time
}

func (r *FileServerReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *FileServerReconciler) event(fs *v1.FileServer, typ, reason, note string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(fs, nil, typ, reason, reason, note, args...)
	}
}

// Reconcile implements reconcile.Reconciler.
func (r *FileServerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	fs := &v1.FileServer{}
	if err := r.Get(ctx, req.NamespacedName, fs); err != nil {
		if apierrors.IsNotFound(err) {
			r.Metrics.SetPhase(req.String(), "")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !fs.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: fs.Namespace}, ns); err == nil &&
		(!ns.DeletionTimestamp.IsZero() || ns.Status.Phase == corev1.NamespaceTerminating) {
		return ctrl.Result{}, nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	rt, err := route.Compile(ctx, cfg, r.Client, fs)
	if err != nil {
		return ctrl.Result{}, err
	}
	if rt.Failure == nil && fs.Spec.Hostname != "" {
		if winner, err := r.hostnameWinner(ctx, fs); err != nil {
			return ctrl.Result{}, err
		} else if winner != "" {
			rt.Failure = &route.Failure{Reason: reasonHostnameConflict,
				Message: fmt.Sprintf("hostname %s is already served by %s", fs.Spec.Hostname, winner)}
		}
	}
	secret := ""
	if rt.Failure == nil && rt.AuthMode == v1.AuthModeBasic {
		if secret, err = r.reconcileCredentials(ctx, fs, rt); err != nil {
			if isNamespaceTerminating(err) {
				return ctrl.Result{}, nil
			}
			if f, ok := err.(*failure); ok {
				rt.Failure = &route.Failure{Reason: f.reason, Message: f.msg}
			} else {
				return ctrl.Result{}, err
			}
		}
	}

	now := r.now()
	pod := &corev1.Pod{}
	hasPod := false
	if rt.Mode == v1.ExecutionModeIsolatedPod {
		if err := r.Get(ctx, backend.PodKey(rt.Key), pod); err == nil {
			hasPod = pod.Annotations[backend.AnnotationOwner] == rt.Name
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
	result, err := r.wakeBackend(ctx, cfg, fs, rt, pod, &hasPod, now)
	if err != nil {
		if isNamespaceTerminating(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	origFS := fs.DeepCopy()
	r.computeStatus(fs, rt, secret, hasPod, pod)
	if fs.Status.Phase == v1.FileServerFailed && origFS.Status.Phase != v1.FileServerFailed {
		r.event(fs, corev1.EventTypeWarning, rt.Failure.Reason, "%s", rt.Failure.Message)
	}
	r.Metrics.SetPhase(req.String(), fs.Status.Phase)
	if !equality.Semantic.DeepEqual(origFS.Status, fs.Status) {
		if err := r.Status().Patch(ctx, fs, client.MergeFrom(origFS)); err != nil {
			return ctrl.Result{}, err
		}
	}
	return result, nil
}

// wakeBackend starts (or replaces) the backend Pod of an isolated file
// server a heartbeat or alwaysOn asks for; pod is updated in place.
func (r *FileServerReconciler) wakeBackend(ctx context.Context, cfg *config.Config, fs *v1.FileServer,
	rt *route.Route, pod *corev1.Pod, hasPod *bool, now time.Time) (ctrl.Result, error) {
	if !rt.Serving() || rt.Mode != v1.ExecutionModeIsolatedPod || len(rt.Mounts) == 0 {
		return ctrl.Result{}, nil
	}
	if !wantsBackend(rt, now) {
		return ctrl.Result{}, nil
	}
	if *hasPod && pod.DeletionTimestamp.IsZero() &&
		pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded &&
		pod.Annotations[backend.AnnotationConfigHash] == rt.BackendHash {
		return ctrl.Result{}, nil
	}
	created, err := r.Backends.Ensure(ctx, cfg, rt)
	if backend.IsReplacing(err) {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	*pod, *hasPod = *created, true
	logf.FromContext(ctx).Info("Started backend pod", "pod", created.Name)
	r.event(fs, corev1.EventTypeNormal, "BackendStarted", "Started backend pod %s", created.Name)
	return ctrl.Result{}, nil
}

// wantsBackend reports whether a heartbeat (or alwaysOn) asks for a running backend.
func wantsBackend(rt *route.Route, now time.Time) bool {
	if rt.AlwaysOn {
		return true
	}
	return !rt.Heartbeat.IsZero() && now.Before(rt.Heartbeat.Add(rt.IdleTimeout))
}

type failure struct{ reason, msg string }

func (f *failure) Error() string { return f.msg }

func isNamespaceTerminating(err error) bool {
	if !apierrors.IsForbidden(err) {
		return false
	}
	if se, ok := errors.AsType[*apierrors.StatusError](err); ok && se.ErrStatus.Details != nil {
		for _, c := range se.ErrStatus.Details.Causes {
			if c.Type == corev1.NamespaceTerminatingCause {
				return true
			}
		}
	}
	return strings.Contains(err.Error(), "because it is being terminated")
}

// hostnameWinner returns the earlier file server owning fs's custom hostname, or "".
func (r *FileServerReconciler) hostnameWinner(ctx context.Context, fs *v1.FileServer) (string, error) {
	list := &v1.FileServerList{}
	if err := r.List(ctx, list, client.MatchingFields{idxFileServerHostname: strings.ToLower(fs.Spec.Hostname)}); err != nil {
		return "", err
	}
	for i := range list.Items {
		o := &list.Items[i]
		if o.UID == fs.UID || !o.DeletionTimestamp.IsZero() {
			continue
		}
		if c := o.CreationTimestamp.Compare(fs.CreationTimestamp.Time); c < 0 ||
			(c == 0 && (o.Namespace < fs.Namespace || (o.Namespace == fs.Namespace && o.Name < fs.Name))) {
			return o.Namespace + "/" + o.Name, nil
		}
	}
	return "", nil
}

// reconcileCredentials validates the referenced Secret or creates the managed one.
func (r *FileServerReconciler) reconcileCredentials(ctx context.Context, fs *v1.FileServer, rt *route.Route) (string, error) {
	key := types.NamespacedName{Namespace: fs.Namespace, Name: rt.CredentialsSecret}
	s := &corev1.Secret{}
	err := r.Get(ctx, key, s)
	if err == nil {
		if !rt.ManagedCredentials || metav1.IsControlledBy(s, fs) || len(s.OwnerReferences) == 0 ||
			isVirtualCredentialsSecret(ctx, r.Client, fs.Namespace, fs.Name, s) {
			if _, perr := router.ParseCredentials(s); perr != nil {
				return "", &failure{reasonInvalidCredentials, perr.Error()}
			}
			return s.Name, nil
		}
		return "", &failure{reasonInvalidCredentials, fmt.Sprintf("secret %s is owned by another object", key.Name)}
	}
	if !apierrors.IsNotFound(err) {
		return "", err
	}
	if !rt.ManagedCredentials {
		return "", &failure{reasonInvalidCredentials, fmt.Sprintf(
			"secret %s must exist, have type %s and carry the label %s=true",
			key.Name, corev1.SecretTypeBasicAuth, v1.LabelAllowCredentials)}
	}
	created, err := CreateCredentials(ctx, r.Client, r.APIReader, fs.Namespace, key.Name, ownerOf(fs))
	if err != nil {
		if f, ok := err.(*failure); ok {
			return "", f
		}
		return "", err
	}
	if created {
		r.event(fs, corev1.EventTypeNormal, "SecretCreated", "Created credentials Secret %s", key.Name)
	}
	return key.Name, nil
}

// isVirtualCredentialsSecret reports whether s is the managed Basic credentials
// Secret lazily created for the virtual file server pvc-<claim> that fsName
// takes over.
func isVirtualCredentialsSecret(ctx context.Context, rd client.Reader, ns, fsName string, s *corev1.Secret) bool {
	claim, ok := strings.CutPrefix(fsName, v1.AutoFileServerPrefix)
	if !ok || claim == "" {
		return false
	}
	if s.Labels[backend.LabelManagedBy] != backend.ManagedBy ||
		s.Labels[v1.LabelAllowCredentials] != labelTrue ||
		metav1.GetControllerOf(s) != nil ||
		len(s.OwnerReferences) != 1 {
		return false
	}
	ref := s.OwnerReferences[0]
	if ref.Kind != "PersistentVolumeClaim" || ref.Name != claim {
		return false
	}
	if rd != nil {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := rd.Get(ctx, types.NamespacedName{Namespace: ns, Name: claim}, pvc); err == nil && pvc.UID != "" {
			return ref.UID == pvc.UID
		}
	}
	return true
}

func ownerOf(fs *v1.FileServer) *metav1.OwnerReference {
	return &metav1.OwnerReference{
		APIVersion: v1.SchemeGroupVersion.String(), Kind: "FileServer", Name: fs.Name, UID: fs.UID,
		Controller: new(true), BlockOwnerDeletion: new(false),
	}
}

// CreateCredentials creates a random Basic credentials Secret; it reports
// false when an equivalent Secret already exists. A foreign Secret of the
// same name is an error.
func CreateCredentials(ctx context.Context, c client.Client, apiReader client.Reader, ns, name string, owner *metav1.OwnerReference) (bool, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return false, err
	}
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: ns,
			Labels: map[string]string{
				backend.LabelManagedBy: backend.ManagedBy, v1.LabelAllowCredentials: labelTrue,
			},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte(router.DefaultUser),
			corev1.BasicAuthPasswordKey: []byte(hex.EncodeToString(b)),
		},
	}
	if owner != nil {
		s.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	err := c.Create(ctx, s)
	if err == nil {
		return true, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return false, err
	}
	// The cache only holds released Secrets: look at the real object.
	rd := apiReader
	if rd == nil {
		rd = c
	}
	cur := &corev1.Secret{}
	if err := rd.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, cur); err != nil {
		return false, err
	}
	if cur.Labels[v1.LabelAllowCredentials] != labelTrue || cur.Type != corev1.SecretTypeBasicAuth {
		return false, &failure{reasonInvalidCredentials, fmt.Sprintf(
			"secret %s already exists but is not a %s Secret labelled %s=true", name, corev1.SecretTypeBasicAuth, v1.LabelAllowCredentials)}
	}
	if owner != nil && len(cur.OwnerReferences) > 0 {
		owned := false
		for _, ref := range cur.OwnerReferences {
			if ref.UID == owner.UID {
				owned = true
				break
			}
		}
		if !owned && owner.Kind == "FileServer" && isVirtualCredentialsSecret(ctx, rd, ns, owner.Name, cur) {
			owned = true
		}
		if !owned {
			return false, &failure{reasonInvalidCredentials, fmt.Sprintf("secret %s is owned by another object", name)}
		}
	}
	if _, perr := router.ParseCredentials(cur); perr != nil {
		return false, &failure{reasonInvalidCredentials, perr.Error()}
	}
	return false, nil
}

func (r *FileServerReconciler) computeStatus(fs *v1.FileServer, rt *route.Route, secret string, hasPod bool, pod *corev1.Pod) {
	st := &fs.Status
	st.ObservedGeneration = fs.Generation
	st.ExecutionMode = rt.Mode
	st.Secret = secret
	st.SkippedVolumes = rt.Skipped
	st.Volumes = nil
	for _, m := range rt.Mounts {
		st.Volumes = append(st.Volumes, m.Name)
	}
	st.URL = ""
	if rt.Failure == nil {
		st.URL = rt.URL
	}

	last := rt.Heartbeat.Truncate(time.Second)
	fromHeartbeat := !last.IsZero()
	if hasPod {
		if t := route.ParseTime(pod.Annotations[v1.AnnotationLastActive]).Truncate(time.Second); t.After(last) {
			last = t
			fromHeartbeat = false
		}
	}
	if !last.IsZero() {
		prev := time.Time{}
		if st.LastActiveTime != nil {
			prev = st.LastActiveTime.Time
		}
		// Heartbeats are exact; Pod activity only moves status once a minute.
		// Never move LastActiveTime backwards when a Pod is deleted.
		if (fromHeartbeat && last.After(prev)) || last.Sub(prev) >= lastActiveGranularity {
			st.LastActiveTime = &metav1.Time{Time: last}
		}
	}

	cond := metav1.Condition{Type: v1.ConditionReady, ObservedGeneration: fs.Generation}
	switch {
	case rt.Failure != nil:
		st.Phase = v1.FileServerFailed
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, rt.Failure.Reason, rt.Failure.Message
	case rt.Suspended:
		st.Phase = v1.FileServerIdle
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Suspended", "spec.suspend is true"
	case len(rt.Mounts) == 0:
		st.Phase = v1.FileServerIdle
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "NoVolumes", "no volume is served"
	case rt.Mode == v1.ExecutionModeShared:
		st.Phase = v1.FileServerReady
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "Serving", "served by the shared router"
	case !hasPod:
		st.Phase = v1.FileServerIdle
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "Idle", "a backend pod starts on the first request"
	default:
		if _, ok := backend.Ready(pod); ok {
			st.Phase = v1.FileServerReady
			cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "Serving", "backend pod is ready"
		} else {
			st.Phase = v1.FileServerStarting
			cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Starting", podDiagnosis(pod)
		}
	}
	meta.SetStatusCondition(&st.Conditions, cond)
}

// podDiagnosis explains why a backend Pod is not ready yet.
func podDiagnosis(pod *corev1.Pod) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Message != "" {
			return "unschedulable: " + c.Message
		}
	}
	for _, s := range pod.Status.ContainerStatuses {
		if w := s.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" {
			return fmt.Sprintf("%s: %s", w.Reason, w.Message)
		}
	}
	return "backend pod is starting"
}

// SetupWithManager registers the controller.
func (r *FileServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := registerFileServerIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	c := mgr.GetClient()
	shard := r.Shard.predicate()
	return ctrl.NewControllerManagedBy(mgr).
		Named("fileserver").
		For(&v1.FileServer{}, builder.WithPredicates(shard, predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Watches(&v1.FileServer{}, r.hostnameHandler(c)).
		Watches(&corev1.Secret{}, secretHandler(c), builder.WithPredicates(shard)).
		Watches(&corev1.Pod{}, podHandler(), builder.WithPredicates(shard, podChanged())).
		Watches(&corev1.PersistentVolumeClaim{}, pvcHandler(c), builder.WithPredicates(shard, pvcSpecChanged())).
		Watches(&corev1.PersistentVolume{}, r.pvHandler(c)).
		Watches(&corev1.ConfigMap{}, r.configHandler(c)).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: maxConcurrent}).
		Complete(r)
}

func registerFileServerIndexes(ctx context.Context, idx client.FieldIndexer) error {
	if err := idx.IndexField(ctx, &v1.FileServer{}, idxFileServerHostname, func(o client.Object) []string {
		if h := o.(*v1.FileServer).Spec.Hostname; h != "" {
			return []string{strings.ToLower(h)}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := idx.IndexField(ctx, &v1.FileServer{}, idxFileServerSecret, func(o client.Object) []string {
		fs := o.(*v1.FileServer)
		if fs.Spec.CredentialsSecretRef != nil {
			return []string{fs.Spec.CredentialsSecretRef.Name}
		}
		return []string{config.SecretName(fs.Name)}
	}); err != nil {
		return err
	}
	return idx.IndexField(ctx, &v1.FileServer{}, idxFileServerClaim, func(o client.Object) []string {
		fs := o.(*v1.FileServer)
		if len(fs.Spec.Mounts) == 0 {
			return []string{claimIndexWildcard}
		}
		seen := make(map[string]struct{}, len(fs.Spec.Mounts))
		keys := make([]string, 0, len(fs.Spec.Mounts))
		for _, m := range fs.Spec.Mounts {
			if _, ok := seen[m.ClaimName]; !ok {
				seen[m.ClaimName] = struct{}{}
				keys = append(keys, m.ClaimName)
			}
		}
		return keys
	})
}

func fileServersByClaim(ctx context.Context, c client.Client, ns, claim string) []reconcile.Request {
	var out []reconcile.Request
	seen := map[types.NamespacedName]struct{}{}
	for _, key := range []string{claim, claimIndexWildcard} {
		if key == "" {
			continue
		}
		list := &v1.FileServerList{}
		if err := c.List(ctx, list, client.InNamespace(ns), client.MatchingFields{idxFileServerClaim: key}); err != nil {
			continue
		}
		for i := range list.Items {
			nn := client.ObjectKeyFromObject(&list.Items[i])
			if _, ok := seen[nn]; !ok {
				seen[nn] = struct{}{}
				out = append(out, reconcile.Request{NamespacedName: nn})
			}
		}
	}
	return out
}

func secretHandler(c client.Client) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		list := &v1.FileServerList{}
		if err := c.List(ctx, list, client.InNamespace(o.GetNamespace()),
			client.MatchingFields{idxFileServerSecret: o.GetName()}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	})
}

func podHandler() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetAnnotations()[backend.AnnotationVirtual] == labelTrue {
			return nil
		}
		k, ok := backend.Key(o.(*corev1.Pod))
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: k.Namespace, Name: k.Name}}}
	})
}

func pvcHandler(c client.Client) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		return fileServersByClaim(ctx, c, o.GetNamespace(), o.GetName())
	})
}

func (r *FileServerReconciler) pvHandler(c client.Client) handler.EventHandler {
	enqueueRef := func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request], ref *corev1.ObjectReference) {
		if ref == nil || ref.Namespace == "" || !r.Shard.Owns(ref.Namespace) {
			return
		}
		for _, req := range fileServersByClaim(ctx, c, ref.Namespace, ref.Name) {
			q.Add(req)
		}
	}
	return handler.TypedFuncs[client.Object, reconcile.Request]{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueRef(ctx, q, e.Object.(*corev1.PersistentVolume).Spec.ClaimRef)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			o, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			n, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 || !pvChanged(o, n) {
				return
			}
			enqueueRef(ctx, q, o.Spec.ClaimRef)
			enqueueRef(ctx, q, n.Spec.ClaimRef)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueRef(ctx, q, e.Object.(*corev1.PersistentVolume).Spec.ClaimRef)
		},
	}
}

func (r *FileServerReconciler) hostnameHandler(c client.Client) handler.EventHandler {
	contenders := func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request], hosts ...string) {
		for _, h := range hosts {
			if h == "" {
				continue
			}
			list := &v1.FileServerList{}
			if err := c.List(ctx, list, client.MatchingFields{idxFileServerHostname: strings.ToLower(h)}); err != nil {
				continue
			}
			for i := range list.Items {
				if r.Shard.Owns(list.Items[i].Namespace) {
					q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
				}
			}
		}
	}
	return handler.TypedFuncs[client.Object, reconcile.Request]{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			contenders(ctx, q, e.Object.(*v1.FileServer).Spec.Hostname)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			o, n := e.ObjectOld.(*v1.FileServer), e.ObjectNew.(*v1.FileServer)
			if o.Spec.Hostname != n.Spec.Hostname || !n.DeletionTimestamp.IsZero() {
				contenders(ctx, q, o.Spec.Hostname, n.Spec.Hostname)
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			contenders(ctx, q, e.Object.(*v1.FileServer).Spec.Hostname)
		},
	}
}

func (r *FileServerReconciler) configHandler(c client.Client) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o.GetNamespace() != r.Config.Namespace || o.GetName() != r.Config.ConfigMapName() {
			return nil
		}
		r.Config.Invalidate()
		list := &v1.FileServerList{}
		if err := c.List(ctx, list); err != nil {
			return nil
		}
		var out []reconcile.Request
		for i := range list.Items {
			if r.Shard.Owns(list.Items[i].Namespace) {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
		return out
	})
}

// pvcSpecChanged passes PVC events that can affect mount resolution or binding,
// ignoring heartbeat (last-active) and unrelated status churn.
func pvcSpecChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			n, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return true
			}
			return o.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() ||
				o.Spec.VolumeName != n.Spec.VolumeName ||
				o.Status.Phase != n.Status.Phase ||
				!slices.Equal(o.Spec.AccessModes, n.Spec.AccessModes) ||
				!maps.Equal(o.Labels, n.Labels) ||
				o.Annotations[v1.AnnotationReadOnly] != n.Annotations[v1.AnnotationReadOnly] ||
				o.Annotations[v1.AnnotationSubPath] != n.Annotations[v1.AnnotationSubPath] ||
				o.Annotations[v1.AnnotationAllowRWO] != n.Annotations[v1.AnnotationAllowRWO]
		},
	}
}

func pvChanged(o, n *corev1.PersistentVolume) bool {
	if o.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() || o.Status.Phase != n.Status.Phase {
		return true
	}
	if !equality.Semantic.DeepEqual(o.Spec.ClaimRef, n.Spec.ClaimRef) {
		return true
	}
	return !equality.Semantic.DeepEqual(o.Spec.CSI, n.Spec.CSI)
}

// podChanged passes backend Pod events that change status or activity.
func podChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*corev1.Pod)
			n, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return true
			}
			_, oldReady := backend.Ready(o)
			_, newReady := backend.Ready(n)
			return oldReady != newReady || o.Status.Phase != n.Status.Phase ||
				podDiagnosis(o) != podDiagnosis(n) ||
				o.Annotations[v1.AnnotationLastActive] != n.Annotations[v1.AnnotationLastActive] ||
				!n.DeletionTimestamp.IsZero()
		},
	}
}
