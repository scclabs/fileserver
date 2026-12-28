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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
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
)

// BackendReconciler deletes isolated backend Pods that are idle, outdated or
// no longer wanted. Reconcile requests name the backend Pod.
type BackendReconciler struct {
	client.Client
	Config   *config.Loader
	Backends *backend.Manager
	Metrics  *metrics.Collector
	Shard    Shard
	Now      func() time.Time
}

func (r *BackendReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Resolve compiles the route a backend Pod serves; nil means it is gone.
func Resolve(ctx context.Context, c client.Reader, cfg *config.Config, k route.Key, virtual bool) (*route.Route, error) {
	fs := &v1.FileServer{}
	err := c.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: k.Name}, fs)
	switch {
	case err == nil:
		if virtual || !fs.DeletionTimestamp.IsZero() {
			return nil, nil // an explicit FileServer replaced the virtual one
		}
		rt, err := route.Compile(ctx, cfg, c, fs)
		if err != nil {
			return nil, err
		}
		if rt.Failure == nil && fs.Status.ObservedGeneration == fs.Generation && fs.Status.Phase == v1.FileServerFailed {
			if cond := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady); cond != nil &&
				cond.ObservedGeneration == fs.Generation &&
				(cond.Reason == reasonInvalidCredentials || cond.Reason == reasonHostnameConflict) {
				rt.Failure = &route.Failure{Reason: cond.Reason, Message: cond.Message}
			}
		}
		return rt, nil
	case !apierrors.IsNotFound(err):
		return nil, err
	case !virtual:
		return nil, nil
	}
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: k.Namespace}, ns); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if ns.Labels[v1.LabelAutoFileServer] != labelTrue || !ns.DeletionTimestamp.IsZero() ||
		ns.Status.Phase == corev1.NamespaceTerminating || len(k.Name) <= len(v1.AutoFileServerPrefix) {
		return nil, nil
	}
	claim := k.Name[len(v1.AutoFileServerPrefix):]
	pvc := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: claim}, pvc); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	pv, err := route.BoundPV(ctx, c, pvc)
	if err != nil {
		return nil, err
	}
	return route.CompileVirtual(cfg, pvc, pv), nil
}

// Reconcile implements reconcile.Reconciler.
func (r *BackendReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	pod := &corev1.Pod{}
	if err := r.Get(ctx, req.NamespacedName, pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pod.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	k, ok := backend.Key(pod)
	if !ok {
		return ctrl.Result{}, nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	rt, err := Resolve(ctx, r.Client, cfg, k, pod.Annotations[backend.AnnotationVirtual] == labelTrue)
	if err != nil {
		return ctrl.Result{}, err
	}
	reason := ""
	now := r.now()
	var requeue time.Duration
	switch {
	case rt == nil:
		reason = "orphaned"
	case !rt.Serving():
		reason = "stopped"
	case rt.Mode != v1.ExecutionModeIsolatedPod || len(rt.Mounts) == 0:
		reason = "mode"
	case pod.Annotations[backend.AnnotationConfigHash] != rt.BackendHash:
		reason = "outdated"
	case pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded:
		reason = "terminated"
	case rt.AlwaysOn:
	default:
		last := pod.CreationTimestamp.Time
		for _, t := range []time.Time{route.ParseTime(pod.Annotations[v1.AnnotationLastActive]), rt.Heartbeat} {
			if t.After(last) {
				last = t
			}
		}
		if idle := now.Sub(last); idle >= rt.IdleTimeout {
			reason = "idle"
		} else {
			requeue = rt.IdleTimeout - idle + time.Second
		}
	}
	if reason == "" {
		return ctrl.Result{RequeueAfter: requeue}, nil
	}
	log.Info("Deleting backend pod", "pod", pod.Name, "reason", reason)
	if err := r.Backends.Delete(ctx, pod); err != nil {
		return ctrl.Result{}, err
	}
	if r.Metrics != nil {
		r.Metrics.BackendPodsDeleted.WithLabelValues(reason).Inc()
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the controller.
func (r *BackendReconciler) SetupWithManager(mgr ctrl.Manager) error {
	c := mgr.GetClient()
	podOf := func(ns, name string) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: backend.PodKey(route.Key{Namespace: ns, Name: name})}}
	}
	byFS := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		return podOf(o.GetNamespace(), o.GetName())
	})
	podsInNS := func(ctx context.Context, ns string) []reconcile.Request {
		list := &corev1.PodList{}
		if err := c.List(ctx, list, client.InNamespace(ns)); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	}
	byNS := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		ns := o.GetNamespace()
		if ns == "" {
			ns = o.GetName()
		}
		return podsInNS(ctx, ns)
	})
	byConfig := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o.GetNamespace() != r.Config.Namespace || o.GetName() != r.Config.ConfigMapName() {
			return nil
		}
		r.Config.Invalidate()
		list := &corev1.PodList{}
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
	shard := r.Shard.predicate()
	nsAutoChanged := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return r.Shard.Owns(e.Object.GetName()) && e.Object.GetLabels()[v1.LabelAutoFileServer] == labelTrue
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return r.Shard.Owns(e.ObjectNew.GetName()) &&
				(e.ObjectOld.GetLabels()[v1.LabelAutoFileServer] != e.ObjectNew.GetLabels()[v1.LabelAutoFileServer] ||
					e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero())
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return r.Shard.Owns(e.Object.GetName())
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("backend").
		For(&corev1.Pod{}, builder.WithPredicates(shard, backendPodChanged())).
		Watches(&v1.FileServer{}, byFS, builder.WithPredicates(shard, backendFSChanged())).
		Watches(&corev1.PersistentVolumeClaim{}, byNS, builder.WithPredicates(shard, pvcSpecChanged())).
		Watches(&corev1.PersistentVolume{}, r.backendPVHandler(podsInNS)).
		Watches(&corev1.Namespace{}, byNS, builder.WithPredicates(nsAutoChanged)).
		Watches(&corev1.ConfigMap{}, byConfig).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: maxConcurrent}).
		Complete(r)
}

func backendPodChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return true
			}
			return oldPod.DeletionTimestamp.IsZero() != newPod.DeletionTimestamp.IsZero() ||
				oldPod.Annotations[backend.AnnotationConfigHash] != newPod.Annotations[backend.AnnotationConfigHash] ||
				(oldPod.Status.Phase != newPod.Status.Phase &&
					(newPod.Status.Phase == corev1.PodFailed || newPod.Status.Phase == corev1.PodSucceeded))
		},
	}
}

func backendFSChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*v1.FileServer)
			n, ok2 := e.ObjectNew.(*v1.FileServer)
			if !ok1 || !ok2 {
				return true
			}
			return o.Generation != n.Generation ||
				o.Annotations[v1.AnnotationLastActive] != n.Annotations[v1.AnnotationLastActive] ||
				o.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() ||
				(n.Status.Phase == v1.FileServerFailed && o.Status.Phase != v1.FileServerFailed)
		},
	}
}

func (r *BackendReconciler) backendPVHandler(podsInNS func(context.Context, string) []reconcile.Request) handler.EventHandler {
	enqueue := func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request], ref *corev1.ObjectReference) {
		if ref == nil || ref.Namespace == "" || !r.Shard.Owns(ref.Namespace) {
			return
		}
		for _, req := range podsInNS(ctx, ref.Namespace) {
			q.Add(req)
		}
	}
	return handler.TypedFuncs[client.Object, reconcile.Request]{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, q, e.Object.(*corev1.PersistentVolume).Spec.ClaimRef)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			o, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			n, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 || !pvChanged(o, n) {
				return
			}
			enqueue(ctx, q, o.Spec.ClaimRef)
			enqueue(ctx, q, n.Spec.ClaimRef)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, q, e.Object.(*corev1.PersistentVolume).Spec.ClaimRef)
		},
	}
}

// VirtualWakeReconciler starts the backend Pod of a virtual per-claim file
// server when a client heartbeat lands on its PersistentVolumeClaim.
type VirtualWakeReconciler struct {
	client.Client
	Config   *config.Loader
	Backends *backend.Manager
	Shard    Shard
	Now      func() time.Time
}

// Reconcile implements reconcile.Reconciler (requests name the claim).
func (r *VirtualWakeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	k := route.Key{Namespace: req.Namespace, Name: route.VirtualName(req.Name)}
	rt, err := Resolve(ctx, r.Client, cfg, k, true)
	if err != nil || rt == nil || !rt.Serving() || rt.Mode != v1.ExecutionModeIsolatedPod {
		return ctrl.Result{}, err
	}
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	if !wantsBackend(rt, now) {
		return ctrl.Result{}, nil
	}
	pod := &corev1.Pod{}
	if err := r.Get(ctx, backend.PodKey(k), pod); err == nil &&
		pod.DeletionTimestamp.IsZero() &&
		pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded &&
		pod.Annotations[backend.AnnotationConfigHash] == rt.BackendHash &&
		pod.Annotations[backend.AnnotationOwner] == rt.Name {
		return ctrl.Result{}, nil
	}
	if _, err := r.Backends.Ensure(ctx, cfg, rt); err != nil {
		if backend.IsReplacing(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		if isNamespaceTerminating(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the controller.
func (r *VirtualWakeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	heartbeat := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetAnnotations()[v1.AnnotationLastActive] != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			n := e.ObjectNew.GetAnnotations()[v1.AnnotationLastActive]
			return n != "" && n != e.ObjectOld.GetAnnotations()[v1.AnnotationLastActive]
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("virtualwake").
		For(&corev1.PersistentVolumeClaim{}, builder.WithPredicates(r.Shard.predicate(), heartbeat)).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}
