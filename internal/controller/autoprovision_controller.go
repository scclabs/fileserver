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
	"maps"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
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
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/route"
)

// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers,verbs=create

// AutoProvisionReconciler creates a default FileServer CR in namespaces that
// match config.autoProvision.namespaceSelector. It strictly implements
// create-if-not-exists so administrator edits to the created FileServer are
// never overwritten.
type AutoProvisionReconciler struct {
	client.Client
	Config            *config.Loader
	Recorder          events.EventRecorder
	Shard             Shard
	OperatorNamespace string
}

// Reconcile inspects one namespace (req.Name) and creates the configured
// FileServer CR if eligible and not already present.
func (r *AutoProvisionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !r.Shard.Owns(req.Name) {
		return ctrl.Result{}, nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ap := cfg.AutoProvision
	if !ap.Enabled {
		return ctrl.Result{}, nil
	}

	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: req.Name}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !ap.MatchesNamespace(ns, r.OperatorNamespace) {
		return ctrl.Result{}, nil
	}

	existing := &v1.FileServer{}
	err = r.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: ap.Name}, existing)
	if err == nil {
		// Create-if-not-exists: never overwrite an existing FileServer.
		return ctrl.Result{}, nil
	}
	if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	if ap.Lazy() {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := r.List(ctx, pvcs, client.InNamespace(ns.Name)); err != nil {
			return ctrl.Result{}, err
		}
		hasEligible := false
		for i := range pvcs.Items {
			if route.AutoServable(cfg, &pvcs.Items[i]) {
				hasEligible = true
				break
			}
		}
		if !hasEligible {
			return ctrl.Result{}, nil
		}
	}

	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ap.Name,
			Namespace: ns.Name,
			Labels: map[string]string{
				v1.LabelManagedBy: v1.ManagedByAutoProvision,
			},
		},
		Spec: ap.BuildSpec(cfg),
	}
	if err := r.Create(ctx, fs); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	logf.FromContext(ctx).Info("Auto-provisioned FileServer", "namespace", ns.Name, "name", fs.Name)
	if r.Recorder != nil {
		r.Recorder.Eventf(fs, nil, corev1.EventTypeNormal, "AutoProvisioned", "AutoProvisioned",
			"Auto-provisioned default FileServer for namespace %s", ns.Name)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the auto-provision controller with the manager.
func (r *AutoProvisionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	nsPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return r.Shard.Owns(e.Object.GetName())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !r.Shard.Owns(e.ObjectNew.GetName()) {
				return false
			}
			o, ok1 := e.ObjectOld.(*corev1.Namespace)
			n, ok2 := e.ObjectNew.(*corev1.Namespace)
			if !ok1 || !ok2 {
				return true
			}
			return !maps.Equal(o.Labels, n.Labels) ||
				o.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() ||
				o.Status.Phase != n.Status.Phase
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool { return r.Shard.Owns(e.Object.GetName()) },
	}

	pvcToNS := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if !r.Shard.Owns(o.GetNamespace()) {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetNamespace()}}}
	})

	configToNS := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o.GetNamespace() != r.Config.Namespace || o.GetName() != r.Config.ConfigMapName() {
			return nil
		}
		r.Config.Invalidate()
		nsList := &corev1.NamespaceList{}
		if err := r.List(ctx, nsList); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(nsList.Items))
		for i := range nsList.Items {
			name := nsList.Items[i].Name
			if r.Shard.Owns(name) {
				out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
			}
		}
		return out
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("autoprovision").
		For(&corev1.Namespace{}, builder.WithPredicates(nsPred)).
		Watches(&corev1.PersistentVolumeClaim{}, pvcToNS, builder.WithPredicates(r.Shard.predicate(), pvcSpecChanged())).
		Watches(&corev1.ConfigMap{}, configToNS).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: maxConcurrent}).
		Complete(r)
}
