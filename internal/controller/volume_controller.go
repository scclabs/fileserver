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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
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
)

// VolumeReconciler gives every servable ReadWriteMany claim of a namespace
// labelled fileserver.scclabs.dev/enabled=true its own FileServer, named
// pvc-<claim> and owned by the claim. The FileServer starts idle (zero
// replicas); clients wake it with the last-active heartbeat as usual. It is
// deleted when the claim is deleted, trashed, or opted out, or when the
// namespace label is removed.
type VolumeReconciler struct {
	client.Client
	Config *config.Loader
}

// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch

// AutoFileServerName is the FileServer the operator creates for a claim.
func AutoFileServerName(claim string) string {
	return config.BoundedName(v1.AutoFileServerPrefix+claim, 253)
}

func (r *VolumeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, req.NamespacedName, pvc); err != nil {
		// A deleted claim takes its FileServer along through the owner reference.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: pvc.Namespace}, ns); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	want := ns.Labels[v1.LabelAutoFileServer] == labelTrue && autoServable(pvc)

	key := types.NamespacedName{Namespace: pvc.Namespace, Name: AutoFileServerName(pvc.Name)}
	fs := &v1.FileServer{}
	err := r.Get(ctx, key, fs)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	exists := err == nil
	owned := exists && metav1.IsControlledBy(fs, pvc)
	if exists && !owned {
		// A FileServer of that name that the claim does not own was made by
		// someone else: leave it alone.
		log.V(1).Info("FileServer exists and is not owned by the claim", "fileserver", key.Name)
		return ctrl.Result{}, nil
	}
	if !want {
		if owned {
			log.Info("Deleting the claim's FileServer", "fileserver", key.Name)
			return ctrl.Result{}, client.IgnoreNotFound(r.Delete(ctx, fs))
		}
		return ctrl.Result{}, nil
	}

	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	if owned &&
		len(fs.Spec.Volumes) == 1 && fs.Spec.Volumes[0] == pvc.Name &&
		string(fs.Spec.AuthMode) == cfg.FileServer.DefaultAuthMode &&
		fs.Labels[labelManagedBy] == managedBy {
		return ctrl.Result{}, nil
	}
	// Apply only the fields the operator owns, so client heartbeats
	// (annotations) and other spec fields set by users are kept.
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1.GroupVersion.String(),
		fieldKind:    "FileServer",
		"metadata": map[string]any{
			fieldName:   key.Name,
			"namespace": key.Namespace,
			"labels":    map[string]any{labelManagedBy: managedBy},
			"ownerReferences": []any{map[string]any{
				"apiVersion": "v1", fieldKind: "PersistentVolumeClaim",
				fieldName: pvc.Name, "uid": string(pvc.UID),
				"controller": true, "blockOwnerDeletion": true,
			}},
		},
		fieldSpec: map[string]any{
			"volumes":  []any{pvc.Name},
			"authMode": cfg.FileServer.DefaultAuthMode,
		},
	}}
	if !exists {
		log.Info("Creating a FileServer for the claim", "fileserver", key.Name)
	}
	return ctrl.Result{}, apply(ctx, r.Client, u)
}

// claimOfFileServer maps a FileServer to the claim it is named after: its
// controlling claim, else the claim of name pvc-<claim>.
func claimOfFileServer(_ context.Context, o client.Object) []reconcile.Request {
	claim := ""
	if ref := metav1.GetControllerOf(o); ref != nil && ref.Kind == "PersistentVolumeClaim" && ref.APIVersion == "v1" {
		claim = ref.Name
	} else if rest, ok := strings.CutPrefix(o.GetName(), v1.AutoFileServerPrefix); ok {
		claim = rest
	}
	if claim == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: claim}}}
}

func (r *VolumeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.PersistentVolumeClaim{}, idxPVCRWXNamespace, pvcRWXNamespaceIndexKey); err != nil {
		return err
	}

	// A namespace label change adds or removes the FileServers of all its RWX claims.
	claimsOf := func(ctx context.Context, ns string) []reconcile.Request {
		list := &corev1.PersistentVolumeClaimList{}
		if err := mgr.GetClient().List(ctx, list, client.MatchingFields{idxPVCRWXNamespace: ns}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	}
	byNamespace := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		return claimsOf(ctx, o.GetName())
	})
	// The default auth mode comes from the config, so its changes re-apply
	// the FileServers of every enabled namespace.
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		nss := &corev1.NamespaceList{}
		if err := mgr.GetClient().List(ctx, nss, client.MatchingLabels{v1.LabelAutoFileServer: labelTrue}); err != nil {
			return nil
		}
		var out []reconcile.Request
		for i := range nss.Items {
			out = append(out, claimsOf(ctx, nss.Items[i].Name)...)
		}
		return out
	})

	isRWX := func(o client.Object) bool {
		pvc, ok := o.(*corev1.PersistentVolumeClaim)
		return ok && slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany)
	}
	pvcPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isRWX(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return isRWX(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 || !slices.Contains(newPVC.Spec.AccessModes, corev1.ReadWriteMany) {
				return false
			}
			return oldPVC.Generation != newPVC.Generation ||
				oldPVC.DeletionTimestamp.IsZero() != newPVC.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldPVC.Labels, newPVC.Labels)
		},
	}
	nsPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetLabels()[v1.LabelAutoFileServer] == labelTrue
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object.GetLabels()[v1.LabelAutoFileServer] == labelTrue
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetLabels()[v1.LabelAutoFileServer] != e.ObjectNew.GetLabels()[v1.LabelAutoFileServer]
		},
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolumeClaim{}, builder.WithPredicates(pvcPredicate)).
		// Recreate a FileServer deleted by hand, restore its owned fields, and
		// take over the name once a FileServer the claim does not own is gone.
		Watches(&v1.FileServer{}, handler.EnqueueRequestsFromMapFunc(claimOfFileServer),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.Namespace{}, byNamespace, builder.WithPredicates(nsPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(
			configMapChangedPredicate(r.Config.Namespace, r.Config.ConfigMapName()))).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: defaultMaxConcurrentReconciles}).
		Named("volume").
		Complete(r)
}
