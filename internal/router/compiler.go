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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/route"
)

// Compiler keeps the Index in sync with the cluster. It reconciles whole
// namespaces (request name = namespace) and runs on every replica.
type Compiler struct {
	Client client.Client
	Config *config.Loader
	Index  *Index
	// ConfigName and ConfigNamespace identify the operator ConfigMap.
	ConfigName, ConfigNamespace string
}

// CompileNamespace compiles every explicit and virtual route of ns.
func CompileNamespace(ctx context.Context, cfg *config.Config, rd client.Reader, ns string) ([]*route.Route, error) {
	list := &v1.FileServerList{}
	if err := rd.List(ctx, list, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	var out []*route.Route
	explicit := make(map[string]bool, len(list.Items))
	for i := range list.Items {
		fs := &list.Items[i]
		if !fs.DeletionTimestamp.IsZero() {
			continue
		}
		explicit[fs.Name] = true
		r, err := route.Compile(ctx, cfg, rd, fs)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	nsObj := &corev1.Namespace{}
	if err := rd.Get(ctx, types.NamespacedName{Name: ns}, nsObj); err != nil {
		if apierrors.IsNotFound(err) {
			return out, nil
		}
		return nil, err
	}
	if nsObj.Labels[v1.LabelAutoFileServer] != "true" || !nsObj.DeletionTimestamp.IsZero() {
		return out, nil
	}
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := rd.List(ctx, pvcs, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if explicit[route.VirtualName(pvc.Name)] || !route.AutoServable(cfg, pvc) {
			continue
		}
		var pv *corev1.PersistentVolume
		if pvc.Spec.VolumeName != "" {
			p := &corev1.PersistentVolume{}
			if err := rd.Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, p); err == nil {
				if ref := p.Spec.ClaimRef; ref != nil && ref.Namespace == ns && ref.Name == pvc.Name {
					pv = p
				}
			} else if !apierrors.IsNotFound(err) {
				return nil, err
			}
		}
		if r := route.CompileVirtual(cfg, pvc, pv); r != nil {
			out = append(out, r)
		}
	}
	return out, nil
}

// Reconcile recompiles one namespace.
func (c *Compiler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	cfg, err := c.Config.Get(ctx)
	if err != nil {
		return reconcile.Result{}, err
	}
	routes, err := CompileNamespace(ctx, cfg, c.Client, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}
	c.Index.Replace(req.Name, routes)
	return reconcile.Result{}, nil
}

// CompileAll compiles every namespace synchronously (used before serving).
func (c *Compiler) CompileAll(ctx context.Context) error {
	cfg, err := c.Config.Get(ctx)
	if err != nil {
		return err
	}
	for _, ns := range c.allNamespaces(ctx) {
		routes, err := CompileNamespace(ctx, cfg, c.Client, ns)
		if err != nil {
			return err
		}
		c.Index.Replace(ns, routes)
	}
	return nil
}

func (c *Compiler) allNamespaces(ctx context.Context) []string {
	seen := map[string]bool{}
	for _, ns := range c.Index.Namespaces() {
		seen[ns] = true
	}
	nsList := &corev1.NamespaceList{}
	if err := c.Client.List(ctx, nsList); err == nil {
		for i := range nsList.Items {
			if nsList.Items[i].Labels[v1.LabelAutoFileServer] == "true" {
				seen[nsList.Items[i].Name] = true
			}
		}
	}
	fsList := &v1.FileServerList{}
	if err := c.Client.List(ctx, fsList); err == nil {
		for i := range fsList.Items {
			seen[fsList.Items[i].Namespace] = true
		}
	}
	out := make([]string, 0, len(seen))
	for ns := range seen {
		out = append(out, ns)
	}
	return out
}

func nsRequest(ns string) []reconcile.Request {
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: ns}}}
}

// SetupWithManager registers the compiler; it does not need leader election.
func (c *Compiler) SetupWithManager(mgr ctrl.Manager) error {
	byNS := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		return nsRequest(o.GetNamespace())
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("router").
		WithOptions(controller.Options{NeedLeaderElection: new(false), MaxConcurrentReconciles: 4}).
		Watches(&v1.FileServer{}, byNS).
		Watches(&corev1.PersistentVolumeClaim{}, byNS).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request { return nsRequest(o.GetName()) }),
			builder.WithPredicates(predicate.LabelChangedPredicate{})).
		Watches(&corev1.PersistentVolume{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				pv, ok := o.(*corev1.PersistentVolume)
				if !ok || pv.Spec.ClaimRef == nil {
					return nil
				}
				return nsRequest(pv.Spec.ClaimRef.Namespace)
			})).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, o client.Object) []reconcile.Request {
				if o.GetNamespace() != c.ConfigNamespace || o.GetName() != c.Config.ConfigMapName() {
					return nil
				}
				c.Config.Invalidate()
				var reqs []reconcile.Request
				for _, ns := range c.allNamespaces(ctx) {
					reqs = append(reqs, nsRequest(ns)...)
				}
				return reqs
			})).
		Complete(c)
}
