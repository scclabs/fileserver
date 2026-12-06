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
	"maps"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

const (
	// idxFileServerClaim indexes FileServer objects by "<ns>/<claim>" (or "<ns>/*"
	// for auto-discovery) for O(1) PVC watch fan-out.
	idxFileServerClaim = "spec.claimRef"
	// idxPVCAutoServable indexes auto-servable ReadWriteMany PVCs by namespace.
	idxPVCAutoServable = "status.autoServable"
	// idxPVCRWXNamespace indexes ReadWriteMany PVCs by namespace for VolumeReconciler.
	idxPVCRWXNamespace = "spec.rwxNamespace"

	fileServerAnnotationPrefix = "fileserver.scclabs.dev/"
)

// CacheOptions returns controller-runtime cache options tuned for high object
// density: managed-by selectors on operator-owned kinds and Pods, namespace
// scoping on the operator ConfigMap, and field-stripping transforms to minimize
// steady-state heap RSS.
func CacheOptions(configNamespace string) cache.Options {
	managed := labels.SelectorFromSet(labels.Set{
		labelManagedBy: managedBy,
	})
	return cache.Options{
		DefaultTransform: StripCommonMetadataTransform(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Label:     managed,
				Transform: podCacheTransform,
			},
			&corev1.PersistentVolumeClaim{}: {
				Transform: pvcCacheTransform,
			},
			&appsv1.Deployment{}: {
				Label:     managed,
				Transform: deploymentCacheTransform,
			},
			&corev1.Secret{}: {
				Label:     managed,
				Transform: secretCacheTransform,
			},
			&corev1.Service{}: {
				Label:     managed,
				Transform: serviceCacheTransform,
			},
			&gwv1.HTTPRoute{}: {
				Label:     managed,
				Transform: httpRouteCacheTransform,
			},
			&corev1.Namespace{}: {
				Transform: namespaceCacheTransform,
			},
			&corev1.ConfigMap{}: {
				Namespaces: map[string]cache.Config{
					configNamespace: {},
				},
			},
		},
	}
}

// StripCommonMetadataTransform strips ManagedFields and kubectl's
// last-applied-configuration annotation from every cached object.
func StripCommonMetadataTransform() toolscache.TransformFunc {
	return stripCommonMetadata
}

func stripCommonMetadata(obj any) (any, error) {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return obj, nil
	}
	acc.SetManagedFields(nil)
	if anns := acc.GetAnnotations(); len(anns) > 0 {
		if _, ok := anns[corev1.LastAppliedConfigAnnotation]; ok {
			if len(anns) == 1 {
				acc.SetAnnotations(nil)
			} else {
				delete(anns, corev1.LastAppliedConfigAnnotation)
			}
		}
	}
	return obj, nil
}

func podCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	pod.Annotations = nil
	pod.OwnerReferences = nil
	pod.Finalizers = nil
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{Phase: pod.Status.Phase}
	return pod, nil
}

func pvcCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return obj, nil
	}
	pvc.OwnerReferences = nil
	pvc.Finalizers = nil
	if len(pvc.Annotations) > 0 {
		maps.DeleteFunc(pvc.Annotations, func(k, _ string) bool {
			return !strings.HasPrefix(k, fileServerAnnotationPrefix)
		})
		if len(pvc.Annotations) == 0 {
			pvc.Annotations = nil
		}
	}
	pvc.Spec = corev1.PersistentVolumeClaimSpec{
		AccessModes: pvc.Spec.AccessModes,
	}
	pvc.Status = corev1.PersistentVolumeClaimStatus{}
	return pvc, nil
}

func deploymentCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	dep, ok := obj.(*appsv1.Deployment)
	if !ok {
		return obj, nil
	}
	dep.Annotations = nil
	dep.Finalizers = nil
	served := dep.Spec.Template.Annotations[annotationServedVolumes]
	var tmplAnns map[string]string
	if served != "" {
		tmplAnns = map[string]string{annotationServedVolumes: served}
	}
	dep.Spec = appsv1.DeploymentSpec{
		Replicas: dep.Spec.Replicas,
	}
	dep.Spec.Template.Annotations = tmplAnns
	dep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: dep.Status.ObservedGeneration,
		Replicas:           dep.Status.Replicas,
		UpdatedReplicas:    dep.Status.UpdatedReplicas,
		ReadyReplicas:      dep.Status.ReadyReplicas,
	}
	return dep, nil
}

func secretCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	sec, ok := obj.(*corev1.Secret)
	if !ok {
		return obj, nil
	}
	sec.Annotations = nil
	sec.Finalizers = nil
	if len(sec.Data) > 0 {
		pw := sec.Data[corev1.BasicAuthPasswordKey]
		if len(pw) > 0 {
			sec.Data = map[string][]byte{corev1.BasicAuthPasswordKey: pw}
		} else {
			sec.Data = nil
		}
	}
	return sec, nil
}

func serviceCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	svc, ok := obj.(*corev1.Service)
	if !ok {
		return obj, nil
	}
	svc.Annotations = nil
	svc.Finalizers = nil
	svc.Spec = corev1.ServiceSpec{
		Ports:    svc.Spec.Ports,
		Selector: svc.Spec.Selector,
	}
	svc.Status = corev1.ServiceStatus{}
	return svc, nil
}

func httpRouteCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	route, ok := obj.(*gwv1.HTTPRoute)
	if !ok {
		return obj, nil
	}
	route.Annotations = nil
	route.Finalizers = nil
	route.Spec = gwv1.HTTPRouteSpec{}
	route.Status = gwv1.HTTPRouteStatus{}
	return route, nil
}

func namespaceCacheTransform(obj any) (any, error) {
	if _, err := stripCommonMetadata(obj); err != nil {
		return obj, err
	}
	ns, ok := obj.(*corev1.Namespace)
	if !ok {
		return obj, nil
	}
	ns.Annotations = nil
	ns.Finalizers = nil
	if v, exists := ns.Labels[v1.LabelAutoFileServer]; exists {
		ns.Labels = map[string]string{v1.LabelAutoFileServer: v}
	} else {
		ns.Labels = nil
	}
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{}
	return ns, nil
}

func claimIndexKey(ns, claim string) string {
	return ns + "/" + claim
}

func fileServerClaimIndexKeys(obj client.Object) []string {
	fs, ok := obj.(*v1.FileServer)
	if !ok {
		return nil
	}
	if len(fs.Spec.VolumeMounts) == 0 && len(fs.Spec.Volumes) == 0 {
		return []string{claimIndexKey(fs.Namespace, "*")}
	}
	keys := make([]string, 0, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	for i := range fs.Spec.VolumeMounts {
		k := claimIndexKey(fs.Namespace, fs.Spec.VolumeMounts[i].ClaimName)
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	for _, v := range fs.Spec.Volumes {
		k := claimIndexKey(fs.Namespace, v)
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	return keys
}

func pvcAutoServableIndexKey(obj client.Object) []string {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok || !autoServable(pvc) {
		return nil
	}
	return []string{pvc.Namespace}
}

func pvcRWXNamespaceIndexKey(obj client.Object) []string {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok || !slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) {
		return nil
	}
	return []string{pvc.Namespace}
}

func configMapChangedPredicate(ns, name string) predicate.Predicate {
	matches := func(o client.Object) bool {
		return o.GetNamespace() == ns && o.GetName() == name
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return matches(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !matches(e.ObjectNew) {
				return false
			}
			oldCM, ok1 := e.ObjectOld.(*corev1.ConfigMap)
			newCM, ok2 := e.ObjectNew.(*corev1.ConfigMap)
			return !ok1 || !ok2 || oldCM.Data[config.ConfigKey] != newCM.Data[config.ConfigKey]
		},
	}
}
