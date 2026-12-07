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
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	// idxFileServerHostname indexes FileServer objects by lowercased spec.hostname.
	idxFileServerHostname = "spec.hostname"
	// idxFileServerSecret indexes FileServer objects by "<ns>/<credentialsSecretRef.name>".
	idxFileServerSecret = "spec.credentialsSecretRef"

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
			&networkingv1.NetworkPolicy{}: {
				Label:     managed,
				Transform: stripCommonMetadata,
			},
			&gwv1.HTTPRoute{}: {
				Label:     managed,
				Transform: httpRouteCacheTransform,
			},
			&gwv1.ReferenceGrant{}: {
				Label:     managed,
				Transform: stripCommonMetadata,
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

	var conds []corev1.PodCondition
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			conds = append(conds, corev1.PodCondition{
				Type:    c.Type,
				Status:  c.Status,
				Reason:  c.Reason,
				Message: c.Message,
			})
		}
	}
	var cStatuses []corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			cStatuses = append(cStatuses, corev1.ContainerStatus{
				Name: cs.Name,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason:  cs.State.Waiting.Reason,
						Message: cs.State.Waiting.Message,
					},
				},
			})
		}
	}
	pod.Status = corev1.PodStatus{
		Phase:             pod.Status.Phase,
		Conditions:        conds,
		ContainerStatuses: cStatuses,
	}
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
	pvc.Status = corev1.PersistentVolumeClaimStatus{
		Phase: pvc.Status.Phase,
	}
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
	tmplAnns := make(map[string]string)
	for _, k := range []string{annotationServedVolumes, annotationCredentialsHash, annotationWorkloadConfig} {
		if val := dep.Spec.Template.Annotations[k]; val != "" {
			tmplAnns[k] = val
		}
	}
	if len(tmplAnns) == 0 {
		tmplAnns = nil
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
		kept := make(map[string][]byte, 4)
		for _, k := range []string{
			corev1.BasicAuthUsernameKey,
			corev1.BasicAuthPasswordKey,
			v1.SecretReadOnlyUsernameKey,
			v1.SecretReadOnlyPasswordKey,
		} {
			if len(sec.Data[k]) > 0 {
				kept[k] = sec.Data[k]
			}
		}
		if len(kept) > 0 {
			sec.Data = kept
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
	route.Finalizers = nil
	route.Spec = gwv1.HTTPRouteSpec{}
	var parents []gwv1.RouteParentStatus
	if len(route.Status.Parents) > 0 {
		parents = make([]gwv1.RouteParentStatus, 0, len(route.Status.Parents))
		for i := range route.Status.Parents {
			p := &route.Status.Parents[i]
			var conds []metav1.Condition
			for j := range p.Conditions {
				c := &p.Conditions[j]
				if c.Type == string(gwv1.RouteConditionAccepted) || c.Type == string(gwv1.RouteConditionResolvedRefs) {
					conds = append(conds, metav1.Condition{
						Type:    c.Type,
						Status:  c.Status,
						Reason:  c.Reason,
						Message: c.Message,
					})
				}
			}
			parents = append(parents, gwv1.RouteParentStatus{
				ParentRef:      p.ParentRef,
				ControllerName: p.ControllerName,
				Conditions:     conds,
			})
		}
	}
	route.Status = gwv1.HTTPRouteStatus{
		RouteStatus: gwv1.RouteStatus{Parents: parents},
	}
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

func fileServerHostnameIndexKey(obj client.Object) []string {
	fs, ok := obj.(*v1.FileServer)
	if !ok || fs.Spec.Hostname == "" {
		return nil
	}
	return []string{strings.ToLower(fs.Spec.Hostname)}
}

func fileServerSecretIndexKey(obj client.Object) []string {
	fs, ok := obj.(*v1.FileServer)
	if !ok || fs.Spec.CredentialsSecretRef == nil || fs.Spec.CredentialsSecretRef.Name == "" {
		return nil
	}
	return []string{claimIndexKey(fs.Namespace, fs.Spec.CredentialsSecretRef.Name)}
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
