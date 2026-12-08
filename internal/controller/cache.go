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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
)

const fileServerAnnotationPrefix = "fileserver.scclabs.dev/"

// CacheOptions returns cache options tuned for high object density: label
// selectors on Pods and Secrets, namespace scoping of the operator ConfigMap,
// and transforms that keep only the fields the operator reads.
func CacheOptions(configNamespace string) cache.Options {
	return cache.Options{
		DefaultTransform: stripCommonMetadata,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Label: labels.SelectorFromSet(labels.Set{
					backend.LabelManagedBy: backend.ManagedBy, backend.LabelComponent: backend.ComponentPod,
				}),
				Transform: podCacheTransform,
			},
			&corev1.Secret{}: {
				// Only credentials Secrets explicitly released to the operator are cached.
				Label:     labels.SelectorFromSet(labels.Set{v1.LabelAllowCredentials: labelTrue}),
				Transform: secretCacheTransform,
			},
			&corev1.PersistentVolumeClaim{}: {Transform: pvcCacheTransform},
			&corev1.PersistentVolume{}:      {Transform: pvCacheTransform},
			&corev1.Namespace{}:             {Transform: namespaceCacheTransform},
			&corev1.ConfigMap{}: {
				Namespaces: map[string]cache.Config{configNamespace: {}},
			},
		},
	}
}

func stripCommonMetadata(obj any) (any, error) {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return obj, nil
	}
	acc.SetManagedFields(nil)
	if anns := acc.GetAnnotations(); len(anns) > 0 {
		if _, ok := anns[corev1.LastAppliedConfigAnnotation]; ok {
			delete(anns, corev1.LastAppliedConfigAnnotation)
			if len(anns) == 0 {
				acc.SetAnnotations(nil)
			}
		}
	}
	return obj, nil
}

func keepOwnAnnotations(a map[string]string) map[string]string {
	if len(a) == 0 {
		return nil
	}
	maps.DeleteFunc(a, func(k, _ string) bool { return !strings.HasPrefix(k, fileServerAnnotationPrefix) })
	if len(a) == 0 {
		return nil
	}
	return a
}

func podCacheTransform(obj any) (any, error) {
	_, _ = stripCommonMetadata(obj)
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	pod.Annotations = keepOwnAnnotations(pod.Annotations)
	pod.Finalizers = nil
	pod.Spec = corev1.PodSpec{NodeName: pod.Spec.NodeName}
	var conds []corev1.PodCondition
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady || (c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse) {
			conds = append(conds, corev1.PodCondition{Type: c.Type, Status: c.Status, Reason: c.Reason, Message: c.Message})
		}
	}
	var cs []corev1.ContainerStatus
	for _, s := range pod.Status.ContainerStatuses {
		if s.State.Waiting != nil && s.State.Waiting.Reason != "" {
			cs = append(cs, corev1.ContainerStatus{Name: s.Name, State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: s.State.Waiting.Reason, Message: s.State.Waiting.Message},
			}, RestartCount: s.RestartCount})
		}
	}
	pod.Status = corev1.PodStatus{
		Phase: pod.Status.Phase, PodIP: pod.Status.PodIP, Conditions: conds, ContainerStatuses: cs,
		Reason: pod.Status.Reason,
	}
	return pod, nil
}

func pvcCacheTransform(obj any) (any, error) {
	_, _ = stripCommonMetadata(obj)
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return obj, nil
	}
	pvc.OwnerReferences = nil
	pvc.Finalizers = nil
	pvc.Annotations = keepOwnAnnotations(pvc.Annotations)
	pvc.Spec = corev1.PersistentVolumeClaimSpec{AccessModes: pvc.Spec.AccessModes, VolumeName: pvc.Spec.VolumeName}
	pvc.Status = corev1.PersistentVolumeClaimStatus{Phase: pvc.Status.Phase}
	return pvc, nil
}

func pvCacheTransform(obj any) (any, error) {
	_, _ = stripCommonMetadata(obj)
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok {
		return obj, nil
	}
	pv.Annotations = nil
	pv.Labels = nil
	pv.Finalizers = nil
	pv.OwnerReferences = nil
	spec := corev1.PersistentVolumeSpec{}
	if ref := pv.Spec.ClaimRef; ref != nil {
		spec.ClaimRef = &corev1.ObjectReference{Namespace: ref.Namespace, Name: ref.Name, UID: ref.UID}
	}
	if csi := pv.Spec.CSI; csi != nil {
		spec.CSI = &corev1.CSIPersistentVolumeSource{
			Driver: csi.Driver, VolumeHandle: csi.VolumeHandle, VolumeAttributes: csi.VolumeAttributes,
		}
	}
	pv.Spec = spec
	pv.Status = corev1.PersistentVolumeStatus{Phase: pv.Status.Phase}
	return pv, nil
}

func secretCacheTransform(obj any) (any, error) {
	_, _ = stripCommonMetadata(obj)
	sec, ok := obj.(*corev1.Secret)
	if !ok {
		return obj, nil
	}
	sec.Annotations = nil
	sec.Finalizers = nil
	kept := map[string][]byte{}
	for _, k := range []string{corev1.BasicAuthUsernameKey, corev1.BasicAuthPasswordKey, v1.SecretReadOnlyUsernameKey, v1.SecretReadOnlyPasswordKey} {
		if len(sec.Data[k]) > 0 {
			kept[k] = sec.Data[k]
		}
	}
	sec.Data = kept
	sec.StringData = nil
	return sec, nil
}

func namespaceCacheTransform(obj any) (any, error) {
	_, _ = stripCommonMetadata(obj)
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
	ns.Status = corev1.NamespaceStatus{Phase: ns.Status.Phase}
	return ns, nil
}
