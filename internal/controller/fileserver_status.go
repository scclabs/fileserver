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
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

func (r *FileServerReconciler) emitEvent(fs *v1.FileServer, eventType, reason, action, note string, args ...any) {
	if r.Recorder == nil || fs == nil {
		return
	}
	r.Recorder.Eventf(fs, nil, eventType, reason, action, note, args...)
}

func (r *FileServerReconciler) computeFileServerStatus(
	ctx context.Context,
	fs *v1.FileServer, cfg *config.Config, name, extURL string,
	mounts []resolvedMount, skipped []v1.SkippedVolume, creds *resolvedCredentials,
	wantUp, ready bool,
	pvcs map[string]*corev1.PersistentVolumeClaim,
) {
	if creds != nil {
		fs.Status.Secret = creds.SecretName
	} else {
		fs.Status.Secret = ""
	}
	volNames := make([]string, len(mounts))
	for i, m := range mounts {
		volNames[i] = m.Name
	}
	fs.Status.Volumes = volNames
	fs.Status.SkippedVolumes = skipped

	startingDetail := ""
	if cfg.Gateway.Published() && wantUp && !ready {
		startingDetail = r.diagnoseStarting(ctx, fs.Namespace, name, mounts, pvcs)
	}

	computePhaseAndReadyCondition(fs, cfg.Gateway.Published(), wantUp, ready, len(mounts) == 0,
		extURL, startingDetail)
	r.updateRouteAcceptedCondition(ctx, fs, cfg, name)
}

func (r *FileServerReconciler) recordStatusSideEffects(
	fs, orig *v1.FileServer, now time.Time, log logr.Logger,
) {
	key := client.ObjectKeyFromObject(fs)
	if r.Metrics != nil {
		r.Metrics.SetPhase(key, fs.Status.Phase)
	}
	if fs.Status.Phase != orig.Status.Phase {
		r.emitPhaseTransition(fs, orig, key, now, log)
	}
	r.emitVolumeEvents(fs, orig)
}

func (r *FileServerReconciler) diagnoseStarting(
	ctx context.Context, ns, name string, mounts []resolvedMount, pvcs map[string]*corev1.PersistentVolumeClaim,
) string {
	for _, m := range mounts {
		pvc := pvcs[m.ClaimName]
		if pvc == nil {
			pvc = &corev1.PersistentVolumeClaim{}
			if r.Get(ctx, types.NamespacedName{Namespace: ns, Name: m.ClaimName}, pvc) != nil {
				continue
			}
		}
		if pvc.Status.Phase != "" && pvc.Status.Phase != corev1.ClaimBound {
			return fmt.Sprintf("waiting for PVC %s to bind (phase: %s)", m.ClaimName, pvc.Status.Phase)
		}
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{labelInstance: name}); err != nil {
		return ""
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		for j := range p.Status.Conditions {
			c := &p.Status.Conditions[j]
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
				return fmt.Sprintf("pod unschedulable (%s): %s", c.Reason, c.Message)
			}
		}
		for j := range p.Status.ContainerStatuses {
			cs := &p.Status.ContainerStatuses[j]
			if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
				if cs.State.Waiting.Message != "" {
					return fmt.Sprintf("container %s waiting (%s): %s", cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
				}
				return fmt.Sprintf("container %s waiting (%s)", cs.Name, cs.State.Waiting.Reason)
			}
		}
	}
	return ""
}

// computePhaseAndReadyCondition sets the file server phase, the address, and the Ready condition.
func computePhaseAndReadyCondition(
	fs *v1.FileServer, published, wantUp, ready, noVolumes bool,
	url, startingDetail string,
) {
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

	reason := string(fs.Status.Phase)
	msg := ""
	switch {
	case !published:
		msg = "the operator config sets no gateway (gateway.name and gateway.domain), so the file server has no address"
	case fs.Spec.Suspend:
		reason = "Suspended"
		msg = "file server is suspended"
	case noVolumes:
		msg = "no ReadWriteMany volumes to serve"
	case fs.Status.Phase == v1.FileServerStarting && startingDetail != "":
		msg = startingDetail
	}

	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: v1.ConditionReady, Status: conditionStatus(fs.Status.Phase == v1.FileServerReady),
		Reason: reason, Message: msg, ObservedGeneration: fs.Generation,
	})
}

func (r *FileServerReconciler) emitPhaseTransition(
	fs, orig *v1.FileServer, key types.NamespacedName, now time.Time, log logr.Logger,
) {
	log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	switch {
	case fs.Spec.Suspend && fs.Status.Phase == v1.FileServerIdle:
		if r.Metrics != nil && (orig.Status.Phase == v1.FileServerStarting || orig.Status.Phase == v1.FileServerReady) {
			r.Metrics.RecordScale(key, false, now)
		}
		r.emitEvent(fs, corev1.EventTypeNormal, "Suspended", "Suspend", "Scaled FileServer to 0 because spec.suspend is true")
	case (orig.Status.Phase == "" || orig.Status.Phase == v1.FileServerIdle) && (fs.Status.Phase == v1.FileServerStarting || fs.Status.Phase == v1.FileServerReady):
		if r.Metrics != nil {
			r.Metrics.RecordScale(key, true, now)
		}
		r.emitEvent(fs, corev1.EventTypeNormal, "ScaledUp", "ScaleUp", "Woke FileServer to 1 replica")
	case (orig.Status.Phase == v1.FileServerStarting || orig.Status.Phase == v1.FileServerReady) && fs.Status.Phase == v1.FileServerIdle:
		if r.Metrics != nil {
			r.Metrics.RecordScale(key, false, now)
		}
		r.emitEvent(fs, corev1.EventTypeNormal, "ScaledDown", "ScaleDown", "Scaled FileServer to 0 after idleTimeout")
	case fs.Status.Phase == v1.FileServerReady && orig.Status.Phase == v1.FileServerStarting:
		if r.Metrics != nil {
			r.Metrics.ObserveReady(key, now)
		}
	}
}

func (r *FileServerReconciler) emitVolumeEvents(fs, orig *v1.FileServer) {
	if !slices.Equal(orig.Status.Volumes, fs.Status.Volumes) && len(fs.Status.Volumes) > 0 {
		r.emitEvent(fs, corev1.EventTypeNormal, "MountsUpdated", "UpdateMounts",
			"Serving volumes: %s", strings.Join(fs.Status.Volumes, ", "))
	}
	if !slices.Equal(orig.Status.SkippedVolumes, fs.Status.SkippedVolumes) {
		for _, sv := range fs.Status.SkippedVolumes {
			if !slices.Contains(orig.Status.SkippedVolumes, sv) {
				r.emitEvent(fs, corev1.EventTypeWarning, "VolumeSkipped", "SkipVolume",
					"Skipped PVC %s: %s", sv.Name, sv.Reason)
			}
		}
	}
}

func routeParentMatchesGateway(ref gwv1.ParentReference, fsNS string, gw config.Gateway) bool {
	if string(ref.Name) != gw.Name {
		return false
	}
	expectedNS := gw.Namespace
	if expectedNS == "" {
		expectedNS = fsNS
	}
	refNS := fsNS
	if ref.Namespace != nil {
		refNS = string(*ref.Namespace)
	}
	if refNS != expectedNS {
		return false
	}
	if gw.SectionName != "" && (ref.SectionName == nil || string(*ref.SectionName) != gw.SectionName) {
		return false
	}
	return true
}

func (r *FileServerReconciler) updateRouteAcceptedCondition(ctx context.Context, fs *v1.FileServer, cfg *config.Config, name string) {
	if !cfg.Gateway.Published() {
		meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
			Type: v1.ConditionRouteAccepted, Status: metav1.ConditionFalse,
			Reason: "Unpublished", Message: "HTTPRoute is not published", ObservedGeneration: fs.Generation,
		})
		return
	}
	route := &gwv1.HTTPRoute{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, route); err != nil {
		meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
			Type: v1.ConditionRouteAccepted, Status: metav1.ConditionUnknown,
			Reason: "RoutePending", Message: err.Error(), ObservedGeneration: fs.Generation,
		})
		return
	}
	if len(route.Status.Parents) == 0 {
		meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
			Type: v1.ConditionRouteAccepted, Status: metav1.ConditionUnknown,
			Reason: "PendingGateway", Message: "waiting for Gateway controller to report HTTPRoute status",
			ObservedGeneration: fs.Generation,
		})
		return
	}
	for i := range route.Status.Parents {
		p := &route.Status.Parents[i]
		if !routeParentMatchesGateway(p.ParentRef, fs.Namespace, cfg.Gateway) {
			continue
		}
		acc := findRouteCondition(p.Conditions, string(gwv1.RouteConditionAccepted))
		res := findRouteCondition(p.Conditions, string(gwv1.RouteConditionResolvedRefs))
		if acc != nil && acc.Status == metav1.ConditionFalse {
			meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
				Type: v1.ConditionRouteAccepted, Status: metav1.ConditionFalse,
				Reason: acc.Reason, Message: acc.Message, ObservedGeneration: fs.Generation,
			})
			return
		}
		if res != nil && res.Status == metav1.ConditionFalse {
			meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
				Type: v1.ConditionRouteAccepted, Status: metav1.ConditionFalse,
				Reason: res.Reason, Message: res.Message, ObservedGeneration: fs.Generation,
			})
			return
		}
		if acc != nil && acc.Status == metav1.ConditionTrue && (res == nil || res.Status == metav1.ConditionTrue) {
			meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
				Type: v1.ConditionRouteAccepted, Status: metav1.ConditionTrue,
				Reason: acc.Reason, Message: acc.Message, ObservedGeneration: fs.Generation,
			})
			return
		}
	}
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: v1.ConditionRouteAccepted, Status: metav1.ConditionUnknown,
		Reason: "PendingGateway", Message: "waiting for Gateway Accepted condition",
		ObservedGeneration: fs.Generation,
	})
}

func findRouteCondition(conds []metav1.Condition, condType string) *metav1.Condition {
	for i := range conds {
		if conds[i].Type == condType {
			return &conds[i]
		}
	}
	return nil
}
