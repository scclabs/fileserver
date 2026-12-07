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

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

func activatorNamespace(cfg *config.Config, operatorNS string) string {
	if cfg.Activator.ServiceNamespace != "" {
		return cfg.Activator.ServiceNamespace
	}
	return operatorNS
}

func referenceGrantName(fromNamespace string) string {
	return config.BoundedDNSLabel("fileserver-activator-" + fromNamespace)
}

func extAuthReferenceGrantName(fromNamespace string) string {
	return config.BoundedDNSLabel("fileserver-extauth-" + fromNamespace)
}

func referenceGrantObject(name, targetNS string, from gwv1.ReferenceGrantFrom, svcName string) *gwv1.ReferenceGrant {
	svcObj := gwv1.ObjectName(svcName)
	return &gwv1.ReferenceGrant{
		TypeMeta: metav1.TypeMeta{APIVersion: gwv1.GroupVersion.String(), Kind: "ReferenceGrant"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: targetNS,
			Labels: map[string]string{
				labelManagedBy: managedBy,
				labelComponent: componentFileServer,
			},
		},
		Spec: gwv1.ReferenceGrantSpec{
			From: []gwv1.ReferenceGrantFrom{from},
			To: []gwv1.ReferenceGrantTo{{
				Group: "",
				Kind:  kindService,
				Name:  &svcObj,
			}},
		},
	}
}

func activatorReferenceGrant(fromNS, actNS, svcName string) *gwv1.ReferenceGrant {
	return referenceGrantObject(referenceGrantName(fromNS), actNS, gwv1.ReferenceGrantFrom{
		Group:     gwv1.GroupName,
		Kind:      kindHTTPRoute,
		Namespace: gwv1.Namespace(fromNS),
	}, svcName)
}

func extAuthReferenceGrant(fromNS, svcNS, svcName string) *gwv1.ReferenceGrant {
	return referenceGrantObject(extAuthReferenceGrantName(fromNS), svcNS, gwv1.ReferenceGrantFrom{
		Group:     "gateway.envoyproxy.io",
		Kind:      "SecurityPolicy",
		Namespace: gwv1.Namespace(fromNS),
	}, svcName)
}

func (r *FileServerReconciler) syncReferenceGrant(
	ctx context.Context, name, targetNS string, desired *gwv1.ReferenceGrant,
	needGrant bool, stillNeeded func() bool,
) error {
	if targetNS == "" {
		return nil
	}
	if needGrant {
		if desired == nil {
			return nil
		}
		cur := &gwv1.ReferenceGrant{}
		err := r.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: name}, cur)
		if err == nil && equality.Semantic.DeepEqual(cur.Spec, desired.Spec) {
			return nil
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return apply(ctx, r.Client, desired)
	}
	if stillNeeded != nil && stillNeeded() {
		return nil
	}
	cur := &gwv1.ReferenceGrant{}
	err := r.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: name}, cur)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return deleteIfExists(ctx, r.Client, &gwv1.ReferenceGrant{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNS},
	})
}

func (r *FileServerReconciler) hasLiveFileServerInNamespace(
	ctx context.Context, ns, excludeName string, match func(*v1.FileServer) bool,
) bool {
	list := &v1.FileServerList{}
	if err := r.List(ctx, list, clientInNamespace(ns)); err != nil {
		return false
	}
	for i := range list.Items {
		item := &list.Items[i]
		if item.Name == excludeName || !item.DeletionTimestamp.IsZero() || item.Status.Phase == v1.FileServerFailed {
			continue
		}
		if match == nil || match(item) {
			return true
		}
	}
	return false
}

func (r *FileServerReconciler) reconcileReferenceGrant(
	ctx context.Context, fromNS string, cfg *config.Config, needGrant bool, excludeName string,
) error {
	actNS := activatorNamespace(cfg, r.OperatorNamespace)
	if actNS == "" || fromNS == actNS {
		return nil
	}
	var desired *gwv1.ReferenceGrant
	if needGrant {
		if cfg.Activator.ServiceName == "" {
			return nil
		}
		desired = activatorReferenceGrant(fromNS, actNS, cfg.Activator.ServiceName)
	}
	return r.syncReferenceGrant(ctx, referenceGrantName(fromNS), actNS, desired, needGrant, func() bool {
		return cfg.Activator.Enabled && cfg.Gateway.Published() &&
			r.hasLiveFileServerInNamespace(ctx, fromNS, excludeName, nil)
	})
}

func (r *FileServerReconciler) reconcileExtAuthReferenceGrant(
	ctx context.Context, fromNS string, cfg *config.Config, needGrant bool, excludeName string,
) error {
	if !cfg.ExternalAuth.Configured() {
		return nil
	}
	svcName, svcNS, _, err := parseEnvoyAuthBackend(cfg.ExternalAuth.VerifyURL)
	if err != nil || svcNS == "" || fromNS == svcNS {
		return nil
	}
	var desired *gwv1.ReferenceGrant
	if needGrant {
		desired = extAuthReferenceGrant(fromNS, svcNS, svcName)
	}
	return r.syncReferenceGrant(ctx, extAuthReferenceGrantName(fromNS), svcNS, desired, needGrant, func() bool {
		return cfg.Gateway.Published() && cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway &&
			r.hasLiveFileServerInNamespace(ctx, fromNS, excludeName, func(item *v1.FileServer) bool {
				return item.Spec.AuthMode == v1.AuthModeExternal
			})
	})
}
