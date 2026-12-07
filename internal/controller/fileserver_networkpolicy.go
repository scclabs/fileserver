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

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

func fileServerNetworkPolicy(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string, operatorNS string) *networkingv1.NetworkPolicy {
	tcp := corev1.ProtocolTCP
	port := intstr.FromInt32(fileServerPort)

	peers := make([]networkingv1.NetworkPolicyPeer, 0, 3)

	gwPeer := networkingv1.NetworkPolicyPeer{}
	if len(cfg.NetworkPolicy.GatewayNamespaceSelector) > 0 {
		gwPeer.NamespaceSelector = &metav1.LabelSelector{MatchLabels: maps.Clone(cfg.NetworkPolicy.GatewayNamespaceSelector)}
	} else {
		gwNS := cfg.Gateway.Namespace
		if gwNS == "" {
			gwNS = fs.Namespace
		}
		gwPeer.NamespaceSelector = &metav1.LabelSelector{
			MatchLabels: map[string]string{"kubernetes.io/metadata.name": gwNS},
		}
	}
	if len(cfg.NetworkPolicy.GatewayPodSelector) > 0 {
		gwPeer.PodSelector = &metav1.LabelSelector{MatchLabels: maps.Clone(cfg.NetworkPolicy.GatewayPodSelector)}
	}
	peers = append(peers, gwPeer)

	if cfg.Activator.Enabled && cfg.NetworkPolicy.AllowActivatorEnabled() {
		actNS := activatorNamespace(cfg, operatorNS)
		if actNS != "" {
			peers = append(peers, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"kubernetes.io/metadata.name": actNS},
				},
				PodSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"control-plane":          "controller-manager",
						"app.kubernetes.io/name": "fileserver",
					},
				},
			})
		}
	}

	if cfg.NetworkPolicy.AllowSameNamespace {
		peers = append(peers, networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{}})
	}

	policyTypes := []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}
	if cfg.NetworkPolicy.EgressPolicy != config.EgressPolicyAllowAll {
		policyTypes = append(policyTypes, networkingv1.PolicyTypeEgress)
	}

	return &networkingv1.NetworkPolicy{
		TypeMeta: metav1.TypeMeta{APIVersion: networkingv1.SchemeGroupVersion.String(), Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: fs.Namespace,
			Labels:    labels,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{labelInstance: name},
			},
			PolicyTypes: policyTypes,
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  peers,
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port}},
			}},
		},
	}
}
