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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

var _ = Describe("AutoProvision Controller", Ordered, func() {
	updateConfig := func(yamlCfg string) {
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: configNamespace, Name: config.DefaultConfigMapName}, cm)).To(Succeed())
		cm.Data[config.ConfigKey] = yamlCfg
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())
		loader.Invalidate()
	}

	AfterAll(func() {
		updateConfig(testConfig)
	})

	It("lazily provisions FileServer/default when an eligible RWX PVC appears, honors opt-out, and never overwrites admin edits", func() {
		updateConfig(testConfig + `
autoProvision:
  enabled: true
  name: default
  onlyWhenPVCsExist: true
  namespaceSelector:
    matchExpressions:
      - key: tenant.example.com/managed
        operator: Exists
  template:
    authMode: Kubernetes
    idleTimeout: 20m
`)

		nsLazy := fmt.Sprintf("ap-lazy-%d", time.Now().UnixNano())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsLazy,
				Labels: map[string]string{"tenant.example.com/managed": "team-1"},
			},
		})).To(Succeed())

		// Empty namespace should NOT get a FileServer while onlyWhenPVCsExist=true.
		Consistently(func() bool {
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: nsLazy, Name: "default"}, &v1.FileServer{})
			return apierrors.IsNotFound(err)
		}, 1500*time.Millisecond, 150*time.Millisecond).Should(BeTrue())

		// Excluded RWO PVC must still NOT trigger provisioning.
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "rwo-only", Namespace: nsLazy},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("1Gi")}},
			},
		})).To(Succeed())
		Consistently(func() bool {
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: nsLazy, Name: "default"}, &v1.FileServer{})
			return apierrors.IsNotFound(err)
		}, 1200*time.Millisecond, 150*time.Millisecond).Should(BeTrue())

		// Eligible RWX PVC triggers lazy creation of FileServer/default.
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "shared-data", Namespace: nsLazy},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("10Gi")}},
			},
		})).To(Succeed())

		fs := &v1.FileServer{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsLazy, Name: "default"}, fs)).To(Succeed())
			g.Expect(fs.Labels[v1.LabelManagedBy]).To(Equal(v1.ManagedByAutoProvision))
			g.Expect(fs.Spec.AuthMode).To(Equal(v1.AuthModeKubernetes))
			g.Expect(fs.Spec.IdleTimeout).NotTo(BeNil())
			g.Expect(fs.Spec.IdleTimeout.Duration).To(Equal(20 * time.Minute))
		}).Should(Succeed())

		// Admin customization (e.g. suspend=true) must NEVER be overwritten on subsequent reconciles.
		fs.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, fs)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "shared-data-2", Namespace: nsLazy},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("10Gi")}},
			},
		})).To(Succeed())
		Consistently(func(g Gomega) {
			got := &v1.FileServer{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsLazy, Name: "default"}, got)).To(Succeed())
			g.Expect(got.Spec.Suspend).To(BeTrue())
		}, 1200*time.Millisecond, 150*time.Millisecond).Should(Succeed())

		// Namespace with explicit opt-out label must NOT be auto-provisioned even with RWX PVC.
		nsOptOut := fmt.Sprintf("ap-optout-%d", time.Now().UnixNano())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: nsOptOut,
				Labels: map[string]string{
					"tenant.example.com/managed": "team-2",
					v1.LabelAutoProvision:        "false",
				},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "shared-optout", Namespace: nsOptOut},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("5Gi")}},
			},
		})).To(Succeed())
		Consistently(func() bool {
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: nsOptOut, Name: "default"}, &v1.FileServer{})
			return apierrors.IsNotFound(err)
		}, 1200*time.Millisecond, 150*time.Millisecond).Should(BeTrue())
	})
})
