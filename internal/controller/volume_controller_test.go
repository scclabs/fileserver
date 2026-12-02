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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

var _ = Describe("Per-claim FileServers", Ordered, func() {
	const ns = "auto-demo"

	claim := func(name string, mode corev1.PersistentVolumeAccessMode) *corev1.PersistentVolumeClaim {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{mode},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
		return pvc
	}
	get := func(name string) func() error {
		return func() error {
			return k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &v1.FileServer{})
		}
	}
	gone := func(name string) func() bool {
		return func() bool { return apierrors.IsNotFound(get(name)()) }
	}
	setNamespaceLabel := func(value string) {
		Eventually(func(g Gomega) {
			n := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: ns}, n)).To(Succeed())
			if value == "" {
				delete(n.Labels, v1.LabelAutoFileServer)
			} else {
				n.Labels[v1.LabelAutoFileServer] = value
			}
			g.Expect(k8sClient.Update(ctx, n)).To(Succeed())
		}, specTimeout, specInterval).Should(Succeed())
	}

	BeforeAll(func() {
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: ns, Labels: map[string]string{v1.LabelAutoFileServer: "true"},
		}})).To(Succeed())
	})

	It("creates an idle FileServer with its own Secret for each servable claim", func() {
		pvc := claim("alice-data", corev1.ReadWriteMany)
		claim("rwo-data", corev1.ReadWriteOnce)

		fs := &v1.FileServer{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pvc-alice-data"}, fs)).To(Succeed())
			g.Expect(metav1.IsControlledBy(fs, pvc)).To(BeTrue())
			g.Expect(fs.Spec.Volumes).To(Equal([]string{"alice-data"}))
			g.Expect(fs.Spec.AuthMode).To(Equal(v1.AuthModeBasic))
			g.Expect(fs.Status.Phase).To(Equal(v1.FileServerIdle))
			g.Expect(fs.Status.Secret).To(Equal(v1.SecretName + "-pvc-alice-data"))
			g.Expect(fs.Status.URL).To(Equal("https://files-pvc-alice-data-" + ns + ".example.com:7443"))
		}, specTimeout, specInterval).Should(Succeed())
		Consistently(gone("pvc-rwo-data"), time.Second, specInterval).Should(BeTrue())

		// Client heartbeats are kept when the operator re-applies its fields.
		fs.Annotations = map[string]string{v1.AnnotationLastActive: time.Now().UTC().Format(time.RFC3339)}
		Expect(k8sClient.Update(ctx, fs)).To(Succeed())
		setNamespaceLabel("true") // no-op label write, still enqueues nothing
		Consistently(func() string {
			_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(fs), fs)
			return fs.Annotations[v1.AnnotationLastActive]
		}, time.Second, specInterval).ShouldNot(BeEmpty())
	})

	It("deletes the FileServer when voltrash trashes the claim and recreates it on restore", func() {
		pvc := &corev1.PersistentVolumeClaim{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: "alice-data"}, pvc)).To(Succeed())
		pvc.Labels = map[string]string{v1.LabelTrash: "true"}
		Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
		Eventually(gone("pvc-alice-data"), specTimeout, specInterval).Should(BeTrue())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pvc), pvc)).To(Succeed())
		delete(pvc.Labels, v1.LabelTrash)
		Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
		Eventually(get("pvc-alice-data"), specTimeout, specInterval).Should(Succeed())
	})

	It("leaves a FileServer it does not own alone", func() {
		mine := &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-bob-data", Namespace: ns},
			Spec:       v1.FileServerSpec{Volumes: []string{"alice-data"}},
		}
		Expect(k8sClient.Create(ctx, mine)).To(Succeed())
		claim("bob-data", corev1.ReadWriteMany)
		Consistently(func(g Gomega) {
			fs := &v1.FileServer{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(mine), fs)).To(Succeed())
			g.Expect(fs.OwnerReferences).To(BeEmpty())
			g.Expect(fs.Spec.Volumes).To(Equal([]string{"alice-data"}))
		}, 2*time.Second, specInterval).Should(Succeed())
		Expect(k8sClient.Delete(ctx, mine)).To(Succeed())
		// Once the name is free, the claim gets its own FileServer.
		Eventually(func(g Gomega) {
			fs := &v1.FileServer{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(mine), fs)).To(Succeed())
			g.Expect(fs.Spec.Volumes).To(Equal([]string{"bob-data"}))
		}, specTimeout, specInterval).Should(Succeed())
	})

	It("removes the FileServers when the namespace label is removed", func() {
		setNamespaceLabel("")
		Eventually(gone("pvc-alice-data"), specTimeout, specInterval).Should(BeTrue())
		Eventually(gone("pvc-bob-data"), specTimeout, specInterval).Should(BeTrue())
	})
})
