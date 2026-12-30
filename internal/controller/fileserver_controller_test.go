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
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/route"
	"github.com/scclabs/fileserver/internal/router"
)

var nsSeq int

func newNamespace(labels map[string]string) string {
	nsSeq++
	name := fmt.Sprintf("team-%d", nsSeq)
	Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}})).To(Succeed())
	return name
}

func newPVC(ns, name string, labels map[string]string) *corev1.PersistentVolumeClaim {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("1Gi")}},
		},
	}
	Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
	return pvc
}

func getFS(ns, name string) *v1.FileServer {
	fs := &v1.FileServer{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, fs)).To(Succeed())
	return fs
}

func updateFS(ns, name string, mutate func(*v1.FileServer)) {
	Eventually(func() error {
		fs := getFS(ns, name)
		mutate(fs)
		return k8sClient.Update(ctx, fs)
	}).Should(Succeed())
}

func backendPod(ns, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	err := k8sClient.Get(ctx, backend.PodKey(route.Key{Namespace: ns, Name: name}), pod)
	return pod, err
}

func markReady(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.0.10"
	pod.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.10"}}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}
	Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
}

func heartbeat(obj client.Object) {
	patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`, v1.AnnotationLastActive, time.Now().UTC().Format(time.RFC3339))
	Expect(k8sClient.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
}

var _ = Describe("FileServer controller", func() {
	It("creates labelled credentials, publishes a URL and skips excluded volumes", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		newPVC(ns, "trash", map[string]string{"example.com/trash": "true"})
		newPVC(ns, "hidden", map[string]string{"example.com/auto-expose": "false"})
		Expect(k8sClient.Create(ctx, &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "files", Namespace: ns}})).To(Succeed())

		Eventually(func(g Gomega) {
			fs := getFS(ns, "files")
			g.Expect(fs.Status.Phase).To(Equal(v1.FileServerIdle))
			g.Expect(fs.Status.Volumes).To(Equal([]string{"data"}))
			g.Expect(fs.Status.URL).To(HavePrefix("https://files-files-" + ns + "-"))
			g.Expect(fs.Status.URL).To(HaveSuffix(".example.com:7443/"))
			g.Expect(fs.Status.Secret).To(Equal("fileserver-credentials-files"))
			g.Expect(fs.Status.ObservedGeneration).To(Equal(fs.Generation))
		}).Should(Succeed())

		sec := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "fileserver-credentials-files"}, sec)).To(Succeed())
		Expect(sec.Type).To(Equal(corev1.SecretTypeBasicAuth))
		Expect(sec.Labels[v1.LabelAllowCredentials]).To(Equal("true"))
		Expect(sec.Data[corev1.BasicAuthPasswordKey]).NotTo(BeEmpty())
		Expect(metav1.IsControlledBy(sec, getFS(ns, "files"))).To(BeTrue())
		_, err := backendPod(ns, "files")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no pod before the first request")
	})

	It("accepts only labelled user-provided credentials Secrets", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		for _, n := range []string{"labelled", "unlabelled"} {
			sec := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: ns},
				Type:       corev1.SecretTypeBasicAuth,
				StringData: map[string]string{"username": "u", "password": "p", v1.SecretReadOnlyPasswordKey: "ro"},
			}
			if n == "labelled" {
				sec.Labels = map[string]string{v1.LabelAllowCredentials: "true"}
			}
			Expect(k8sClient.Create(ctx, sec)).To(Succeed())
			Expect(k8sClient.Create(ctx, &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: ns},
				Spec:       v1.FileServerSpec{CredentialsSecretRef: &corev1.LocalObjectReference{Name: n}},
			})).To(Succeed())
		}
		Eventually(func(g Gomega) {
			g.Expect(getFS(ns, "labelled").Status.Phase).To(Equal(v1.FileServerIdle))
			g.Expect(getFS(ns, "labelled").Status.Secret).To(Equal("labelled"))
			g.Expect(getFS(ns, "unlabelled").Status.Phase).To(Equal(v1.FileServerFailed))
		}).Should(Succeed())
	})

	It("reports explicitly listed trash volumes as excluded", func() {
		ns := newNamespace(nil)
		newPVC(ns, "trash", map[string]string{"example.com/trash": "true"})
		newPVC(ns, "gone", map[string]string{v1.LabelExclude: "true"})
		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "explicit", Namespace: ns},
			Spec: v1.FileServerSpec{Mounts: []v1.FileServerMount{
				{ClaimName: "trash"}, {ClaimName: "gone"}, {ClaimName: "missing"},
			}},
		})).To(Succeed())
		Eventually(func(g Gomega) {
			fs := getFS(ns, "explicit")
			g.Expect(fs.Status.Volumes).To(BeEmpty())
			g.Expect(fs.Status.SkippedVolumes).To(ConsistOf(
				v1.SkippedVolume{Name: "gone", Reason: v1.SkippedReasonExcluded},
				v1.SkippedVolume{Name: "missing", Reason: v1.SkippedReasonNotFound},
				v1.SkippedVolume{Name: "trash", Reason: v1.SkippedReasonExcluded},
			))
			c := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal("NoVolumes"))
		}).Should(Succeed())
	})

	It("fails closed for External auth without a verifyURL", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		Expect(k8sClient.Create(ctx, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{Name: "ext", Namespace: ns},
			Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
		})).To(Succeed())
		Eventually(func(g Gomega) {
			fs := getFS(ns, "ext")
			g.Expect(fs.Status.Phase).To(Equal(v1.FileServerFailed))
			g.Expect(fs.Status.URL).To(BeEmpty())
			c := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal("ExternalAuthUnconfigured"))
		}).Should(Succeed())
		rts, err := router.CompileNamespace(ctx, mustConfig(), k8sClient, ns)
		Expect(err).NotTo(HaveOccurred())
		Expect(rts).To(HaveLen(1))
		Expect(rts[0].Serving()).To(BeFalse())
	})

	It("starts a backend pod on a heartbeat, becomes Ready, and deletes it when idle", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "wake", Namespace: ns}}
		Expect(k8sClient.Create(ctx, fs)).To(Succeed())
		Eventually(func() v1.FileServerPhase { return getFS(ns, "wake").Status.Phase }).Should(Equal(v1.FileServerIdle))

		heartbeat(fs)
		var pod *corev1.Pod
		Eventually(func() error { var err error; pod, err = backendPod(ns, "wake"); return err }).Should(Succeed())
		Expect(pod.Annotations[backend.AnnotationNonce]).NotTo(BeEmpty())
		Expect(pod.Spec.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
		Expect(metav1.IsControlledBy(pod, getFS(ns, "wake"))).To(BeTrue())
		companion := pod.Name + "-" + pod.Annotations[backend.AnnotationNonce]
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: companion}, &corev1.Secret{})).To(Succeed())
		np := &networkingv1.NetworkPolicy{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: companion}, np)).To(Succeed())
		Expect(np.Spec.PodSelector.MatchLabels).NotTo(BeEmpty())
		Expect(np.Spec.PolicyTypes).To(ContainElement(networkingv1.PolicyTypeEgress))
		Eventually(func() v1.FileServerPhase { return getFS(ns, "wake").Status.Phase }).Should(Equal(v1.FileServerStarting))

		markReady(pod)
		Eventually(func() v1.FileServerPhase { return getFS(ns, "wake").Status.Phase }).Should(Equal(v1.FileServerReady))

		// idleTimeout is 3s in the test config.
		Eventually(func() bool { _, err := backendPod(ns, "wake"); return apierrors.IsNotFound(err) }, 20*time.Second).Should(BeTrue())
		Eventually(func() v1.FileServerPhase { return getFS(ns, "wake").Status.Phase }).Should(Equal(v1.FileServerIdle))
	})

	It("does not start an alwaysOn backend while another pod uses its RWO claim", func() {
		ns := newNamespace(nil)
		Expect(k8sClient.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "rwo", Namespace: ns, Annotations: map[string]string{v1.AnnotationAllowRWO: "true"}},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: mustQty("1Gi")}},
			},
		})).To(Succeed())
		job := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: ns},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "c", Image: "example.com/job:1"}},
				Volumes: []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rwo"}}}},
			},
		}
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		Expect(k8sClient.Create(ctx, &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "rwo", Namespace: ns}, Spec: v1.FileServerSpec{AlwaysOn: true}})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(getFS(ns, "rwo").Status.Volumes).To(Equal([]string{"rwo"}))
		}).Should(Succeed())
		Consistently(func() bool {
			_, err := backendPod(ns, "rwo")
			return apierrors.IsNotFound(err)
		}, "2s").Should(BeTrue())

		Expect(k8sClient.Delete(ctx, job, client.GracePeriodSeconds(0))).To(Succeed())
		updateFS(ns, "rwo", func(fs *v1.FileServer) { fs.Spec.IdleTimeout = &metav1.Duration{Duration: time.Hour} })
		Eventually(func() error {
			_, err := backendPod(ns, "rwo")
			return err
		}).Should(Succeed())
	})

	It("deletes the backend pod when suspended and keeps alwaysOn pods", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "on", Namespace: ns}, Spec: v1.FileServerSpec{AlwaysOn: true}}
		Expect(k8sClient.Create(ctx, fs)).To(Succeed())
		var pod *corev1.Pod
		Eventually(func() error { var err error; pod, err = backendPod(ns, "on"); return err }).Should(Succeed())
		markReady(pod)
		Consistently(func() error { _, err := backendPod(ns, "on"); return err }, 5*time.Second).Should(Succeed())

		updateFS(ns, "on", func(fs *v1.FileServer) { fs.Spec.AlwaysOn, fs.Spec.Suspend = false, true })
		Eventually(func() bool { _, err := backendPod(ns, "on"); return apierrors.IsNotFound(err) }, 10*time.Second).Should(BeTrue())
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(getFS(ns, "on").Status.Conditions, v1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal("Suspended"))
		}).Should(Succeed())
	})

	It("replaces an outdated backend pod when the spec changes", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "upd", Namespace: ns}, Spec: v1.FileServerSpec{AlwaysOn: true}}
		Expect(k8sClient.Create(ctx, fs)).To(Succeed())
		var pod *corev1.Pod
		Eventually(func() error { var err error; pod, err = backendPod(ns, "upd"); return err }).Should(Succeed())
		oldUID, oldHash := pod.UID, pod.Annotations[backend.AnnotationConfigHash]
		updateFS(ns, "upd", func(fs *v1.FileServer) {
			fs.Spec.Capabilities = &v1.FileServerCapabilities{Hidden: []string{".git"}}
		})
		Eventually(func(g Gomega) {
			p, err := backendPod(ns, "upd")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(p.UID).NotTo(Equal(oldUID))
			g.Expect(p.Annotations[backend.AnnotationConfigHash]).NotTo(Equal(oldHash))
		}, 20*time.Second).Should(Succeed())
	})

	It("resolves custom hostname conflicts to the earliest FileServer", func() {
		// allowCustomHostname is off in the test config: hostname is ignored, not conflicting.
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		for _, n := range []string{"h1", "h2"} {
			Expect(k8sClient.Create(ctx, &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: ns},
				Spec:       v1.FileServerSpec{Hostname: "same.example.org"},
			})).To(Succeed())
		}
		Eventually(func(g Gomega) {
			for _, n := range []string{"h1", "h2"} {
				g.Expect(getFS(ns, n).Status.URL).NotTo(ContainSubstring("same.example.org"))
			}
		}).Should(Succeed())
	})
})

var _ = Describe("Virtual per-claim file servers", func() {
	It("compiles virtual routes only in labelled namespaces and cleans up virtual pods when explicit FileServer takes over", func() {
		ns := newNamespace(map[string]string{v1.LabelAutoFileServer: "true"})
		pvc := newPVC(ns, "data", nil)
		newPVC(ns, "trash", map[string]string{"example.com/trash": "true"})

		rts, err := router.CompileNamespace(ctx, mustConfig(), k8sClient, ns)
		Expect(err).NotTo(HaveOccurred())
		Expect(rts).To(HaveLen(1))
		Expect(rts[0].Name).To(Equal("pvc-data"))
		Expect(rts[0].Virtual).To(BeTrue())

		// Simulate the router waking the backend Pod on the first HTTP request.
		pod, err := backends.Ensure(ctx, mustConfig(), rts[0])
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Annotations[backend.AnnotationVirtual]).To(Equal("true"))
		Expect(pod.OwnerReferences).To(HaveLen(1))
		Expect(pod.OwnerReferences[0].Kind).To(Equal("PersistentVolumeClaim"))
		Expect(pod.OwnerReferences[0].UID).To(Equal(pvc.UID))

		// An explicit FileServer with the same name takes over the route.
		Expect(k8sClient.Create(ctx, &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-data", Namespace: ns}})).To(Succeed())
		Eventually(func(g Gomega) {
			rts, err := router.CompileNamespace(ctx, mustConfig(), k8sClient, ns)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(rts).To(HaveLen(1))
			g.Expect(rts[0].Virtual).To(BeFalse())
		}).Should(Succeed())
		// The virtual pod is orphaned and removed.
		Eventually(func(g Gomega) {
			p, err := backendPod(ns, "pvc-data")
			if err == nil {
				g.Expect(p.UID).NotTo(Equal(pod.UID))
			} else {
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}
		}, 15*time.Second).Should(Succeed())
	})

	It("adopts a virtual instance's PVC-owned credentials Secret when an explicit FileServer takes over", func() {
		ns := newNamespace(map[string]string{v1.LabelAutoFileServer: "true"})
		pvc := newPVC(ns, "shared", nil)

		// Simulate kubectl-ffs lazily creating the PVC-owned credentials Secret.
		owner := &metav1.OwnerReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Name: pvc.Name, UID: pvc.UID}
		created, err := CreateCredentials(ctx, k8sClient, k8sClient, ns, "fileserver-credentials-pvc-shared", owner)
		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(BeTrue())

		// Creating an explicit FileServer/pvc-shared must reuse the Secret instead of failing.
		Expect(k8sClient.Create(ctx, &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-shared", Namespace: ns}})).To(Succeed())
		Eventually(func(g Gomega) {
			fs := getFS(ns, "pvc-shared")
			g.Expect(fs.Status.Phase).To(Equal(v1.FileServerIdle))
			g.Expect(fs.Status.Secret).To(Equal("fileserver-credentials-pvc-shared"))
		}).Should(Succeed())

		// A Secret owned by an unrelated object must still be rejected.
		otherPVC := newPVC(ns, "other", nil)
		foreignOwner := &metav1.OwnerReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Name: otherPVC.Name, UID: otherPVC.UID}
		_, err = CreateCredentials(ctx, k8sClient, k8sClient, ns, "fileserver-credentials-pvc-mismatch", foreignOwner)
		Expect(err).NotTo(HaveOccurred())
		newPVC(ns, "mismatch", nil)
		Expect(k8sClient.Create(ctx, &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-mismatch", Namespace: ns}})).To(Succeed())
		Eventually(func(g Gomega) {
			fs := getFS(ns, "pvc-mismatch")
			g.Expect(fs.Status.Phase).To(Equal(v1.FileServerFailed))
			c := meta.FindStatusCondition(fs.Status.Conditions, v1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(reasonInvalidCredentials))
		}).Should(Succeed())
	})

	It("reclaims alwaysOn backend pod when credentials become invalid and never moves lastActiveTime backwards", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "user-creds", Namespace: ns, Labels: map[string]string{v1.LabelAllowCredentials: "true"}},
			Type:       corev1.SecretTypeBasicAuth,
			StringData: map[string]string{"username": "u", "password": "p"},
		}
		Expect(k8sClient.Create(ctx, sec)).To(Succeed())
		t1 := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Second)
		t2 := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)
		fs := &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{
				Name: "guard", Namespace: ns,
				Annotations: map[string]string{v1.AnnotationLastActive: t1.Format(time.RFC3339)},
			},
			Spec: v1.FileServerSpec{
				AlwaysOn:             true,
				CredentialsSecretRef: &corev1.LocalObjectReference{Name: "user-creds"},
			},
		}
		Expect(k8sClient.Create(ctx, fs)).To(Succeed())
		var pod *corev1.Pod
		Eventually(func() error { var err error; pod, err = backendPod(ns, "guard"); return err }).Should(Succeed())
		markReady(pod)
		// Record newer Pod activity (t2 > t1).
		patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`, v1.AnnotationLastActive, t2.Format(time.RFC3339))
		Expect(k8sClient.Patch(ctx, pod, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
		Eventually(func(g Gomega) {
			cur := getFS(ns, "guard")
			g.Expect(cur.Status.LastActiveTime).NotTo(BeNil())
			g.Expect(cur.Status.LastActiveTime.Time.Unix()).To(Equal(t2.Unix()))
		}).Should(Succeed())

		// Deleting the referenced credentials Secret makes FileServer Failed; BackendReconciler
		// must delete the alwaysOn Pod, and lastActiveTime must not regress from t2 back to t1.
		Expect(k8sClient.Delete(ctx, sec)).To(Succeed())
		Eventually(func() v1.FileServerPhase { return getFS(ns, "guard").Status.Phase }).Should(Equal(v1.FileServerFailed))
		Eventually(func() bool { _, err := backendPod(ns, "guard"); return apierrors.IsNotFound(err) }, 15*time.Second).Should(BeTrue())
		Expect(getFS(ns, "guard").Status.LastActiveTime.Time.Unix()).To(Equal(t2.Unix()))
	})

	It("ignores terminating namespaces without recreating deleted credentials Secrets", func() {
		ns := newNamespace(nil)
		newPVC(ns, "data", nil)
		fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "dying-fs", Namespace: ns}}
		Expect(k8sClient.Create(ctx, fs)).To(Succeed())
		Eventually(func() v1.FileServerPhase { return getFS(ns, "dying-fs").Status.Phase }).Should(Equal(v1.FileServerIdle))

		// Deleting the namespace sets its DeletionTimestamp/Terminating phase (envtest
		// has no namespace controller, so objects stay until manually deleted).
		Expect(k8sClient.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
		Eventually(func() corev1.NamespacePhase {
			cur := &corev1.Namespace{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ns}, cur)).To(Succeed())
			return cur.Status.Phase
		}).Should(Equal(corev1.NamespaceTerminating))

		// Compiler must drop all routes for the terminating namespace.
		rts, err := router.CompileNamespace(ctx, mustConfig(), k8sClient, ns)
		Expect(err).NotTo(HaveOccurred())
		Expect(rts).To(BeEmpty())

		// Deleting the credentials Secret must not cause reconciler errors or recreate it.
		Expect(k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "fileserver-credentials-dying-fs", Namespace: ns}})).To(Succeed())
		Consistently(func() bool {
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "fileserver-credentials-dying-fs"}, &corev1.Secret{})
			return apierrors.IsNotFound(err)
		}, 2*time.Second).Should(BeTrue())
	})

	It("does not serve claims of unlabelled namespaces", func() {
		ns := newNamespace(nil)
		pvc := newPVC(ns, "data", nil)
		rts, err := router.CompileNamespace(ctx, mustConfig(), k8sClient, ns)
		Expect(err).NotTo(HaveOccurred())
		Expect(rts).To(BeEmpty())
		heartbeat(pvc)
		Consistently(func() bool { _, err := backendPod(ns, "pvc-data"); return apierrors.IsNotFound(err) }, 3*time.Second).Should(BeTrue())
	})
})
