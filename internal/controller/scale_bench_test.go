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
	"runtime"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	rt "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

// indexedCacheReader mimics controller-runtime's informer cache for O(1)
// MatchingFields lookups via client-go's toolscache.Indexer.
type indexedCacheReader struct {
	client.Client
	indexers map[string]toolscache.Indexer
}

func newIndexedCacheReader(base client.Client, idxName string, fn client.IndexerFunc, objs []client.Object) *indexedCacheReader {
	idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
		idxName: func(obj any) ([]string, error) {
			return fn(obj.(client.Object)), nil
		},
	})
	for _, o := range objs {
		_ = idx.Add(o)
	}
	return &indexedCacheReader{
		Client:   base,
		indexers: map[string]toolscache.Indexer{idxName: idx},
	}
}

func (r *indexedCacheReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	if lo.FieldSelector != nil {
		for _, req := range lo.FieldSelector.Requirements() {
			if idx, ok := r.indexers[req.Field]; ok {
				items, err := idx.ByIndex(req.Field, req.Value)
				if err != nil {
					return err
				}
				switch l := list.(type) {
				case *v1.FileServerList:
					l.Items = make([]v1.FileServer, len(items))
					for i, it := range items {
						l.Items[i] = *it.(*v1.FileServer)
					}
					return nil
				case *corev1.PersistentVolumeClaimList:
					l.Items = make([]corev1.PersistentVolumeClaim, len(items))
					for i, it := range items {
						l.Items[i] = *it.(*corev1.PersistentVolumeClaim)
					}
					return nil
				}
			}
		}
	}
	return r.Client.List(ctx, list, opts...)
}

func benchScheme() *rt.Scheme {
	s := rt.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	_ = gwv1.Install(s)
	return s
}

func makeBenchPVCs(ns string, n int) []client.Object {
	objs := make([]client.Object, 0, n)
	largeLastApplied := `{"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":{"name":"pvc","annotations":{"pv.kubernetes.io/bind-completed":"yes"}},"spec":{"accessModes":["ReadWriteMany"],"resources":{"requests":{"storage":"100Gi"}}}}`
	for i := range n {
		mode := corev1.ReadWriteMany
		var lbls map[string]string
		switch i % 4 {
		case 1:
			mode = corev1.ReadWriteOnce
		case 2:
			lbls = map[string]string{v1.LabelTrash: "true"}
		case 3:
			lbls = map[string]string{v1.LabelExposeFileServer: "false"}
		default:
			lbls = map[string]string{"team": "train"}
		}
		sc := "ceph-filesystem"
		objs = append(objs, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("claim-%05d", i),
				Namespace: ns,
				UID:       types.UID(fmt.Sprintf("uid-pvc-%05d", i)),
				Labels:    lbls,
				Annotations: map[string]string{
					corev1.LastAppliedConfigAnnotation: largeLastApplied,
					"pv.kubernetes.io/bind-completed":  "yes",
				},
				ManagedFields: []metav1.ManagedFieldsEntry{{
					Manager:    "kubectl",
					Operation:  metav1.ManagedFieldsOperationApply,
					APIVersion: "v1",
					FieldsType: "FieldsV1",
					FieldsV1:   metav1.NewFieldsV1(`{"f:metadata":{"f:labels":{}},"f:spec":{"f:accessModes":{},"f:resources":{}}}`),
				}},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{mode},
				StorageClassName: &sc,
				VolumeName:       fmt.Sprintf("pvc-vol-%05d", i),
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
				},
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase: corev1.ClaimBound,
				AccessModes: []corev1.PersistentVolumeAccessMode{
					mode,
				},
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		})
	}
	return objs
}

func makeBenchPods(ns string, n int) []*corev1.Pod {
	pods := make([]*corev1.Pod, 0, n)
	largeLastApplied := strings.Repeat("a", 512)
	for i := range n {
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("fileserver-files-pvc-claim-%05d-0", i),
				Namespace: ns,
				Labels: map[string]string{
					labelManagedBy: managedBy,
					labelComponent: componentFileServer,
					labelInstance:  fmt.Sprintf("fileserver-files-pvc-claim-%05d", i),
				},
				Annotations: map[string]string{
					corev1.LastAppliedConfigAnnotation: largeLastApplied,
					"cni.projectcalico.org/podIP":      "10.244.1.2/32",
				},
				ManagedFields: []metav1.ManagedFieldsEntry{{
					Manager:    "kube-controller-manager",
					Operation:  metav1.ManagedFieldsOperationUpdate,
					APIVersion: "v1",
					FieldsType: "FieldsV1",
					FieldsV1:   metav1.NewFieldsV1(`{"f:status":{"f:conditions":{},"f:containerStatuses":{}}}`),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "worker-node-01",
				Containers: []corev1.Container{{
					Name:  fileServerContainer,
					Image: config.DefaultImage,
					Args:  []string{"/data", "--bind", "0.0.0.0", "--port", "5000"},
					Env:   []corev1.EnvVar{{Name: "DUFS_PASSWORD", Value: "secret"}},
				}},
				Volumes: []corev1.Volume{{Name: rootVolumeName}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.244.1.2",
				PodIPs: []corev1.PodIP{
					{IP: "10.244.1.2"},
				},
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
					{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				},
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  fileServerContainer,
					Ready: true,
					Image: config.DefaultImage,
				}},
			},
		})
	}
	return pods
}

func makeBenchFileServers(ns string, n int) []client.Object {
	objs := make([]client.Object, 0, n)
	for i := range n {
		claim := fmt.Sprintf("claim-%05d", i)
		objs = append(objs, &v1.FileServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:      AutoFileServerName(claim),
				Namespace: ns,
				Labels:    map[string]string{labelManagedBy: managedBy},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "v1",
					Kind:       "PersistentVolumeClaim",
					Name:       claim,
					UID:        types.UID(fmt.Sprintf("uid-pvc-%05d", i)),
					Controller: new(true),
				}},
			},
			Spec: v1.FileServerSpec{
				Volumes:  []string{claim},
				AuthMode: v1.AuthModeBasic,
			},
			Status: v1.FileServerStatus{
				Phase:   v1.FileServerIdle,
				URL:     fmt.Sprintf("https://files-pvc-%s-%s.example.com", claim, ns),
				Secret:  v1.SecretName + "-pvc-" + claim,
				Volumes: []string{claim},
			},
		})
	}
	return objs
}

func BenchmarkResolveMountsExplicit(b *testing.B) {
	const ns = "bench-ns"
	s := benchScheme()
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pvcs := makeBenchPVCs(ns, n)
			cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pvcs...).Build()
			r := &FileServerReconciler{Client: cl, Scheme: s}
			fs := &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-claim-00000", Namespace: ns},
				Spec:       v1.FileServerSpec{Volumes: []string{"claim-00000"}},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				mounts, _, _, err := r.resolveMounts(ctx, fs)
				if err != nil || len(mounts) != 1 {
					b.Fatalf("resolveMounts() = (%v, %v)", mounts, err)
				}
			}
		})
	}
}

func BenchmarkResolveMountsAutoDiscovery(b *testing.B) {
	const ns = "bench-ns"
	s := benchScheme()
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pvcs := makeBenchPVCs(ns, n)
			base := fake.NewClientBuilder().WithScheme(s).Build()
			cl := newIndexedCacheReader(base, idxPVCAutoServable, pvcAutoServableIndexKey, pvcs)
			r := &FileServerReconciler{Client: cl, Scheme: s, indexed: true}
			fs := &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: ns},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				mounts, _, _, err := r.resolveMounts(ctx, fs)
				if err != nil || len(mounts) != n/4 {
					b.Fatalf("resolveMounts() len=%d err=%v", len(mounts), err)
				}
			}
		})
	}
}

func BenchmarkPVCWatchMapFunc(b *testing.B) {
	const ns = "bench-ns"
	s := benchScheme()
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			objs := makeBenchFileServers(ns, n)
			base := fake.NewClientBuilder().WithScheme(s).Build()
			cl := newIndexedCacheReader(base, idxFileServerClaim, fileServerClaimIndexKeys, objs)
			targetPVC := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "claim-00000", Namespace: ns},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				reqs := fileServerRequestsForPVC(ctx, cl, targetPVC.Namespace, targetPVC.Name)
				if len(reqs) != 1 {
					b.Fatalf("got %d", len(reqs))
				}
			}
		})
	}
}

func BenchmarkCacheTransformPods(b *testing.B) {
	const ns = "bench-ns"
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			src := makeBenchPods(ns, n)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				for _, p := range src {
					cp := p.DeepCopy()
					out, err := podCacheTransform(cp)
					if err != nil {
						b.Fatal(err)
					}
					_ = out
				}
			}
		})
	}
}

// BenchmarkCacheRetainedHeap compares retained heap bytes per object between
// baseline TransformStripManagedFields and CacheOptions transforms for 10,000 objects.
func BenchmarkCacheRetainedHeap(b *testing.B) {
	const ns = "bench-ns"
	const n = 10000

	measure := func(b *testing.B, name string, build func() []any) {
		b.Run(name, func(b *testing.B) {
			runtime.GC()
			var m1, m2 runtime.MemStats
			runtime.ReadMemStats(&m1)
			kept := build()
			runtime.GC()
			runtime.ReadMemStats(&m2)
			runtime.KeepAlive(kept)
			var delta uint64
			if m2.HeapAlloc > m1.HeapAlloc {
				delta = m2.HeapAlloc - m1.HeapAlloc
			}
			b.ReportMetric(float64(delta)/float64(n), "retained_B/obj")
		})
	}

	measure(b, "Pods_Baseline", func() []any {
		t := cache.TransformStripManagedFields()
		pods := makeBenchPods(ns, n)
		out := make([]any, len(pods))
		for i, p := range pods {
			out[i], _ = t(p)
		}
		return out
	})
	measure(b, "Pods_Optimized", func() []any {
		pods := makeBenchPods(ns, n)
		out := make([]any, len(pods))
		for i, p := range pods {
			out[i], _ = podCacheTransform(p)
		}
		return out
	})
	measure(b, "PVCs_Baseline", func() []any {
		t := cache.TransformStripManagedFields()
		pvcs := makeBenchPVCs(ns, n)
		out := make([]any, len(pvcs))
		for i, p := range pvcs {
			out[i], _ = t(p)
		}
		return out
	})
	measure(b, "PVCs_Optimized", func() []any {
		pvcs := makeBenchPVCs(ns, n)
		out := make([]any, len(pvcs))
		for i, p := range pvcs {
			out[i], _ = pvcCacheTransform(p)
		}
		return out
	})
}

func BenchmarkVolumeReconcileConverged(b *testing.B) {
	const ns = "bench-ns"
	s := benchScheme()
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pvcs := makeBenchPVCs(ns, n)
			fss := makeBenchFileServers(ns, n)
			namespace := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   ns,
					Labels: map[string]string{v1.LabelAutoFileServer: labelTrue},
				},
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
				Data:       map[string]string{config.ConfigKey: testConfig},
			}
			allObjs := make([]client.Object, 0, len(pvcs)+len(fss)+2)
			allObjs = append(allObjs, namespace, cm)
			allObjs = append(allObjs, pvcs...)
			allObjs = append(allObjs, fss...)
			cl := fake.NewClientBuilder().WithScheme(s).WithObjects(allObjs...).WithStatusSubresource(&v1.FileServer{}).Build()
			loader := &config.Loader{Reader: cl, Namespace: configNamespace}
			r := &VolumeReconciler{Client: cl, Config: loader}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "claim-00000"}}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFileServerReconcileConverged(b *testing.B) {
	const ns = "bench-ns"
	s := benchScheme()
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pvcs := makeBenchPVCs(ns, n)
			fss := makeBenchFileServers(ns, 1)
			fs := fss[0].(*v1.FileServer)
			name := config.WorkloadName(fs.Name)
			lbls := map[string]string{
				labelManagedBy: managedBy, labelComponent: componentFileServer, labelInstance: name,
			}
			cfg, err := config.Parse([]byte(testConfig))
			if err != nil {
				b.Fatal(err)
			}
			sec := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: config.SecretName(fs.Name), Namespace: ns, Labels: lbls},
				Type:       corev1.SecretTypeBasicAuth,
				Data: map[string][]byte{
					corev1.BasicAuthUsernameKey: []byte(fileServerUser),
					corev1.BasicAuthPasswordKey: []byte("0123456789abcdef0123456789abcdef"),
				},
			}
			creds, _ := extractCredentials(sec)
			mounts := []resolvedMount{{Name: "claim-00000", ClaimName: "claim-00000"}}
			caps, _ := resolveCapabilities(cfg, fs)
			podCfg, _, _ := resolvePodSettings(cfg, fs, mounts, nil)
			prefix := config.RoutePathPrefix(cfg, fs)
			wfp := workloadConfigFingerprint(cfg, fs, false, caps, podCfg, prefix)
			dep := fileServerDeployment(fs, cfg, name, lbls, mounts, creds, false, caps, podCfg, prefix, wfp, 0)
			svc := fileServerService(fs, name, lbls)
			route := fileServerHTTPRoute(fs, cfg, name, config.RouteHost(cfg, fs), prefix, lbls, false, configNamespace)
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: configNamespace},
				Data:       map[string]string{config.ConfigKey: testConfig},
			}
			allObjs := make([]client.Object, 0, len(pvcs)+6)
			allObjs = append(allObjs, cm, fs, sec, dep, svc, route)
			allObjs = append(allObjs, pvcs...)
			cl := fake.NewClientBuilder().WithScheme(s).WithObjects(allObjs...).
				WithStatusSubresource(&v1.FileServer{}, &appsv1.Deployment{}).Build()
			loader := &config.Loader{Reader: cl, Namespace: configNamespace}
			r := &FileServerReconciler{
				Client: cl,
				Scheme: s,
				Config: loader,
				Now:    func() time.Time { return time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC) },
			}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: fs.Name}}
			ctx := context.Background()
			// Warm status once.
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
