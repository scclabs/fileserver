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
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	klabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

const (
	fileServerPort     = 5000
	fileServerPortName = "http"
	fileServerUser     = "fileserver"
	// labelInstance identifies the file server pods and service.
	labelInstance = "app.kubernetes.io/instance"
	// labelManagedBy and labelComponent mark the objects of a file server.
	labelManagedBy      = "app.kubernetes.io/managed-by"
	managedBy           = "fileserver"
	labelComponent      = "app.kubernetes.io/component"
	componentFileServer = "fileserver"
	kindSecret          = "Secret"
	// annotationServedVolumes on the pod template restarts dufs when volumes change.
	annotationServedVolumes = "fileserver.scclabs.dev/volumes"
	// rootVolumeName is the scratch emptyDir at /data; the volumes are mounted under it.
	rootVolumeName = "root"
	// fileServerContainer is the dufs container, also the name of its binary.
	fileServerContainer = "dufs"
	// activityProbeInterval is how often a running server's access log is read.
	activityProbeInterval = time.Minute
)

// ActivityFunc returns the time of the latest request served by a running
// file server pod (zero when unknown). It reads the dufs access log.
type ActivityFunc func(ctx context.Context, namespace, pod string, since time.Time) (time.Time, error)

// FileServerReconciler runs dufs for the volumes of a namespace while it is
// in use and scales it to zero after idleTimeout.
type FileServerReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Config   *config.Loader
	Activity ActivityFunc
	Now      func() time.Time
}

// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;create;update;patch;delete

func (r *FileServerReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func lastActive(fs *v1.FileServer) time.Time {
	var t time.Time
	if s := fs.Annotations[v1.AnnotationLastActive]; s != "" {
		t, _ = time.Parse(time.RFC3339, s)
	}
	if st := fs.Status.LastActiveTime; st != nil && st.After(t) {
		t = st.Time
	}
	return t
}

func (r *FileServerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	fs := &v1.FileServer{}
	if err := r.Get(ctx, req.NamespacedName, fs); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !fs.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	orig := fs.DeepCopy()
	name := "fileserver-files-" + fs.Name
	idle := cfg.FileServer.IdleTimeout.Duration
	if fs.Spec.IdleTimeout != nil {
		idle = fs.Spec.IdleTimeout.Duration
	}

	mounts, err := r.resolveMounts(ctx, fs)
	if spe, ok := errors.AsType[*invalidSubPathError](err); ok {
		r.recordInvalidSubPath(fs, orig, spe.Error(), log)
		return ctrl.Result{}, r.Status().Patch(ctx, fs, client.MergeFrom(orig))
	}
	if selErr, ok := errors.AsType[*invalidVolumeSelectorError](err); ok {
		recordFailed(fs, orig, "InvalidVolumeSelector", selErr.Error(), log)
		return ctrl.Result{}, r.Status().Patch(ctx, fs, client.MergeFrom(orig))
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	var secret *corev1.Secret
	if fs.Spec.AuthMode != v1.AuthModeExternal {
		secret, err = r.ensureSecret(ctx, fs)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	now := r.now()
	dep, active, running, err := r.reconcileActivity(ctx, fs, name, log)
	if err != nil {
		return ctrl.Result{}, err
	}
	wantUp := !active.IsZero() && now.Sub(active) < idle && len(mounts) > 0

	host := cfg.Ingress.Host(cfg.FileServer.HostPrefix + fs.Namespace)
	if fs.Name != v1.DefaultName {
		host = cfg.Ingress.Host(cfg.FileServer.HostPrefix + fs.Name + "-" + fs.Namespace)
	}
	labels := map[string]string{
		labelManagedBy: managedBy, labelComponent: componentFileServer,
		labelInstance: name,
	}
	replicas := int32(0)
	if wantUp {
		replicas = 1
	}
	// Without an ingress domain the hosts are invalid, so no Ingress is applied.
	published := cfg.Ingress.Domain != ""
	objs := []client.Object{
		fileServerDeployment(fs, cfg, name, labels, mounts, secret, replicas),
		fileServerService(fs, name, labels),
	}
	if published {
		objs = append(objs, fileServerIngress(fs, cfg, name, host, labels))
	}
	for _, o := range objs {
		if err := ctrl.SetControllerReference(fs, o, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := apply(ctx, r.Client, o); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply %T: %w", o, err)
		}
	}

	if secret != nil {
		fs.Status.Secret = secret.Name
	} else {
		fs.Status.Secret = ""
	}
	volNames := make([]string, len(mounts))
	for i, m := range mounts {
		volNames[i] = m.Name
	}
	fs.Status.Volumes = volNames
	ready := running && dep.Status.UpdatedReplicas == dep.Status.Replicas && dep.Generation == dep.Status.ObservedGeneration
	recordPhase(fs, orig, published, wantUp, ready, len(mounts) == 0,
		cfg.Ingress.URL(strings.TrimSuffix(host, "."+cfg.Ingress.Domain)), log)
	if err := r.Status().Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
		return ctrl.Result{}, err
	}
	if !wantUp {
		return ctrl.Result{}, nil
	}
	// Check activity again before the idle deadline.
	return ctrl.Result{RequeueAfter: min(idle-now.Sub(active)+time.Second, activityProbeInterval)}, nil
}

func (r *FileServerReconciler) reconcileActivity(
	ctx context.Context, fs *v1.FileServer, name string, log logr.Logger,
) (*appsv1.Deployment, time.Time, bool, error) {
	active := lastActive(fs)
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, time.Time{}, false, err
	}
	running := err == nil && dep.Status.ReadyReplicas > 0
	if running && r.Activity != nil {
		if t, err := r.podActivity(ctx, fs.Namespace, name, active); err != nil {
			log.V(1).Info("Could not read file server activity", "error", err.Error())
		} else if t.After(active) {
			active = t
		}
	}
	if !active.IsZero() {
		fs.Status.LastActiveTime = &metav1.Time{Time: active}
	}
	return dep, active, running, nil
}

// recordPhase sets the file server phase, the address and the Ready
// condition. The address is empty while the server cannot be published.
func recordPhase(fs *v1.FileServer, orig *v1.FileServer, published, wantUp, ready, noVolumes bool,
	url string, log logr.Logger) {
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
	msg := ""
	switch {
	case !published:
		msg = "the operator config sets no ingress domain (ingress.domain), so the file server has no address"
	case noVolumes:
		msg = "no ReadWriteMany volumes to serve"
	}
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: conditionStatus(fs.Status.Phase == v1.FileServerReady),
		Reason: string(fs.Status.Phase), Message: msg, ObservedGeneration: fs.Generation,
	})
	if fs.Status.Phase != orig.Status.Phase {
		log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	}
}

func conditionStatus(b bool) metav1.ConditionStatus {
	if b {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// resolvedMount describes one PVC path exposed under /data/<Name>.
type resolvedMount struct {
	Name      string
	ClaimName string
	SubPath   string
	ReadOnly  bool
}

type invalidSubPathError struct {
	mount string
	err   error
}

func (e *invalidSubPathError) Error() string {
	return fmt.Sprintf("mount %s has invalid subPath: %s", e.mount, e.err)
}

// invalidVolumeSelectorError reports a spec.volumeSelector that cannot be
// compiled into a label selector.
type invalidVolumeSelectorError struct {
	err error
}

func (e *invalidVolumeSelectorError) Error() string {
	return "spec.volumeSelector is invalid: " + e.err.Error()
}

func cleanSubPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if strings.HasPrefix(trimmed, "/") || strings.Contains(trimmed, "\\") {
		return "", fmt.Errorf("%q must be a relative path without backslashes", raw)
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "." || seg == ".." {
			return "", fmt.Errorf("%q must not contain dot segments", raw)
		}
	}
	cleaned := strings.Trim(path.Clean(trimmed), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("%q resolves outside the claim root", raw)
	}
	return cleaned, nil
}

func (r *FileServerReconciler) recordInvalidSubPath(fs, orig *v1.FileServer, msg string, log logr.Logger) {
	recordFailed(fs, orig, "InvalidSubPath", msg, log)
}

// recordFailed marks the file server Failed with a typed condition so clients
// see the configuration problem instead of an endless reconcile retry.
func recordFailed(fs, orig *v1.FileServer, reason, msg string, log logr.Logger) {
	fs.Status.URL = ""
	fs.Status.Phase = v1.FileServerFailed
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: metav1.ConditionFalse,
		Reason: reason, Message: msg, ObservedGeneration: fs.Generation,
	})
	if fs.Status.Phase != orig.Status.Phase {
		log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	}
}

// ignored reports whether a claim carries the ignore label, which keeps it from being served.
func ignored(pvc *corev1.PersistentVolumeClaim) bool { return pvc.Labels[v1.LabelIgnore] == "true" }

func mountFromPVC(name string, pvc *corev1.PersistentVolumeClaim, subPath string, readOnly bool) (resolvedMount, error) {
	ro := readOnly || pvc.Annotations[v1.AnnotationReadOnly] == "true"
	spRaw := subPath
	if spRaw == "" {
		spRaw = pvc.Annotations[v1.AnnotationSubPath]
	}
	sp, err := cleanSubPath(spRaw)
	if err != nil {
		return resolvedMount{}, &invalidSubPathError{mount: name, err: err}
	}
	return resolvedMount{Name: name, ClaimName: pvc.Name, SubPath: sp, ReadOnly: ro}, nil
}

// resolveMounts returns the PVC mounts to serve: explicit volumeMounts first,
// then listed volumes, or every live ReadWriteMany PVC when both are empty.
func (r *FileServerReconciler) resolveMounts(ctx context.Context, fs *v1.FileServer) ([]resolvedMount, error) {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, list, client.InNamespace(fs.Namespace)); err != nil {
		return nil, err
	}
	pvcs := make(map[string]*corev1.PersistentVolumeClaim, len(list.Items))
	for i := range list.Items {
		pvc := &list.Items[i]
		if ignored(pvc) || !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		pvcs[pvc.Name] = pvc
	}

	var out []resolvedMount
	seen := make(map[string]bool)
	for _, vm := range fs.Spec.VolumeMounts {
		pvc, ok := pvcs[vm.ClaimName]
		if !ok || seen[vm.Name] {
			continue
		}
		m, err := mountFromPVC(vm.Name, pvc, vm.SubPath, vm.ReadOnly)
		if err != nil {
			return nil, err
		}
		seen[vm.Name] = true
		out = append(out, m)
	}
	if len(fs.Spec.Volumes) > 0 {
		for _, v := range fs.Spec.Volumes {
			pvc, ok := pvcs[v]
			if !ok || seen[v] {
				continue
			}
			m, err := mountFromPVC(v, pvc, "", false)
			if err != nil {
				return nil, err
			}
			seen[v] = true
			out = append(out, m)
		}
	} else if len(fs.Spec.VolumeMounts) == 0 {
		selector, err := automaticVolumeSelector(fs)
		if err != nil {
			return nil, err
		}
		for _, pvc := range pvcs {
			if !slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) {
				continue
			}
			if pvc.Labels[v1.LabelExposeFileServer] == "false" {
				continue
			}
			if selector != nil && !selector.Matches(klabels.Set(pvc.Labels)) {
				continue
			}
			m, err := mountFromPVC(pvc.Name, pvc, "", false)
			if err != nil {
				return nil, err
			}
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b resolvedMount) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

// automaticVolumeSelector compiles spec.volumeSelector once for discovery.
// A nil selector means "match every eligible claim"; an invalid selector is a
// configuration error the reconciler reports as InvalidVolumeSelector.
func automaticVolumeSelector(fs *v1.FileServer) (klabels.Selector, error) {
	if fs.Spec.VolumeSelector == nil {
		return nil, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(fs.Spec.VolumeSelector)
	if err != nil {
		return nil, &invalidVolumeSelectorError{err: err}
	}
	return selector, nil
}

func (r *FileServerReconciler) ensureSecret(ctx context.Context, fs *v1.FileServer) (*corev1.Secret, error) {
	s := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: v1.SecretName}, s)
	if err == nil && len(s.Data["password"]) > 0 {
		return s, nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	s = &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: kindSecret},
		ObjectMeta: metav1.ObjectMeta{
			Name: v1.SecretName, Namespace: fs.Namespace,
			Labels: map[string]string{labelManagedBy: managedBy, labelComponent: componentFileServer},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte(fileServerUser),
			corev1.BasicAuthPasswordKey: []byte(hex.EncodeToString(b)),
		},
	}
	if err := ctrl.SetControllerReference(fs, s, r.Scheme); err != nil {
		return nil, err
	}
	return s, apply(ctx, r.Client, s)
}

func servedMountsFingerprint(mounts []resolvedMount, externalAuth bool) string {
	parts := make([]string, 0, len(mounts))
	for _, m := range mounts {
		entry := m.Name
		if m.ClaimName != m.Name {
			entry += "=" + m.ClaimName
		}
		if m.SubPath != "" {
			entry += ":" + m.SubPath
		}
		if m.ReadOnly {
			entry += ":ro"
		}
		parts = append(parts, entry)
	}
	fp := strings.Join(parts, ",")
	if externalAuth {
		fp += "|auth=external"
	}
	return fp
}

func fileServerDeployment(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string,
	mounts []resolvedMount, secret *corev1.Secret, replicas int32) *appsv1.Deployment {
	var podVols []corev1.Volume
	var volMounts []corev1.VolumeMount
	seenClaims := make(map[string]bool, len(mounts))
	for _, m := range mounts {
		volName := "v-" + m.ClaimName
		if !seenClaims[m.ClaimName] {
			seenClaims[m.ClaimName] = true
			podVols = append(podVols, corev1.Volume{Name: volName, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ClaimName},
			}})
		}
		volMounts = append(volMounts, corev1.VolumeMount{
			Name:      volName,
			MountPath: "/data/" + m.Name,
			SubPath:   m.SubPath,
			ReadOnly:  m.ReadOnly,
		})
	}
	// dufs serves /data, but only writable mounts allow uploads: every other
	// path (including /:ro and explicit readOnly mounts) stays read-only.
	rules := make([]string, 0, 1+len(mounts))
	rules = append(rules, "/:ro")
	for _, m := range mounts {
		if !m.ReadOnly {
			rules = append(rules, "/"+m.Name+":rw")
		}
	}

	var env []corev1.EnvVar
	var auth string
	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	if externalAuth {
		auth = "@" + strings.Join(rules, ",")
	} else {
		secretName := v1.SecretName
		if secret != nil {
			secretName = secret.Name
		}
		// The password is part of the auth rule; it is passed through the env from
		// the Secret so it never shows in the pod spec.
		env = []corev1.EnvVar{
			{Name: "DUFS_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName}, Key: corev1.BasicAuthPasswordKey,
			}}},
		}
		auth = fileServerUser + ":$(DUFS_PASSWORD)@" + strings.Join(rules, ",")
	}
	args := []string{
		"/data", "--bind", "0.0.0.0", "--port", strconv.Itoa(fileServerPort),
		"--allow-all", "--enable-cors", "--auth", auth,
		"--log-format", `$time_iso8601 $remote_user "$request" $status`,
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}
	return &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{labelInstance: name}},
			// Only one pod may hold the volumes at a time.
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{
					annotationServedVolumes: servedMountsFingerprint(mounts, externalAuth),
				}},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: new(false),
					EnableServiceLinks:           new(false),
					SecurityContext: &corev1.PodSecurityContext{
						// Files keep the ownership training jobs use (fsGroup 1000 in the past).
						RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
						RunAsNonRoot: new(true), SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						FSGroupChangePolicy: new(corev1.FSGroupChangeOnRootMismatch),
					},
					Containers: []corev1.Container{{
						Name: fileServerContainer, Image: cfg.FileServer.Image,
						Command: []string{fileServerContainer},
						Args:    args,
						Env:     env,
						Ports:   []corev1.ContainerPort{{Name: fileServerPortName, ContainerPort: fileServerPort}},
						ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
							Path: "/__dufs__/health", Port: intstr.FromString(fileServerPortName),
						}}, PeriodSeconds: 5},
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi"),
						}, Limits: res},
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
							Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						// The volumes nest under root, so runc creates their mountpoints
						// in it; root is writable at the mount level and dufs' rules
						// keep it read-only.
						VolumeMounts: append(volMounts, corev1.VolumeMount{Name: rootVolumeName, MountPath: "/data"}),
					}},
					Volumes: append(podVols, corev1.Volume{Name: rootVolumeName, VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: new(resource.MustParse("1Mi"))},
					}}),
				},
			},
		},
	}
}

func fileServerService(fs *v1.FileServer, name string, labels map[string]string) *corev1.Service {
	return &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{labelInstance: name},
			Ports:    []corev1.ServicePort{{Name: fileServerPortName, Port: 80, TargetPort: intstr.FromString(fileServerPortName)}},
		},
	}
}

func fileServerIngress(fs *v1.FileServer, cfg *config.Config, name, host string, labels map[string]string) *networkingv1.Ingress {
	pt := networkingv1.PathTypePrefix
	annotations := map[string]string{
		// Large uploads: no body limit, stream instead of buffering, long timeouts.
		"nginx.ingress.kubernetes.io/proxy-body-size":         "0",
		"nginx.ingress.kubernetes.io/proxy-request-buffering": "off",
		"nginx.ingress.kubernetes.io/proxy-buffering":         "off",
		"nginx.ingress.kubernetes.io/proxy-read-timeout":      "3600",
		"nginx.ingress.kubernetes.io/proxy-send-timeout":      "3600",
	}
	if len(cfg.Ingress.Annotations) > 0 {
		maps.Copy(annotations, cfg.Ingress.Annotations)
	}
	ing := &networkingv1.Ingress{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels, Annotations: annotations},
		Spec: networkingv1.IngressSpec{
			TLS: []networkingv1.IngressTLS{{Hosts: []string{host}, SecretName: cfg.Ingress.TLSSecret}},
			Rules: []networkingv1.IngressRule{{Host: host, IngressRuleValue: networkingv1.IngressRuleValue{
				HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{
					Path: "/", PathType: &pt,
					Backend: networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{
						Name: name, Port: networkingv1.ServiceBackendPort{Name: fileServerPortName},
					}},
				}}},
			}}},
		},
	}
	if cfg.Ingress.ClassName != "" {
		ing.Spec.IngressClassName = &cfg.Ingress.ClassName
	}
	return ing
}

func (r *FileServerReconciler) podActivity(ctx context.Context, ns, name string, since time.Time) (time.Time, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{labelInstance: name}); err != nil {
		return time.Time{}, err
	}
	var latest time.Time
	for _, p := range pods.Items {
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		t, err := r.Activity(ctx, ns, p.Name, since)
		if err != nil {
			return latest, err
		}
		if t.After(latest) {
			latest = t
		}
	}
	return latest, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *FileServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Volume changes in a namespace update its file servers.
	byNamespace := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list, client.InNamespace(o.GetNamespace())); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for _, fs := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&fs)})
		}
		return out
	})
	// A changed operator config publishes or unpublishes every file server at once.
	platformConfigChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for _, fs := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&fs)})
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.FileServer{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&networkingv1.Ingress{}).
		Watches(&corev1.PersistentVolumeClaim{}, byNamespace, builder.WithPredicates(predicate.Or(
			predicate.LabelChangedPredicate{}, predicate.AnnotationChangedPredicate{}, predicate.GenerationChangedPredicate{}))).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.Config.Namespace && o.GetName() == r.Config.ConfigMapName()
		}))).
		Named("fileserver").
		Complete(r)
}
