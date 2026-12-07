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
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	klabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/metrics"
)

const (
	fileServerPort     = 5000
	fileServerPortName = "http"
	// fileServerServicePort is the port of the file server Service.
	fileServerServicePort = 80
	fileServerUser        = "fileserver"
	defaultReadOnlyUser   = "fileserver-ro"
	// labelInstance identifies the file server pods and service.
	labelInstance = "app.kubernetes.io/instance"
	// labelManagedBy and labelComponent mark the objects of a file server.
	labelManagedBy      = "app.kubernetes.io/managed-by"
	managedBy           = "fileserver"
	labelComponent      = "app.kubernetes.io/component"
	componentFileServer = "fileserver"
	kindSecret          = "Secret"
	// labelTrue is the "true" value of boolean labels and annotations.
	labelTrue = "true"
	// annotationServedVolumes on the pod template restarts dufs when volumes change.
	annotationServedVolumes = "fileserver.scclabs.dev/volumes"
	// annotationCredentialsHash triggers a pod rollout whenever credentials change.
	annotationCredentialsHash = "fileserver.scclabs.dev/credentials-hash"
	// annotationWorkloadConfig triggers a pod rollout whenever pod/capabilities/path config changes.
	annotationWorkloadConfig = "fileserver.scclabs.dev/config-hash"
	// rootVolumeName is the scratch emptyDir at /data; the volumes are mounted under it.
	rootVolumeName = "root"
	// fileServerContainer is the dufs container, also the name of its binary.
	fileServerContainer = "dufs"
	// activityProbeInterval is how often a running server's access log is read.
	activityProbeInterval = time.Minute
	// podLogTimeout bounds kubelet log reads so a wedged node cannot stall workers.
	podLogTimeout = 5 * time.Second
	// defaultMaxConcurrentReconciles tunes parallel controller worker throughput.
	defaultMaxConcurrentReconciles = 16

	fieldGroup          = "group"
	fieldKind           = "kind"
	fieldName           = "name"
	fieldSpec           = "spec"
	kindHTTPRoute       = "HTTPRoute"
	kindService         = "Service"
	headerAuthorization = "Authorization"
	headerKubeportNS    = "X-Kubeport-Namespace"
	dufsDataDir         = "/data"
)

// ActivityFunc returns the time of the latest request served by a running
// file server pod (zero when unknown). It reads the dufs access log.
type ActivityFunc func(ctx context.Context, namespace, pod string, since time.Time) (time.Time, error)

// InFlightChecker reports whether the activator currently has active proxied requests
// for a FileServer so it is not scaled to zero mid-transfer.
type InFlightChecker interface {
	IsActive(namespace, name string) bool
}

type appliedSnapshot struct {
	fsUID            types.UID
	fsGen            int64
	authMode         v1.FileServerAuthMode
	cfgVer           uint64
	mountsFP         string
	workloadFP       string
	credHash         string
	replicas         int32
	published        bool
	extPolicy        bool
	extProvider      string
	netPolEnabled    bool
	backendActivator bool
	routePath        string
	secretRV         string
	depRV            string
	depReplicas      int32
	svcRV            string
	routeGen         int64
	routeMetaHash    string
	netPolRV         string
	extPolicyRV      string
}

// FileServerReconciler runs dufs for the volumes of a namespace while it is
// in use and scales it to zero after idleTimeout.
type FileServerReconciler struct {
	client.Client
	APIReader         client.Reader
	Scheme            *runtime.Scheme
	Config            *config.Loader
	Activity          ActivityFunc
	Now               func() time.Time
	Recorder          events.EventRecorder
	InFlight          InFlightChecker
	Metrics           *metrics.Collector
	OperatorNamespace string

	indexed   bool
	applied   sync.Map // types.NamespacedName -> appliedSnapshot
	conflicts sync.Map // types.NamespacedName -> string (joined SecurityContext conflict keys)
}

// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=fileserver.scclabs.dev,resources=fileservers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=services;secrets,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=referencegrants,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=agentgateway.dev,resources=agentgatewaypolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=gateway.envoyproxy.io,resources=securitypolicies,verbs=get;list;watch;create;patch;delete

func (r *FileServerReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func clientInNamespace(ns string) client.InNamespace {
	return client.InNamespace(ns)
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
		if apierrors.IsNotFound(err) {
			if cleanErr := r.cleanupOnDelete(ctx, req.NamespacedName); cleanErr != nil {
				return ctrl.Result{}, cleanErr
			}
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !fs.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.cleanupOnDelete(ctx, req.NamespacedName)
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	orig := fs.DeepCopy()
	name := config.WorkloadName(fs.Name)

	caps, failed, err := r.validateSpecAndCapabilities(ctx, fs, orig, name, cfg, log)
	if err != nil || failed {
		return ctrl.Result{}, err
	}
	if failed, err := r.validateCustomHostname(ctx, fs, orig, name, cfg, log); err != nil || failed {
		return ctrl.Result{}, err
	}

	mounts, skipped, pvcMap, err := r.resolveMounts(ctx, fs)
	if err != nil {
		return ctrl.Result{}, r.handleMountError(ctx, fs, orig, name, cfg, err, log)
	}
	mountAtRoot := effectiveMountAtRoot(cfg, fs)
	if mountAtRoot && len(mounts) > 1 {
		msg := fmt.Sprintf("mountAtRoot requires at most 1 served volume, got %d", len(mounts))
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidMountAtRoot", msg)
		recordFailed(fs, orig, "InvalidMountAtRoot", msg, log)
		return ctrl.Result{}, r.failAndStop(ctx, fs, orig, name, cfg)
	}

	podCfg, scConflicts, err := resolvePodSettings(cfg, fs, mounts, pvcMap)
	if err != nil {
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidSecurityContext", err.Error())
		recordFailed(fs, orig, "InvalidSecurityContext", err.Error(), log)
		return ctrl.Result{}, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	r.syncSecurityContextEvents(req.NamespacedName, fs, scConflicts)

	creds, failed, err := r.reconcileAuth(ctx, fs, orig, cfg, name, log)
	if err != nil || failed {
		return ctrl.Result{}, err
	}

	now := r.now()
	dep, depFound, active, running, err := r.reconcileActivity(ctx, fs, name, log)
	if err != nil {
		return ctrl.Result{}, err
	}
	inFlight := r.InFlight != nil && r.InFlight.IsActive(fs.Namespace, fs.Name)
	if inFlight && now.After(active) {
		active = now
	}
	if !active.IsZero() {
		fs.Status.LastActiveTime = &metav1.Time{Time: active.UTC().Truncate(time.Second)}
	}

	idle := idleTimeoutFor(fs, cfg)
	wantUp := wantServerUp(fs, mounts, inFlight, idle, now, active)

	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	fp := servedMountsFingerprint(mounts, externalAuth)
	pathPrefix := config.RoutePathPrefix(cfg, fs)
	workloadFP := workloadConfigFingerprint(cfg, fs, mountAtRoot, caps, podCfg, pathPrefix)
	credHash := ""
	if creds != nil {
		credHash = creds.CredHash
	}

	ready := isDeploymentReady(dep, depFound, running, fp, workloadFP, credHash)
	useActivator := cfg.Activator.Enabled && (!wantUp || !ready || cfg.Activator.ProxyAllTraffic)

	host := config.RouteHost(cfg, fs)
	extURL := config.ExternalURL(cfg, fs)

	if err := r.reconcileWorkloads(
		ctx, req.NamespacedName, fs, cfg, name, host, pathPrefix,
		mounts, creds, mountAtRoot, caps, podCfg, fp, workloadFP, credHash,
		dep, depFound, wantUp, useActivator,
	); err != nil {
		return ctrl.Result{}, err
	}

	r.computeFileServerStatus(ctx, fs, cfg, name, extURL, mounts, skipped, creds, wantUp, ready, pvcMap)
	if !statusEqual(orig.Status, fs.Status) {
		if err := r.Status().Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.recordStatusSideEffects(fs, orig, now, log)
	pollCreds := fs.Spec.CredentialsSecretRef != nil && wantUp
	return nextReconcileResult(wantUp, fs.Spec.AlwaysOn, running, r.Activity != nil, pollCreds, idle, now, active), nil
}

func (r *FileServerReconciler) cleanupOnDelete(ctx context.Context, key types.NamespacedName) error {
	r.applied.Delete(key)
	r.conflicts.Delete(key)
	r.Metrics.Delete(key)
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return nil
	}
	if err := r.reconcileReferenceGrant(ctx, key.Namespace, cfg, false, key.Name); err != nil {
		return err
	}
	return r.reconcileExtAuthReferenceGrant(ctx, key.Namespace, cfg, false, key.Name)
}

func (r *FileServerReconciler) syncSecurityContextEvents(key types.NamespacedName, fs *v1.FileServer, scConflicts []string) {
	if len(scConflicts) == 0 {
		r.conflicts.Delete(key)
		return
	}
	conflictKey := strings.Join(scConflicts, ",")
	if prev, loaded := r.conflicts.Load(key); loaded && prev.(string) == conflictKey {
		return
	}
	for _, cKey := range scConflicts {
		r.emitEvent(fs, corev1.EventTypeWarning, "SecurityContextConflict", "ResolveSecurityContext",
			"Mounted PVCs have conflicting %s annotations; keeping default", cKey)
	}
	r.conflicts.Store(key, conflictKey)
}

func (r *FileServerReconciler) validateSpecAndCapabilities(
	ctx context.Context, fs, orig *v1.FileServer, name string, cfg *config.Config, log logr.Logger,
) (resolvedCapabilities, bool, error) {
	if fs.Spec.AuthMode != "" && fs.Spec.AuthMode != v1.AuthModeBasic && fs.Spec.AuthMode != v1.AuthModeExternal {
		msg := fmt.Sprintf("unsupported authMode %q", fs.Spec.AuthMode)
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidAuthMode", msg)
		recordFailed(fs, orig, "InvalidAuthMode", msg, log)
		return resolvedCapabilities{}, true, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	if fs.Spec.Suspend && fs.Spec.AlwaysOn {
		const msg = "spec.suspend and spec.alwaysOn cannot both be true"
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidSpec", msg)
		recordFailed(fs, orig, "InvalidSpec", msg, log)
		return resolvedCapabilities{}, true, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	if fs.Spec.IdleTimeout != nil && fs.Spec.IdleTimeout.Duration <= 0 {
		const msg = "spec.idleTimeout must be positive"
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidSpec", msg)
		recordFailed(fs, orig, "InvalidSpec", msg, log)
		return resolvedCapabilities{}, true, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	caps, err := resolveCapabilities(cfg, fs)
	if err != nil {
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidCapabilities", err.Error())
		recordFailed(fs, orig, "InvalidCapabilities", err.Error(), log)
		return resolvedCapabilities{}, true, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	return caps, false, nil
}

func (r *FileServerReconciler) validateCustomHostname(
	ctx context.Context, fs, orig *v1.FileServer, name string, cfg *config.Config, log logr.Logger,
) (bool, error) {
	if fs.Spec.Hostname == "" {
		return false, nil
	}
	if !cfg.Gateway.AllowCustomHostname {
		const msg = "spec.hostname is disabled by platform config (gateway.allowCustomHostname=false)"
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "HostnameNotAllowed", msg)
		recordFailed(fs, orig, "HostnameNotAllowed", msg, log)
		return true, r.failAndStop(ctx, fs, orig, name, cfg)
	}
	h := strings.ToLower(fs.Spec.Hostname)
	d := strings.ToLower(cfg.Gateway.Domain)
	if d != "" {
		ownAuto := strings.ToLower(cfg.Gateway.Host(config.HostLabel(cfg.FileServer.HostPrefix, fs.Name, fs.Namespace)))
		if h == d || (strings.HasSuffix(h, "."+d) &&
			strings.HasPrefix(strings.TrimSuffix(h, "."+d), strings.ToLower(cfg.FileServer.HostPrefix)) &&
			h != ownAuto) {
			msg := fmt.Sprintf("spec.hostname %q collides with reserved operator domain/prefix", fs.Spec.Hostname)
			r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "HostnameReserved", msg)
			recordFailed(fs, orig, "HostnameReserved", msg, log)
			return true, r.failAndStop(ctx, fs, orig, name, cfg)
		}
	}
	list := &v1.FileServerList{}
	if r.indexed {
		if err := r.List(ctx, list, client.MatchingFields{idxFileServerHostname: h}); err != nil {
			return false, err
		}
	} else {
		if err := r.List(ctx, list); err != nil {
			return false, err
		}
	}
	for i := range list.Items {
		other := &list.Items[i]
		if !other.DeletionTimestamp.IsZero() || (other.Namespace == fs.Namespace && other.Name == fs.Name) ||
			!strings.EqualFold(other.Spec.Hostname, fs.Spec.Hostname) {
			continue
		}
		if fileServerTakesHostnamePrecedence(other, fs) {
			msg := fmt.Sprintf("spec.hostname %q conflicts with FileServer %s/%s", fs.Spec.Hostname, other.Namespace, other.Name)
			r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "HostnameConflict", msg)
			recordFailed(fs, orig, "HostnameConflict", msg, log)
			return true, r.failAndStop(ctx, fs, orig, name, cfg)
		}
	}
	return false, nil
}

func fileServerTakesHostnamePrecedence(other, cur *v1.FileServer) bool {
	if !other.CreationTimestamp.Equal(&cur.CreationTimestamp) {
		return other.CreationTimestamp.Before(&cur.CreationTimestamp)
	}
	return other.Namespace+"/"+other.Name < cur.Namespace+"/"+cur.Name
}

func isDeploymentReady(dep *appsv1.Deployment, depFound, running bool, fp, workloadFP, credHash string) bool {
	return running && depFound &&
		dep.Status.UpdatedReplicas == dep.Status.Replicas &&
		dep.Generation == dep.Status.ObservedGeneration &&
		dep.Spec.Template.Annotations[annotationServedVolumes] == fp &&
		dep.Spec.Template.Annotations[annotationWorkloadConfig] == workloadFP &&
		(credHash == "" || dep.Spec.Template.Annotations[annotationCredentialsHash] == credHash)
}

func wantServerUp(fs *v1.FileServer, mounts []resolvedMount, inFlight bool, idle time.Duration, now, active time.Time) bool {
	if fs.Spec.Suspend || len(mounts) == 0 {
		return false
	}
	if fs.Spec.AlwaysOn || inFlight {
		return true
	}
	return !active.IsZero() && idle > 0 && now.Sub(active) < idle
}

func idleTimeoutFor(fs *v1.FileServer, cfg *config.Config) time.Duration {
	if fs.Spec.IdleTimeout != nil && fs.Spec.IdleTimeout.Duration > 0 {
		return fs.Spec.IdleTimeout.Duration
	}
	return cfg.FileServer.IdleTimeout.Duration
}

func nextReconcileResult(wantUp, alwaysOn, running, hasActivity, pollCreds bool, idle time.Duration, now, active time.Time) ctrl.Result {
	if !wantUp {
		return ctrl.Result{}
	}
	if alwaysOn {
		if pollCreds {
			return ctrl.Result{RequeueAfter: activityProbeInterval}
		}
		return ctrl.Result{}
	}
	if idle <= 0 {
		if pollCreds {
			return ctrl.Result{RequeueAfter: activityProbeInterval}
		}
		return ctrl.Result{}
	}
	remaining := max(idle-now.Sub(active)+10*time.Millisecond, time.Millisecond)
	if (running && hasActivity) || pollCreds {
		return ctrl.Result{RequeueAfter: min(remaining, activityProbeInterval)}
	}
	return ctrl.Result{RequeueAfter: remaining}
}

func (r *FileServerReconciler) handleMountError(
	ctx context.Context, fs, orig *v1.FileServer, name string, cfg *config.Config, err error, log logr.Logger,
) error {
	if spe, ok := errors.AsType[*invalidSubPathError](err); ok {
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidSubPath", spe.Error())
		recordFailed(fs, orig, "InvalidSubPath", spe.Error(), log)
		return r.failAndStop(ctx, fs, orig, name, cfg)
	}
	if mne, ok := errors.AsType[*invalidMountNameError](err); ok {
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidMountName", mne.Error())
		recordFailed(fs, orig, "InvalidMountName", mne.Error(), log)
		return r.failAndStop(ctx, fs, orig, name, cfg)
	}
	if selErr, ok := errors.AsType[*invalidVolumeSelectorError](err); ok {
		r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidVolumeSelector", selErr.Error())
		recordFailed(fs, orig, "InvalidVolumeSelector", selErr.Error(), log)
		return r.failAndStop(ctx, fs, orig, name, cfg)
	}
	return err
}

func (r *FileServerReconciler) reconcileWorkloads(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, host, pathPrefix string, mounts []resolvedMount, creds *resolvedCredentials,
	mountAtRoot bool, caps resolvedCapabilities, podCfg resolvedPodSettings,
	fp, workloadFP, credHash string, dep *appsv1.Deployment, depFound, wantUp, useActivator bool,
) error {
	replicas := int32(0)
	if wantUp {
		replicas = 1
	}
	// Without a Gateway and a domain the hosts are invalid, so no HTTPRoute is applied.
	published := cfg.Gateway.Published()
	externalAuth := fs.Spec.AuthMode == v1.AuthModeExternal
	extPolicy := published && externalAuth && cfg.ExternalAuth.Configured()
	needActRG := published && useActivator
	needEnvoyRG := extPolicy && cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway

	if err := r.deleteOwnedLegacyDeployment(ctx, fs, name); err != nil {
		return err
	}

	if r.isConverged(ctx, key, fs, cfg, name, fp, workloadFP, credHash, pathPrefix,
		replicas, published, extPolicy, useActivator, creds, dep, depFound) {
		return nil
	}

	if !published {
		if err := r.deleteRouteAndPolicy(ctx, fs.Namespace, name, true); err != nil {
			return err
		}
	}
	// Security-first ordering: ensure ReferenceGrants, NetworkPolicy, and ExternalAuth
	// policy exist BEFORE creating/updating Deployment or HTTPRoute.
	if needActRG {
		if err := r.reconcileReferenceGrant(ctx, fs.Namespace, cfg, true, ""); err != nil {
			return err
		}
	}
	if needEnvoyRG {
		if err := r.reconcileExtAuthReferenceGrant(ctx, fs.Namespace, cfg, true, ""); err != nil {
			return err
		}
	}

	lbls := map[string]string{
		labelManagedBy: managedBy, labelComponent: componentFileServer,
		labelInstance: name,
	}
	objs := make([]client.Object, 0, 5)
	if cfg.NetworkPolicy.Enabled {
		objs = append(objs, fileServerNetworkPolicy(fs, cfg, name, lbls, r.OperatorNamespace))
	}
	if extPolicy {
		pol, err := externalAuthPolicyObject(fs, cfg, name, lbls, mounts)
		if err != nil {
			return err
		}
		objs = append(objs, pol)
	}
	objs = append(objs,
		fileServerDeployment(fs, cfg, name, lbls, mounts, creds, mountAtRoot, caps, podCfg, pathPrefix, workloadFP, replicas),
		fileServerService(fs, name, lbls),
	)
	if published {
		objs = append(objs, fileServerHTTPRoute(fs, cfg, name, host, pathPrefix, lbls, useActivator, r.OperatorNamespace))
	}
	for _, o := range objs {
		if err := ctrl.SetControllerReference(fs, o, r.Scheme); err != nil {
			return err
		}
		if err := apply(ctx, r.Client, o); err != nil {
			return fmt.Errorf("apply %T: %w", o, err)
		}
	}

	// Clean up previously active or disabled resources ONLY after the new configuration succeeded.
	if err := r.cleanupDisabledResources(ctx, key, fs, cfg, name, published, externalAuth, extPolicy, needActRG, needEnvoyRG); err != nil {
		return err
	}

	r.recordConverged(ctx, key, fs, cfg, name, fp, workloadFP, credHash, pathPrefix,
		replicas, published, extPolicy, useActivator, creds)
	return nil
}

func (r *FileServerReconciler) cleanupDisabledResources(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name string, published, externalAuth, extPolicy, needActRG, needEnvoyRG bool,
) error {
	prev, hasPrev := r.applied.Load(key)
	if extPolicy {
		if !hasPrev || prev.(appliedSnapshot).extProvider != cfg.ExternalAuth.Provider || prev.(appliedSnapshot).extProvider == "" {
			if err := deleteIfExists(ctx, r.Client, inactiveExternalAuthPolicyRef(cfg, fs.Namespace, name)); err != nil {
				return err
			}
		}
	} else if published && externalAuth && !cfg.ExternalAuth.Configured() {
		if !hasPrev || prev.(appliedSnapshot).extPolicy {
			if err := r.deleteAllExternalAuthPolicies(ctx, fs.Namespace, name); err != nil {
				return err
			}
		}
	}
	if !cfg.NetworkPolicy.Enabled {
		existingNP := &networkingv1.NetworkPolicy{}
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, existingNP); getErr == nil {
			if err := deleteIfExists(ctx, r.Client, &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace},
			}); err != nil {
				return err
			}
		} else if !apierrors.IsNotFound(getErr) && !meta.IsNoMatchError(getErr) {
			return getErr
		}
	}
	if !needActRG {
		if err := r.reconcileReferenceGrant(ctx, fs.Namespace, cfg, false, ""); err != nil {
			return err
		}
	}
	if !needEnvoyRG {
		if err := r.reconcileExtAuthReferenceGrant(ctx, fs.Namespace, cfg, false, ""); err != nil {
			return err
		}
	}
	return nil
}

func (r *FileServerReconciler) deleteOwnedLegacyDeployment(ctx context.Context, fs *v1.FileServer, name string) error {
	// Upgrade hygiene: dotted FileServer names previously produced a dotted
	// Deployment name (while Service creation failed). Remove any owned legacy
	// Deployment before creating the DNS-label-safe Deployment so they never
	// race on ReadWriteOnce claims.
	legacyName := config.BoundedName("fileserver-files-"+fs.Name, 63)
	if legacyName == name {
		return nil
	}
	legacyDep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: legacyName}, legacyDep)
	if err == nil && metav1.IsControlledBy(legacyDep, fs) {
		if delErr := r.Delete(ctx, legacyDep); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("delete legacy deployment %s: %w", legacyName, delErr)
		}
		return nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get legacy deployment %s: %w", legacyName, err)
	}
	return nil
}

func (r *FileServerReconciler) reconcileActivity(
	ctx context.Context, fs *v1.FileServer, name string, log logr.Logger,
) (*appsv1.Deployment, bool, time.Time, bool, error) {
	active := lastActive(fs)
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, false, time.Time{}, false, err
	}
	depFound := err == nil
	running := depFound && dep.Status.ReadyReplicas > 0
	if running && r.Activity != nil {
		if t, err := r.podActivity(ctx, fs.Namespace, name, active); err != nil {
			log.V(1).Info("Could not read file server activity", "error", err.Error())
			if r.Metrics != nil {
				r.Metrics.ActivityProbeErrorsTotal.Inc()
			}
		} else if t.After(active) {
			active = t
		}
	}
	return dep, depFound, active, running, nil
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

type invalidMountNameError struct {
	mount string
}

func (e *invalidMountNameError) Error() string {
	return fmt.Sprintf("mount name %q must be a lowercase alphanumeric path segment", e.mount)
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
	for i := range len(trimmed) {
		if b := trimmed[i]; b < 0x20 || b == 0x7f {
			return "", fmt.Errorf("%q must not contain control characters", raw)
		}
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

// isValidMountName rejects empty, dot segments, and any character that could
// alter dufs --auth rules (',', ':', '@', '/', '\', control characters).
func isValidMountName(name string) bool {
	if len(name) == 0 || len(name) > 253 || strings.Contains(name, "..") {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(name)-1 {
			if !isAlnum {
				return false
			}
			continue
		}
		if !isAlnum && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

// recordFailed marks the file server Failed with a typed condition so clients
// see the configuration problem instead of an endless reconcile retry.
func recordFailed(fs, orig *v1.FileServer, reason, msg string, log logr.Logger) {
	fs.Status.URL = ""
	fs.Status.Phase = v1.FileServerFailed
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: v1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: msg, ObservedGeneration: fs.Generation,
	})
	meta.SetStatusCondition(&fs.Status.Conditions, metav1.Condition{
		Type: v1.ConditionRouteAccepted, Status: metav1.ConditionFalse,
		Reason: reason, Message: "HTTPRoute removed while FileServer is Failed", ObservedGeneration: fs.Generation,
	})
	if fs.Status.Phase != orig.Status.Phase {
		log.Info("FileServer changed phase", "phase", fs.Status.Phase)
	}
}

// trashed reports whether voltrash moved the claim to the trash.
func trashed(pvc *corev1.PersistentVolumeClaim) bool { return pvc.Labels[v1.LabelTrash] == labelTrue }

// autoServable reports whether automatic discovery may serve the claim: a live
// ReadWriteMany claim that is neither trashed nor opted out.
func autoServable(pvc *corev1.PersistentVolumeClaim) bool {
	return pvc.DeletionTimestamp.IsZero() && !trashed(pvc) &&
		slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) &&
		pvc.Labels[v1.LabelExposeFileServer] != "false"
}

func mountFromPVC(name string, pvc *corev1.PersistentVolumeClaim, subPath string, readOnly bool) (resolvedMount, error) {
	if !isValidMountName(name) {
		return resolvedMount{}, &invalidMountNameError{mount: name}
	}
	ro := readOnly || pvc.Annotations[v1.AnnotationReadOnly] == labelTrue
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
func (r *FileServerReconciler) resolveMounts(
	ctx context.Context, fs *v1.FileServer,
) ([]resolvedMount, []v1.SkippedVolume, map[string]*corev1.PersistentVolumeClaim, error) {
	if len(fs.Spec.VolumeMounts) == 0 && len(fs.Spec.Volumes) == 0 {
		mounts, pvcs, err := r.resolveAutoMounts(ctx, fs)
		return mounts, nil, pvcs, err
	}

	// Explicit lists use O(K) cached Get calls rather than listing all PVCs in
	// the namespace, avoiding O(N^2) work in dense namespaces.
	pvcs := make(map[string]*corev1.PersistentVolumeClaim, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	skipReasons := make(map[string]v1.SkippedVolumeReason)
	fetchPVC := func(claimName string) (*corev1.PersistentVolumeClaim, v1.SkippedVolumeReason, error) {
		if pvc, cached := pvcs[claimName]; cached {
			return pvc, skipReasons[claimName], nil
		}
		pvc := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: claimName}, pvc)
		if err != nil {
			if apierrors.IsNotFound(err) {
				pvcs[claimName] = nil
				skipReasons[claimName] = v1.SkippedReasonNotFound
				return nil, v1.SkippedReasonNotFound, nil
			}
			return nil, "", err
		}
		if trashed(pvc) {
			pvcs[claimName] = nil
			skipReasons[claimName] = v1.SkippedReasonTrashed
			return nil, v1.SkippedReasonTrashed, nil
		}
		if !pvc.DeletionTimestamp.IsZero() {
			pvcs[claimName] = nil
			skipReasons[claimName] = v1.SkippedReasonTerminating
			return nil, v1.SkippedReasonTerminating, nil
		}
		pvcs[claimName] = pvc
		return pvc, "", nil
	}

	out := make([]resolvedMount, 0, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	var skipped []v1.SkippedVolume
	seen := make(map[string]struct{}, len(fs.Spec.VolumeMounts)+len(fs.Spec.Volumes))
	seenSkipped := make(map[string]struct{})
	addMount := func(name, claimName, subPath string, readOnly bool) error {
		if _, dup := seen[name]; dup {
			return nil
		}
		if !isValidMountName(name) {
			return &invalidMountNameError{mount: name}
		}
		pvc, reason, err := fetchPVC(claimName)
		if err != nil {
			return err
		}
		if pvc == nil {
			if _, dup := seenSkipped[claimName]; !dup {
				seenSkipped[claimName] = struct{}{}
				skipped = append(skipped, v1.SkippedVolume{Name: claimName, Reason: reason})
			}
			return nil
		}
		m, err := mountFromPVC(name, pvc, subPath, readOnly)
		if err != nil {
			return err
		}
		seen[name] = struct{}{}
		out = append(out, m)
		return nil
	}

	for i := range fs.Spec.VolumeMounts {
		vm := &fs.Spec.VolumeMounts[i]
		if err := addMount(vm.Name, vm.ClaimName, vm.SubPath, vm.ReadOnly); err != nil {
			return nil, nil, nil, err
		}
	}
	for _, v := range fs.Spec.Volumes {
		if err := addMount(v, v, "", false); err != nil {
			return nil, nil, nil, err
		}
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b resolvedMount) int { return cmp.Compare(a.Name, b.Name) })
	}
	if len(skipped) > 1 {
		slices.SortFunc(skipped, func(a, b v1.SkippedVolume) int { return cmp.Compare(a.Name, b.Name) })
	}
	return out, skipped, pvcs, nil
}

func (r *FileServerReconciler) resolveAutoMounts(
	ctx context.Context, fs *v1.FileServer,
) ([]resolvedMount, map[string]*corev1.PersistentVolumeClaim, error) {
	selector, err := automaticVolumeSelector(fs)
	if err != nil {
		return nil, nil, err
	}
	list := &corev1.PersistentVolumeClaimList{}
	if r.indexed {
		if err := r.List(ctx, list, client.MatchingFields{idxPVCAutoServable: fs.Namespace}); err != nil {
			return nil, nil, err
		}
	} else {
		if err := r.List(ctx, list, client.InNamespace(fs.Namespace)); err != nil {
			return nil, nil, err
		}
	}
	out := make([]resolvedMount, 0, len(list.Items))
	pvcs := make(map[string]*corev1.PersistentVolumeClaim, len(list.Items))
	for i := range list.Items {
		pvc := &list.Items[i]
		if !autoServable(pvc) {
			continue
		}
		if selector != nil && !selector.Matches(klabels.Set(pvc.Labels)) {
			continue
		}
		m, err := mountFromPVC(pvc.Name, pvc, "", false)
		if err != nil {
			return nil, nil, err
		}
		pvcs[pvc.Name] = pvc
		out = append(out, m)
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b resolvedMount) int { return cmp.Compare(a.Name, b.Name) })
	}
	return out, pvcs, nil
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

func deleteIfExists(ctx context.Context, c client.Client, obj client.Object) error {
	err := c.Delete(ctx, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	return err
}

func (r *FileServerReconciler) deleteRouteAndPolicy(ctx context.Context, ns, name string, withPolicy bool) error {
	route := &gwv1.HTTPRoute{}
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, route)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil {
		if err := deleteIfExists(ctx, r.Client, route); err != nil {
			return err
		}
	}
	if withPolicy {
		if err := r.deleteAllExternalAuthPolicies(ctx, ns, name); err != nil {
			return err
		}
	}
	return nil
}

func (r *FileServerReconciler) getPolicyUncachedOrCached(ctx context.Context, ref *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	cur := ref.DeepCopy()
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(ref), cur); err != nil {
		return nil, err
	}
	return cur, nil
}

func routeMetadataHash(labels, annotations map[string]string) string {
	h := sha256.New()
	writeSorted := func(tag string, m map[string]string) {
		_, _ = h.Write([]byte(tag))
		if len(m) == 0 {
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			_, _ = fmt.Fprintf(h, "%s=%s\x00", k, m[k])
		}
	}
	writeSorted("L:", labels)
	writeSorted("A:", annotations)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func (r *FileServerReconciler) isConverged(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, fp, workloadFP, credHash, pathPrefix string, replicas int32,
	published, extPolicy, useActivator bool,
	creds *resolvedCredentials, dep *appsv1.Deployment, depFound bool,
) bool {
	if !depFound || dep.Spec.Replicas == nil || *dep.Spec.Replicas != replicas {
		return false
	}
	raw, ok := r.applied.Load(key)
	if !ok {
		return false
	}
	snap := raw.(appliedSnapshot)
	if !snapshotMatches(snap, fs, cfg, fp, workloadFP, credHash, pathPrefix,
		replicas, published, extPolicy, useActivator, creds, dep) {
		return false
	}
	return r.childrenMatchSnapshot(ctx, fs, cfg, name, published, extPolicy, snap)
}

func snapshotMatches(
	snap appliedSnapshot, fs *v1.FileServer, cfg *config.Config,
	fp, workloadFP, credHash, pathPrefix string, replicas int32,
	published, extPolicy, useActivator bool, creds *resolvedCredentials, dep *appsv1.Deployment,
) bool {
	if snap.fsUID != fs.UID || snap.fsGen != fs.Generation || snap.authMode != fs.Spec.AuthMode ||
		snap.cfgVer != cfg.Version || snap.mountsFP != fp || snap.workloadFP != workloadFP ||
		snap.credHash != credHash || snap.routePath != pathPrefix || snap.replicas != replicas ||
		snap.published != published || snap.extPolicy != extPolicy ||
		snap.extProvider != cfg.ExternalAuth.Provider || snap.netPolEnabled != cfg.NetworkPolicy.Enabled ||
		snap.backendActivator != useActivator || snap.depRV != dep.ResourceVersion || snap.depReplicas != replicas {
		return false
	}
	if creds != nil && snap.secretRV != creds.SecretRV {
		return false
	}
	return true
}

func (r *FileServerReconciler) childrenMatchSnapshot(
	ctx context.Context, fs *v1.FileServer, cfg *config.Config, name string,
	published, extPolicy bool, snap appliedSnapshot,
) bool {
	svc := &corev1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, svc); err != nil || svc.ResourceVersion != snap.svcRV {
		return false
	}
	if cfg.NetworkPolicy.Enabled {
		np := &networkingv1.NetworkPolicy{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, np); err != nil || np.ResourceVersion != snap.netPolRV {
			return false
		}
	}
	if published {
		route := &gwv1.HTTPRoute{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, route); err != nil ||
			route.Generation != snap.routeGen ||
			routeMetadataHash(route.Labels, route.Annotations) != snap.routeMetaHash {
			return false
		}
		if extPolicy {
			pol, err := r.getPolicyUncachedOrCached(ctx, activeExternalAuthPolicyRef(cfg, fs.Namespace, name))
			if err != nil || pol.GetResourceVersion() != snap.extPolicyRV {
				return false
			}
			if cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway {
				if _, svcNS, _, pErr := parseEnvoyAuthBackend(cfg.ExternalAuth.VerifyURL); pErr == nil && svcNS != "" && svcNS != fs.Namespace {
					rg := &gwv1.ReferenceGrant{}
					if err := r.Get(ctx, types.NamespacedName{Namespace: svcNS, Name: extAuthReferenceGrantName(fs.Namespace)}, rg); err != nil {
						return false
					}
				}
			}
		}
		if snap.backendActivator {
			actNS := activatorNamespace(cfg, r.OperatorNamespace)
			if actNS != "" && actNS != fs.Namespace && cfg.Activator.ServiceName != "" {
				rg := &gwv1.ReferenceGrant{}
				if err := r.Get(ctx, types.NamespacedName{Namespace: actNS, Name: referenceGrantName(fs.Namespace)}, rg); err != nil {
					return false
				}
			}
		}
	}
	return true
}

func (r *FileServerReconciler) recordConverged(
	ctx context.Context, key types.NamespacedName, fs *v1.FileServer, cfg *config.Config,
	name, fp, workloadFP, credHash, pathPrefix string, replicas int32,
	published, extPolicy, useActivator bool, creds *resolvedCredentials,
) {
	dep := &appsv1.Deployment{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep); err != nil {
		return
	}
	svc := &corev1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, svc); err != nil {
		return
	}
	var netPolRV string
	if cfg.NetworkPolicy.Enabled {
		np := &networkingv1.NetworkPolicy{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, np); err != nil {
			return
		}
		netPolRV = np.ResourceVersion
	}
	var routeGen int64
	var routeMetaHash, extPolicyRV string
	if published {
		route := &gwv1.HTTPRoute{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, route); err != nil {
			return
		}
		routeGen = route.Generation
		routeMetaHash = routeMetadataHash(route.Labels, route.Annotations)
		if extPolicy {
			pol, err := r.getPolicyUncachedOrCached(ctx, activeExternalAuthPolicyRef(cfg, fs.Namespace, name))
			if err != nil {
				return
			}
			extPolicyRV = pol.GetResourceVersion()
		}
	}
	var secretRV string
	if creds != nil {
		latestSec := &corev1.Secret{}
		var reader client.Reader = r.Client
		if fs.Spec.CredentialsSecretRef != nil && r.APIReader != nil {
			reader = r.APIReader
		}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: creds.SecretName}, latestSec); err != nil {
			return
		}
		secretRV = latestSec.ResourceVersion
	}
	r.applied.Store(key, appliedSnapshot{
		fsUID:            fs.UID,
		fsGen:            fs.Generation,
		authMode:         fs.Spec.AuthMode,
		cfgVer:           cfg.Version,
		mountsFP:         fp,
		workloadFP:       workloadFP,
		credHash:         credHash,
		replicas:         replicas,
		published:        published,
		extPolicy:        extPolicy,
		extProvider:      cfg.ExternalAuth.Provider,
		netPolEnabled:    cfg.NetworkPolicy.Enabled,
		backendActivator: useActivator,
		routePath:        pathPrefix,
		secretRV:         secretRV,
		depRV:            dep.ResourceVersion,
		depReplicas:      replicas,
		svcRV:            svc.ResourceVersion,
		routeGen:         routeGen,
		routeMetaHash:    routeMetaHash,
		netPolRV:         netPolRV,
		extPolicyRV:      extPolicyRV,
	})
}

func statusEqual(a, b v1.FileServerStatus) bool {
	if (a.LastActiveTime == nil) != (b.LastActiveTime == nil) {
		return false
	}
	if a.LastActiveTime != nil && !a.LastActiveTime.Time.Equal(b.LastActiveTime.Time) {
		return false
	}
	aCopy := a
	bCopy := b
	aCopy.LastActiveTime = nil
	bCopy.LastActiveTime = nil
	return equality.Semantic.DeepEqual(aCopy, bCopy)
}

// failAndStop records a Failed status and scales a running file server down:
// it serves an invalid spec otherwise.
func (r *FileServerReconciler) failAndStop(ctx context.Context, fs, orig *v1.FileServer, name string, cfg *config.Config) error {
	key := client.ObjectKeyFromObject(fs)
	r.applied.Delete(key)
	if r.Metrics != nil {
		r.Metrics.SetPhase(key, fs.Status.Phase)
	}
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: name}, dep)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return err
	case dep.Spec.Replicas == nil || *dep.Spec.Replicas > 0:
		before := dep.DeepCopy()
		dep.Spec.Replicas = new(int32(0))
		if err := r.Patch(ctx, dep, client.MergeFrom(before)); err != nil {
			return err
		}
	}
	if err := r.deleteRouteAndPolicy(ctx, fs.Namespace, name, true); err != nil {
		return err
	}
	if !statusEqual(orig.Status, fs.Status) {
		if err := r.Status().Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
			return err
		}
	}
	if cfg != nil {
		if err := r.reconcileReferenceGrant(ctx, fs.Namespace, cfg, false, fs.Name); err != nil {
			return err
		}
		if err := r.reconcileExtAuthReferenceGrant(ctx, fs.Namespace, cfg, false, fs.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *FileServerReconciler) podActivity(ctx context.Context, ns, name string, since time.Time) (time.Time, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{labelInstance: name}); err != nil {
		return time.Time{}, err
	}
	actCtx, cancel := context.WithTimeout(ctx, podLogTimeout)
	defer cancel()
	var latest time.Time
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		t, err := r.Activity(actCtx, ns, p.Name, since)
		if err != nil {
			return latest, err
		}
		if t.After(latest) {
			latest = t
		}
	}
	return latest, nil
}

func fileServerRequestsForPVC(ctx context.Context, c client.Reader, ns, claim string) []reconcile.Request {
	explicit := &v1.FileServerList{}
	if err := c.List(ctx, explicit, client.MatchingFields{idxFileServerClaim: claimIndexKey(ns, claim)}); err != nil {
		return nil
	}
	auto := &v1.FileServerList{}
	if err := c.List(ctx, auto, client.MatchingFields{idxFileServerClaim: claimIndexKey(ns, "*")}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(explicit.Items)+len(auto.Items))
	seen := make(map[types.NamespacedName]struct{}, len(explicit.Items)+len(auto.Items))
	for i := range explicit.Items {
		key := client.ObjectKeyFromObject(&explicit.Items[i])
		seen[key] = struct{}{}
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	for i := range auto.Items {
		key := client.ObjectKeyFromObject(&auto.Items[i])
		if _, dup := seen[key]; dup {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	return out
}

// SetupWithManager sets up the controller with the Manager.
func (r *FileServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ctx := context.Background()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1.FileServer{}, idxFileServerClaim, fileServerClaimIndexKeys); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.PersistentVolumeClaim{}, idxPVCAutoServable, pvcAutoServableIndexKey); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1.FileServer{}, idxFileServerHostname, fileServerHostnameIndexKey); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1.FileServer{}, idxFileServerSecret, fileServerSecretIndexKey); err != nil {
		return err
	}
	r.indexed = true

	// Volume changes only enqueue FileServers referencing the claim or using auto-discovery.
	byPVC := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		return fileServerRequestsForPVC(ctx, mgr.GetClient(), o.GetNamespace(), o.GetName())
	})
	byCredSecret := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list, client.MatchingFields{
			idxFileServerSecret: claimIndexKey(o.GetNamespace(), o.GetName()),
		}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	})
	byPod := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		inst := o.GetLabels()[labelInstance]
		if inst == "" {
			return nil
		}
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list, client.InNamespace(o.GetNamespace())); err != nil {
			return nil
		}
		var out []reconcile.Request
		for i := range list.Items {
			if config.WorkloadName(list.Items[i].Name) == inst {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
		return out
	})
	byHostname := handler.Funcs{
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldFS, ok1 := e.ObjectOld.(*v1.FileServer)
			newFS, ok2 := e.ObjectNew.(*v1.FileServer)
			if !ok1 || !ok2 {
				return
			}
			enqueueHostnameContenders(ctx, mgr.GetClient(), q, oldFS.Spec.Hostname, oldFS.Namespace, oldFS.Name)
			if !strings.EqualFold(oldFS.Spec.Hostname, newFS.Spec.Hostname) {
				enqueueHostnameContenders(ctx, mgr.GetClient(), q, newFS.Spec.Hostname, newFS.Namespace, newFS.Name)
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if fs, ok := e.Object.(*v1.FileServer); ok {
				enqueueHostnameContenders(ctx, mgr.GetClient(), q, fs.Spec.Hostname, fs.Namespace, fs.Name)
			}
		},
	}
	// A changed operator config publishes or unpublishes every file server at once.
	platformConfigChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		list := &v1.FileServerList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.FileServer{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(deploymentWatchPredicate())).
		Owns(&corev1.Service{}, builder.WithPredicates(serviceWatchPredicate())).
		Owns(&networkingv1.NetworkPolicy{}, builder.WithPredicates(networkPolicyWatchPredicate())).
		Owns(&gwv1.HTTPRoute{}, builder.WithPredicates(httpRouteWatchPredicate())).
		Owns(&corev1.Secret{}, builder.WithPredicates(secretWatchPredicate())).
		Watches(&corev1.Secret{}, byCredSecret, builder.WithPredicates(secretWatchPredicate())).
		Watches(&corev1.Pod{}, byPod, builder.WithPredicates(podWatchPredicate())).
		Watches(&v1.FileServer{}, byHostname, builder.WithPredicates(hostnameWatchPredicate())).
		Watches(&corev1.PersistentVolumeClaim{}, byPVC, builder.WithPredicates(pvcWatchPredicate())).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(
			configMapChangedPredicate(r.Config.Namespace, r.Config.ConfigMapName()))).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: defaultMaxConcurrentReconciles}).
		Named("fileserver")

	for _, gvk := range []schema.GroupVersionKind{
		{Group: "agentgateway.dev", Version: "v1alpha1", Kind: "AgentgatewayPolicy"},
		{Group: "gateway.envoyproxy.io", Version: "v1alpha1", Kind: "SecurityPolicy"},
	} {
		if _, err := mgr.GetRESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version); err == nil {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(gvk)
			b = b.Owns(u, builder.WithPredicates(managedPolicyWatchPredicate()))
		} else {
			mgr.GetLogger().V(1).Info("Optional external-auth policy CRD not installed, skipping watch", "gvk", gvk.String())
		}
	}

	return b.Complete(r)
}

func deploymentWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldDep, ok1 := e.ObjectOld.(*appsv1.Deployment)
			newDep, ok2 := e.ObjectNew.(*appsv1.Deployment)
			if !ok1 || !ok2 {
				return false
			}
			if oldDep.Generation != newDep.Generation ||
				oldDep.Status.ReadyReplicas != newDep.Status.ReadyReplicas ||
				oldDep.Status.UpdatedReplicas != newDep.Status.UpdatedReplicas ||
				oldDep.Status.Replicas != newDep.Status.Replicas ||
				oldDep.Status.ObservedGeneration != newDep.Status.ObservedGeneration {
				return true
			}
			oldRep := int32(-1)
			if oldDep.Spec.Replicas != nil {
				oldRep = *oldDep.Spec.Replicas
			}
			newRep := int32(-1)
			if newDep.Spec.Replicas != nil {
				newRep = *newDep.Spec.Replicas
			}
			return oldRep != newRep
		},
	}
}

func serviceWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSvc, ok1 := e.ObjectOld.(*corev1.Service)
			newSvc, ok2 := e.ObjectNew.(*corev1.Service)
			if !ok1 || !ok2 {
				return false
			}
			return !maps.Equal(oldSvc.Labels, newSvc.Labels) ||
				!equality.Semantic.DeepEqual(oldSvc.Spec.Ports, newSvc.Spec.Ports) ||
				!maps.Equal(oldSvc.Spec.Selector, newSvc.Spec.Selector)
		},
	}
}

func networkPolicyWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
	}
}

func secretWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSec, ok1 := e.ObjectOld.(*corev1.Secret)
			newSec, ok2 := e.ObjectNew.(*corev1.Secret)
			if !ok1 || !ok2 {
				return false
			}
			return oldSec.Type != newSec.Type ||
				!bytes.Equal(oldSec.Data[corev1.BasicAuthUsernameKey], newSec.Data[corev1.BasicAuthUsernameKey]) ||
				!bytes.Equal(oldSec.Data[corev1.BasicAuthPasswordKey], newSec.Data[corev1.BasicAuthPasswordKey]) ||
				!bytes.Equal(oldSec.Data[v1.SecretReadOnlyUsernameKey], newSec.Data[v1.SecretReadOnlyUsernameKey]) ||
				!bytes.Equal(oldSec.Data[v1.SecretReadOnlyPasswordKey], newSec.Data[v1.SecretReadOnlyPasswordKey])
		},
	}
}

func pvcWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return false
			}
			return oldPVC.Generation != newPVC.Generation ||
				oldPVC.DeletionTimestamp.IsZero() != newPVC.DeletionTimestamp.IsZero() ||
				oldPVC.Status.Phase != newPVC.Status.Phase ||
				!maps.Equal(oldPVC.Labels, newPVC.Labels) ||
				oldPVC.Annotations[v1.AnnotationReadOnly] != newPVC.Annotations[v1.AnnotationReadOnly] ||
				oldPVC.Annotations[v1.AnnotationSubPath] != newPVC.Annotations[v1.AnnotationSubPath] ||
				oldPVC.Annotations[v1.AnnotationRunAsUser] != newPVC.Annotations[v1.AnnotationRunAsUser] ||
				oldPVC.Annotations[v1.AnnotationRunAsGroup] != newPVC.Annotations[v1.AnnotationRunAsGroup] ||
				oldPVC.Annotations[v1.AnnotationFSGroup] != newPVC.Annotations[v1.AnnotationFSGroup]
		},
	}
}

func managedPolicyWatchPredicate() predicate.Predicate {
	isManaged := func(o client.Object) bool {
		return o.GetLabels()[labelManagedBy] == managedBy
	}
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool { return isManaged(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return (isManaged(e.ObjectOld) || isManaged(e.ObjectNew)) &&
				(e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
					!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()))
		},
	}
}

func httpRouteWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRoute, ok1 := e.ObjectOld.(*gwv1.HTTPRoute)
			newRoute, ok2 := e.ObjectNew.(*gwv1.HTTPRoute)
			if !ok1 || !ok2 {
				return false
			}
			return oldRoute.Generation != newRoute.Generation ||
				!maps.Equal(oldRoute.Labels, newRoute.Labels) ||
				!maps.Equal(oldRoute.Annotations, newRoute.Annotations) ||
				!routeParentConditionsEqual(oldRoute.Status.Parents, newRoute.Status.Parents)
		},
	}
}

func routeParentConditionsEqual(a, b []gwv1.RouteParentStatus) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ControllerName != b[i].ControllerName {
			return false
		}
		for _, ct := range []string{string(gwv1.RouteConditionAccepted), string(gwv1.RouteConditionResolvedRefs)} {
			ca := findRouteCondition(a[i].Conditions, ct)
			cb := findRouteCondition(b[i].Conditions, ct)
			if (ca == nil) != (cb == nil) {
				return false
			}
			if ca != nil && (ca.Status != cb.Status || ca.Reason != cb.Reason || ca.Message != cb.Message) {
				return false
			}
		}
	}
	return true
}

func podDiagnosticSignature(p *corev1.Pod) string {
	if p == nil {
		return ""
	}
	var b strings.Builder
	for i := range p.Status.Conditions {
		c := &p.Status.Conditions[i]
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			_, _ = fmt.Fprintf(&b, "S:%s:%s;", c.Reason, c.Message)
		}
	}
	for i := range p.Status.ContainerStatuses {
		cs := &p.Status.ContainerStatuses[i]
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			_, _ = fmt.Fprintf(&b, "W:%s:%s:%s;", cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
		}
	}
	return b.String()
}

func podWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			return ok && podDiagnosticSignature(pod) != ""
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			return ok1 && ok2 && podDiagnosticSignature(oldPod) != podDiagnosticSignature(newPod)
		},
	}
}

func hostnameWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			fs, ok := e.Object.(*v1.FileServer)
			return ok && fs.Spec.Hostname != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldFS, ok1 := e.ObjectOld.(*v1.FileServer)
			newFS, ok2 := e.ObjectNew.(*v1.FileServer)
			if !ok1 || !ok2 {
				return false
			}
			return oldFS.Spec.Hostname != newFS.Spec.Hostname
		},
	}
}

func enqueueHostnameContenders(
	ctx context.Context, c client.Reader, q workqueue.TypedRateLimitingInterface[reconcile.Request],
	hostname, selfNS, selfName string,
) {
	if hostname == "" {
		return
	}
	list := &v1.FileServerList{}
	if err := c.List(ctx, list, client.MatchingFields{idxFileServerHostname: strings.ToLower(hostname)}); err != nil {
		return
	}
	for i := range list.Items {
		other := &list.Items[i]
		if other.Namespace == selfNS && other.Name == selfName {
			continue
		}
		q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
	}
}
