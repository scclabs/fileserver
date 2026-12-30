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

// Package backend builds and manages the isolated backend Pods that serve a
// file server on demand. A backend Pod is a bare Pod (no Deployment or
// Service): the router creates it on the first request, proxies to its IP with
// an HMAC token, and the controller deletes it when idle.
package backend

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/route"
)

const (
	// Port serves files; HealthPort serves /healthz.
	Port       = 5000
	HealthPort = 5001
	// DataDir is where the claims are mounted, each under /<mount name>.
	DataDir = "/data"

	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedBy      = "fileserver"
	LabelComponent = "app.kubernetes.io/component"
	ComponentPod   = "backend"
	// LabelInstance selects the objects of one backend Pod.
	LabelInstance = "fileserver.scclabs.dev/instance"

	// AnnotationOwner names the (possibly virtual) file server a Pod serves.
	AnnotationOwner = "fileserver.scclabs.dev/owner"
	// AnnotationVirtual marks Pods of virtual per-claim file servers.
	AnnotationVirtual = "fileserver.scclabs.dev/virtual"
	// AnnotationConfigHash identifies the backend specification of a Pod.
	AnnotationConfigHash = "fileserver.scclabs.dev/config-hash"
	// AnnotationNonce salts the Pod's token; it also names its token Secret and NetworkPolicy.
	AnnotationNonce = "fileserver.scclabs.dev/nonce"

	// EnvToken and EnvSpec configure the backend container.
	EnvToken = "FILESERVER_TOKEN"
	EnvSpec  = "FILESERVER_SPEC"
	// HeaderToken, HeaderAccess and HeaderPrefix are set by the router on proxied requests.
	HeaderToken  = "X-Fileserver-Token"
	HeaderAccess = "X-Fileserver-Access"
	HeaderPrefix = "X-Forwarded-Prefix"
	// HeaderControl marks a router request about the backend itself.
	HeaderControl   = "X-Fileserver-Control"
	ControlInflight = "inflight"

	tokenKey  = "token"
	container = "fileserver"
)

// Labels returns the labels of the objects of backend Pod name.
func Labels(name string) map[string]string {
	return map[string]string{LabelManagedBy: ManagedBy, LabelComponent: ComponentPod, LabelInstance: name}
}

// Spec is the configuration the backend container reads from EnvSpec.
type Spec struct {
	Mounts      []route.Mount      `json:"mounts"`
	MountAtRoot bool               `json:"mountAtRoot,omitempty"`
	Caps        route.Capabilities `json:"caps"`
	CORS        config.CORS        `json:"cors,omitzero"`
}

// Token derives the token of a backend Pod from the cluster seed.
func Token(seed []byte, namespace, pod, nonce string) string {
	m := hmac.New(sha256.New, seed)
	_, _ = m.Write([]byte(namespace + "/" + pod + "/" + nonce))
	return hex.EncodeToString(m.Sum(nil))
}

// PodFor returns the desired backend Pod of r (without nonce).
func PodFor(cfg *config.Config, r *route.Route) (*corev1.Pod, string) {
	spec := r.Backend(cfg)
	hash := r.BackendHash
	name := config.WorkloadName(r.Name)
	ps := spec.Pod

	vols := make([]corev1.Volume, 0, len(spec.Mounts))
	mounts := make([]corev1.VolumeMount, 0, len(spec.Mounts)+1)
	seen := map[string]bool{}
	for _, m := range spec.Mounts {
		vol := config.PodVolumeName(m.ClaimName)
		if !seen[m.ClaimName] {
			seen[m.ClaimName] = true
			vols = append(vols, corev1.Volume{Name: vol, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ClaimName},
			}})
		}
		mounts = append(mounts, corev1.VolumeMount{
			Name: vol, MountPath: DataDir + "/" + m.Name, SubPath: m.SubPath, ReadOnly: m.ReadOnly,
		})
	}
	// The claims nest under a tiny read-only-by-design root directory.
	vols = append(vols, corev1.Volume{Name: "root", VolumeSource: corev1.VolumeSource{
		EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: new(resource.MustParse("1Mi"))},
	}})
	mounts = append(mounts, corev1.VolumeMount{Name: "root", MountPath: DataDir})

	bs := Spec{Caps: spec.Caps, CORS: spec.CORS, MountAtRoot: spec.MountAtRoot}
	for _, m := range spec.Mounts {
		m.Dir = DataDir + "/" + m.Name
		m.SubPath = ""
		bs.Mounts = append(bs.Mounts, m)
	}
	specJSON, _ := json.Marshal(bs)

	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("512Mi")},
	}
	if ps.Resources != nil {
		if len(ps.Resources.Requests) > 0 {
			maps.Copy(resources.Requests, ps.Resources.Requests)
		}
		if len(ps.Resources.Limits) > 0 {
			maps.Copy(resources.Limits, ps.Resources.Limits)
		}
	}
	uid, gid, fsg := int64(1000), int64(1000), int64(1000)
	nonRoot := true
	fsPolicy := corev1.FSGroupChangeOnRootMismatch
	if sc := ps.SecurityContext; sc != nil {
		if sc.RunAsUser != nil {
			uid = *sc.RunAsUser
		}
		if sc.RunAsGroup != nil {
			gid = *sc.RunAsGroup
		}
		if sc.FSGroup != nil {
			fsg = *sc.FSGroup
		}
		if sc.RunAsNonRoot != nil {
			nonRoot = *sc.RunAsNonRoot
		}
		if sc.FSGroupChangePolicy != nil {
			fsPolicy = *sc.FSGroupChangePolicy
		}
	}
	ann := map[string]string{AnnotationOwner: r.Name, AnnotationConfigHash: hash}
	if r.Virtual {
		ann[AnnotationVirtual] = "true"
	}
	pod := &corev1.Pod{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: r.Namespace, Labels: Labels(name), Annotations: ann,
		},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken:  new(false),
			EnableServiceLinks:            new(false),
			RestartPolicy:                 corev1.RestartPolicyAlways,
			NodeSelector:                  maps.Clone(ps.NodeSelector),
			Tolerations:                   slices.Clone(ps.Tolerations),
			Affinity:                      ps.Affinity.DeepCopy(),
			PriorityClassName:             ps.PriorityClassName,
			ImagePullSecrets:              slices.Clone(ps.ImagePullSecrets),
			TerminationGracePeriodSeconds: ps.TerminationGracePeriodSeconds,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsUser: &uid, RunAsGroup: &gid, FSGroup: &fsg, RunAsNonRoot: &nonRoot,
				FSGroupChangePolicy: &fsPolicy,
				SeccompProfile:      &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name:  container,
				Image: spec.Image,
				Args:  []string{"serve"},
				Env: []corev1.EnvVar{
					{Name: EnvSpec, Value: string(specJSON)},
				},
				Ports: []corev1.ContainerPort{
					{Name: "http", ContainerPort: Port},
					{Name: "health", ContainerPort: HealthPort},
				},
				ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
					Path: "/healthz", Port: intstr.FromInt32(HealthPort),
				}}, PeriodSeconds: 1, FailureThreshold: 3},
				LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
					Path: "/healthz", Port: intstr.FromInt32(HealthPort),
				}}, InitialDelaySeconds: 10, PeriodSeconds: 15, FailureThreshold: 3},
				Resources: resources,
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
				VolumeMounts: mounts,
			}},
			Volumes: vols,
		},
	}
	return pod, hash
}

// Manager creates backend Pods and their companions.
type Manager struct {
	Client client.Client
	// Reader is the cache (used to find Pods and owners).
	Reader client.Reader
	Seed   []byte
}

// Ensure makes sure a backend Pod matching r exists and returns it. A Pod
// with another configuration is deleted and replaced. owner names the
// FileServer or PersistentVolumeClaim the Pod is garbage-collected with.
func (m *Manager) Ensure(ctx context.Context, cfg *config.Config, r *route.Route) (*corev1.Pod, error) {
	want, hash := PodFor(cfg, r)
	cur := &corev1.Pod{}
	err := m.Reader.Get(ctx, client.ObjectKeyFromObject(want), cur)
	switch {
	case err == nil:
		if cur.DeletionTimestamp.IsZero() &&
			cur.Status.Phase != corev1.PodFailed && cur.Status.Phase != corev1.PodSucceeded &&
			cur.Annotations[AnnotationConfigHash] == hash &&
			cur.Annotations[AnnotationOwner] == r.Name {
			return cur, nil
		}
		if cur.DeletionTimestamp.IsZero() {
			if err := m.Delete(ctx, cur); err != nil {
				return nil, err
			}
		}
		return nil, errReplacing
	case !apierrors.IsNotFound(err):
		return nil, err
	}

	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	n := hex.EncodeToString(nonce)
	want.Annotations[AnnotationNonce] = n
	want.Annotations[v1.AnnotationLastActive] = time.Now().UTC().Format(time.RFC3339)
	secretName := companionName(want.Name, n)
	want.Spec.Containers[0].Env = append(want.Spec.Containers[0].Env, corev1.EnvVar{
		Name: EnvToken, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: secretName}, Key: tokenKey,
		}},
	})
	ref, err := ownerRef(r)
	if err != nil {
		return nil, err
	}
	want.OwnerReferences = []metav1.OwnerReference{ref}
	if err := m.Client.Create(ctx, want); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil, errReplacing
		}
		return nil, err
	}
	podRef := metav1.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: want.Name, UID: want.UID}
	rollback := func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = m.Delete(dctx, want)
	}
	if cfg.NetworkPolicy.Enabled {
		np := networkPolicy(cfg, want, companionName(want.Name, n), podRef)
		if err := m.Client.Create(ctx, np); err != nil && !apierrors.IsAlreadyExists(err) {
			rollback()
			return nil, fmt.Errorf("create backend network policy: %w", err)
		}
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: secretName, Namespace: want.Namespace, Labels: Labels(want.Name),
			OwnerReferences: []metav1.OwnerReference{podRef},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{tokenKey: []byte(Token(m.Seed, want.Namespace, want.Name, n))},
	}
	if err := m.Client.Create(ctx, sec); err != nil && !apierrors.IsAlreadyExists(err) {
		rollback()
		return nil, fmt.Errorf("create backend token secret: %w", err)
	}
	return want, nil
}

type replacingError struct{}

func (replacingError) Error() string { return "backend pod is being replaced" }

var errReplacing error = replacingError{}

// IsReplacing reports whether Ensure found an outdated Pod still terminating.
func IsReplacing(err error) bool { _, ok := err.(replacingError); return ok }

// VolumeInUseError reports a ReadWriteOnce claim mounted by another Pod.
type VolumeInUseError struct{ Claim, Pod string }

func (e *VolumeInUseError) Error() string {
	return fmt.Sprintf("RWO claim %s is currently mounted by pod %s", e.Claim, e.Pod)
}

// CheckRWOConflict returns a *VolumeInUseError when another active Pod mounts
// a ReadWriteOnce claim of r. reader should be uncached.
func CheckRWOConflict(ctx context.Context, reader client.Reader, r *route.Route) error {
	if !r.HasRWO() || reader == nil {
		return nil
	}
	rwoClaims := map[string]bool{}
	for _, m := range r.Mounts {
		if m.RWO {
			rwoClaims[m.ClaimName] = true
		}
	}
	ownPod := PodKey(r.Key).Name
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(r.Namespace)); err != nil {
		return fmt.Errorf("check RWO claims: %w", err)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Name == ownPod || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil && rwoClaims[v.PersistentVolumeClaim.ClaimName] {
				return &VolumeInUseError{Claim: v.PersistentVolumeClaim.ClaimName, Pod: p.Name}
			}
		}
	}
	return nil
}

// Delete deletes a backend Pod (only that exact Pod).
func (m *Manager) Delete(ctx context.Context, pod *corev1.Pod) error {
	if err := m.delete(ctx, pod, client.Preconditions{}); !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

// DeleteUnchanged deletes a backend Pod unless it was modified since it was
// read, in which case it returns a conflict error.
func (m *Manager) DeleteUnchanged(ctx context.Context, pod *corev1.Pod) error {
	return m.delete(ctx, pod, client.Preconditions{ResourceVersion: &pod.ResourceVersion})
}

func (m *Manager) delete(ctx context.Context, pod *corev1.Pod, pre client.Preconditions) error {
	if pod.UID != "" {
		pre.UID = &pod.UID
	}
	return client.IgnoreNotFound(m.Client.Delete(ctx,
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}},
		client.PropagationPolicy(metav1.DeletePropagationBackground), pre))
}

func companionName(pod, nonce string) string { return config.BoundedName(pod+"-"+nonce, 253) }

func ownerRef(r *route.Route) (metav1.OwnerReference, error) {
	if r.Virtual {
		if len(r.Mounts) == 0 {
			return metav1.OwnerReference{}, errors.New("virtual route has no mounts for owner reference")
		}
		return metav1.OwnerReference{
			APIVersion: "v1", Kind: "PersistentVolumeClaim", Name: r.Mounts[0].ClaimName, UID: r.UID,
		}, nil
	}
	return metav1.OwnerReference{
		APIVersion: v1.SchemeGroupVersion.String(), Kind: "FileServer", Name: r.Name, UID: r.UID,
		Controller: new(true),
	}, nil
}

func networkPolicy(cfg *config.Config, pod *corev1.Pod, name string, owner metav1.OwnerReference) *networkingv1.NetworkPolicy {
	tcp := corev1.ProtocolTCP
	port := intstr.FromInt32(Port)
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: pod.Namespace, Labels: Labels(pod.Name),
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{LabelInstance: pod.Name}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						"kubernetes.io/metadata.name": cfg.NetworkPolicy.RouterNamespace,
					}},
					PodSelector: &metav1.LabelSelector{MatchLabels: maps.Clone(cfg.NetworkPolicy.RouterPodLabels)},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port}},
			}},
		},
	}
	if cfg.NetworkPolicy.EgressPolicy == config.EgressPolicyDenyAll {
		np.Spec.PolicyTypes = append(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress)
	}
	return np
}

// Ready reports whether pod serves requests, returning its address.
func Ready(pod *corev1.Pod) (string, bool) {
	if pod == nil || !pod.DeletionTimestamp.IsZero() || pod.Status.PodIP == "" || pod.Status.Phase != corev1.PodRunning {
		return "", false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(Port)), c.Status == corev1.ConditionTrue
		}
	}
	return "", false
}

// Key returns the route key served by a backend Pod.
func Key(pod *corev1.Pod) (route.Key, bool) {
	owner := pod.Annotations[AnnotationOwner]
	if owner == "" || pod.Labels[LabelComponent] != ComponentPod {
		return route.Key{}, false
	}
	return route.Key{Namespace: pod.Namespace, Name: owner}, true
}

// PodKey returns the object key of the backend Pod of route key k.
func PodKey(k route.Key) types.NamespacedName {
	return types.NamespacedName{Namespace: k.Namespace, Name: config.WorkloadName(k.Name)}
}

// SeedSecretName is the Secret in the operator namespace holding the token seed.
const SeedSecretName = "fileserver-seed"

// LoadSeed reads (or creates) the cluster token seed with an uncached reader.
func LoadSeed(ctx context.Context, c client.Client, apiReader client.Reader, namespace string) ([]byte, error) {
	key := types.NamespacedName{Namespace: namespace, Name: SeedSecretName}
	for range 3 {
		s := &corev1.Secret{}
		err := apiReader.Get(ctx, key, s)
		if err == nil {
			if len(s.Data["seed"]) < 32 {
				return nil, fmt.Errorf("secret %s has no 32 byte seed", key)
			}
			return s.Data["seed"], nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		seed := make([]byte, 32)
		if _, err := rand.Read(seed); err != nil {
			return nil, err
		}
		s = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: namespace, Labels: map[string]string{LabelManagedBy: ManagedBy}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"seed": seed},
		}
		if err := c.Create(ctx, s); err == nil {
			return seed, nil
		} else if !apierrors.IsAlreadyExists(err) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("could not load seed secret %s", key)
}
