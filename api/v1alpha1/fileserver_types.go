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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// FileServerAuthMode controls how requests to a file server are authenticated.
// +kubebuilder:validation:Enum=Basic;External
type FileServerAuthMode string

const (
	// AuthModeBasic authenticates requests with HTTP Basic credentials kept in a Secret.
	AuthModeBasic FileServerAuthMode = "Basic"
	// AuthModeExternal authenticates every request with the platform's
	// forward-auth service (config externalAuth.verifyURL). Without it the file
	// server fails closed and serves nothing.
	AuthModeExternal FileServerAuthMode = "External"
)

// ExecutionMode selects the data plane that serves a file server.
// +kubebuilder:validation:Enum=Auto;Shared;IsolatedPod
type ExecutionMode string

const (
	// ExecutionModeAuto serves from the shared router when every mounted volume
	// lives on a configured shared storage pool, and from an isolated Pod otherwise.
	ExecutionModeAuto ExecutionMode = "Auto"
	// ExecutionModeShared serves the volumes in-process from the shared router.
	// Every volume must live on a configured shared storage pool.
	ExecutionModeShared ExecutionMode = "Shared"
	// ExecutionModeIsolatedPod starts one bare Pod mounting the volumes while
	// the file server is in use and deletes it after idleTimeout.
	ExecutionModeIsolatedPod ExecutionMode = "IsolatedPod"
)

// FileServerMount serves one PersistentVolumeClaim of the namespace.
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (self.subPath == self.subPath.trim() && !self.subPath.startsWith('/') && !self.subPath.contains('\\\\') && !self.subPath.split('/').exists(s, s == '.' || s == '..'))",message="subPath must be a clean relative path without leading/trailing whitespace, dot segments, or backslashes"
type FileServerMount struct {
	// name is the path segment (/<name>) the claim is served under. Defaults to claimName.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
	Name string `json:"name,omitempty"`
	// claimName is the PersistentVolumeClaim in the same namespace.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
	ClaimName string `json:"claimName"`
	// subPath serves a relative directory inside the claim instead of its root.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`
	// readOnly serves this mount without write permissions.
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
}

// MountName returns the effective path segment of the mount.
func (m FileServerMount) MountName() string {
	if m.Name != "" {
		return m.Name
	}
	return m.ClaimName
}

// FileServerCapabilities configures which HTTP/WebDAV operations are permitted.
type FileServerCapabilities struct {
	// allowUpload enables file and directory uploads. Defaults to true.
	// +optional
	AllowUpload *bool `json:"allowUpload,omitempty"`
	// allowDelete enables file and directory deletions. Defaults to true.
	// +optional
	AllowDelete *bool `json:"allowDelete,omitempty"`
	// allowSearch enables directory search. Defaults to true.
	// +optional
	AllowSearch *bool `json:"allowSearch,omitempty"`
	// allowArchive enables downloading directories as zip archives. Defaults to true.
	// +optional
	AllowArchive *bool `json:"allowArchive,omitempty"`
	// allowSymlink allows following symlinks outside/within the served directory. Defaults to false.
	// +optional
	AllowSymlink *bool `json:"allowSymlink,omitempty"`
	// enableCORS enables permissive CORS headers on responses. Defaults to true.
	// +optional
	EnableCORS *bool `json:"enableCORS,omitempty"`
	// hidden lists glob patterns hidden from directory listings (e.g. ".git", "*.env").
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(p, !p.contains('/'))",message="hidden patterns match single path segments and must not contain '/'"
	Hidden []string `json:"hidden,omitempty"`
}

// FileServerSecurityContext overrides UID, GID and fsGroup of an isolated backend Pod.
// +kubebuilder:validation:XValidation:rule="!has(self.runAsUser) || self.runAsUser != 0 || (has(self.runAsNonRoot) && !self.runAsNonRoot)",message="runAsUser 0 requires runAsNonRoot: false"
type FileServerSecurityContext struct {
	// runAsUser sets the UID of the backend container. Defaults to 1000.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsUser *int64 `json:"runAsUser,omitempty"`
	// runAsGroup sets the GID of the backend container. Defaults to 1000.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`
	// fsGroup sets the pod supplemental fsGroup. Defaults to 1000.
	// +optional
	// +kubebuilder:validation:Minimum=0
	FSGroup *int64 `json:"fsGroup,omitempty"`
	// fsGroupChangePolicy controls ownership/permission changes on volume mounts. Defaults to OnRootMismatch.
	// +optional
	FSGroupChangePolicy *corev1.PodFSGroupChangePolicy `json:"fsGroupChangePolicy,omitempty"`
	// runAsNonRoot enforces running as a non-root user. Defaults to true.
	// +optional
	RunAsNonRoot *bool `json:"runAsNonRoot,omitempty"`
}

// FileServerPodSpec customizes the isolated backend Pod (executionMode IsolatedPod).
// It has no effect on file servers served by the shared router.
type FileServerPodSpec struct {
	// resources overrides CPU/memory requests and limits of the backend container.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// securityContext overrides user/group/fsGroup settings of the backend Pod.
	// +optional
	SecurityContext *FileServerSecurityContext `json:"securityContext,omitempty"`
	// nodeSelector constrains which nodes the backend Pod may be scheduled onto.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// tolerations allows the backend Pod to schedule onto tainted nodes.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// affinity specifies advanced scheduling constraints of the backend Pod.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// priorityClassName sets the PriorityClass of the backend Pod. system-*
	// classes are reserved for cluster components.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('system-')",message="system- priority classes are reserved"
	PriorityClassName string `json:"priorityClassName,omitempty"`
	// imagePullSecrets lists Secrets for pulling the backend image from private registries.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// terminationGracePeriodSeconds sets how long Kubernetes waits before forcing Pod termination.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
}

// FileServerSpec defines the desired state of FileServer.
// +kubebuilder:validation:XValidation:rule="!(has(self.suspend) && self.suspend && has(self.alwaysOn) && self.alwaysOn)",message="suspend and alwaysOn cannot both be true"
// +kubebuilder:validation:XValidation:rule="!has(self.idleTimeout) || duration(self.idleTimeout) > duration('0s')",message="idleTimeout must be positive"
// +kubebuilder:validation:XValidation:rule="!(has(self.mountAtRoot) && self.mountAtRoot) || (has(self.mounts) ? size(self.mounts) : 0) + (has(self.volumes) ? size(self.volumes) : 0) + (has(self.volumeMounts) ? size(self.volumeMounts) : 0) == 1",message="mountAtRoot requires exactly one explicit mount"
// +kubebuilder:validation:XValidation:rule="!has(self.credentialsSecretRef) || !has(self.authMode) || self.authMode == 'Basic'",message="credentialsSecretRef is only valid in Basic authMode"
// +kubebuilder:validation:XValidation:rule="!has(self.mounts) || self.mounts.all(m, self.mounts.exists_one(o, (has(o.name) ? o.name : o.claimName) == (has(m.name) ? m.name : m.claimName)))",message="mount names must be unique"
type FileServerSpec struct {
	// mounts lists the PersistentVolumeClaims to serve, each under /<name>.
	// Empty serves every eligible ReadWriteMany claim of the namespace
	// (automatic discovery, narrowed by volumeSelector).
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Mounts []FileServerMount `json:"mounts,omitempty"`
	// volumes is the v0.x list of claims to serve.
	// Deprecated: use mounts. Each entry is served as a mount named after the claim.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Volumes []string `json:"volumes,omitempty"`
	// volumeMounts is the v0.x list of named mounts.
	// Deprecated: use mounts, which has the same fields.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	VolumeMounts []FileServerMount `json:"volumeMounts,omitempty"`
	// volumeSelector narrows automatic discovery to ReadWriteMany claims whose
	// labels match. It has no effect when mounts is set.
	// +optional
	VolumeSelector *metav1.LabelSelector `json:"volumeSelector,omitempty"`
	// authMode selects Basic (credentials Secret) or External (platform forward-auth).
	// +optional
	// +kubebuilder:default=Basic
	AuthMode FileServerAuthMode `json:"authMode,omitempty"`
	// executionMode selects the data plane: Auto (default from the platform
	// config), Shared (in-process in the router) or IsolatedPod (one Pod per
	// file server while in use).
	// +optional
	ExecutionMode ExecutionMode `json:"executionMode,omitempty"`
	// idleTimeout releases the isolated backend Pod after no activity for this
	// long. Defaults to the platform setting.
	// +optional
	IdleTimeout *metav1.Duration `json:"idleTimeout,omitempty"`
	// suspend stops serving immediately and blocks wakeups while true.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// alwaysOn keeps the isolated backend Pod running, ignoring idleTimeout.
	// +optional
	AlwaysOn bool `json:"alwaysOn,omitempty"`
	// hostname serves the file server on this exact host (it must be routed to
	// the router by the platform HTTPRoute). When several file servers claim
	// the same hostname the earliest created one wins.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^([a-z0-9]([-a-z0-9]*[a-z0-9])?\\.)*[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Hostname string `json:"hostname,omitempty"`
	// mountAtRoot serves the single mount directly at / instead of /<name>.
	// Defaults to the platform setting, which only applies when exactly one
	// volume is served.
	// +optional
	MountAtRoot *bool `json:"mountAtRoot,omitempty"`
	// credentialsSecretRef references an existing basic-auth Secret in the same
	// namespace, labelled fileserver.scclabs.dev/allow-credentials=true,
	// instead of the generated fileserver-credentials-<name> Secret.
	// +optional
	CredentialsSecretRef *corev1.LocalObjectReference `json:"credentialsSecretRef,omitempty"`
	// capabilities configures file operations (upload, delete, search, archive, symlink, CORS, hidden).
	// +optional
	Capabilities *FileServerCapabilities `json:"capabilities,omitempty"`
	// pod customizes the isolated backend Pod.
	// +optional
	Pod *FileServerPodSpec `json:"pod,omitempty"`
}

// SkippedVolumeReason identifies why an explicitly listed PVC was skipped.
// +kubebuilder:validation:Enum=NotFound;Excluded;Terminating
type SkippedVolumeReason string

const (
	// SkippedReasonNotFound indicates the explicitly requested PVC does not exist in the namespace.
	SkippedReasonNotFound SkippedVolumeReason = "NotFound"
	// SkippedReasonExcluded indicates the PVC matches a deny label
	// (fileserver.scclabs.dev/exclude=true or a configured volumeFilter.denyLabels entry).
	SkippedReasonExcluded SkippedVolumeReason = "Excluded"
	// SkippedReasonTerminating indicates the PVC is being deleted and must not be mounted.
	SkippedReasonTerminating SkippedVolumeReason = "Terminating"
)

// SkippedVolume records an explicitly requested PVC that could not be mounted.
type SkippedVolume struct {
	// name is the PVC claim name that was skipped.
	Name string `json:"name"`
	// reason explains why the PVC was skipped.
	Reason SkippedVolumeReason `json:"reason"`
}

// FileServerPhase summarises the server state.
// +kubebuilder:validation:Enum=Idle;Starting;Ready;Failed
type FileServerPhase string

const (
	// FileServerIdle means the file server is routable but holds no running backend.
	FileServerIdle FileServerPhase = "Idle"
	// FileServerStarting means the isolated backend Pod is starting.
	FileServerStarting FileServerPhase = "Starting"
	// FileServerReady means requests are being served.
	FileServerReady FileServerPhase = "Ready"
	// FileServerFailed means the file server cannot serve, because the platform
	// config or its spec is invalid. Waiting does not help.
	FileServerFailed FileServerPhase = "Failed"
)

// FileServerStatus defines the observed state of FileServer.
type FileServerStatus struct {
	// observedGeneration is the spec generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Phase FileServerPhase `json:"phase,omitempty"`
	// executionMode is the data plane actually serving the file server.
	// +optional
	ExecutionMode ExecutionMode `json:"executionMode,omitempty"`
	// url is the external URL of the server.
	// +optional
	URL string `json:"url,omitempty"`
	// secret is the name of the Secret holding the basic auth username and password.
	// +optional
	Secret string `json:"secret,omitempty"`
	// volumes are the mount path names currently served, under /<name>.
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// skippedVolumes lists explicitly referenced PVCs that were skipped (not found, excluded, or terminating).
	// +optional
	SkippedVolumes []SkippedVolume `json:"skippedVolumes,omitempty"`
	// lastActiveTime is the latest activity seen (client heartbeat or request).
	// +optional
	LastActiveTime *metav1.Time `json:"lastActiveTime,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ffs,categories=fileserver
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.status.executionMode`
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
// +kubebuilder:printcolumn:name="Last Active",type=date,JSONPath=`.status.lastActiveTime`

// FileServer serves the volumes of a namespace over HTTP and WebDAV through
// the shared fileserver router. It holds no running objects while idle.
type FileServer struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of FileServer
	// +optional
	Spec FileServerSpec `json:"spec"`

	// status defines the observed state of FileServer
	// +optional
	Status FileServerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// FileServerList contains a list of FileServer
type FileServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []FileServer `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &FileServer{}, &FileServerList{})
		return nil
	})
}

// AllMounts returns spec.mounts followed by the deprecated v0.x volumeMounts
// and volumes, which are served the same way.
func (s *FileServerSpec) AllMounts() []FileServerMount {
	if len(s.Volumes) == 0 && len(s.VolumeMounts) == 0 {
		return s.Mounts
	}
	out := make([]FileServerMount, 0, len(s.Mounts)+len(s.VolumeMounts)+len(s.Volumes))
	out = append(out, s.Mounts...)
	out = append(out, s.VolumeMounts...)
	for _, c := range s.Volumes {
		out = append(out, FileServerMount{ClaimName: c})
	}
	return out
}
