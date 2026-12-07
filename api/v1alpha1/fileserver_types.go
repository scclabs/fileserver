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

// FileServerAuthMode controls how the dufs file server authenticates requests.
// +kubebuilder:validation:Enum=Basic;External
type FileServerAuthMode string

const (
	// AuthModeBasic configures dufs with generated basic-auth credentials stored in a Secret.
	AuthModeBasic FileServerAuthMode = "Basic"
	// AuthModeExternal leaves HTTP auth to an external gateway/ingress proxy while keeping
	// path-level read-only and read-write rules enforced in dufs.
	AuthModeExternal FileServerAuthMode = "External"
)

// FileServerVolumeMount declares a named mount backed by a PVC and optional subPath.
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (self.subPath == self.subPath.trim() && !self.subPath.startsWith('/') && !self.subPath.contains('\\\\') && !self.subPath.split('/').exists(s, s == '.' || s == '..'))",message="subPath must be a clean relative path without leading/trailing whitespace, dot segments, or backslashes"
type FileServerVolumeMount struct {
	// name is the path segment under the file server root (/<name>) and volume mount name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`
	// claimName is the PersistentVolumeClaim to mount in the same namespace.
	// +required
	// +kubebuilder:validation:MinLength=1
	ClaimName string `json:"claimName"`
	// subPath mounts a relative subdirectory inside the PVC instead of its root.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`
	// readOnly serves this mount without write/upload/delete permissions.
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
}

// FileServerCapabilities configures which dufs HTTP/WebDAV operations are permitted.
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
	// enableCORS enables permissive CORS headers on dufs responses. Defaults to true.
	// +optional
	EnableCORS *bool `json:"enableCORS,omitempty"`
	// hidden lists glob patterns hidden from directory listings (e.g. ".git", "*.env").
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Hidden []string `json:"hidden,omitempty"`
}

// FileServerSecurityContext overrides pod/container UID, GID, and fsGroup settings for dufs.
type FileServerSecurityContext struct {
	// runAsUser sets the UID of the dufs container. Defaults to 1000.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsUser *int64 `json:"runAsUser,omitempty"`
	// runAsGroup sets the GID of the dufs container. Defaults to 1000.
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

// FileServerPodSpec customizes scheduling, security, and resource settings of the dufs Pod.
type FileServerPodSpec struct {
	// resources overrides CPU/memory requests and limits for the dufs container.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// securityContext overrides user/group/fsGroup settings for the dufs Pod.
	// +optional
	SecurityContext *FileServerSecurityContext `json:"securityContext,omitempty"`
	// nodeSelector constrains which nodes the dufs Pod may be scheduled onto.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// tolerations allows the dufs Pod to schedule onto tainted nodes.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// affinity specifies advanced scheduling constraints for the dufs Pod.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// priorityClassName sets the PriorityClass of the dufs Pod.
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`
	// imagePullSecrets lists Secrets for pulling the dufs image from private registries.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// terminationGracePeriodSeconds sets how long Kubernetes waits before forcing Pod termination.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
}

// FileServerSpec defines the desired state of FileServer.
// +kubebuilder:validation:XValidation:rule="!(has(self.suspend) && self.suspend && has(self.alwaysOn) && self.alwaysOn)",message="suspend and alwaysOn cannot both be true"
// +kubebuilder:validation:XValidation:rule="!has(self.idleTimeout) || duration(self.idleTimeout) > duration('0s')",message="idleTimeout must be positive"
// +kubebuilder:validation:XValidation:rule="!(has(self.mountAtRoot) && self.mountAtRoot) || ((has(self.volumes) ? size(self.volumes) : 0) + (has(self.volumeMounts) ? size(self.volumeMounts) : 0) <= 1)",message="mountAtRoot requires at most one explicit volume"
// +kubebuilder:validation:XValidation:rule="!has(self.credentialsSecretRef) || !has(self.authMode) || self.authMode == 'Basic'",message="credentialsSecretRef is only valid in Basic authMode"
type FileServerSpec struct {
	// volumes lists the PVCs to serve. Empty serves every ReadWriteMany volume
	// of the namespace that is not in the trash (voltrash.scclabs.dev/trash=true).
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// volumeMounts explicitly names mounted PVCs with optional subPath and readOnly
	// controls. Can be combined with or used instead of volumes.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	VolumeMounts []FileServerVolumeMount `json:"volumeMounts,omitempty"`
	// volumeSelector narrows automatic discovery to ReadWriteMany PVCs whose
	// labels match. It has no effect when volumes or volumeMounts are set,
	// because those are explicit lists. An empty selector keeps the default:
	// every live ReadWriteMany PVC except ignored and opt-out claims.
	// +optional
	VolumeSelector *metav1.LabelSelector `json:"volumeSelector,omitempty"`
	// authMode selects Basic (default generated Secret) or External (proxy-authenticated)
	// mode for dufs.
	// +optional
	// +kubebuilder:default=Basic
	AuthMode FileServerAuthMode `json:"authMode,omitempty"`
	// idleTimeout stops the server after no activity for this long. Defaults
	// to the platform setting.
	// +optional
	IdleTimeout *metav1.Duration `json:"idleTimeout,omitempty"`
	// suspend immediately scales the server to 0 replicas and blocks wakeups while true.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// alwaysOn keeps the server scaled to 1 replica whenever volumes are present, ignoring idleTimeout.
	// +optional
	AlwaysOn bool `json:"alwaysOn,omitempty"`
	// hostname overrides the generated host in the HTTPRoute and status URL.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^([a-z0-9]([-a-z0-9]*[a-z0-9])?\\.)*[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Hostname string `json:"hostname,omitempty"`
	// mountAtRoot mounts a single served volume directly at / instead of /<name>.
	// +optional
	MountAtRoot *bool `json:"mountAtRoot,omitempty"`
	// credentialsSecretRef references an existing BasicAuth Secret in the same namespace
	// instead of generating a random password Secret.
	// +optional
	CredentialsSecretRef *corev1.LocalObjectReference `json:"credentialsSecretRef,omitempty"`
	// capabilities configures dufs operations (upload, delete, search, archive, symlink, CORS, hidden).
	// +optional
	Capabilities *FileServerCapabilities `json:"capabilities,omitempty"`
	// pod overrides dufs Pod scheduling, resources, securityContext, and imagePullSecrets.
	// +optional
	Pod *FileServerPodSpec `json:"pod,omitempty"`
}

// SkippedVolumeReason identifies why an explicitly listed PVC was skipped.
// +kubebuilder:validation:Enum=NotFound;Trashed;Terminating
type SkippedVolumeReason string

const (
	// SkippedReasonNotFound indicates the explicitly requested PVC does not exist in the namespace.
	SkippedReasonNotFound SkippedVolumeReason = "NotFound"
	// SkippedReasonTrashed indicates the PVC carries voltrash.scclabs.dev/trash=true and must not be mounted.
	SkippedReasonTrashed SkippedVolumeReason = "Trashed"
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
	FileServerIdle     FileServerPhase = "Idle"
	FileServerStarting FileServerPhase = "Starting"
	FileServerReady    FileServerPhase = "Ready"
	// FileServerFailed means the server cannot be published, because the
	// platform config names no gateway, or its spec is invalid. Waiting does not help.
	FileServerFailed FileServerPhase = "Failed"
)

// FileServerStatus defines the observed state of FileServer.
type FileServerStatus struct {
	// +optional
	Phase FileServerPhase `json:"phase,omitempty"`
	// url is the external URL of the server.
	// +optional
	URL string `json:"url,omitempty"`
	// secret is the name of the Secret holding the basic auth username and password.
	// +optional
	Secret string `json:"secret,omitempty"`
	// volumes are the mount path names currently served, under /<name>.
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// skippedVolumes lists explicitly referenced PVCs that were skipped (not found, trashed, or terminating).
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
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
// +kubebuilder:printcolumn:name="Last Active",type=date,JSONPath=`.status.lastActiveTime`

// FileServer is an on-demand file transfer service (dufs) for the volumes of
// a project. Clients wake it by updating the fileserver.scclabs.dev/last-active
// annotation; it scales to zero after idleTimeout.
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
