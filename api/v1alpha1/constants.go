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

// The names and keys below are a contract with the clients that create and
// wake file servers, and with the volumes they serve.
const (
	// DefaultName is the name of the file server a client creates in a namespace.
	DefaultName = "default"
	// SecretName is the Secret that holds the basic auth username and password
	// of a file server. The operator creates it in the file server's namespace.
	SecretName = "fileserver-credentials"
	// SecretReadOnlyUsernameKey is the optional Secret data key for a read-only Basic user.
	SecretReadOnlyUsernameKey = "readOnlyUsername"
	// SecretReadOnlyPasswordKey is the optional Secret data key for a read-only Basic password.
	SecretReadOnlyPasswordKey = "readOnlyPassword"
	// AnnotationLastActive is a client heartbeat on a FileServer (RFC3339).
	// The file server runs while the heartbeat is recent.
	AnnotationLastActive = "fileserver.scclabs.dev/last-active"
	// LabelExposeFileServer is the shared exposure contract owned by kubeport.
	// The value "false" keeps an otherwise eligible ReadWriteMany claim out of
	// automatic discovery; explicit volumes lists may still serve it.
	LabelExposeFileServer = "kubeport.scclabs.dev/expose-fileserver"
	// LabelTrash is the voltrash contract: a PersistentVolumeClaim labelled
	// voltrash.scclabs.dev/trash=true is in the trash. File servers never serve
	// it, even when it is listed explicitly.
	LabelTrash = "voltrash.scclabs.dev/trash"
	// LabelAutoFileServer on a Namespace (value "true") makes the operator
	// create one FileServer per servable ReadWriteMany claim of the namespace,
	// named AutoFileServerPrefix+<claim> and owned by the claim.
	LabelAutoFileServer = "fileserver.scclabs.dev/enabled"
	// AutoFileServerPrefix is the name prefix of the per-claim file servers.
	AutoFileServerPrefix = "pvc-"
	// AnnotationReadOnly marks a PersistentVolumeClaim (with value "true") so
	// file servers mount and serve it read-only.
	AnnotationReadOnly = "fileserver.scclabs.dev/read-only"
	// AnnotationSubPath restricts serving a PersistentVolumeClaim to a relative
	// sub-directory inside the claim.
	AnnotationSubPath = "fileserver.scclabs.dev/subpath"
	// AnnotationRunAsUser overrides the dufs container UID from a PVC annotation
	// when not explicitly set in FileServer.spec.pod.securityContext.
	AnnotationRunAsUser = "fileserver.scclabs.dev/run-as-user"
	// AnnotationRunAsGroup overrides the dufs container GID from a PVC annotation
	// when not explicitly set in FileServer.spec.pod.securityContext.
	AnnotationRunAsGroup = "fileserver.scclabs.dev/run-as-group"
	// AnnotationFSGroup overrides the dufs pod fsGroup from a PVC annotation
	// when not explicitly set in FileServer.spec.pod.securityContext.
	AnnotationFSGroup = "fileserver.scclabs.dev/fs-group"

	// ConditionReady reports whether the FileServer workload is ready to serve requests.
	ConditionReady = "Ready"
	// ConditionRouteAccepted reports whether the Gateway accepted and resolved the HTTPRoute.
	ConditionRouteAccepted = "RouteAccepted"
)
