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

// The names and keys below are the operator's own public contract. The
// operator hard-codes no label, annotation or header of any other project;
// platform-specific selectors are configured in the operator config.
const (
	// SecretNamePrefix prefixes the generated Basic credentials Secret of a
	// file server: fileserver-credentials-<name>.
	SecretNamePrefix = "fileserver-credentials-"
	// SecretReadOnlyUsernameKey is the optional Secret data key for a read-only Basic user.
	SecretReadOnlyUsernameKey = "readOnlyUsername"
	// SecretReadOnlyPasswordKey is the optional Secret data key for a read-only Basic password.
	SecretReadOnlyPasswordKey = "readOnlyPassword"

	// AnnotationLastActive records recent traffic on a backend Pod (RFC3339) or
	// an explicit client heartbeat on a FileServer.
	AnnotationLastActive = "fileserver.scclabs.dev/last-active"
	// AnnotationReadOnly marks a PersistentVolumeClaim (value "true") so file
	// servers serve it read-only.
	AnnotationReadOnly = "fileserver.scclabs.dev/read-only"
	// AnnotationSubPath restricts serving a PersistentVolumeClaim to a relative
	// sub-directory inside the claim.
	AnnotationSubPath = "fileserver.scclabs.dev/subpath"
	// AnnotationAllowRWO opts a ReadWriteOnce/ReadWriteOncePod PVC (value "true")
	// into automatic discovery and virtual per-claim file servers when unmounted.
	AnnotationAllowRWO = "fileserver.scclabs.dev/allow-rwo"

	// LabelExclude (value "true") on a PersistentVolumeClaim means it is never
	// served, not even when listed explicitly.
	LabelExclude = "fileserver.scclabs.dev/exclude"
	// LabelAutoExpose (value "false") on a PersistentVolumeClaim keeps it out
	// of automatic discovery and virtual per-claim file servers; explicit
	// mounts may still serve it.
	LabelAutoExpose = "fileserver.scclabs.dev/auto-expose"
	// LabelAllowCredentials (value "true") on a Secret authorizes the operator
	// to read it as the Basic credentials of spec.credentialsSecretRef. Only
	// Secrets carrying it are watched by the operator.
	LabelAllowCredentials = "fileserver.scclabs.dev/allow-credentials"
	// LabelAutoFileServer on a Namespace (value "true") serves every eligible
	// ReadWriteMany claim of the namespace as the virtual file server
	// pvc-<claim>, without creating any object until it is used.
	LabelAutoFileServer = "fileserver.scclabs.dev/enabled"
	// LabelAutoProvision on a Namespace opts in ("true", default selector when
	// config.autoProvision.namespaceSelector is omitted) or explicitly opts out
	// ("false", overriding any configured namespaceSelector) of automatic
	// FileServer CR provisioning.
	LabelAutoProvision = "fileserver.scclabs.dev/auto-provision"
	// LabelManagedBy identifies the controller mechanism that created a FileServer.
	LabelManagedBy = "fileserver.scclabs.dev/managed-by"
	// ManagedByAutoProvision is the LabelManagedBy value stamped on auto-provisioned FileServers.
	ManagedByAutoProvision = "auto-provision"
	// AutoFileServerPrefix is the name prefix of the virtual per-claim file servers.
	AutoFileServerPrefix = "pvc-"

	// ConditionReady reports whether the FileServer is ready to serve requests.
	ConditionReady = "Ready"
)
