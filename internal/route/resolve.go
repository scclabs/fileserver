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

package route

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

// CleanSubPath validates a relative directory inside a claim and returns its
// clean form ("" for the claim root).
func CleanSubPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if trimmed != raw {
		return "", fmt.Errorf("%q must not have leading or trailing whitespace", raw)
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
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%q resolves outside the claim root", raw)
	}
	return cleaned, nil
}

// ValidMountName reports whether name is a lowercase DNS subdomain (≤253),
// which is also a safe single URL path segment.
func ValidMountName(name string) bool {
	return len(validation.IsDNS1123Subdomain(name)) == 0
}

func resolveCapabilities(cfg *config.Config, spec *v1.FileServerCapabilities) (Capabilities, error) {
	caps := Capabilities{
		AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true,
		EnableCORS: true,
	}
	platformSymlink := cfg.FileServer.Capabilities.AllowSymlink != nil && *cfg.FileServer.Capabilities.AllowSymlink
	if spec != nil && spec.AllowSymlink != nil && *spec.AllowSymlink && !platformSymlink {
		return caps, fmt.Errorf("spec.capabilities.allowSymlink requires the platform setting fileServer.capabilities.allowSymlink=true")
	}
	apply := func(src *v1.FileServerCapabilities) {
		if src == nil {
			return
		}
		set := func(dst *bool, v *bool) {
			if v != nil {
				*dst = *v
			}
		}
		set(&caps.AllowUpload, src.AllowUpload)
		set(&caps.AllowDelete, src.AllowDelete)
		set(&caps.AllowSearch, src.AllowSearch)
		set(&caps.AllowArchive, src.AllowArchive)
		set(&caps.AllowSymlink, src.AllowSymlink)
		set(&caps.EnableCORS, src.EnableCORS)
		for _, p := range src.Hidden {
			if !slices.Contains(caps.Hidden, p) {
				caps.Hidden = append(caps.Hidden, p)
			}
		}
	}
	apply(&cfg.FileServer.Capabilities)
	apply(spec)
	if err := config.ValidateHiddenPatterns(caps.Hidden); err != nil {
		return caps, err
	}
	return caps, nil
}

// resolvePod merges the platform defaults and the spec of the backend Pod.
func resolvePod(cfg *config.Config, spec *v1.FileServerPodSpec) (v1.FileServerPodSpec, error) {
	out := *cfg.FileServer.Pod.DeepCopy()
	if spec == nil {
		return out, nil
	}
	platformNonRoot := cfg.FileServer.Pod.SecurityContext == nil ||
		cfg.FileServer.Pod.SecurityContext.RunAsNonRoot == nil || *cfg.FileServer.Pod.SecurityContext.RunAsNonRoot
	if strings.HasPrefix(spec.PriorityClassName, "system-") {
		return out, fmt.Errorf("spec.pod.priorityClassName %q is reserved for system workloads", spec.PriorityClassName)
	}
	if sc := spec.SecurityContext; sc != nil && platformNonRoot {
		if sc.RunAsNonRoot != nil && !*sc.RunAsNonRoot {
			return out, fmt.Errorf("spec.pod.securityContext.runAsNonRoot=false is not allowed by the platform")
		}
		if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
			return out, fmt.Errorf("spec.pod.securityContext.runAsUser=0 is not allowed by the platform")
		}
	}
	s := spec.DeepCopy()
	if s.Resources != nil {
		if out.Resources == nil {
			out.Resources = s.Resources.DeepCopy()
		} else {
			if len(s.Resources.Requests) > 0 {
				if out.Resources.Requests == nil {
					out.Resources.Requests = make(corev1.ResourceList, len(s.Resources.Requests))
				}
				maps.Copy(out.Resources.Requests, s.Resources.Requests)
			}
			if len(s.Resources.Limits) > 0 {
				if out.Resources.Limits == nil {
					out.Resources.Limits = make(corev1.ResourceList, len(s.Resources.Limits))
				}
				maps.Copy(out.Resources.Limits, s.Resources.Limits)
			}
		}
	}
	if s.SecurityContext != nil {
		if out.SecurityContext == nil {
			out.SecurityContext = &v1.FileServerSecurityContext{}
		}
		sc := out.SecurityContext
		if s.SecurityContext.RunAsUser != nil {
			sc.RunAsUser = s.SecurityContext.RunAsUser
		}
		if s.SecurityContext.RunAsGroup != nil {
			sc.RunAsGroup = s.SecurityContext.RunAsGroup
		}
		if s.SecurityContext.FSGroup != nil {
			sc.FSGroup = s.SecurityContext.FSGroup
		}
		if s.SecurityContext.FSGroupChangePolicy != nil {
			sc.FSGroupChangePolicy = s.SecurityContext.FSGroupChangePolicy
		}
		if s.SecurityContext.RunAsNonRoot != nil {
			sc.RunAsNonRoot = s.SecurityContext.RunAsNonRoot
		}
	}
	if len(s.NodeSelector) > 0 {
		out.NodeSelector = s.NodeSelector
	}
	if len(s.Tolerations) > 0 {
		out.Tolerations = append(out.Tolerations, s.Tolerations...)
	}
	if s.Affinity != nil {
		out.Affinity = s.Affinity
	}
	if s.PriorityClassName != "" {
		out.PriorityClassName = s.PriorityClassName
	}
	if len(s.ImagePullSecrets) > 0 {
		out.ImagePullSecrets = append(out.ImagePullSecrets, s.ImagePullSecrets...)
	}
	if s.TerminationGracePeriodSeconds != nil {
		out.TerminationGracePeriodSeconds = s.TerminationGracePeriodSeconds
	}
	return out, nil
}

// PVCToVirtualKey returns the virtual route key of a claim.
func PVCToVirtualKey(pvc *corev1.PersistentVolumeClaim) Key {
	return Key{pvc.Namespace, VirtualName(pvc.Name)}
}
