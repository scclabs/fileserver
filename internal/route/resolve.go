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
	if spec == nil {
		return cfg.FileServer.Pod, nil
	}
	out := *cfg.FileServer.Pod.DeepCopy()
	if strings.HasPrefix(spec.PriorityClassName, "system-") {
		return out, fmt.Errorf("spec.pod.priorityClassName %q is reserved for system workloads", spec.PriorityClassName)
	}
	if err := validatePodSecurityContext(cfg.FileServer.Pod.SecurityContext, spec.SecurityContext); err != nil {
		return out, err
	}
	s := spec.DeepCopy()
	mergePodResources(&out, s.Resources)
	mergePodSecurityContext(&out, s.SecurityContext)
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

func validatePodSecurityContext(platform, sc *v1.FileServerSecurityContext) error {
	if sc == nil {
		return nil
	}
	if (sc.RunAsUser != nil && *sc.RunAsUser < 0) ||
		(sc.RunAsGroup != nil && *sc.RunAsGroup < 0) ||
		(sc.FSGroup != nil && *sc.FSGroup < 0) {
		return fmt.Errorf("spec.pod.securityContext IDs must be non-negative")
	}
	platformNonRoot := platform == nil || platform.RunAsNonRoot == nil || *platform.RunAsNonRoot
	if !platformNonRoot {
		return nil
	}
	if sc.RunAsNonRoot != nil && !*sc.RunAsNonRoot {
		return fmt.Errorf("spec.pod.securityContext.runAsNonRoot=false is not allowed by the platform")
	}
	if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
		return fmt.Errorf("spec.pod.securityContext.runAsUser=0 is not allowed by the platform")
	}
	if sc.RunAsGroup != nil && *sc.RunAsGroup == 0 {
		return fmt.Errorf("spec.pod.securityContext.runAsGroup=0 is not allowed by the platform")
	}
	if sc.FSGroup != nil && *sc.FSGroup == 0 {
		return fmt.Errorf("spec.pod.securityContext.fsGroup=0 is not allowed by the platform")
	}
	return nil
}

func mergePodResources(out *v1.FileServerPodSpec, res *corev1.ResourceRequirements) {
	if res == nil {
		return
	}
	if out.Resources == nil {
		out.Resources = res.DeepCopy()
		return
	}
	if len(res.Requests) > 0 {
		if out.Resources.Requests == nil {
			out.Resources.Requests = make(corev1.ResourceList, len(res.Requests))
		}
		maps.Copy(out.Resources.Requests, res.Requests)
	}
	if len(res.Limits) > 0 {
		if out.Resources.Limits == nil {
			out.Resources.Limits = make(corev1.ResourceList, len(res.Limits))
		}
		maps.Copy(out.Resources.Limits, res.Limits)
	}
}

func mergePodSecurityContext(out *v1.FileServerPodSpec, sc *v1.FileServerSecurityContext) {
	if sc == nil {
		return
	}
	if out.SecurityContext == nil {
		out.SecurityContext = &v1.FileServerSecurityContext{}
	}
	dst := out.SecurityContext
	if sc.RunAsUser != nil {
		dst.RunAsUser = sc.RunAsUser
	}
	if sc.RunAsGroup != nil {
		dst.RunAsGroup = sc.RunAsGroup
	}
	if sc.FSGroup != nil {
		dst.FSGroup = sc.FSGroup
	}
	if sc.FSGroupChangePolicy != nil {
		dst.FSGroupChangePolicy = sc.FSGroupChangePolicy
	}
	if sc.RunAsNonRoot != nil {
		dst.RunAsNonRoot = sc.RunAsNonRoot
	}
}
