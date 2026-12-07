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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

type resolvedCapabilities struct {
	AllowUpload  bool
	AllowDelete  bool
	AllowSearch  bool
	AllowArchive bool
	AllowSymlink bool
	EnableCORS   bool
	Hidden       []string
}

func resolveCapabilities(cfg *config.Config, fs *v1.FileServer) (resolvedCapabilities, error) {
	caps := resolvedCapabilities{
		AllowUpload:  true,
		AllowDelete:  true,
		AllowSearch:  true,
		AllowArchive: true,
		AllowSymlink: false,
		EnableCORS:   true,
	}
	platformAllowSymlink := cfg.FileServer.Capabilities.AllowSymlink != nil && *cfg.FileServer.Capabilities.AllowSymlink
	if fs.Spec.Capabilities != nil && fs.Spec.Capabilities.AllowSymlink != nil && *fs.Spec.Capabilities.AllowSymlink && !platformAllowSymlink {
		return resolvedCapabilities{}, fmt.Errorf("spec.capabilities.allowSymlink requires platform fileServer.capabilities.allowSymlink=true")
	}
	applyCaps := func(src *v1.FileServerCapabilities) {
		if src == nil {
			return
		}
		if src.AllowUpload != nil {
			caps.AllowUpload = *src.AllowUpload
		}
		if src.AllowDelete != nil {
			caps.AllowDelete = *src.AllowDelete
		}
		if src.AllowSearch != nil {
			caps.AllowSearch = *src.AllowSearch
		}
		if src.AllowArchive != nil {
			caps.AllowArchive = *src.AllowArchive
		}
		if src.AllowSymlink != nil {
			caps.AllowSymlink = *src.AllowSymlink
		}
		if src.EnableCORS != nil {
			caps.EnableCORS = *src.EnableCORS
		}
		for _, p := range src.Hidden {
			if !slices.Contains(caps.Hidden, p) {
				caps.Hidden = append(caps.Hidden, p)
			}
		}
	}
	applyCaps(&cfg.FileServer.Capabilities)
	applyCaps(fs.Spec.Capabilities)
	if err := config.ValidateHiddenPatterns(caps.Hidden); err != nil {
		return resolvedCapabilities{}, err
	}
	return caps, nil
}

func effectiveMountAtRoot(cfg *config.Config, fs *v1.FileServer) bool {
	if fs.Spec.MountAtRoot != nil {
		return *fs.Spec.MountAtRoot
	}
	return cfg.FileServer.MountAtRoot
}

type resolvedPodSettings struct {
	Resources                     corev1.ResourceRequirements
	RunAsUser                     int64
	RunAsGroup                    int64
	FSGroup                       int64
	FSGroupChangePolicy           corev1.PodFSGroupChangePolicy
	RunAsNonRoot                  bool
	NodeSelector                  map[string]string
	Tolerations                   []corev1.Toleration
	Affinity                      *corev1.Affinity
	PriorityClassName             string
	ImagePullSecrets              []corev1.LocalObjectReference
	TerminationGracePeriodSeconds *int64
}

func resolvePodSettings(
	cfg *config.Config, fs *v1.FileServer, mounts []resolvedMount, pvcs map[string]*corev1.PersistentVolumeClaim,
) (resolvedPodSettings, []string, error) {
	res := resolvedPodSettings{
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("100m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
		RunAsUser:           1000,
		RunAsGroup:          1000,
		FSGroup:             1000,
		FSGroupChangePolicy: corev1.FSGroupChangeOnRootMismatch,
		RunAsNonRoot:        true,
	}

	platformRunAsNonRoot := cfg.FileServer.Pod.SecurityContext == nil ||
		cfg.FileServer.Pod.SecurityContext.RunAsNonRoot == nil ||
		*cfg.FileServer.Pod.SecurityContext.RunAsNonRoot
	if fs.Spec.Pod != nil {
		if strings.HasPrefix(fs.Spec.Pod.PriorityClassName, "system-") && fs.Spec.Pod.PriorityClassName != cfg.FileServer.Pod.PriorityClassName {
			return res, nil, fmt.Errorf("spec.pod.priorityClassName %q is reserved for system workloads", fs.Spec.Pod.PriorityClassName)
		}
		if platformRunAsNonRoot && fs.Spec.Pod.SecurityContext != nil &&
			fs.Spec.Pod.SecurityContext.RunAsNonRoot != nil && !*fs.Spec.Pod.SecurityContext.RunAsNonRoot {
			return res, nil, fmt.Errorf("spec.pod.securityContext.runAsNonRoot=false is not allowed when non-root enforcement is active")
		}
	}

	mergePodSpec(&res, &cfg.FileServer.Pod)
	specUID, specGID, specFSG := mergePodSpec(&res, fs.Spec.Pod)

	conflicts, err := applyPVCSecurityContext(&res, mounts, pvcs, specUID, specGID, specFSG)
	if err != nil {
		return res, nil, err
	}
	if platformRunAsNonRoot && res.RunAsUser == 0 {
		return res, nil, fmt.Errorf("runAsUser=0 is not allowed when non-root enforcement is active")
	}
	return res, conflicts, nil
}

func mergePodSpec(res *resolvedPodSettings, p *v1.FileServerPodSpec) (hasUID, hasGID, hasFSG bool) {
	if p == nil {
		return false, false, false
	}
	if p.Resources != nil {
		if len(p.Resources.Requests) > 0 {
			if res.Resources.Requests == nil {
				res.Resources.Requests = make(corev1.ResourceList, len(p.Resources.Requests))
			}
			maps.Copy(res.Resources.Requests, p.Resources.Requests)
		}
		if len(p.Resources.Limits) > 0 {
			if res.Resources.Limits == nil {
				res.Resources.Limits = make(corev1.ResourceList, len(p.Resources.Limits))
			}
			maps.Copy(res.Resources.Limits, p.Resources.Limits)
		}
	}
	if len(p.NodeSelector) > 0 {
		res.NodeSelector = maps.Clone(p.NodeSelector)
	}
	if len(p.Tolerations) > 0 {
		res.Tolerations = slices.Clone(p.Tolerations)
	}
	if p.Affinity != nil {
		res.Affinity = p.Affinity.DeepCopy()
	}
	if p.PriorityClassName != "" {
		res.PriorityClassName = p.PriorityClassName
	}
	if len(p.ImagePullSecrets) > 0 {
		res.ImagePullSecrets = slices.Clone(p.ImagePullSecrets)
	}
	if p.TerminationGracePeriodSeconds != nil {
		res.TerminationGracePeriodSeconds = new(*p.TerminationGracePeriodSeconds)
	}
	if sc := p.SecurityContext; sc != nil {
		if sc.RunAsUser != nil {
			res.RunAsUser = *sc.RunAsUser
			hasUID = true
		}
		if sc.RunAsGroup != nil {
			res.RunAsGroup = *sc.RunAsGroup
			hasGID = true
		}
		if sc.FSGroup != nil {
			res.FSGroup = *sc.FSGroup
			hasFSG = true
		}
		if sc.FSGroupChangePolicy != nil {
			res.FSGroupChangePolicy = *sc.FSGroupChangePolicy
		}
		if sc.RunAsNonRoot != nil {
			res.RunAsNonRoot = *sc.RunAsNonRoot
		}
	}
	return hasUID, hasGID, hasFSG
}

func applyPVCSecurityContext(
	res *resolvedPodSettings, mounts []resolvedMount, pvcs map[string]*corev1.PersistentVolumeClaim,
	specUID, specGID, specFSG bool,
) ([]string, error) {
	var conflicts []string
	targets := []struct {
		key      string
		override bool
		dest     *int64
	}{
		{v1.AnnotationRunAsUser, specUID, &res.RunAsUser},
		{v1.AnnotationRunAsGroup, specGID, &res.RunAsGroup},
		{v1.AnnotationFSGroup, specFSG, &res.FSGroup},
	}
	for _, tgt := range targets {
		if tgt.override {
			continue
		}
		val, conflict, err := resolvePVCIntAnnotation(mounts, pvcs, tgt.key)
		if err != nil {
			return nil, err
		}
		if conflict {
			conflicts = append(conflicts, tgt.key)
		} else if val != nil {
			*tgt.dest = *val
		}
	}
	return conflicts, nil
}

func resolvePVCIntAnnotation(
	mounts []resolvedMount, pvcs map[string]*corev1.PersistentVolumeClaim, annKey string,
) (val *int64, conflict bool, err error) {
	if len(pvcs) == 0 {
		return nil, false, nil
	}
	seenClaims := make(map[string]struct{}, len(mounts))
	for _, m := range mounts {
		if _, done := seenClaims[m.ClaimName]; done {
			continue
		}
		seenClaims[m.ClaimName] = struct{}{}
		pvc := pvcs[m.ClaimName]
		if pvc == nil {
			continue
		}
		raw := strings.TrimSpace(pvc.Annotations[annKey])
		if raw == "" {
			continue
		}
		parsed, pErr := strconv.ParseInt(raw, 10, 64)
		if pErr != nil || parsed < 0 {
			return nil, false, fmt.Errorf("pvc %s annotation %s=%q must be a non-negative integer", pvc.Name, annKey, raw)
		}
		if val == nil {
			val = new(parsed)
		} else if *val != parsed {
			conflict = true
		}
	}
	if conflict {
		return nil, true, nil
	}
	return val, false, nil
}

type workloadFingerprintInput struct {
	Image       string                       `json:"image"`
	MountAtRoot bool                         `json:"mountAtRoot"`
	PathPrefix  string                       `json:"pathPrefix,omitempty"`
	Caps        resolvedCapabilities         `json:"caps"`
	Pod         resolvedPodSettings          `json:"pod"`
	CredRef     *corev1.LocalObjectReference `json:"credRef,omitempty"`
}

func workloadConfigFingerprint(
	cfg *config.Config, fs *v1.FileServer, mountAtRoot bool, caps resolvedCapabilities, podCfg resolvedPodSettings, pathPrefix string,
) string {
	h := sha256.New()
	in := workloadFingerprintInput{
		Image:       cfg.FileServer.Image,
		MountAtRoot: mountAtRoot,
		PathPrefix:  pathPrefix,
		Caps:        caps,
		Pod:         podCfg,
		CredRef:     fs.Spec.CredentialsSecretRef,
	}
	if b, err := json.Marshal(in); err == nil {
		_, _ = h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func dufsArgsAndEnv(
	fs *v1.FileServer, mounts []resolvedMount, creds *resolvedCredentials,
	mountAtRoot bool, caps resolvedCapabilities, pathPrefix string,
) (args []string, env []corev1.EnvVar) {
	rules := make([]string, 0, 1+len(mounts))
	if mountAtRoot && len(mounts) == 1 {
		if mounts[0].ReadOnly {
			rules = append(rules, "/:ro")
		} else {
			rules = append(rules, "/:rw")
		}
	} else {
		rules = append(rules, "/:ro")
		for _, m := range mounts {
			if !m.ReadOnly {
				rules = append(rules, "/"+m.Name+":rw")
			}
		}
	}
	ruleList := strings.Join(rules, ",")

	args = []string{dufsDataDir, "--bind", "0.0.0.0", "--port", strconv.Itoa(fileServerPort)}
	if pathPrefix != "" {
		args = append(args, "--path-prefix", pathPrefix)
	}
	if caps.AllowUpload && caps.AllowDelete && caps.AllowSearch && caps.AllowArchive {
		args = append(args, "--allow-all")
	} else {
		if caps.AllowUpload {
			args = append(args, "--allow-upload")
		}
		if caps.AllowDelete {
			args = append(args, "--allow-delete")
		}
		if caps.AllowSearch {
			args = append(args, "--allow-search")
		}
		if caps.AllowArchive {
			args = append(args, "--allow-archive")
		}
	}
	if caps.AllowSymlink {
		args = append(args, "--allow-symlink")
	}
	if caps.EnableCORS {
		args = append(args, "--enable-cors")
	}
	if len(caps.Hidden) > 0 {
		args = append(args, "--hidden="+strings.Join(caps.Hidden, ","))
	}

	if fs.Spec.AuthMode == v1.AuthModeExternal {
		args = append(args, "--auth", "@"+ruleList)
	} else {
		secName := config.SecretName(fs.Name)
		user := fileServerUser
		if creds != nil {
			secName = creds.SecretName
			user = creds.Username
		}
		env = append(env, corev1.EnvVar{
			Name: "DUFS_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secName}, Key: corev1.BasicAuthPasswordKey,
			}},
		})
		args = append(args, "--auth", user+":$(DUFS_PASSWORD)@"+ruleList)
		if creds != nil && creds.HasRO {
			env = append(env, corev1.EnvVar{
				Name: "DUFS_RO_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secName}, Key: v1.SecretReadOnlyPasswordKey,
				}},
			})
			args = append(args, "--auth", creds.ROUsername+":$(DUFS_RO_PASSWORD)@/:ro")
		}
	}

	args = append(args, "--log-format", `$time_iso8601 $remote_user "$request" $status`)
	return args, env
}

func fileServerDeployment(
	fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string,
	mounts []resolvedMount, creds *resolvedCredentials, mountAtRoot bool,
	caps resolvedCapabilities, podCfg resolvedPodSettings, pathPrefix string,
	workloadFP string, replicas int32,
) *appsv1.Deployment {
	var podVols []corev1.Volume
	var volMounts []corev1.VolumeMount

	if mountAtRoot && len(mounts) == 1 {
		m := mounts[0]
		volName := config.PodVolumeName(m.ClaimName)
		podVols = append(podVols, corev1.Volume{Name: volName, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ClaimName},
		}})
		volMounts = append(volMounts, corev1.VolumeMount{
			Name:      volName,
			MountPath: dufsDataDir,
			SubPath:   m.SubPath,
			ReadOnly:  m.ReadOnly,
		})
	} else {
		seenClaims := make(map[string]bool, len(mounts))
		for _, m := range mounts {
			volName := config.PodVolumeName(m.ClaimName)
			if !seenClaims[m.ClaimName] {
				seenClaims[m.ClaimName] = true
				podVols = append(podVols, corev1.Volume{Name: volName, VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ClaimName},
				}})
			}
			volMounts = append(volMounts, corev1.VolumeMount{
				Name:      volName,
				MountPath: dufsDataDir + "/" + m.Name,
				SubPath:   m.SubPath,
				ReadOnly:  m.ReadOnly,
			})
		}
		// The volumes nest under root, so runc creates their mountpoints
		// in it; root is writable at the mount level and dufs' rules
		// keep it read-only.
		volMounts = append(volMounts, corev1.VolumeMount{Name: rootVolumeName, MountPath: dufsDataDir})
		podVols = append(podVols, corev1.Volume{Name: rootVolumeName, VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: new(resource.MustParse("1Mi"))},
		}})
	}

	args, env := dufsArgsAndEnv(fs, mounts, creds, mountAtRoot, caps, pathPrefix)
	healthPath := pathPrefix + "/__dufs__/health"

	tmplAnnotations := map[string]string{
		annotationServedVolumes:  servedMountsFingerprint(mounts, fs.Spec.AuthMode == v1.AuthModeExternal),
		annotationWorkloadConfig: workloadFP,
	}
	if creds != nil && creds.CredHash != "" {
		tmplAnnotations[annotationCredentialsHash] = creds.CredHash
	}

	return &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{labelInstance: name}},
			// Only one pod may hold the volumes at a time.
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: tmplAnnotations},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken:  new(false),
					EnableServiceLinks:            new(false),
					NodeSelector:                  maps.Clone(podCfg.NodeSelector),
					Tolerations:                   slices.Clone(podCfg.Tolerations),
					Affinity:                      podCfg.Affinity.DeepCopy(),
					PriorityClassName:             podCfg.PriorityClassName,
					ImagePullSecrets:              slices.Clone(podCfg.ImagePullSecrets),
					TerminationGracePeriodSeconds: podCfg.TerminationGracePeriodSeconds,
					SecurityContext: &corev1.PodSecurityContext{
						// Files keep the ownership training jobs use (fsGroup 1000 by default).
						RunAsUser:           new(podCfg.RunAsUser),
						RunAsGroup:          new(podCfg.RunAsGroup),
						FSGroup:             new(podCfg.FSGroup),
						RunAsNonRoot:        new(podCfg.RunAsNonRoot),
						SeccompProfile:      &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						FSGroupChangePolicy: new(podCfg.FSGroupChangePolicy),
					},
					Containers: []corev1.Container{{
						Name: fileServerContainer, Image: cfg.FileServer.Image,
						Command: []string{fileServerContainer},
						Args:    args,
						Env:     env,
						Ports:   []corev1.ContainerPort{{Name: fileServerPortName, ContainerPort: fileServerPort}},
						ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
							Path: healthPath, Port: intstr.FromString(fileServerPortName),
						}}, PeriodSeconds: 5},
						LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
							Path: healthPath, Port: intstr.FromString(fileServerPortName),
						}}, InitialDelaySeconds: 10, PeriodSeconds: 15, FailureThreshold: 3},
						Resources: podCfg.Resources,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
							Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						VolumeMounts: volMounts,
					}},
					Volumes: podVols,
				},
			},
		},
	}
}

func fileServerService(fs *v1.FileServer, name string, labels map[string]string) *corev1.Service {
	return &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: kindService},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fs.Namespace, Labels: labels},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{labelInstance: name},
			Ports:    []corev1.ServicePort{{Name: fileServerPortName, Port: fileServerServicePort, TargetPort: intstr.FromString(fileServerPortName)}},
		},
	}
}

// fileServerHTTPRoute routes host on the configured Gateway to either the local
// dufs Service or the scale-from-zero Activator Service. The Gateway terminates TLS.
// Request timeouts are disabled so large uploads and downloads stream unbounded.
func fileServerHTTPRoute(
	fs *v1.FileServer, cfg *config.Config, name, host, pathPrefix string,
	labels map[string]string, useActivator bool, operatorNS string,
) *gwv1.HTTPRoute {
	routeLabels := maps.Clone(cfg.Gateway.Labels)
	if routeLabels == nil {
		routeLabels = make(map[string]string, len(labels))
	}
	maps.Copy(routeLabels, labels) // the operator labels select its own cache
	parent := gwv1.ParentReference{Name: gwv1.ObjectName(cfg.Gateway.Name)}
	if cfg.Gateway.Namespace != "" {
		parent.Namespace = new(gwv1.Namespace(cfg.Gateway.Namespace))
	}
	if cfg.Gateway.SectionName != "" {
		parent.SectionName = new(gwv1.SectionName(cfg.Gateway.SectionName))
	}
	var annotations map[string]string
	if len(cfg.Gateway.Annotations) > 0 {
		annotations = maps.Clone(cfg.Gateway.Annotations)
	}
	matchPath := "/"
	if pathPrefix != "" {
		matchPath = pathPrefix
	}
	backendObj := gwv1.BackendObjectReference{
		Name: gwv1.ObjectName(name),
		Port: new(gwv1.PortNumber(fileServerServicePort)),
	}
	if useActivator {
		actNS := activatorNamespace(cfg, operatorNS)
		backendObj = gwv1.BackendObjectReference{
			Name: gwv1.ObjectName(cfg.Activator.ServiceName),
			Port: new(cfg.Activator.ServicePort),
		}
		if actNS != "" && actNS != fs.Namespace {
			backendObj.Namespace = new(gwv1.Namespace(actNS))
		}
	}

	var filters []gwv1.HTTPRouteFilter
	if fs.Spec.AuthMode == v1.AuthModeExternal && !useActivator {
		// Gateway extAuth already validated the client's Authorization header;
		// strip it before dufs so Bearer/JWT headers do not cause dufs --auth
		// (anonymous @/... rules) to reject requests with 401.
		filters = []gwv1.HTTPRouteFilter{{
			Type: gwv1.HTTPRouteFilterRequestHeaderModifier,
			RequestHeaderModifier: &gwv1.HTTPHeaderFilter{
				Remove: []string{headerAuthorization},
			},
		}}
	}

	return &gwv1.HTTPRoute{
		TypeMeta: metav1.TypeMeta{APIVersion: gwv1.GroupVersion.String(), Kind: kindHTTPRoute},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: fs.Namespace, Labels: routeLabels, Annotations: annotations,
		},
		Spec: gwv1.HTTPRouteSpec{
			CommonRouteSpec: gwv1.CommonRouteSpec{ParentRefs: []gwv1.ParentReference{parent}},
			Hostnames:       []gwv1.Hostname{gwv1.Hostname(host)},
			Rules: []gwv1.HTTPRouteRule{{
				Matches: []gwv1.HTTPRouteMatch{{Path: &gwv1.HTTPPathMatch{
					Type: new(gwv1.PathMatchPathPrefix), Value: new(matchPath),
				}}},
				Filters: filters,
				BackendRefs: []gwv1.HTTPBackendRef{{BackendRef: gwv1.BackendRef{
					BackendObjectReference: backendObj,
				}}},
				Timeouts: &gwv1.HTTPRouteTimeouts{Request: new(gwv1.Duration("0s"))},
			}},
		},
	}
}
