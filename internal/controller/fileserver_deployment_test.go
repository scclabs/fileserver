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
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

func defaultTestDeploymentInputs(fs *v1.FileServer, cfg *config.Config, mounts []resolvedMount) (
	resolvedCapabilities, resolvedPodSettings, string, string,
) {
	caps, _ := resolveCapabilities(cfg, fs)
	podCfg, _, _ := resolvePodSettings(cfg, fs, mounts, nil)
	prefix := config.RoutePathPrefix(cfg, fs)
	fp := workloadConfigFingerprint(cfg, fs, effectiveMountAtRoot(cfg, fs), caps, podCfg, prefix)
	return caps, podCfg, prefix, fp
}

// The image has no shell, so dufs must be started directly. The root emptyDir
// is writable at the mount level so runc can create the volume mountpoints in
// it, and dufs' auth rules keep everything except the volumes read-only.
func TestFileServerServesVolumesWritableAndRootReadOnly(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"}}
	cfg := &config.Config{}
	cfg.FileServer.Image = "docker.io/sigoden/dufs:v0.46.0"
	creds := &resolvedCredentials{SecretName: v1.SecretName, Username: fileServerUser, CredHash: "abc123"}
	vols := []resolvedMount{
		{Name: "data", ClaimName: "data"},
		{Name: "shared", ClaimName: "shared"},
	}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, vols)

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, vols, creds, false, caps, podCfg, prefix, fp, 1).Spec.Template.Spec

	if len(spec.InitContainers) != 0 {
		t.Errorf("got %d init containers, want none: the image has no shell to run them", len(spec.InitContainers))
	}
	main := spec.Containers[0]
	if !slices.Equal(main.Command, []string{"dufs"}) {
		t.Errorf("command %v, want dufs without a shell", main.Command)
	}
	if got, want := argValue(main.Args, "--auth"), "fileserver:$(DUFS_PASSWORD)@/:ro,/data:rw,/shared:rw"; got != want {
		t.Errorf("auth rule %q, want %q", got, want)
	}
	if got := argValue(main.Args, "--port"); got != "5000" {
		t.Errorf("port arg = %q, want 5000", got)
	}

	root := findMount(main.VolumeMounts, rootVolumeName)
	if root == nil || root.MountPath != "/data" || root.ReadOnly {
		t.Errorf("root must be mounted writable at /data so runc can create mountpoints, got %+v", root)
	}
	for _, v := range vols {
		m := findMount(main.VolumeMounts, "v-"+v.ClaimName)
		if m == nil || m.MountPath != "/data/"+v.Name {
			t.Errorf("volume %q not mounted at /data/%s: %+v", v.Name, v.Name, m)
		}
	}
}

func TestFileServerSubPathReadOnlyAndExternalAuth(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
	}
	cfg := &config.Config{}
	cfg.FileServer.Image = "docker.io/sigoden/dufs:v0.46.0"
	mounts := []resolvedMount{
		{Name: "outputs", ClaimName: "shared-pvc", SubPath: "runs/latest", ReadOnly: true},
		{Name: "inputs", ClaimName: "shared-pvc", SubPath: "datasets", ReadOnly: false},
	}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, mounts)

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, mounts, nil, false, caps, podCfg, prefix, fp, 1).Spec.Template.Spec
	if len(spec.Volumes) != 2 {
		t.Fatalf("got %d pod volumes, want 2 (1 deduplicated PVC + 1 root emptyDir)", len(spec.Volumes))
	}
	c := spec.Containers[0]
	if len(c.Env) != 0 {
		t.Errorf("got env %+v in External auth mode, want none", c.Env)
	}
	if got, want := argValue(c.Args, "--auth"), "@/:ro,/inputs:rw"; got != want {
		t.Errorf("auth rule = %q, want %q", got, want)
	}
	var outMount, inMount *corev1.VolumeMount
	for i := range c.VolumeMounts {
		switch c.VolumeMounts[i].MountPath {
		case "/data/outputs":
			outMount = &c.VolumeMounts[i]
		case "/data/inputs":
			inMount = &c.VolumeMounts[i]
		}
	}
	if outMount == nil || outMount.SubPath != "runs/latest" || !outMount.ReadOnly || outMount.Name != "v-shared-pvc" {
		t.Errorf("outputs mount = %+v, want SubPath=runs/latest ReadOnly=true", outMount)
	}
	if inMount == nil || inMount.SubPath != "datasets" || inMount.ReadOnly || inMount.Name != "v-shared-pvc" {
		t.Errorf("inputs mount = %+v, want SubPath=datasets ReadOnly=false", inMount)
	}
}

func TestFileServerHTTPRoute(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"}}
	cfg := &config.Config{Gateway: config.Gateway{
		Name: "files", Namespace: "gateway-system", SectionName: "https", Domain: "example.com",
		Labels:      map[string]string{"policy": "auth", labelManagedBy: "someone-else"},
		Annotations: map[string]string{"example.com/auth": "external"},
	}}
	labels := map[string]string{labelManagedBy: managedBy}
	route := fileServerHTTPRoute(fs, cfg, "fileserver-files-default", "files-forge-demo.example.com", "", labels, false, "fileserver-system")

	p := route.Spec.ParentRefs[0]
	if p.Name != "files" || *p.Namespace != "gateway-system" || *p.SectionName != "https" {
		t.Errorf("parentRef = %+v", p)
	}
	if route.Labels["policy"] != "auth" || route.Labels[labelManagedBy] != managedBy {
		t.Errorf("labels = %v, want config labels without overriding the operator's", route.Labels)
	}
	if route.Annotations["example.com/auth"] != "external" {
		t.Errorf("annotations = %v", route.Annotations)
	}
	rule := route.Spec.Rules[0]
	if *rule.Timeouts.Request != "0s" {
		t.Errorf("request timeout = %v, want disabled for large transfers", *rule.Timeouts.Request)
	}
	be := rule.BackendRefs[0]
	if be.Name != "fileserver-files-default" || *be.Port != fileServerServicePort {
		t.Errorf("backendRef = %+v", be)
	}
}

func TestBoundedNames(t *testing.T) {
	long := strings.Repeat("a", 80)
	w := config.WorkloadName("pvc-" + long)
	if len(w) > 63 || !strings.HasPrefix(w, "fileserver-files-pvc-aaa") {
		t.Errorf("WorkloadName = %q (%d chars)", w, len(w))
	}
	if config.WorkloadName("pvc-"+long+"b") == w {
		t.Error("distinct long names must not collide")
	}
	if got := config.WorkloadName("default"); got != "fileserver-files-default" {
		t.Errorf("short names must stay unchanged, got %q", got)
	}
	if v := config.PodVolumeName(long); len(v) > 63 {
		t.Errorf("PodVolumeName = %q", v)
	}
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + long, Namespace: "team-a"}}
	if h := config.HostLabel("files-", fs.Name, fs.Namespace); len(h) > 63 {
		t.Errorf("HostLabel = %q (%d chars)", h, len(h))
	}
}

func TestSecretNamePerFileServer(t *testing.T) {
	if got := config.SecretName(v1.DefaultName); got != v1.SecretName {
		t.Errorf("default secret = %q, want the historic %q", got, v1.SecretName)
	}
	if got := config.SecretName("pvc-data"); got != v1.SecretName+"-pvc-data" {
		t.Errorf("secret = %q", got)
	}
}

func TestCleanSubPath(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: ""},
		{in: "datasets/train", want: "datasets/train"},
		{in: "nested/dir/", want: "nested/dir"},
		{in: "/abs/path", wantErr: true},
		{in: "../escape", wantErr: true},
		{in: "a/../b", wantErr: true},
		{in: `win\path`, wantErr: true},
		{in: ".", wantErr: true},
	}
	for _, tt := range tests {
		got, err := cleanSubPath(tt.in)
		if tt.wantErr {
			if err == nil {
				t.Errorf("cleanSubPath(%q) succeeded (%q), want error", tt.in, got)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("cleanSubPath(%q) = (%q, %v), want (%q, nil)", tt.in, got, err, tt.want)
		}
	}
}

func TestFileServerWithoutVolumesGrantsNoWrites(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"}}
	cfg := &config.Config{}
	cfg.FileServer.Image = "docker.io/sigoden/dufs:v0.46.0"
	creds := &resolvedCredentials{SecretName: v1.SecretName, Username: fileServerUser}
	caps, podCfg, prefix, fp := defaultTestDeploymentInputs(fs, cfg, nil)

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, nil, creds, false, caps, podCfg, prefix, fp, 0).Spec.Template.Spec
	if got, want := argValue(spec.Containers[0].Args, "--auth"), "fileserver:$(DUFS_PASSWORD)@/:ro"; got != want {
		t.Errorf("auth rule %q, want %q", got, want)
	}
}

func TestFileServerExternalAuthPolicy(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "team-a"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal},
	}
	cfg, err := config.Parse([]byte("externalAuth:\n  verifyURL: http://kp-kp-apiserver.kubeport-system.svc\n"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol := fileServerExternalAuthPolicy(fs, cfg, "fileserver-files-default", map[string]string{labelManagedBy: managedBy}, nil)
	if pol.GetAPIVersion() != "agentgateway.dev/v1alpha1" || pol.GetKind() != "AgentgatewayPolicy" {
		t.Fatalf("unexpected gvk: %s %s", pol.GetAPIVersion(), pol.GetKind())
	}
	urlVal, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "url")
	mode, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "failureMode")
	nsHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Namespace")
	audHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Expected-Audience")
	scopeHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Required-Scope")
	reqNSHdr, _, _ := unstructured.NestedString(pol.Object, "spec", "traffic", "extAuth", "http", "addRequestHeaders", "X-Kubeport-Require-Namespace")
	if urlVal != "http://kp-kp-apiserver.kubeport-system.svc" || mode != "FailClosed" ||
		nsHdr != `"team-a"` || audHdr != `"fileserver"` || scopeHdr != `"files:rw"` || reqNSHdr != `"true"` {
		t.Fatalf("unexpected extAuth policy: url=%q mode=%q ns=%q aud=%q scope=%q reqNS=%q",
			urlVal, mode, nsHdr, audHdr, scopeHdr, reqNSHdr)
	}
}

func argValue(args []string, flag string) string {
	for i := range args {
		if args[i] == flag && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func findMount(mounts []corev1.VolumeMount, name string) *corev1.VolumeMount {
	for i := range mounts {
		if mounts[i].Name == name {
			return &mounts[i]
		}
	}
	return nil
}
