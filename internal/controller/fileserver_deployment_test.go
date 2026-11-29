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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

// The image has no shell, so dufs must be started directly. The root emptyDir
// is writable at the mount level so runc can create the volume mountpoints in
// it, and dufs' auth rules keep everything except the volumes read-only.
func TestFileServerServesVolumesWritableAndRootReadOnly(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"}}
	cfg := &config.Config{}
	cfg.FileServer.Image = "docker.io/sigoden/dufs:v0.46.0"
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: v1.SecretName}}
	vols := []resolvedMount{
		{Name: "data", ClaimName: "data"},
		{Name: "shared", ClaimName: "shared"},
	}

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, vols, secret, 1).Spec.Template.Spec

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

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, mounts, nil, 1).Spec.Template.Spec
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

func TestFileServerIngressMergesConfigAnnotations(t *testing.T) {
	fs := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{Name: v1.DefaultName, Namespace: "forge-demo"}}
	cfg := &config.Config{Ingress: config.Ingress{
		Domain: "example.com",
		Annotations: map[string]string{
			"nginx.ingress.kubernetes.io/auth-url":           "https://auth.example.com/verify",
			"nginx.ingress.kubernetes.io/proxy-read-timeout": "7200",
		},
	}}
	ing := fileServerIngress(fs, cfg, "fileserver-files-default", "files.example.com", nil)
	if got := ing.Annotations["nginx.ingress.kubernetes.io/auth-url"]; got != "https://auth.example.com/verify" {
		t.Errorf("auth-url annotation = %q, want custom annotation", got)
	}
	if got := ing.Annotations["nginx.ingress.kubernetes.io/proxy-read-timeout"]; got != "7200" {
		t.Errorf("proxy-read-timeout = %q, want override 7200", got)
	}
	if got := ing.Annotations["nginx.ingress.kubernetes.io/proxy-body-size"]; got != "0" {
		t.Errorf("proxy-body-size = %q, want default 0", got)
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
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: v1.SecretName}}

	spec := fileServerDeployment(fs, cfg, "fileserver-files-default", nil, nil, secret, 0).Spec.Template.Spec
	if got, want := argValue(spec.Containers[0].Args, "--auth"), "fileserver:$(DUFS_PASSWORD)@/:ro"; got != want {
		t.Errorf("auth rule %q, want %q", got, want)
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
