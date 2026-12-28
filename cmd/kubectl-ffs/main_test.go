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

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	rt "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

func testCLIApp(cl client.Client) (*app, *bytes.Buffer, *bytes.Buffer) {
	var out, errBuf bytes.Buffer
	return &app{
		stdout: &out,
		stderr: &errBuf,
		now:    func() time.Time { return time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) },
		poll:   10 * time.Millisecond,
		newCl: func(_, _ string) (client.Client, string, error) {
			return cl, "team-a", nil
		},
	}, &out, &errBuf
}

func testScheme() *rt.Scheme {
	s := rt.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	return s
}

func TestCLISubcommands(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "team-a"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeBasic},
		Status: v1.FileServerStatus{
			Phase:          v1.FileServerReady,
			LastActiveTime: &metav1.Time{Time: time.Date(2026, 12, 7, 12, 1, 0, 0, time.UTC)},
			URL:            "https://files-team-a.example.com",
			Secret:         "x",
			Volumes:        []string{"data"},
		},
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-credentials-default", Namespace: "team-a"},
		Type:       corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey:  []byte("fileserver"),
			corev1.BasicAuthPasswordKey:  []byte("s3cr3t"),
			v1.SecretReadOnlyUsernameKey: []byte("reader"),
			v1.SecretReadOnlyPasswordKey: []byte("ropass"),
		},
	}
	extFS := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "ext", Namespace: "team-b"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeExternal, AlwaysOn: true},
		Status:     v1.FileServerStatus{Phase: v1.FileServerIdle},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fs, sec, extFS).WithStatusSubresource(fs, extFS).Build()

	// list -A
	a, out, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"-A", "list"}); code != 0 {
		t.Fatalf("list code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "team-a") || !strings.Contains(out.String(), "always-on") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}

	// creds formats
	for _, tc := range []struct {
		format string
		want   string
	}{
		{"table", "RO_USERNAME"},
		{"env", "export FILESERVER_PASSWORD='s3cr3t'"},
		{"curl", "curl -u 'fileserver':'s3cr3t' 'https://files-team-a.example.com'/"},
		{"rclone", "--webdav-url='https://files-team-a.example.com'"},
		{"url", "https://files-team-a.example.com"},
	} {
		a, out, errBuf = testCLIApp(cl)
		if code := a.run(context.Background(), []string{"creds", "default", "--format", tc.format}); code != 0 {
			t.Fatalf("creds %s code=%d stderr=%s", tc.format, code, errBuf.String())
		}
		if !strings.Contains(out.String(), tc.want) {
			t.Fatalf("creds %s output = %q, want substring %q", tc.format, out.String(), tc.want)
		}
	}

	// creds on External fails cleanly
	a, _, _ = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"-n", "team-b", "creds", "ext"}); code == 0 {
		t.Fatal("expected creds on External authMode to fail")
	}

	// suspend + wake rejection + resume + wake --wait + open
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"suspend", "default"}); code != 0 || !strings.Contains(out.String(), "suspended") {
		t.Fatalf("suspend code=%d out=%q stderr=%s", code, out.String(), errBuf.String())
	}
	a, _, _ = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "default"}); code == 0 {
		t.Fatal("expected wake on suspended FileServer to fail")
	}
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"resume", "default"}); code != 0 || !strings.Contains(out.String(), "resumed") {
		t.Fatalf("resume code=%d out=%q stderr=%s", code, out.String(), errBuf.String())
	}
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "default", "--wait"}); code != 0 || !strings.Contains(out.String(), "https://files-team-a.example.com") {
		t.Fatalf("wake --wait code=%d out=%q stderr=%q", code, out.String(), errBuf.String())
	}

	var opened string
	a, out, errBuf = testCLIApp(cl)
	a.openFn = func(u string) error { opened = u; return nil }
	if code := a.run(context.Background(), []string{"open", "default", "--browser"}); code != 0 ||
		opened != "https://files-team-a.example.com" || !strings.Contains(out.String(), "URL:") {
		t.Fatalf("open code=%d opened=%q out=%q stderr=%q", code, opened, out.String(), errBuf.String())
	}
}

func TestCLIPostSubcommandFlagsAndSafety(t *testing.T) {
	fs := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "ext", Namespace: "team-b"},
		Spec:       v1.FileServerSpec{AuthMode: v1.AuthModeBasic},
		Status:     v1.FileServerStatus{Phase: v1.FileServerReady, URL: "https://files-team-b.example.com", Secret: "x"},
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-credentials-ext", Namespace: "team-b"},
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte("user"),
			corev1.BasicAuthPasswordKey: []byte("p$w$(whoami)'1"),
		},
	}
	badURLFS := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "badurl", Namespace: "team-b"},
		Status: v1.FileServerStatus{Phase: v1.FileServerReady, URL: "file:///etc/passwd",
			LastActiveTime: &metav1.Time{Time: time.Date(2026, 12, 7, 12, 1, 0, 0, time.UTC)}},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fs, sec, badURLFS).Build()

	// list -n team-b (documented form with -n after subcommand)
	a, out, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"list", "-n", "team-b"}); code != 0 {
		t.Fatalf("list -n team-b code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "team-b") || !strings.Contains(out.String(), "ext") {
		t.Fatalf("unexpected list -n output:\n%s", out.String())
	}

	// creds --format env single-quotes shell metacharacters
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "ext", "-n", "team-b", "--format", "env"}); code != 0 {
		t.Fatalf("creds env code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "export FILESERVER_PASSWORD='p$w$(whoami)'\"'\"'1'") {
		t.Fatalf("expected single-quoted password in env output, got:\n%s", out.String())
	}

	// open --browser rejects non-http(s) URLs
	called := false
	a, _, errBuf = testCLIApp(cl)
	a.openFn = func(string) error { called = true; return nil }
	if code := a.run(context.Background(), []string{"open", "badurl", "-n", "team-b", "--browser"}); code == 0 || called {
		t.Fatalf("expected non-http(s) URL to be rejected, code=%d called=%v stderr=%s", code, called, errBuf.String())
	}
}

func TestCLIVirtualFileServers(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{v1.LabelAutoFileServer: "true"}}}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "team-a", UID: "pvc-uid"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			VolumeName:  "pv-data",
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	trash := pvc.DeepCopy()
	trash.Name, trash.UID = "trash", "trash-uid"
	trash.Labels = map[string]string{v1.LabelExclude: "true"}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-config", Namespace: "fileserver-system"},
		Data:       map[string]string{"config.yaml": "gateway:\n  domain: example.com\n"},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(ns, pvc, trash, cm).Build()

	a, out, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"list"}); code != 0 {
		t.Fatalf("list code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "pvc-data") || strings.Contains(out.String(), "pvc-trash") {
		t.Fatalf("unexpected virtual list output:\n%s", out.String())
	}

	// creds lazily creates the credentials Secret owned by the claim.
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "pvc-data", "--format", "url"}); code != 0 {
		t.Fatalf("creds code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "example.com") {
		t.Fatalf("unexpected virtual URL %q", out.String())
	}
	sec := &corev1.Secret{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "fileserver-credentials-pvc-data"}, sec); err != nil {
		t.Fatalf("credentials Secret not created: %v", err)
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != "pvc-uid" || sec.Labels[v1.LabelAllowCredentials] != "true" {
		t.Fatalf("unexpected Secret metadata: %+v", sec.ObjectMeta)
	}

	// wake annotates the claim.
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "pvc-data"}); code != 0 {
		t.Fatalf("wake code=%d stderr=%s", code, errBuf.String())
	}
	got := &corev1.PersistentVolumeClaim{}
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "data"}, got)
	if got.Annotations[v1.AnnotationLastActive] == "" {
		t.Fatal("wake did not annotate the claim")
	}

	// unknown claim, ineligible claim and suspend of a virtual file server fail without creating secrets.
	rwo := pvc.DeepCopy()
	rwo.Name, rwo.UID = "rwo", "rwo-uid"
	rwo.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	_ = cl.Create(context.Background(), rwo)
	for _, args := range [][]string{{"wake", "pvc-missing"}, {"wake", "pvc-trash"}, {"creds", "pvc-trash"}, {"creds", "pvc-rwo"}, {"suspend", "pvc-data"}} {
		a, _, _ = testCLIApp(cl)
		if code := a.run(context.Background(), args); code == 0 {
			t.Fatalf("%v: expected failure", args)
		}
	}
	for _, secName := range []string{"fileserver-credentials-pvc-trash", "fileserver-credentials-pvc-rwo"} {
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: secName}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no secret %s for ineligible PVC, got err=%v", secName, err)
		}
	}
	// wake --wait times out when no backend Pod becomes ready.
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "pvc-data", "--wait", "--timeout", "0s"}); code == 0 || !strings.Contains(errBuf.String(), "timed out") {
		t.Fatalf("expected waitPod timeout error, code=%d stderr=%q", code, errBuf.String())
	}
}

func TestCLIExternalVirtualAndFailFast(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{v1.LabelAutoFileServer: "true"}}}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "team-a", UID: "pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-config", Namespace: "fileserver-system"},
		Data: map[string]string{"config.yaml": `
gateway:
  domain: example.com
fileServer:
  defaultAuthMode: External
`},
	}
	emptyFS := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Name: "empty", Namespace: "team-a"},
		Status: v1.FileServerStatus{
			Phase:          v1.FileServerIdle,
			LastActiveTime: &metav1.Time{Time: time.Date(2026, 12, 7, 12, 1, 0, 0, time.UTC)},
			Conditions:     []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: "NoVolumes"}},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(ns, pvc, cm, emptyFS).WithStatusSubresource(emptyFS).Build()

	// creds on an External virtual instance explains External authMode instead of Secret NotFound.
	a, _, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "pvc-data"}); code == 0 || !strings.Contains(errBuf.String(), "External authMode") {
		t.Fatalf("expected External authMode error, code=%d stderr=%q", code, errBuf.String())
	}

	// wake --wait on a virtual instance with ExternalAuthUnconfigured fails fast instead of waiting.
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "pvc-data", "--wait", "--timeout", "10s"}); code == 0 || !strings.Contains(errBuf.String(), "failed") {
		t.Fatalf("expected fast failure for unconfigured external virtual instance, code=%d stderr=%q", code, errBuf.String())
	}

	// wake --wait on an explicit FileServer with NoVolumes fails fast instead of waiting.
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "empty", "--wait", "--timeout", "10s"}); code == 0 || !strings.Contains(errBuf.String(), "no servable volumes") {
		t.Fatalf("expected fast NoVolumes failure, code=%d stderr=%q", code, errBuf.String())
	}

	// Terminating namespace is excluded from list and resolve.
	termNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dying", Labels: map[string]string{v1.LabelAutoFileServer: "true"},
			DeletionTimestamp: &metav1.Time{Time: time.Now()},
			Finalizers:        []string{"kubernetes"},
		},
	}
	termPVC := pvc.DeepCopy()
	termPVC.Namespace = "dying"
	cl2 := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(termNS, termPVC, cm).Build()
	a, out, errBuf := testCLIApp(cl2)
	if code := a.run(context.Background(), []string{"-n", "dying", "list"}); code != 0 {
		t.Fatalf("list code=%d stderr=%s", code, errBuf.String())
	}
	if strings.Contains(out.String(), "pvc-data") {
		t.Fatalf("terminating namespace virtual route listed:\n%s", out.String())
	}
}
