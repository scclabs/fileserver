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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	rt "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/fileserve"
)

func testCLIApp(cl client.Client) (*app, *bytes.Buffer, *bytes.Buffer) {
	var out, errBuf bytes.Buffer
	return &app{
		stdin:  strings.NewReader(""),
		stdout: &out,
		stderr: &errBuf,
		now:    func() time.Time { return time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) },
		poll:   10 * time.Millisecond,
		newCl: func(_, _ string) (client.Client, *rest.Config, string, error) {
			return cl, &rest.Config{Host: "https://k8s.local:6443", BearerToken: "kube-tok"}, "team-a", nil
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

	// list -A (table + JSON)
	a, out, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"-A", "list"}); code != 0 {
		t.Fatalf("list code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "team-a") || !strings.Contains(out.String(), "always-on") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"-A", "--json", "list"}); code != 0 || !strings.Contains(out.String(), `"items"`) {
		t.Fatalf("list --json code=%d out=%s stderr=%s", code, out.String(), errBuf.String())
	}

	// creds formats
	for _, tc := range []struct {
		format string
		want   string
	}{
		{"table", "RO_USERNAME"},
		{"env", "export FILESERVER_PASSWORD='s3cr3t'"},
		{"curl", "curl -u 'fileserver':'s3cr3t' 'https://files-team-a.example.com'/?format=json"},
		{"json", `"username": "fileserver"`},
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

	a, out, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"list", "-n", "team-b"}); code != 0 {
		t.Fatalf("list -n team-b code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "team-b") || !strings.Contains(out.String(), "ext") {
		t.Fatalf("unexpected list -n output:\n%s", out.String())
	}

	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "ext", "-n", "team-b", "--format", "env"}); code != 0 {
		t.Fatalf("creds env code=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "export FILESERVER_PASSWORD='p$w$(whoami)'\"'\"'1'") {
		t.Fatalf("expected single-quoted password in env output, got:\n%s", out.String())
	}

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

	// creds lazily creates the credentials Secret owned by the claim (also works with bare PVC name "data").
	a, out, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "data", "--format", "url"}); code != 0 {
		t.Fatalf("creds bare pvc name code=%d stderr=%s", code, errBuf.String())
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

	a, _, errBuf := testCLIApp(cl)
	if code := a.run(context.Background(), []string{"creds", "pvc-data"}); code == 0 || !strings.Contains(errBuf.String(), "External authMode") {
		t.Fatalf("expected External authMode error, code=%d stderr=%q", code, errBuf.String())
	}
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "pvc-data", "--wait", "--timeout", "10s"}); code == 0 || !strings.Contains(errBuf.String(), "failed") {
		t.Fatalf("expected fast failure for unconfigured external virtual instance, code=%d stderr=%q", code, errBuf.String())
	}
	a, _, errBuf = testCLIApp(cl)
	if code := a.run(context.Background(), []string{"wake", "empty", "--wait", "--timeout", "10s"}); code == 0 || !strings.Contains(errBuf.String(), "no servable volumes") {
		t.Fatalf("expected fast NoVolumes failure, code=%d stderr=%q", code, errBuf.String())
	}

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

func TestCLIFileOperationsAndExitCodes(t *testing.T) {
	volDir := t.TempDir()
	fh, err := fileserve.New(fileserve.Options{
		Mounts: []fileserve.Mount{{Dir: volDir}},
		Caps:   fileserve.Capabilities{AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()

	released := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer kube-tok" {
			fileserve.WriteError(w, http.StatusUnauthorized, fileserve.CodeUnauthorized, "unauthorized")
			return
		}
		if r.Method == http.MethodPost && r.URL.Query().Get("op") == "release" {
			released = true
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"released":true,"mode":"IsolatedPod"}`))
			return
		}
		fh.ServeHTTP(w, r.WithContext(fileserve.WithAccess(r.Context(), fileserve.AccessReadWrite)))
	}))
	defer srv.Close()

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{v1.LabelAutoFileServer: "true"}}}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "workspace", Namespace: "team-a", UID: "ws-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-config", Namespace: "fileserver-system"},
		Data: map[string]string{"config.yaml": `
gateway:
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
fileServer:
  defaultAuthMode: Kubernetes
  mountAtRoot: true
`},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(ns, pvc, cm).Build()

	run := func(stdin string, args ...string) (int, string, string) {
		a, out, errBuf := testCLIApp(cl)
		a.stdin = strings.NewReader(stdin)
		a.httpClient = srv.Client()
		full := append([]string{"--endpoint", srv.URL}, args...)
		code := a.run(context.Background(), full)
		return code, out.String(), errBuf.String()
	}

	// put from stdin + mode 0755 + json
	code, out, errStr := run("#!/bin/sh\necho ok\n", "--json", "put", "workspace", "/scripts/run.sh", "--mode", "0755")
	if code != 0 || !strings.Contains(out, `"0755"`) {
		t.Fatalf("put code=%d out=%s err=%s", code, out, errStr)
	}

	// ls --json
	code, out, errStr = run("", "--json", "ls", "workspace", "/scripts")
	if code != 0 || !strings.Contains(out, `"run.sh"`) {
		t.Fatalf("ls code=%d out=%s err=%s", code, out, errStr)
	}

	// stat --checksum --json
	code, out, errStr = run("", "--json", "stat", "workspace", "/scripts/run.sh", "--checksum")
	if code != 0 {
		t.Fatalf("stat code=%d err=%s", code, errStr)
	}
	var st fileserve.StatResponse
	if err := json.Unmarshal([]byte(out), &st); err != nil || st.SHA256 == "" || st.FS == nil {
		t.Fatalf("unexpected stat json: %s", out)
	}

	// cat --tail
	code, out, errStr = run("", "cat", "workspace", "/scripts/run.sh", "--tail", "8")
	if code != 0 || out != "echo ok\n" {
		t.Fatalf("cat tail code=%d out=%q err=%s", code, out, errStr)
	}

	// search
	code, out, errStr = run("", "search", "workspace", "*.sh")
	if code != 0 || strings.TrimSpace(out) != "scripts/run.sh" {
		t.Fatalf("search code=%d out=%q err=%s", code, out, errStr)
	}

	// cp local directory -> PVC with --release, then PVC -> local directory
	srcDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(srcDir, "hello.txt"), []byte("from-agent"), 0o644)
	code, out, errStr = run("", "--json", "cp", srcDir, "workspace:/repo", "--release")
	if code != 0 || !released || !strings.Contains(out, `"extractedFiles": 1`) {
		t.Fatalf("cp dir upload code=%d released=%v out=%s err=%s", code, released, out, errStr)
	}
	dstDir := t.TempDir()
	code, _, errStr = run("", "cp", "workspace:/repo", dstDir)
	if code != 0 {
		t.Fatalf("cp dir download code=%d err=%s", code, errStr)
	}
	if b, _ := os.ReadFile(filepath.Join(dstDir, "hello.txt")); string(b) != "from-agent" {
		t.Fatalf("downloaded content=%q", b)
	}

	// mkdir + mv + chmod + append + rm -r + release
	if code, _, errStr := run("", "mkdir", "workspace", "/tmp/a"); code != 0 {
		t.Fatalf("mkdir code=%d err=%s", code, errStr)
	}
	if code, _, errStr := run("", "mv", "workspace", "/repo/hello.txt", "/tmp/a/hello.txt"); code != 0 {
		t.Fatalf("mv code=%d err=%s", code, errStr)
	}
	if code, out, errStr := run("", "--json", "chmod", "workspace", "0755", "/tmp/a/hello.txt"); code != 0 || !strings.Contains(out, `"0755"`) {
		t.Fatalf("chmod code=%d out=%s err=%s", code, out, errStr)
	}
	if code, out, errStr := run("-v2", "--json", "append", "workspace", "/tmp/a/hello.txt", "--expected-offset", "10"); code != 0 || !strings.Contains(out, `"size": 13`) {
		t.Fatalf("append code=%d out=%s err=%s", code, out, errStr)
	}
	// rm non-empty dir without -r returns exit code 5 (conflict)
	if code, _, _ := run("", "rm", "workspace", "/tmp"); code != 5 {
		t.Fatalf("rm non-empty dir exit code=%d want 5", code)
	}
	if code, _, errStr := run("", "rm", "workspace", "/tmp", "-r"); code != 0 {
		t.Fatalf("rm -r code=%d err=%s", code, errStr)
	}
	// missing file returns exit code 4 (404)
	if code, _, _ := run("", "stat", "workspace", "/does-not-exist"); code != 4 {
		t.Fatalf("404 exit code=%d want 4", code)
	}
	// unauthorized returns exit code 3 (401)
	if code, _, _ := run("", "--token", "wrong-tok", "ls", "workspace", "/"); code != 3 {
		t.Fatalf("401 exit code=%d want 3", code)
	}
	// explicit release command
	if code, out, errStr := run("", "--json", "release", "workspace"); code != 0 || !strings.Contains(out, `"released": true`) {
		t.Fatalf("release code=%d out=%s err=%s", code, out, errStr)
	}
}

func TestDataClientTransports(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{v1.LabelAutoFileServer: "true"}}}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "team-a", UID: "u1"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "fileserver-config", Namespace: "fileserver-system"},
		Data: map[string]string{"config.yaml": `
gateway:
  domain: files.example.com
  routingMode: Path
  pathPrefix: /files
fileServer:
  defaultAuthMode: Kubernetes
`},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(ns, pvc, cm).Build()
	restCfg := &rest.Config{Host: "https://k8s.local:6443", BearerToken: "tok"}

	for _, tc := range []struct {
		transport  string
		wantURL    string
		wantHeader string
	}{
		{"gateway", "https://files.example.com/files/team-a/pvc-data", ""},
		{"service", "http://fileserver-router.fileserver-system.svc/files/team-a/pvc-data", ""},
		{"apiserver-proxy", "https://k8s.local:6443/api/v1/namespaces/fileserver-system/services/http:fileserver-router:80/proxy/files/team-a/pvc-data", "X-Fileserver-Authorization"},
	} {
		t.Run(tc.transport, func(t *testing.T) {
			a, _, _ := testCLIApp(cl)
			a.operatorNS = "fileserver-system"
			a.configName = "fileserver-config"
			a.routerService = "fileserver-router"
			a.transport = tc.transport
			a.httpClient = http.DefaultClient
			tgt, err := a.resolve(context.Background(), cl, "team-a", "data")
			if err != nil {
				t.Fatal(err)
			}
			fc, err := a.dataClient(context.Background(), cl, restCfg, tgt)
			if err != nil {
				t.Fatal(err)
			}
			if fc.BaseURL != tc.wantURL || fc.BearerToken != "tok" || fc.AuthHeader != tc.wantHeader {
				t.Fatalf("got url=%q tok=%q hdr=%q want url=%q hdr=%q",
					fc.BaseURL, fc.BearerToken, fc.AuthHeader, tc.wantURL, tc.wantHeader)
			}
		})
	}
}
