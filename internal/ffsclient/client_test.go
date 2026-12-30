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

package ffsclient

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scclabs/fileserver/internal/fileserve"
)

func TestClientEndToEnd(t *testing.T) {
	rootDir := t.TempDir()
	h, err := fileserve.New(fileserve.Options{
		Mounts: []fileserve.Mount{{Dir: rootDir}},
		Caps:   fileserve.Capabilities{AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(fileserve.WithAccess(r.Context(), fileserve.AccessReadWrite)))
	}))
	defer srv.Close()

	cl := &Client{BaseURL: srv.URL, HTTPClient: srv.Client()}
	ctx := context.Background()

	// Put + Stat + Cat (tail & offset)
	wr, err := cl.Put(ctx, "/scripts/run.sh", strings.NewReader("#!/bin/sh\necho hello world\n"), PutOptions{Mkdirs: true, Mode: "0755"})
	if err != nil || wr.Mode != "0755" {
		t.Fatalf("Put = %+v, %v", wr, err)
	}
	st, err := cl.Stat(ctx, "/scripts/run.sh", true)
	if err != nil || st.SHA256 != wr.SHA256 || st.FS == nil {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	var tailBuf bytes.Buffer
	if err := cl.Cat(ctx, "/scripts/run.sh", 0, 0, 6, &tailBuf); err != nil || tailBuf.String() != "world\n" {
		t.Fatalf("Cat tail = %q, %v", tailBuf.String(), err)
	}

	// Resumable UploadFile + DownloadFile
	localSrc := filepath.Join(t.TempDir(), "big.bin")
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	if err := os.WriteFile(localSrc, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	wr, err = cl.UploadFile(ctx, "/data/big.bin", localSrc, UploadOptions{
		Mkdirs: true, Checksum: true, Resume: true, ChunkSize: 4096,
	})
	if err != nil || wr.Size != int64(len(payload)) {
		t.Fatalf("UploadFile resumable = %+v, %v", wr, err)
	}
	localDst := filepath.Join(t.TempDir(), "out.bin")
	if err := os.WriteFile(localDst, payload[:4096], 0o644); err != nil {
		t.Fatal(err)
	}
	n, err := cl.DownloadFile(ctx, "/data/big.bin", localDst, true)
	if err != nil || n != int64(len(payload)) {
		t.Fatalf("DownloadFile resume = %d, %v", n, err)
	}
	gotBytes, _ := os.ReadFile(localDst)
	if !bytes.Equal(gotBytes, payload) {
		t.Fatal("downloaded bytes mismatch")
	}

	// UploadDir + List + Search + DownloadDir
	localTree := t.TempDir()
	_ = os.MkdirAll(filepath.Join(localTree, "sub"), 0o755)
	_ = os.WriteFile(filepath.Join(localTree, "a.txt"), []byte("alpha"), 0o644)
	_ = os.WriteFile(filepath.Join(localTree, "sub", "tool.sh"), []byte("#!/bin/sh\n"), 0o755)
	ex, err := cl.UploadDir(ctx, "/repo", localTree, true)
	if err != nil || ex.ExtractedFiles != 2 {
		t.Fatalf("UploadDir = %+v, %v", ex, err)
	}
	lr, err := cl.List(ctx, "/repo", ListOptions{Limit: 10})
	if err != nil || len(lr.Entries) != 2 {
		t.Fatalf("List = %+v, %v", lr, err)
	}
	sr, err := cl.Search(ctx, "/repo", "*.sh", ListOptions{})
	if err != nil || len(sr.Entries) != 1 || sr.Entries[0].Name != "sub/tool.sh" {
		t.Fatalf("Search = %+v, %v", sr, err)
	}
	outTree := t.TempDir()
	cnt, err := cl.DownloadDir(ctx, "/repo", outTree)
	if err != nil || cnt != 2 {
		t.Fatalf("DownloadDir = %d, %v", cnt, err)
	}
	if fi, err := os.Stat(filepath.Join(outTree, "sub", "tool.sh")); err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("downloaded tool.sh mode=%v err=%v", fi, err)
	}

	// Mkdir, Move, Chmod, Append, Delete
	if err := cl.Mkdir(ctx, "/x/y", true); err != nil {
		t.Fatal(err)
	}
	if err := cl.Move(ctx, "/repo/a.txt", "/x/y/a.txt", false, false); err != nil {
		t.Fatal(err)
	}
	if err := cl.Chmod(ctx, "/x/y/a.txt", "0755"); err != nil {
		t.Fatal(err)
	}
	off := int64(5) // "alpha"
	wr, err = cl.Append(ctx, "/x/y/a.txt", strings.NewReader("-beta"), AppendOptions{ExpectedOffset: &off})
	if err != nil || wr.Size != 10 {
		t.Fatalf("Append = %+v, %v", wr, err)
	}
	if err := cl.Delete(ctx, "/x", true); err != nil {
		t.Fatal(err)
	}
}

func TestCrossProcessResumableUpload(t *testing.T) {
	rootDir := t.TempDir()
	h, err := fileserve.New(fileserve.Options{
		Mounts: []fileserve.Mount{{Dir: rootDir}},
		Caps:   fileserve.Capabilities{AllowUpload: true, AllowDelete: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()

	initCount := 0
	partCount := 0
	failOnSecondPart := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("op") {
		case "upload-init":
			initCount++
		case "upload-part":
			partCount++
			if failOnSecondPart && partCount == 2 {
				fileserve.WriteError(w, http.StatusInternalServerError, fileserve.CodeInternalError, "simulated crash")
				return
			}
		}
		h.ServeHTTP(w, r.WithContext(fileserve.WithAccess(r.Context(), fileserve.AccessReadWrite)))
	}))
	defer srv.Close()

	stateDir := t.TempDir()
	localSrc := filepath.Join(t.TempDir(), "model.bin")
	payload := bytes.Repeat([]byte("abcdefgh"), 1024) // 8192 bytes -> 2 chunks of 4096
	if err := os.WriteFile(localSrc, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	// Process 1: chunk 1 succeeds, chunk 2 crashes.
	c1 := &Client{BaseURL: srv.URL, HTTPClient: srv.Client()}
	_, err = c1.UploadFile(context.Background(), "/models/model.bin", localSrc, UploadOptions{
		Mkdirs: true, Checksum: true, Resume: true, ResumeStateDir: stateDir, ChunkSize: 4096,
	})
	if err == nil {
		t.Fatal("expected simulated crash on chunk 2")
	}

	// Process 2 (fresh Client): resumes existing upload-id without re-initializing.
	failOnSecondPart = false
	c2 := &Client{BaseURL: srv.URL, HTTPClient: srv.Client()}
	wr, err := c2.UploadFile(context.Background(), "/models/model.bin", localSrc, UploadOptions{
		Mkdirs: true, Checksum: true, Resume: true, ResumeStateDir: stateDir, ChunkSize: 4096,
	})
	if err != nil || wr.Size != int64(len(payload)) {
		t.Fatalf("resumed upload failed: %+v, %v", wr, err)
	}
	if initCount != 1 {
		t.Fatalf("expected exactly 1 upload-init across processes, got %d", initCount)
	}
	got, _ := os.ReadFile(filepath.Join(rootDir, "models", "model.bin"))
	if !bytes.Equal(got, payload) {
		t.Fatal("resumed file bytes mismatch")
	}
	// State file removed after completion.
	ents, _ := os.ReadDir(stateDir)
	if len(ents) != 0 {
		t.Fatalf("expected resume state cleaned up, found %d files", len(ents))
	}
}

// TestDownloadResumeChecksVersion checks that resuming never mixes two
// versions of a remote file.
func TestDownloadResumeChecksVersion(t *testing.T) {
	cache := t.TempDir()
	t.Setenv("HOME", cache)
	t.Setenv("XDG_CACHE_HOME", cache)
	dir := t.TempDir()
	h, err := fileserve.New(fileserve.Options{Mounts: []fileserve.Mount{{Dir: dir}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()
	var cut bool // drop the connection after 1000 bytes
	var ranges []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ranges = append(ranges, r.Header.Get("Range"))
		if cut {
			w = &cutWriter{ResponseWriter: w, left: 1000}
		}
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cl := &Client{BaseURL: srv.URL, HTTPClient: srv.Client()}
	ctx := context.Background()
	remote, local := filepath.Join(dir, "f"), filepath.Join(t.TempDir(), "f")
	v1, v2 := bytes.Repeat([]byte("1"), 5000), bytes.Repeat([]byte("2"), 5000)
	write := func(b []byte) {
		t.Helper()
		if err := os.WriteFile(remote, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	interrupt := func() {
		t.Helper()
		cut = true
		if n, err := cl.DownloadFile(ctx, "/f", local, false); err == nil || n == 0 || n >= 5000 {
			t.Fatalf("interrupted download = %d, %v", n, err)
		}
		cut, ranges = false, nil
	}
	resume := func(want []byte) {
		t.Helper()
		if n, err := cl.DownloadFile(ctx, "/f", local, true); err != nil || n != int64(len(want)) {
			t.Fatalf("resume = %d, %v", n, err)
		}
		if got, _ := os.ReadFile(local); !bytes.Equal(got, want) {
			t.Fatal("resumed file differs from the remote file")
		}
	}

	write(v1)
	interrupt()
	resume(v1)
	if len(ranges) != 1 || ranges[0] == "" {
		t.Errorf("same version not resumed: ranges = %q", ranges)
	}

	interrupt()
	write(v2)
	resume(v2)

	// Without a recorded partial download the local file is compared, not extended.
	ranges = nil
	resume(v2)
	if len(ranges) != 2 {
		t.Errorf("identical file downloaded again: %d requests", len(ranges))
	}
	write(append(v1, "more"...))
	resume(append(v1, "more"...))
}

type cutWriter struct {
	http.ResponseWriter
	left int
}

func (w *cutWriter) Write(b []byte) (int, error) {
	if len(b) > w.left {
		_, _ = w.ResponseWriter.Write(b[:w.left])
		_ = http.NewResponseController(w.ResponseWriter).Flush()
		panic(http.ErrAbortHandler)
	}
	w.left -= len(b)
	return w.ResponseWriter.Write(b)
}
