//go:build unix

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

package fileserve

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func rw(h http.Handler, method, target string, hdr map[string]string) *httptest.ResponseRecorder {
	return do(h, req{method: method, path: target, access: AccessReadWrite, hdr: hdr})
}

// noTempLeft fails when a hidden staging name survives in dir.
func noTempLeft(t *testing.T, dir string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), tmpPrefix) {
			t.Errorf("staging entry %s left behind", e.Name())
		}
	}
}

func TestOverwriteOntoAncestorKeepsSource(t *testing.T) {
	for _, op := range []string{"move", "copy"} {
		for name, dst := range map[string]string{"lexical": "/data/sub", "symlinked": "/data/alias/sub"} {
			t.Run(op+"/"+name, func(t *testing.T) {
				tr := newTree(t)
				mustSymlink(t, ".", filepath.Join(tr.data, "alias"))
				caps := allCaps()
				caps.AllowSymlink = true
				h := newHandler(t, tr, caps)
				w := rw(h, http.MethodPost, "/data/sub/Deep?op="+op+"&overwrite=1", map[string]string{"X-Destination": dst})
				if w.Code != http.StatusBadRequest {
					t.Errorf("status = %d, want 400: %s", w.Code, w.Body)
				}
				if got := readFile(t, filepath.Join(tr.data, "sub", "Deep", "HelloAgain.md")); got != "again" {
					t.Errorf("source = %q", got)
				}
				if got := readFile(t, filepath.Join(tr.data, "sub", "nested.txt")); got != "nested" {
					t.Errorf("sibling = %q", got)
				}
			})
		}
	}
}

func TestFailedOverwriteKeepsDestination(t *testing.T) {
	tr := newTree(t)
	mustWrite(t, filepath.Join(tr.data, "dst", "keep.txt"), "keep")
	// An unreadable source file makes the copy fail midway.
	mustWrite(t, filepath.Join(tr.data, "src", "a.txt"), "a")
	mustWrite(t, filepath.Join(tr.data, "src", "b.txt"), "b")
	if err := os.Chmod(filepath.Join(tr.data, "src", "b.txt"), 0); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores file permissions")
	}
	h := newHandler(t, tr, allCaps())
	hdr := map[string]string{"X-Destination": "/data/dst"}
	if w := rw(h, http.MethodPost, "/data/src?op=copy&overwrite=1", hdr); w.Code != http.StatusForbidden {
		t.Fatalf("status = %d: %s", w.Code, w.Body)
	}
	if got := readFile(t, filepath.Join(tr.data, "dst", "keep.txt")); got != "keep" {
		t.Fatalf("destination = %q", got)
	}
	noTempLeft(t, tr.data)

	// A successful overwrite replaces the whole directory.
	if err := os.Chmod(filepath.Join(tr.data, "src", "b.txt"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"copy", "move"} {
		if w := rw(h, http.MethodPost, "/data/src?op="+op+"&overwrite=1", hdr); w.Code != http.StatusOK {
			t.Fatalf("%s status = %d: %s", op, w.Code, w.Body)
		}
		if got := readFile(t, filepath.Join(tr.data, "dst", "b.txt")); got != "b" {
			t.Fatalf("%s destination = %q", op, got)
		}
		if _, err := os.Stat(filepath.Join(tr.data, "dst", "keep.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s merged instead of replacing: %v", op, err)
		}
		noTempLeft(t, tr.data)
	}
}

func TestTarCopiesOnlyDeclaredSize(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	p := filepath.Join(tr.data, "sub", "nested.txt")
	f, err := h.byName["data"].root.Open("sub/nested.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, p, "nested and grown")
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := writeTarEntry(tw, f, fi, "nested.txt", make([]byte, 1024)); err != nil {
		t.Fatalf("growing file: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	rd := tar.NewReader(&buf)
	if _, err := rd.Next(); err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rd); err != nil || string(b) != "nested" {
		t.Fatalf("entry = %q, %v", b, err)
	}
	// A file that shrank cannot fill its declared size.
	mustWrite(t, p, "n")
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := writeTarEntry(tar.NewWriter(io.Discard), f, fi, "nested.txt", make([]byte, 1024)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("shrunk file: err = %v", err)
	}
}

func TestFailedArchiveAbortsResponse(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	for _, format := range []string{"zip", "tar.gz"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			g := &abortingWriter{ResponseWriter: w, gone: filepath.Join(tr.data, "vanishing")}
			h.ServeHTTP(g, r)
		}))
		mustWrite(t, filepath.Join(tr.data, "vanishing", "x"), "x")
		resp, err := http.Get(srv.URL + "/data/vanishing/?op=archive&archive=" + format)
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		srv.Close()
		if err == nil {
			t.Errorf("%s: a failed archive ended as a complete 200 response", format)
		}
	}
}

// abortingWriter removes the archived directory once headers are written.
type abortingWriter struct {
	http.ResponseWriter
	gone string
}

func (a *abortingWriter) WriteHeader(code int) {
	a.ResponseWriter.WriteHeader(code)
	_ = os.RemoveAll(a.gone)
}

func TestFIFODoesNotBlock(t *testing.T) {
	tr := newTree(t)
	fifo := filepath.Join(tr.data, "pipe")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	h := newHandler(t, tr, allCaps())
	for name, c := range map[string]struct {
		q    req
		want int
	}{
		"get":     {req{method: http.MethodGet, path: "/data/pipe"}, http.StatusNotFound},
		"archive": {req{method: http.MethodGet, path: "/data/pipe?op=archive&archive=tar.gz"}, http.StatusOK},
		"append":  {req{method: http.MethodPatch, path: "/data/pipe?op=append", body: "x"}, http.StatusConflict},
		"if-match": {req{method: http.MethodPut, path: "/data/pipe", body: "x",
			hdr: map[string]string{"If-Match": `"nope"`}}, http.StatusPreconditionFailed},
	} {
		t.Run(name, func(t *testing.T) {
			c.q.access = AccessReadWrite
			done := make(chan int, 1)
			go func() { done <- do(h, c.q).Code }()
			select {
			case got := <-done:
				if got != c.want {
					t.Errorf("status = %d, want %d", got, c.want)
				}
			case <-time.After(2 * time.Second):
				t.Error("request blocked on a FIFO")
				// Release the blocked open(2) so the test can end.
				if f, err := os.OpenFile(fifo, os.O_RDWR|syscall.O_NONBLOCK, 0); err == nil {
					time.Sleep(50 * time.Millisecond)
					_ = f.Close()
				}
			}
		})
	}
}

func TestExtractCountsDirectoriesAndDepth(t *testing.T) {
	tr := newTree(t)
	h, err := New(Options{Mounts: []Mount{{Name: "data", Dir: tr.data}}, Caps: allCaps(), MaxExtractFiles: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	tgz := func(names ...string) string {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gw)
		for _, n := range names {
			if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: n, Mode: 0o755}); err != nil {
				t.Fatal(err)
			}
		}
		_ = tw.Close()
		_ = gw.Close()
		return buf.String()
	}
	for name, body := range map[string]string{
		"directories": tgz("d1/", "d2/", "d3/", "d4/"),
		"depth":       tgz(strings.Repeat("d/", maxExtractDepth+1)),
	} {
		w := do(h, req{method: http.MethodPost, path: "/data/?op=extract", body: body, access: AccessReadWrite})
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s: status = %d, want 413: %s", name, w.Code, w.Body)
		}
	}
}

func TestSweepKeepsSessionsBeingCreated(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	m := h.byName["data"]
	fresh, stale := strings.Repeat("a", 32), strings.Repeat("b", 32)
	for _, id := range []string{fresh, stale} {
		if err := os.MkdirAll(filepath.Join(tr.data, uploadDirName, id), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	old := now.Add(-2 * defaultUploadTTL)
	if err := os.Chtimes(filepath.Join(tr.data, uploadDirName, stale), old, old); err != nil {
		t.Fatal(err)
	}
	m.sweepExpiredUploads(now, defaultUploadTTL)
	if _, err := os.Stat(filepath.Join(tr.data, uploadDirName, fresh)); err != nil {
		t.Errorf("session without meta.json yet was swept: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tr.data, uploadDirName, stale)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale session survived: %v", err)
	}
}

func TestOverwriteKeepsModeDespiteUmask(t *testing.T) {
	old := syscall.Umask(0o022)
	defer syscall.Umask(old)
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	p := filepath.Join(tr.data, "hello.txt")
	if err := os.Chmod(p, 0o664); err != nil {
		t.Fatal(err)
	}
	mode := func(p string) os.FileMode {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		return fi.Mode().Perm()
	}
	if w := do(h, req{method: http.MethodPut, path: "/data/hello.txt", body: "v2", access: AccessReadWrite}); w.Code != http.StatusOK {
		t.Fatalf("put status = %d", w.Code)
	}
	if got := mode(p); got != 0o664 {
		t.Errorf("mode after PUT = %o, want 664", got)
	}
	_ = os.Chmod(p, 0o664)
	if w := rw(h, http.MethodPost, "/data/hello.txt?op=copy", map[string]string{"X-Destination": "/data/copy.txt"}); w.Code != http.StatusOK {
		t.Fatalf("copy status = %d", w.Code)
	}
	if got := mode(filepath.Join(tr.data, "copy.txt")); got != 0o664 {
		t.Errorf("mode after copy = %o, want 664", got)
	}
}

func TestPathErrorsAreClientErrors(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	long := strings.Repeat("n", 300)
	if w := rw(h, http.MethodPut, "/data/"+long, nil); w.Code != http.StatusBadRequest {
		t.Errorf("long name PUT status = %d, want 400", w.Code)
	}
	if w := rw(h, http.MethodPost, "/data/sub?op=move", map[string]string{"X-Destination": "/data/hello.txt/x"}); w.Code != http.StatusNotFound {
		t.Errorf("move below a file status = %d, want 404", w.Code)
	}
}

func TestConcurrentCreateOnlyHasOneWinner(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	const writers = 16
	for round := range 20 {
		codes := make(chan int, writers)
		target := "/data/once-" + strings.Repeat("x", round+1)
		for range writers {
			go func() {
				codes <- do(h, req{method: http.MethodPut, path: target, body: "x", access: AccessReadWrite,
					hdr: map[string]string{"If-None-Match": "*"}}).Code
			}()
		}
		won := 0
		for range writers {
			if <-codes == http.StatusCreated {
				won++
			}
		}
		if won != 1 {
			t.Fatalf("%d writers created the same file", won)
		}
	}
}
