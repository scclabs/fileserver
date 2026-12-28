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
	"bytes"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
)

func FuzzCleanRequestPath(f *testing.F) {
	for _, s := range []string{"/", "", "/a/b/", "/../x", "/a/./../b", "a\\b", "/a\x00b", "//a//b", "/a/..b/", "/.../", "/%2e%2e/"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, p string) {
		clean, _, ok := cleanRequestPath(p)
		if !ok {
			return
		}
		if !strings.HasPrefix(clean, "/") || path.Clean(clean) != clean || len(clean) > maxPathLen {
			t.Fatalf("not clean: %q -> %q", p, clean)
		}
		if strings.ContainsAny(clean, "\x00\\") || strings.Contains(clean, "//") {
			t.Fatalf("bad chars: %q -> %q", p, clean)
		}
		for seg := range strings.SplitSeq(clean, "/") {
			if seg == ".." {
				t.Fatalf("dotdot survived: %q -> %q", p, clean)
			}
		}
		if rel := relPath(clean); strings.HasPrefix(rel, "/") || rel == ".." || strings.HasPrefix(rel, "../") {
			t.Fatalf("relPath escapes: %q", rel)
		}
	})
}

var fuzzMethods = []string{"GET", "HEAD", "PUT", "POST", "PATCH", "DELETE", "OPTIONS"}

func FuzzHTTPRequest(f *testing.F) {
	seeds := []struct {
		m       uint8
		p, dst  string
		symlink bool
	}{
		{0, "/data/hello.txt", "", false},
		{0, "/data/link-out-abs", "", true},
		{0, "/data/link-out-rel", "", true},
		{0, "/data/sub/link-dir-out/secret.txt", "", true},
		{2, "/data/sub/link-dir-out/secret.txt", "", true},
		{5, "/data/sub/link-dir-out?recursive=1", "", true},
		{3, "/data/link-out-rel?op=copy", "/data/x", true},
		{3, "/data/sub?op=move", "/data/sub/link-dir-out/y", true},
		{3, "/data/hello.txt?op=copy", "http://example.com/../outside/secret.txt", false},
		{3, "/data/hello.txt?op=copy", "/data/%2e%2e/%2e%2e/outside/secret.txt", false},
		{0, "/data/?op=stat&checksum=sha256", "", true},
		{0, "/data/?op=archive&archive=tar.gz", "", true},
		{0, "/?q=secret&format=json", "", true},
		{4, "/data/sub/link-dir-out/new?op=append", "", true},
	}
	for _, s := range seeds {
		f.Add(s.m, s.p, s.dst, s.symlink)
	}
	f.Fuzz(func(t *testing.T, m uint8, p, dst string, symlink bool) {
		tr := newTree(t)
		caps := allCaps()
		caps.AllowSymlink = symlink
		h, err := New(Options{
			Mounts: []Mount{{Name: "data", Dir: tr.data}, {Name: "ro", Dir: tr.ro, ReadOnly: true}},
			Caps:   caps,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = h.Close() }()

		method := fuzzMethods[int(m)%len(fuzzMethods)]
		r := httptest.NewRequest("GET", "http://example.com/", strings.NewReader("pwned"))
		r.Method = method
		r.URL.Path, r.URL.RawQuery, _ = strings.Cut(p, "?")
		if dst != "" {
			r.Header.Set("X-Destination", dst)
		}
		r = r.WithContext(WithAccess(r.Context(), AccessReadWrite))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if strings.Contains(w.Body.String(), secret) {
			t.Fatalf("%s %q leaked the secret", method, p)
		}
		if strings.Contains(w.Body.String(), tr.base) {
			t.Fatalf("%s %q leaked the host path", method, p)
		}
		assertOutsideIntact(t, tr)
	})
}

func FuzzExtractArchive(f *testing.F) {
	f.Add(uint8(0), []byte{})
	f.Add(uint8(1), []byte("not-a-gzip"))
	f.Add(uint8(2), []byte("PK\x03\x04corrupt"))
	f.Fuzz(func(t *testing.T, kind uint8, payload []byte) {
		tr := newTree(t)
		h, err := New(Options{
			Mounts:          []Mount{{Name: "data", Dir: tr.data}},
			Caps:            allCaps(),
			MaxExtractFiles: 128,
			MaxExtractBytes: 1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = h.Close() }()

		formats := []string{"tar", "tar.gz", "zip"}
		format := formats[int(kind)%len(formats)]
		r := httptest.NewRequest("POST", "http://example.com/data/?op=extract&archive="+format, bytes.NewReader(payload))
		r = r.WithContext(WithAccess(r.Context(), AccessReadWrite))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if strings.Contains(w.Body.String(), secret) || strings.Contains(w.Body.String(), tr.base) {
			t.Fatalf("extract(%s) leaked secret or host path", format)
		}
		assertOutsideIntact(t, tr)
	})
}
