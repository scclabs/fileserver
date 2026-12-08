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

var fuzzMethods = []string{"GET", "HEAD", "PUT", "DELETE", "MKCOL", "COPY", "MOVE", "PROPFIND", "PROPPATCH", "LOCK", "UNLOCK", "OPTIONS", "POST"}

func FuzzWebDAVRequest(f *testing.F) {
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
		{3, "/data/sub/link-dir-out", "", true},
		{3, "/data/link-out-abs", "", false},
		{5, "/data/link-out-rel", "/data/x", true},
		{6, "/data/sub", "/data/sub/link-dir-out/y", true},
		{6, "/data/sub/link-dir-out", "/data/z", true},
		{5, "/data/hello.txt", "http://example.com/../outside/secret.txt", false},
		{5, "/data/hello.txt", "/data/%2e%2e/%2e%2e/outside/secret.txt", false},
		{7, "/data/", "", true},
		{0, "/data/?zip", "", true},
		{0, "/?q=secret&json", "", true},
		{9, "/data/sub/link-dir-out/new", "", true},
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
			r.Header.Set("Destination", dst)
		}
		r.Header.Set("Overwrite", "T")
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
