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
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const secret = "TOPSECRET-must-never-leak"

type tree struct {
	base, outside, data, ro string
}

func mustWrite(t testing.TB, p, s string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func mustSymlink(t testing.TB, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

func newTree(t testing.TB) tree {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tr := tree{
		base:    base,
		outside: filepath.Join(base, "outside"),
		data:    filepath.Join(base, "data"),
		ro:      filepath.Join(base, "ro"),
	}
	mustWrite(t, filepath.Join(tr.outside, "secret.txt"), secret)
	mustWrite(t, filepath.Join(tr.data, "hello.txt"), "hello world")
	mustWrite(t, filepath.Join(tr.data, "sub", "nested.txt"), "nested")
	mustWrite(t, filepath.Join(tr.data, "sub", "Deep", "HelloAgain.md"), "again")
	mustWrite(t, filepath.Join(tr.data, "private.key"), "hidden key")
	mustWrite(t, filepath.Join(tr.data, "name with #?&<b>.txt"), "weird")
	mustSymlink(t, "hello.txt", filepath.Join(tr.data, "link-in"))
	mustSymlink(t, "sub", filepath.Join(tr.data, "link-dir-in"))
	mustSymlink(t, filepath.Join(tr.outside, "secret.txt"), filepath.Join(tr.data, "link-out-abs"))
	mustSymlink(t, "../outside/secret.txt", filepath.Join(tr.data, "link-out-rel"))
	mustSymlink(t, "../../outside", filepath.Join(tr.data, "sub", "link-dir-out"))
	mustWrite(t, filepath.Join(tr.ro, "a.txt"), "read only")
	return tr
}

func allCaps() Capabilities {
	return Capabilities{
		AllowUpload: true, AllowDelete: true, AllowSearch: true, AllowArchive: true,
		EnableCORS: true, Hidden: []string{"*.key"},
	}
}

func newHandler(t testing.TB, tr tree, caps Capabilities) *Handler {
	t.Helper()
	h, err := New(Options{
		Mounts: []Mount{{Name: "data", Dir: tr.data}, {Name: "ro", Dir: tr.ro, ReadOnly: true}},
		Caps:   caps,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

type req struct {
	method, path, body string
	bodyReader         io.Reader
	access             Access
	base               string
	hdr                map[string]string
}

func do(h http.Handler, q req) *httptest.ResponseRecorder {
	var body io.Reader = strings.NewReader(q.body)
	if q.bodyReader != nil {
		body = q.bodyReader
	}
	r := httptest.NewRequest(q.method, "http://example.com/", body)
	r.URL.Path = q.path
	r.URL.RawQuery = ""
	if i := strings.IndexByte(q.path, '?'); i >= 0 {
		r.URL.Path, r.URL.RawQuery = q.path[:i], q.path[i+1:]
	}
	for k, v := range q.hdr {
		r.Header.Set(k, v)
	}
	ctx := WithAccess(r.Context(), q.access)
	if q.base != "" {
		ctx = WithBasePath(ctx, q.base)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r.WithContext(ctx))
	return w
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func assertOutsideIntact(t testing.TB, tr tree) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(tr.outside, "secret.txt"))
	if err != nil || string(b) != secret {
		t.Fatalf("secret modified: %q %v", b, err)
	}
	ents, err := os.ReadDir(tr.outside)
	if err != nil || len(ents) != 1 {
		t.Fatalf("outside dir modified: %v", ents)
	}
	if _, err := os.Stat(filepath.Join(tr.base, "pwn")); err == nil {
		t.Fatal("file created outside mount")
	}
}

func listJSON(t *testing.T, w *httptest.ResponseRecorder) []string {
	t.Helper()
	if w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var l ListingResponse
	if err := json.Unmarshal(w.Body.Bytes(), &l); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(l.Entries))
	for _, e := range l.Entries {
		n := e.Name
		if e.IsDir {
			n += "/"
		}
		names = append(names, n)
	}
	return names
}

func TestNewValidation(t *testing.T) {
	tr := newTree(t)
	cases := []struct {
		name   string
		mounts []Mount
		hidden []string
		ok     bool
	}{
		{"ok", []Mount{{Name: "a", Dir: tr.data}, {Name: "b.c-d", Dir: tr.ro}}, nil, true},
		{"root single", []Mount{{Dir: tr.data}}, nil, true},
		{"none", nil, nil, false},
		{"root multi", []Mount{{Dir: tr.data}, {Name: "b", Dir: tr.ro}}, nil, false},
		{"dup", []Mount{{Name: "a", Dir: tr.data}, {Name: "a", Dir: tr.ro}}, nil, false},
		{"upper", []Mount{{Name: "A", Dir: tr.data}}, nil, false},
		{"dotdot", []Mount{{Name: "a..b", Dir: tr.data}}, nil, false},
		{"slash", []Mount{{Name: "a/b", Dir: tr.data}}, nil, false},
		{"trailing dash", []Mount{{Name: "a-", Dir: tr.data}}, nil, false},
		{"relative dir", []Mount{{Name: "a", Dir: "data"}}, nil, false},
		{"missing dir", []Mount{{Name: "a", Dir: filepath.Join(tr.base, "nope")}}, nil, false},
		{"file dir", []Mount{{Name: "a", Dir: filepath.Join(tr.data, "hello.txt")}}, nil, false},
		{"bad pattern", []Mount{{Name: "a", Dir: tr.data}}, []string{"["}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, err := New(Options{Mounts: c.mounts, Caps: Capabilities{Hidden: c.hidden}})
			if (err == nil) != c.ok {
				t.Fatalf("err=%v want ok=%v", err, c.ok)
			}
			if h != nil {
				_ = h.Close()
			}
		})
	}
}

func TestCleanRequestPath(t *testing.T) {
	cases := []struct {
		in, out string
		slash   bool
		ok      bool
	}{
		{"/", "/", true, true},
		{"", "/", false, true},
		{"/a/b/", "/a/b", true, true},
		{"/a//b/./c", "/a/b/c", false, true},
		{"a", "/a", false, true},
		{"/a/../b", "", false, false},
		{"/..", "", false, false},
		{"/a\\b", "", false, false},
		{"/a\x00", "", false, false},
		{"/" + strings.Repeat("a", 5000), "", false, false},
		{"/a/..b", "/a/..b", false, true},
	}
	for _, c := range cases {
		out, slash, ok := cleanRequestPath(c.in)
		if ok != c.ok || (ok && (out != c.out || slash != c.slash)) {
			t.Errorf("cleanRequestPath(%q) = %q,%v,%v want %q,%v,%v", c.in, out, slash, ok, c.out, c.slash, c.ok)
		}
	}
}

func TestReadMethods(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	cases := []struct {
		name   string
		q      req
		status int
		body   string
		hdr    map[string]string
	}{
		{"file", req{method: "GET", path: "/data/hello.txt"}, 200, "hello world", nil},
		{"file download", req{method: "GET", path: "/data/hello.txt?download=1"}, 200, "hello world", map[string]string{"Content-Disposition": `attachment; filename=hello.txt`}},
		{"head", req{method: "HEAD", path: "/data/hello.txt"}, 200, "", map[string]string{"Content-Length": "11"}},
		{"nested", req{method: "GET", path: "/data/sub/nested.txt"}, 200, "nested", nil},
		{"ro mount", req{method: "GET", path: "/ro/a.txt"}, 200, "read only", nil},
		{"missing", req{method: "GET", path: "/data/nope"}, 404, CodeNotFound, nil},
		{"unknown mount", req{method: "GET", path: "/nope/x"}, 404, CodeNotFound, nil},
		{"hidden", req{method: "GET", path: "/data/private.key"}, 404, CodeNotFound, nil},
		{"temp name", req{method: "GET", path: "/data/" + tmpPrefix + "x"}, 404, CodeNotFound, nil},
		{"upload dir hidden", req{method: "GET", path: "/data/" + uploadDirName + "/x"}, 404, CodeNotFound, nil},
		{"file as dir", req{method: "GET", path: "/data/hello.txt/x"}, 404, CodeNotFound, nil},
		{"dotdot", req{method: "GET", path: "/data/../outside/secret.txt"}, 400, CodeInvalidArgument, nil},
		{"backslash", req{method: "GET", path: "/data/a\\b"}, 400, CodeInvalidArgument, nil},
		{"redirect", req{method: "GET", path: "/data/sub"}, 301, "", map[string]string{"Location": "/data/sub/"}},
		{"redirect base json", req{method: "GET", path: "/data/sub?json", base: "/files/ns/x/"}, 200, `"nested.txt"`, nil},
		{"redirect base html", req{method: "GET", path: "/data", base: "/files/ns/x"}, 301, "", map[string]string{"Location": "/files/ns/x/data/"}},
		{"listing", req{method: "GET", path: "/data/"}, 200, "hello.txt", nil},
		{"accept json", req{method: "GET", path: "/data/", hdr: map[string]string{"Accept": "application/json"}}, 200, `"entries"`, nil},
		{"post without op", req{method: "POST", path: "/data/hello.txt", access: AccessReadWrite}, 400, CodeInvalidArgument, nil},
		{"weird method", req{method: "PROPFIND", path: "/data/hello.txt", access: AccessReadWrite}, 405, CodeMethodNotAllowed, nil},
		{"options", req{method: "OPTIONS", path: "/data/hello.txt"}, 204, "", map[string]string{"Allow": corsMethods}},
		{"virtual options", req{method: "OPTIONS", path: "/"}, 204, "", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := do(h, c.q)
			if w.Code != c.status {
				t.Fatalf("status %d want %d body=%q", w.Code, c.status, w.Body.String())
			}
			if c.body != "" && !strings.Contains(w.Body.String(), c.body) {
				t.Fatalf("body %q missing %q", w.Body.String(), c.body)
			}
			for k, v := range c.hdr {
				if got := w.Header().Get(k); got != v {
					t.Fatalf("header %s=%q want %q", k, got, v)
				}
			}
			if strings.Contains(w.Body.String(), secret) || strings.Contains(w.Body.String(), tr.base) {
				t.Fatal("response leaks secret or host path")
			}
		})
	}
}

func TestHTMLListingEscapes(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	w := do(h, req{method: "GET", path: "/data/", base: "/files/ns/x"})
	body := w.Body.String()
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	if strings.Contains(body, "<b>") {
		t.Fatal("unescaped file name in HTML")
	}
	for _, want := range []string{`href="/files/ns/x/data/sub/"`, `href="/files/ns/x/data/name%20with%20%23%3F&amp;%3Cb%3E.txt"`, `href="/files/ns/x/"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s in\n%s", want, body)
		}
	}
	if strings.Contains(body, "private.key") || strings.Contains(body, "link-") {
		t.Fatal("hidden or symlink entry listed")
	}
}

func TestJSONListingAndPagination(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	got := listJSON(t, do(h, req{method: "GET", path: "/data/?format=json"}))
	if want := []string{"sub/", "hello.txt", "name with #?&<b>.txt"}; !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}

	// Paginate limit=1 with cursor.
	var collected []string
	cursor := ""
	for range 10 {
		p := "/data/?format=json&limit=1"
		if cursor != "" {
			p += "&cursor=" + cursor
		}
		w := do(h, req{method: "GET", path: p})
		if w.Code != 200 {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
		var resp ListingResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		for _, e := range resp.Entries {
			n := e.Name
			if e.IsDir {
				n += "/"
			}
			collected = append(collected, n)
		}
		if !resp.Truncated {
			break
		}
		cursor = resp.NextCursor
	}
	if want := []string{"sub/", "hello.txt", "name with #?&<b>.txt"}; !slices.Equal(collected, want) {
		t.Fatalf("paginated got %v want %v", collected, want)
	}

	// Invalid limit and cursor return 400.
	if w := do(h, req{method: "GET", path: "/data/?format=json&limit=0"}); w.Code != 400 {
		t.Fatalf("limit=0 status=%d", w.Code)
	}
	if w := do(h, req{method: "GET", path: "/data/?format=json&cursor=!!!"}); w.Code != 400 {
		t.Fatalf("bad cursor status=%d", w.Code)
	}
}

func TestStatAndChecksum(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())

	w := do(h, req{method: "GET", path: "/data/hello.txt?op=stat&checksum=sha256"})
	if w.Code != 200 {
		t.Fatalf("stat status=%d body=%s", w.Code, w.Body.String())
	}
	var st StatResponse
	if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st.Name != "hello.txt" || st.Path != "/data/hello.txt" || st.IsDir || st.Size != 11 || st.ETag == "" {
		t.Fatalf("unexpected stat: %+v", st)
	}
	if st.SHA256 != sha256Hex("hello world") {
		t.Fatalf("sha256=%q want %q", st.SHA256, sha256Hex("hello world"))
	}
	if st.FS == nil || st.FS.TotalBytes == 0 {
		t.Fatalf("expected FS stats, got %+v", st.FS)
	}

	// Stat on directory.
	w = do(h, req{method: "GET", path: "/data/?op=stat"})
	if w.Code != 200 {
		t.Fatalf("dir stat=%d", w.Code)
	}
	// Checksum on directory rejected.
	if w := do(h, req{method: "GET", path: "/data/?op=stat&checksum=sha256"}); w.Code != 400 {
		t.Fatalf("dir checksum status=%d", w.Code)
	}
	// Virtual root stat.
	if w := do(h, req{method: "GET", path: "/?op=stat"}); w.Code != 200 {
		t.Fatalf("virtual stat=%d", w.Code)
	}
	// Checksum size cap.
	hSmall, err := New(Options{Mounts: []Mount{{Dir: tr.data}}, Caps: allCaps(), MaxChecksumBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hSmall.Close() }()
	if w := do(hSmall, req{method: "GET", path: "/hello.txt?op=stat&checksum=sha256"}); w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize checksum status=%d", w.Code)
	}
}

func TestCORSAllowlistAndCredentials(t *testing.T) {
	tr := newTree(t)
	h, err := New(Options{
		Mounts: []Mount{{Name: "data", Dir: tr.data}},
		Caps:   allCaps(),
		CORS: CORSConfig{
			AllowedOrigins:   []string{"https://console.example.com", "https://*.preview.example.com"},
			AllowCredentials: true,
			MaxAge:           3600,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()

	// Allowed exact origin.
	pre := req{method: "OPTIONS", path: "/data/", hdr: map[string]string{
		"Origin": "https://console.example.com", "Access-Control-Request-Method": "PUT",
	}}
	w := do(h, pre)
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Origin") != "https://console.example.com" ||
		w.Header().Get("Access-Control-Allow-Credentials") != "true" ||
		!strings.Contains(w.Header().Get("Access-Control-Allow-Headers"), "X-Api-Key") ||
		w.Header().Get("Access-Control-Max-Age") != "3600" {
		t.Fatalf("exact origin preflight failed: %d %v", w.Code, w.Header())
	}
	// Wildcard subdomain allowed (single label only).
	pre.hdr["Origin"] = "https://pr-42.preview.example.com"
	if w := do(h, pre); w.Code != 204 || w.Header().Get("Access-Control-Allow-Origin") != "https://pr-42.preview.example.com" {
		t.Fatalf("subdomain preflight failed: %d %v", w.Code, w.Header())
	}
	// Multi-level subdomain rejected.
	pre.hdr["Origin"] = "https://a.b.preview.example.com"
	if w := do(h, pre); w.Code != 403 {
		t.Fatalf("multi-level origin should be 403, got %d", w.Code)
	}
	// Unknown origin rejected.
	pre.hdr["Origin"] = "https://evil.example"
	if w := do(h, pre); w.Code != 403 {
		t.Fatalf("evil origin should be 403, got %d", w.Code)
	}
}

func TestPutMkdirsModeChecksumAndPreconditions(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	rw := AccessReadWrite

	// PUT without mkdirs fails 404 when parent missing.
	if w := do(h, req{method: "PUT", path: "/data/deep/dir/script.sh", body: "#!/bin/sh\n", access: rw}); w.Code != 404 {
		t.Fatalf("missing parent status=%d", w.Code)
	}
	// PUT with mkdirs=1, X-File-Mode=0755, X-Checksum-SHA256, If-None-Match=*.
	body := "#!/bin/sh\necho hi\n"
	w := do(h, req{
		method: "PUT", path: "/data/deep/dir/script.sh?mkdirs=1", body: body, access: rw,
		hdr: map[string]string{
			"X-File-Mode":       "0755",
			"X-Checksum-SHA256": sha256Hex(body),
			"If-None-Match":     "*",
		},
	})
	if w.Code != 201 {
		t.Fatalf("put status=%d body=%s", w.Code, w.Body.String())
	}
	var wr WriteResponse
	if err := json.Unmarshal(w.Body.Bytes(), &wr); err != nil {
		t.Fatal(err)
	}
	if wr.Mode != "0755" || wr.SHA256 != sha256Hex(body) || wr.ETag == "" {
		t.Fatalf("unexpected write response: %+v", wr)
	}
	fi, err := os.Stat(filepath.Join(tr.data, "deep", "dir", "script.sh"))
	if err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("mode=%v err=%v", fi, err)
	}

	// If-None-Match: * now fails 412.
	if w := do(h, req{method: "PUT", path: "/data/deep/dir/script.sh", body: "x", access: rw, hdr: map[string]string{"If-None-Match": "*"}}); w.Code != 412 {
		t.Fatalf("If-None-Match=* on existing status=%d", w.Code)
	}
	// Wrong If-Match fails 412.
	if w := do(h, req{method: "PUT", path: "/data/deep/dir/script.sh", body: "x", access: rw, hdr: map[string]string{"If-Match": `"wrong"`}}); w.Code != 412 {
		t.Fatalf("wrong If-Match status=%d", w.Code)
	}
	// Matching If-Match succeeds 200.
	if w := do(h, req{method: "PUT", path: "/data/deep/dir/script.sh", body: "updated", access: rw, hdr: map[string]string{"If-Match": wr.ETag}}); w.Code != 200 {
		t.Fatalf("matching If-Match status=%d body=%s", w.Code, w.Body.String())
	}
	// Wrong checksum fails 422 without clobbering file.
	if w := do(h, req{method: "PUT", path: "/data/deep/dir/script.sh", body: "corrupt", access: rw, hdr: map[string]string{"X-Checksum-SHA256": sha256Hex("other")}}); w.Code != 422 {
		t.Fatalf("bad checksum status=%d", w.Code)
	}
	if got, _ := os.ReadFile(filepath.Join(tr.data, "deep", "dir", "script.sh")); string(got) != "updated" {
		t.Fatalf("file clobbered on bad checksum: %q", got)
	}
	// Unsafe setuid mode rejected.
	if w := do(h, req{method: "PUT", path: "/data/badmode", body: "x", access: rw, hdr: map[string]string{"X-File-Mode": "4755"}}); w.Code != 400 {
		t.Fatalf("setuid mode status=%d", w.Code)
	}
}

func TestMkdirMoveCopyChmodAppendDelete(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	rw := AccessReadWrite

	// mkdir -p
	if w := do(h, req{method: "POST", path: "/data/a/b/c?op=mkdir", access: rw}); w.Code != 201 {
		t.Fatalf("mkdir -p status=%d body=%s", w.Code, w.Body.String())
	}
	// idempotent mkdir -p
	if w := do(h, req{method: "POST", path: "/data/a/b/c?op=mkdir", access: rw}); w.Code != 200 {
		t.Fatalf("mkdir idempotent status=%d", w.Code)
	}
	// parents=0 conflict when exists
	if w := do(h, req{method: "POST", path: "/data/a/b/c?op=mkdir&parents=0", access: rw}); w.Code != 409 {
		t.Fatalf("mkdir parents=0 exists status=%d", w.Code)
	}

	// chmod
	if w := do(h, req{method: "PATCH", path: "/data/hello.txt?op=chmod", body: `{"mode":"0755"}`, access: rw}); w.Code != 200 {
		t.Fatalf("chmod status=%d body=%s", w.Code, w.Body.String())
	}
	if fi, err := os.Stat(filepath.Join(tr.data, "hello.txt")); err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("chmod did not apply: %v %v", fi, err)
	}

	// append with X-Expected-Offset
	if w := do(h, req{method: "PATCH", path: "/data/log.txt?op=append", body: "line1\n", access: rw, hdr: map[string]string{"X-Expected-Offset": "0"}}); w.Code != 200 {
		t.Fatalf("append 1 status=%d body=%s", w.Code, w.Body.String())
	}
	if w := do(h, req{method: "PATCH", path: "/data/log.txt?op=append", body: "line2\n", access: rw, hdr: map[string]string{"X-Expected-Offset": "999"}}); w.Code != 409 {
		t.Fatalf("append bad offset status=%d", w.Code)
	}
	if w := do(h, req{method: "PATCH", path: "/data/log.txt?op=append", body: "line2\n", access: rw, hdr: map[string]string{"X-Expected-Offset": "6"}}); w.Code != 200 {
		t.Fatalf("append 2 status=%d", w.Code)
	}
	if got, _ := os.ReadFile(filepath.Join(tr.data, "log.txt")); string(got) != "line1\nline2\n" {
		t.Fatalf("log=%q", got)
	}

	// copy dir + move + delete guard
	if w := do(h, req{method: "POST", path: "/data/sub?op=copy", access: rw, hdr: map[string]string{"X-Destination": "/data/sub-copy"}}); w.Code != 200 {
		t.Fatalf("copy dir status=%d body=%s", w.Code, w.Body.String())
	}
	if _, err := os.Stat(filepath.Join(tr.data, "sub-copy", "Deep", "HelloAgain.md")); err != nil {
		t.Fatalf("copied file missing: %v", err)
	}
	// cross-mount copy rejected
	if w := do(h, req{method: "POST", path: "/data/hello.txt?op=copy", access: rw, hdr: map[string]string{"X-Destination": "/ro/hello.txt"}}); w.Code != 400 {
		t.Fatalf("cross mount status=%d", w.Code)
	}
	// move
	if w := do(h, req{method: "POST", path: "/data/sub-copy?op=move", access: rw, hdr: map[string]string{"X-Destination": "/data/sub-moved"}}); w.Code != 200 {
		t.Fatalf("move status=%d body=%s", w.Code, w.Body.String())
	}
	// delete non-empty dir without recursive=1 fails 409
	if w := do(h, req{method: "DELETE", path: "/data/sub-moved", access: rw}); w.Code != 409 {
		t.Fatalf("delete non-empty dir status=%d", w.Code)
	}
	// delete with recursive=1 succeeds
	if w := do(h, req{method: "DELETE", path: "/data/sub-moved?recursive=1", access: rw}); w.Code != 200 {
		t.Fatalf("delete recursive status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestCopyOverwriteRequiresAllowDelete(t *testing.T) {
	tr := newTree(t)
	caps := allCaps()
	caps.AllowDelete = false
	h := newHandler(t, tr, caps)

	if w := do(h, req{
		method: "POST", path: "/data/hello.txt?op=copy", access: AccessReadWrite,
		hdr: map[string]string{"X-Destination": "/data/brand-new.txt"},
	}); w.Code != 200 {
		t.Fatalf("copy new status=%d body=%s", w.Code, w.Body.String())
	}
	if w := do(h, req{
		method: "POST", path: "/data/hello.txt?op=copy&overwrite=1", access: AccessReadWrite,
		hdr: map[string]string{"X-Destination": "/data/sub"},
	}); w.Code != 403 {
		t.Fatalf("copy overwrite without AllowDelete status=%d want 403", w.Code)
	}
	if _, err := os.Stat(filepath.Join(tr.data, "sub", "nested.txt")); err != nil {
		t.Fatal("existing dir deleted despite AllowDelete=false")
	}
}

func buildTarGz(t *testing.T, entries []struct {
	name string
	body string
	mode int64
	typ  byte
	link string
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, e := range entries {
		typ := e.typ
		if typ == 0 {
			typ = tar.TypeReg
		}
		mode := e.mode
		if mode == 0 {
			mode = 0o644
		}
		hdr := &tar.Header{
			Name:     e.name,
			Mode:     mode,
			Typeflag: typ,
			Size:     int64(len(e.body)),
			Linkname: e.link,
		}
		if typ != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if typ == tar.TypeReg {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func buildZip(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		zf, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := zf.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestArchiveDownloadAndExtract(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	rw := AccessReadWrite

	// Multi-select POST ?op=archive works even with AccessReadOnly!
	w := do(h, req{
		method: "POST", path: "/data/?op=archive&archive=tar.gz",
		body:   `{"paths":["hello.txt","sub/nested.txt"]}`,
		access: AccessReadOnly,
	})
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/gzip" {
		t.Fatalf("post archive status=%d ct=%s body=%s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
	gz, err := gzip.NewReader(bytes.NewReader(w.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	trdr := tar.NewReader(gz)
	gotFiles := map[string]string{}
	for {
		hdr, err := trdr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(trdr)
		gotFiles[hdr.Name] = string(b)
	}
	_ = gz.Close()
	if gotFiles["hello.txt"] != "hello world" || gotFiles["sub/nested.txt"] != "nested" || len(gotFiles) != 2 {
		t.Fatalf("unexpected tar contents: %v", gotFiles)
	}

	// Stream extract tar.gz with executable bit and strip=1.
	tgz := buildTarGz(t, []struct {
		name string
		body string
		mode int64
		typ  byte
		link string
	}{
		{name: "pkg/bin/run.sh", body: "#!/bin/sh\necho ok\n", mode: 0o755},
		{name: "pkg/README.md", body: "hello", mode: 0o644},
	})
	w = do(h, req{
		method: "POST", path: "/data/imported/?op=extract&archive=tar.gz&strip=1",
		bodyReader: bytes.NewReader(tgz), access: rw,
	})
	if w.Code != 200 {
		t.Fatalf("extract tar.gz status=%d body=%s", w.Code, w.Body.String())
	}
	var er ExtractResponse
	if err := json.Unmarshal(w.Body.Bytes(), &er); err != nil {
		t.Fatal(err)
	}
	if er.ExtractedFiles != 2 {
		t.Fatalf("extract response: %+v", er)
	}
	fi, err := os.Stat(filepath.Join(tr.data, "imported", "bin", "run.sh"))
	if err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("extracted mode=%v err=%v", fi, err)
	}

	// Zip extract.
	zb := buildZip(t, map[string]string{"z/a.txt": "zip-a"})
	w = do(h, req{
		method: "POST", path: "/data/zout/?op=extract&archive=zip",
		bodyReader: bytes.NewReader(zb), access: rw,
	})
	if w.Code != 200 {
		t.Fatalf("extract zip status=%d body=%s", w.Code, w.Body.String())
	}
	if b, _ := os.ReadFile(filepath.Join(tr.data, "zout", "z", "a.txt")); string(b) != "zip-a" {
		t.Fatalf("zip extract content=%q", b)
	}

	// Malicious tar entries rejected.
	for _, tc := range []struct {
		name  string
		entry struct {
			name string
			body string
			mode int64
			typ  byte
			link string
		}
	}{
		{"traversal", struct {
			name, body string
			mode       int64
			typ        byte
			link       string
		}{name: "../outside/evil.txt", body: "x"}},
		{"absolute", struct {
			name, body string
			mode       int64
			typ        byte
			link       string
		}{name: "/etc/passwd", body: "x"}},
		{"hidden", struct {
			name, body string
			mode       int64
			typ        byte
			link       string
		}{name: "leak.key", body: "x"}},
		{"symlink disabled", struct {
			name, body string
			mode       int64
			typ        byte
			link       string
		}{name: "sym", typ: tar.TypeSymlink, link: "hello.txt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := buildTarGz(t, []struct {
				name string
				body string
				mode int64
				typ  byte
				link string
			}{tc.entry})
			w := do(h, req{
				method: "POST", path: "/data/?op=extract&archive=tar.gz",
				bodyReader: bytes.NewReader(bad), access: rw,
			})
			if w.Code != 400 {
				t.Fatalf("%s: status=%d want 400 body=%s", tc.name, w.Code, w.Body.String())
			}
			assertOutsideIntact(t, tr)
		})
	}
}

func TestResumableUploadAcrossReplicas(t *testing.T) {
	tr := newTree(t)
	// Two separate Handler instances over the same directory simulate two router replicas.
	h1 := newHandler(t, tr, allCaps())
	h2 := newHandler(t, tr, allCaps())
	rw := AccessReadWrite

	full := strings.Repeat("chunk-data-0123456789-", 500)
	part1, part2 := full[:4000], full[4000:]
	sz := int64(len(full))

	// 1. Init on replica 1.
	initBody, _ := json.Marshal(UploadInitRequest{
		Size:   &sz,
		SHA256: sha256Hex(full),
		Mode:   "0755",
		Mkdirs: true,
	})
	w := do(h1, req{method: "POST", path: "/data/models/weights.bin?op=upload-init", body: string(initBody), access: rw})
	if w.Code != 201 {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var sess UploadSessionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}

	// 2. Part 1 on replica 1.
	w = do(h1, req{
		method: "PUT", path: "/data/models/weights.bin?op=upload-part&id=" + sess.ID + "&offset=0",
		body: part1, access: rw, hdr: map[string]string{"X-Checksum-SHA256": sha256Hex(part1)},
	})
	if w.Code != 200 {
		t.Fatalf("part1 status=%d body=%s", w.Code, w.Body.String())
	}

	// 3. Status query on replica 2 (read-only caller must be denied!).
	if w := do(h2, req{method: "GET", path: "/data/models/weights.bin?op=upload-status&id=" + sess.ID, access: AccessReadOnly}); w.Code != 403 {
		t.Fatalf("ro upload-status=%d want 403", w.Code)
	}
	w = do(h2, req{method: "GET", path: "/data/models/weights.bin?op=upload-status&id=" + sess.ID, access: rw})
	if w.Code != 200 {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &sess); err != nil || sess.Offset != int64(len(part1)) {
		t.Fatalf("offset=%d want %d", sess.Offset, len(part1))
	}

	// 4. Bad chunk checksum rolls back cleanly so retry at same offset works!
	w = do(h2, req{
		method: "PUT", path: "/data/models/weights.bin?op=upload-part&id=" + sess.ID + "&offset=" + strconv.Itoa(len(part1)),
		body: part2, access: rw, hdr: map[string]string{"X-Checksum-SHA256": sha256Hex("wrong")},
	})
	if w.Code != 422 {
		t.Fatalf("bad part checksum status=%d", w.Code)
	}

	// 5. Retry Part 2 on replica 2.
	w = do(h2, req{
		method: "PUT", path: "/data/models/weights.bin?op=upload-part&id=" + sess.ID + "&offset=" + strconv.Itoa(len(part1)),
		body: part2, access: rw,
	})
	if w.Code != 200 {
		t.Fatalf("part2 retry status=%d body=%s", w.Code, w.Body.String())
	}

	// 6. Complete on replica 1.
	w = do(h1, req{method: "POST", path: "/data/models/weights.bin?op=upload-complete&id=" + sess.ID, access: rw})
	if w.Code != 200 {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	got, err := os.ReadFile(filepath.Join(tr.data, "models", "weights.bin"))
	if err != nil || string(got) != full {
		t.Fatalf("final file mismatch err=%v len=%d", err, len(got))
	}
	fi, _ := os.Stat(filepath.Join(tr.data, "models", "weights.bin"))
	if fi.Mode().Perm() != 0o755 {
		t.Fatalf("mode=%v want 0755", fi.Mode().Perm())
	}
	// Hidden upload dir must never appear in listing.
	listed := strings.Join(listJSON(t, do(h1, req{method: "GET", path: "/data/?format=json"})), ",")
	if strings.Contains(listed, uploadDirName) {
		t.Fatalf("listing exposed %s: %s", uploadDirName, listed)
	}
}

func TestSymlinksAndDotDotHiddenBlocked(t *testing.T) {
	tr := newTree(t)
	mustWrite(t, filepath.Join(tr.data, "secret.key", "sub", "dummy.txt"), "x")
	mustWrite(t, filepath.Join(tr.data, "secret.key", "leak.txt"), secret)
	mustSymlink(t, "secret.key/sub", filepath.Join(tr.data, "a"))
	mustSymlink(t, "a/../leak.txt", filepath.Join(tr.data, "b"))

	for _, allow := range []bool{false, true} {
		caps := allCaps()
		caps.AllowSymlink = allow
		h := newHandler(t, tr, caps)
		inStatus := 404
		if allow {
			inStatus = 200
		}
		for _, c := range []struct {
			q      req
			status int
		}{
			{req{method: "GET", path: "/data/link-out-abs"}, 404},
			{req{method: "GET", path: "/data/link-out-rel"}, 404},
			{req{method: "GET", path: "/data/sub/link-dir-out/secret.txt"}, 404},
			{req{method: "GET", path: "/data/b"}, 404},
			{req{method: "GET", path: "/data/link-in"}, inStatus},
			{req{method: "GET", path: "/data/link-dir-in/nested.txt"}, inStatus},
		} {
			w := do(h, c.q)
			if w.Code != c.status {
				t.Errorf("allow=%v %s %s: status=%d want %d", allow, c.q.method, c.q.path, w.Code, c.status)
			}
			if strings.Contains(w.Body.String(), secret) {
				t.Fatalf("leaked secret")
			}
		}
		assertOutsideIntact(t, tr)
	}
}

func TestHierarchicalPoolRootBlocksSubPathEscape(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pool := filepath.Join(base, "pool")
	pvA := filepath.Join(pool, "pv-a")
	pvB := filepath.Join(pool, "pv-b")
	outside := filepath.Join(base, "outside")
	mustWrite(t, filepath.Join(pvA, "sub", "ok.txt"), "tenant-a")
	mustWrite(t, filepath.Join(pvB, "secret.txt"), secret)
	mustWrite(t, filepath.Join(outside, "host.txt"), secret)
	mustSymlink(t, "../pv-b", filepath.Join(pvA, "escape-pv"))
	mustSymlink(t, outside, filepath.Join(pvA, "escape-abs"))
	mustSymlink(t, "../outside", filepath.Join(pool, "escape-pool"))

	h, err := New(Options{
		Mounts: []Mount{{Name: "data", PoolRoot: pool, PVRel: "pv-a", SubPath: "sub"}},
		Caps:   allCaps(),
	})
	if err != nil {
		t.Fatalf("valid hierarchical mount failed: %v", err)
	}
	defer func() { _ = h.Close() }()
	if w := do(h, req{method: "GET", path: "/data/ok.txt"}); w.Code != 200 || w.Body.String() != "tenant-a" {
		t.Fatalf("GET ok.txt: %d %q", w.Code, w.Body.String())
	}

	for _, tc := range []struct {
		name, pvRel, subPath string
	}{
		{"subpath symlink to sibling pv", "pv-a", "escape-pv"},
		{"subpath absolute symlink", "pv-a", "escape-abs"},
		{"pvRel symlink outside pool", "escape-pool", ""},
		{"pvRel traversal", "../outside", ""},
		{"subpath traversal", "pv-a", "../pv-b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := New(Options{Mounts: []Mount{{Name: "data", PoolRoot: pool, PVRel: tc.pvRel, SubPath: tc.subPath}}})
			if err == nil {
				_ = h.Close()
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestSearchGlobAndCancel(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	got := listJSON(t, do(h, req{method: "GET", path: "/data/?q=*.md&format=json"}))
	if !slices.Equal(got, []string{"sub/Deep/HelloAgain.md"}) {
		t.Fatalf("glob search got %v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("GET", "http://example.com/data/?q=hello&json", nil).WithContext(ctx)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if got := listJSON(t, w); len(got) != 0 {
		t.Errorf("canceled search returned %v", got)
	}
}

func TestIsReadRequest(t *testing.T) {
	cases := []struct {
		method, url string
		want        bool
	}{
		{"GET", "/data/", true},
		{"HEAD", "/data/a.txt", true},
		{"OPTIONS", "/data/", true},
		{"POST", "/data/?op=archive", true},
		{"GET", "/data/a.txt?op=upload-status&id=abc", false},
		{"PUT", "/data/a.txt", false},
		{"POST", "/data/?op=extract", false},
		{"POST", "/data/d?op=mkdir", false},
		{"PATCH", "/data/a.txt?op=append", false},
		{"DELETE", "/data/a.txt", false},
	}
	for _, c := range cases {
		r := httptest.NewRequest(c.method, "http://example.com"+c.url, nil)
		if got := IsReadRequest(r); got != c.want {
			t.Errorf("IsReadRequest(%s %s) = %v want %v", c.method, c.url, got, c.want)
		}
	}
}

type failingReader struct{ n int }

func (f *failingReader) Read(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	f.n--
	return copy(p, "partial"), nil
}

func TestPutAbortedKeepsOriginal(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	r := httptest.NewRequest("PUT", "/data/hello.txt", &failingReader{n: 3})
	r = r.WithContext(WithAccess(r.Context(), AccessReadWrite))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code < 400 {
		t.Fatalf("aborted upload returned %d", w.Code)
	}
	if b, _ := os.ReadFile(filepath.Join(tr.data, "hello.txt")); string(b) != "hello world" {
		t.Fatalf("original clobbered: %q", b)
	}
	ents, _ := os.ReadDir(tr.data)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), tmpPrefix) {
			t.Fatal("temp file left behind")
		}
	}
}

func TestUploadAbortAndExpiryCleanup(t *testing.T) {
	tr := newTree(t)
	h, err := New(Options{
		Mounts:    []Mount{{Name: "data", Dir: tr.data}},
		Caps:      allCaps(),
		UploadTTL: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()
	rw := AccessReadWrite

	w := do(h, req{method: "POST", path: "/data/a.bin?op=upload-init", access: rw})
	if w.Code != 201 {
		t.Fatal(w.Code)
	}
	var s1 UploadSessionResponse
	_ = json.Unmarshal(w.Body.Bytes(), &s1)

	// Abort deletes session.
	if w := do(h, req{method: "DELETE", path: "/data/a.bin?op=upload-abort&id=" + s1.ID, access: rw}); w.Code != 200 {
		t.Fatalf("abort status=%d", w.Code)
	}
	if w := do(h, req{method: "GET", path: "/data/a.bin?op=upload-status&id=" + s1.ID, access: rw}); w.Code != 404 {
		t.Fatalf("aborted status=%d want 404", w.Code)
	}

	// Expiry check.
	w = do(h, req{method: "POST", path: "/data/b.bin?op=upload-init", access: rw})
	var s2 UploadSessionResponse
	_ = json.Unmarshal(w.Body.Bytes(), &s2)
	time.Sleep(30 * time.Millisecond)
	if w := do(h, req{method: "GET", path: "/data/b.bin?op=upload-status&id=" + s2.ID, access: rw}); w.Code != 404 {
		t.Fatalf("expired status=%d want 404", w.Code)
	}
}
