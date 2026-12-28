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
	"archive/zip"
	"bytes"
	"context"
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

	"golang.org/x/net/webdav"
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
	access             Access
	base               string
	hdr                map[string]string
}

func do(h http.Handler, q req) *httptest.ResponseRecorder {
	r := httptest.NewRequest(q.method, "http://example.com/", strings.NewReader(q.body))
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
		{"head", req{method: "HEAD", path: "/data/hello.txt"}, 200, "", map[string]string{"Content-Length": "11"}},
		{"nested", req{method: "GET", path: "/data/sub/nested.txt"}, 200, "nested", nil},
		{"ro mount", req{method: "GET", path: "/ro/a.txt"}, 200, "read only", nil},
		{"missing", req{method: "GET", path: "/data/nope"}, 404, "", nil},
		{"unknown mount", req{method: "GET", path: "/nope/x"}, 404, "", nil},
		{"hidden", req{method: "GET", path: "/data/private.key"}, 404, "", nil},
		{"temp name", req{method: "GET", path: "/data/" + tmpPrefix + "x"}, 404, "", nil},
		{"file as dir", req{method: "GET", path: "/data/hello.txt/x"}, 404, "", nil},
		{"dotdot", req{method: "GET", path: "/data/../outside/secret.txt"}, 400, "", nil},
		{"backslash", req{method: "GET", path: "/data/a\\b"}, 400, "", nil},
		{"redirect", req{method: "GET", path: "/data/sub"}, 301, "", map[string]string{"Location": "/data/sub/"}},
		{"redirect base", req{method: "GET", path: "/data/sub?json", base: "/files/ns/x/"}, 200, `"nested.txt"`, nil},
		{"redirect base html", req{method: "GET", path: "/data", base: "/files/ns/x"}, 301, "", map[string]string{"Location": "/files/ns/x/data/"}},
		{"listing", req{method: "GET", path: "/data/"}, 200, "hello.txt", nil},
		{"post", req{method: "POST", path: "/data/hello.txt"}, 405, "", nil},
		{"weird method", req{method: "BREW", path: "/data/hello.txt"}, 405, "", nil},
		{"options", req{method: "OPTIONS", path: "/data/hello.txt"}, 200, "", map[string]string{"DAV": "1, 2"}},
		{"virtual options", req{method: "OPTIONS", path: "/"}, 200, "", map[string]string{"DAV": "1, 2"}},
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

func listJSON(t *testing.T, w *httptest.ResponseRecorder) []string {
	t.Helper()
	if w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var l listing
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
	slices.Sort(names)
	return names
}

func TestJSONListing(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	got := strings.Join(listJSON(t, do(h, req{method: "GET", path: "/data/?json"})), ",")
	if got != "hello.txt,name with #?&<b>.txt,sub/" {
		t.Fatalf("got %s", got)
	}
	got = strings.Join(listJSON(t, do(h, req{method: "GET", path: "/?json"})), ",")
	if got != "data/,ro/" {
		t.Fatalf("virtual root got %s", got)
	}

	caps := allCaps()
	caps.AllowSymlink = true
	hs := newHandler(t, tr, caps)
	got = strings.Join(listJSON(t, do(hs, req{method: "GET", path: "/data?json"})), ",")
	if got != "hello.txt,link-dir-in/,link-in,name with #?&<b>.txt,sub/" {
		t.Fatalf("symlink listing got %s", got)
	}
}

func TestMountAtRoot(t *testing.T) {
	tr := newTree(t)
	h, err := New(Options{Mounts: []Mount{{Dir: tr.data}}, Caps: allCaps()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()
	if w := do(h, req{method: "GET", path: "/hello.txt"}); w.Code != 200 || w.Body.String() != "hello world" {
		t.Fatal(w.Code, w.Body.String())
	}
	if got := strings.Join(listJSON(t, do(h, req{method: "GET", path: "/?json"})), ","); !strings.Contains(got, "sub/") {
		t.Fatal(got)
	}
	if w := do(h, req{method: "PUT", path: "/new.txt", body: "x", access: AccessReadWrite}); w.Code != 201 {
		t.Fatal(w.Code)
	}
	if w := do(h, req{method: "DELETE", path: "/", access: AccessReadWrite}); w.Code != 405 {
		t.Fatal(w.Code)
	}
	w := do(h, req{method: "PROPFIND", path: "/", base: "/files/ns/x", hdr: map[string]string{"Depth": "1"}})
	if w.Code != 207 || !strings.Contains(w.Body.String(), "<D:href>/files/ns/x/sub/</D:href>") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

func TestRange(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	w := do(h, req{method: "GET", path: "/data/hello.txt", hdr: map[string]string{"Range": "bytes=6-"}})
	if w.Code != 206 || w.Body.String() != "world" || w.Header().Get("Content-Range") != "bytes 6-10/11" {
		t.Fatalf("%d %q %q", w.Code, w.Body.String(), w.Header().Get("Content-Range"))
	}
	etag := w.Header().Get("ETag")
	if etag == "" {
		t.Fatal("no etag")
	}
	if w := do(h, req{method: "GET", path: "/data/hello.txt", hdr: map[string]string{"If-None-Match": etag}}); w.Code != 304 {
		t.Fatal(w.Code)
	}
}

func TestZip(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	w := do(h, req{method: "GET", path: "/data/?zip"})
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/zip" {
		t.Fatal(w.Code)
	}
	zr, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(zr.File))
	for _, f := range zr.File {
		names = append(names, f.Name)
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(rc)
		_ = rc.Close()
		if bytes.Contains(b, []byte(secret)) {
			t.Fatal("zip leaks secret")
		}
		if f.Name == "hello.txt" && string(b) != "hello world" {
			t.Fatal("bad content")
		}
	}
	slices.Sort(names)
	want := "hello.txt,name with #?&<b>.txt,sub/,sub/Deep/,sub/Deep/HelloAgain.md,sub/nested.txt"
	if got := strings.Join(names, ","); got != want {
		t.Fatalf("zip names %s", got)
	}

	// Virtual root zip prefixes mount names; symlinks followed in-root only.
	caps := allCaps()
	caps.AllowSymlink = true
	hs := newHandler(t, tr, caps)
	w = do(hs, req{method: "GET", path: "/?zip"})
	if bytes.Contains(w.Body.Bytes(), []byte(secret)) {
		t.Fatal("zip leaks secret")
	}
	zr, err = zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, f := range zr.File {
		found[f.Name] = true
	}
	if !found["data/link-in"] || !found["ro/a.txt"] || found["data/link-out-abs"] || found["data/link-out-rel"] {
		t.Fatalf("unexpected zip entries %v", found)
	}

	caps.AllowArchive = false
	if w := do(newHandler(t, tr, caps), req{method: "GET", path: "/data/?zip"}); w.Code != 403 {
		t.Fatal(w.Code)
	}
}

func TestSearch(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	got := strings.Join(listJSON(t, do(h, req{method: "GET", path: "/data/?q=HELLO&json"})), ",")
	if got != "hello.txt,sub/Deep/HelloAgain.md" {
		t.Fatalf("got %s", got)
	}
	got = strings.Join(listJSON(t, do(h, req{method: "GET", path: "/data/sub/?q=again&json"})), ",")
	if got != "Deep/HelloAgain.md" {
		t.Fatalf("got %s", got)
	}
	got = strings.Join(listJSON(t, do(h, req{method: "GET", path: "/?q=.txt&json"})), ",")
	if got != "data/hello.txt,data/name with #?&<b>.txt,data/sub/nested.txt,ro/a.txt" {
		t.Fatalf("got %s", got)
	}
	if got := listJSON(t, do(h, req{method: "GET", path: "/data/?q=secret&json"})); len(got) != 0 {
		t.Fatalf("search escaped: %v", got)
	}
	if got := listJSON(t, do(h, req{method: "GET", path: "/data/?q=key&json"})); len(got) != 0 {
		t.Fatalf("search found hidden: %v", got)
	}
	if w := do(h, req{method: "GET", path: "/data/?q=hello"}); w.Code != 200 || !strings.Contains(w.Body.String(), "HelloAgain.md") {
		t.Fatal(w.Code)
	}
	caps := allCaps()
	caps.AllowSearch = false
	if w := do(newHandler(t, tr, caps), req{method: "GET", path: "/data/?q=x"}); w.Code != 403 {
		t.Fatal(w.Code)
	}
}

func TestSearchLimit(t *testing.T) {
	dir := t.TempDir()
	for i := range maxSearchResults + 50 {
		mustWrite(t, filepath.Join(dir, "d", "x-"+strconv.Itoa(i)), "")
	}
	h, err := New(Options{Mounts: []Mount{{Dir: dir}}, Caps: Capabilities{AllowSearch: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()
	if got := listJSON(t, do(h, req{method: "GET", path: "/?q=x&json"})); len(got) != maxSearchResults {
		t.Fatalf("got %d results", len(got))
	}
}

func TestCORS(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	pre := req{method: "OPTIONS", path: "/data/../../x", hdr: map[string]string{"Origin": "https://a", "Access-Control-Request-Method": "PUT"}}
	w := do(h, pre)
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Origin") != "*" ||
		!strings.Contains(w.Header().Get("Access-Control-Allow-Headers"), "Destination") ||
		!strings.Contains(w.Header().Get("Access-Control-Allow-Methods"), "PROPFIND") {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	if w := do(h, req{method: "GET", path: "/data/hello.txt", hdr: map[string]string{"Origin": "https://a"}}); !strings.Contains(w.Header().Get("Access-Control-Expose-Headers"), "Content-Range") {
		t.Fatal("missing expose headers")
	}
	caps := allCaps()
	caps.EnableCORS = false
	w = do(newHandler(t, tr, caps), pre)
	if w.Header().Get("Access-Control-Allow-Origin") != "" || w.Code == 204 {
		t.Fatalf("CORS disabled but got %d %v", w.Code, w.Header())
	}
	r := httptest.NewRequest("OPTIONS", "/", nil)
	if IsCORSPreflight(r) {
		t.Fatal("plain OPTIONS is not preflight")
	}
}

func TestWritePermissions(t *testing.T) {
	type tc struct {
		name   string
		mut    func(*Capabilities)
		q      req
		status int
	}
	rw := AccessReadWrite
	cases := []tc{
		{"put ok", nil, req{method: "PUT", path: "/data/new.txt", body: "n", access: rw}, 201},
		{"put no access", nil, req{method: "PUT", path: "/data/new.txt", body: "n"}, 403},
		{"put ro mount", nil, req{method: "PUT", path: "/ro/new.txt", body: "n", access: rw}, 403},
		{"put no upload", func(c *Capabilities) { c.AllowUpload = false }, req{method: "PUT", path: "/data/new.txt", access: rw}, 403},
		{"put virtual root", nil, req{method: "PUT", path: "/", access: rw}, 405},
		{"put hidden", nil, req{method: "PUT", path: "/data/x.key", body: "n", access: rw}, 404},
		{"put temp name", nil, req{method: "PUT", path: "/data/" + tmpPrefix + "1", access: rw}, 404},
		{"put no parent", nil, req{method: "PUT", path: "/data/nope/new.txt", access: rw}, 409},
		{"put over dir", nil, req{method: "PUT", path: "/data/sub", access: rw}, 404}, // x/net/webdav maps non-ENOENT open errors to 404
		{"put mount root", nil, req{method: "PUT", path: "/data/", access: rw}, 405},
		{"mkcol ok", nil, req{method: "MKCOL", path: "/data/newdir", access: rw}, 201},
		{"mkcol exists", nil, req{method: "MKCOL", path: "/data/sub", access: rw}, 405},
		{"mkcol no parent", nil, req{method: "MKCOL", path: "/data/a/b", access: rw}, 409},
		{"mkcol no access", nil, req{method: "MKCOL", path: "/data/newdir"}, 403},
		{"mkcol no upload", func(c *Capabilities) { c.AllowUpload = false }, req{method: "MKCOL", path: "/data/newdir", access: rw}, 403},
		{"mkcol virtual", nil, req{method: "MKCOL", path: "/x", access: rw}, 404},
		{"delete ok", nil, req{method: "DELETE", path: "/data/hello.txt", access: rw}, 204},
		{"delete dir", nil, req{method: "DELETE", path: "/data/sub", access: rw}, 204},
		{"delete missing", nil, req{method: "DELETE", path: "/data/nope", access: rw}, 404},
		{"delete no access", nil, req{method: "DELETE", path: "/data/hello.txt"}, 403},
		{"delete no cap", func(c *Capabilities) { c.AllowDelete = false }, req{method: "DELETE", path: "/data/hello.txt", access: rw}, 403},
		{"delete ro", nil, req{method: "DELETE", path: "/ro/a.txt", access: rw}, 403},
		{"delete mount root", nil, req{method: "DELETE", path: "/data", access: rw}, 405},
		{"delete virtual", nil, req{method: "DELETE", path: "/", access: rw}, 405},
		{"delete hidden", nil, req{method: "DELETE", path: "/data/private.key", access: rw}, 404},
		{"proppatch no access", nil, req{method: "PROPPATCH", path: "/data/hello.txt"}, 403},
		{"lock no access", nil, req{method: "LOCK", path: "/data/hello.txt"}, 403},
		{"unlock no access", nil, req{method: "UNLOCK", path: "/data/hello.txt"}, 403},
		{"lock no upload", func(c *Capabilities) { c.AllowUpload = false }, req{method: "LOCK", path: "/data/hello.txt", access: rw}, 403},
		{"lock ok", nil, req{method: "LOCK", path: "/data/hello.txt", access: rw, body: `<?xml version="1.0"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`}, 200},
		{"lock creates", nil, req{method: "LOCK", path: "/data/locked-new.txt", access: rw, body: `<?xml version="1.0"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`}, 201},
		{"propfind ro access ok", nil, req{method: "PROPFIND", path: "/ro/", hdr: map[string]string{"Depth": "0"}}, 207},
		{"propfind infinity", nil, req{method: "PROPFIND", path: "/data/", hdr: map[string]string{"Depth": "infinity"}}, 403},
		{"propfind hidden", nil, req{method: "PROPFIND", path: "/data/private.key", hdr: map[string]string{"Depth": "0"}}, 404},
		{"virtual proppatch", nil, req{method: "PROPPATCH", path: "/", access: rw}, 405},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr := newTree(t)
			caps := allCaps()
			if c.mut != nil {
				c.mut(&caps)
			}
			h := newHandler(t, tr, caps)
			w := do(h, c.q)
			if w.Code != c.status {
				t.Fatalf("status %d want %d body=%q", w.Code, c.status, w.Body.String())
			}
			if bytes.Contains(w.Body.Bytes(), []byte(tr.base)) {
				t.Fatal("host path leaked")
			}
			ents, _ := os.ReadDir(tr.data)
			for _, e := range ents {
				if strings.HasPrefix(e.Name(), tmpPrefix) {
					t.Fatal("temp file left behind")
				}
			}
		})
	}
}

func TestPutAtomicReplace(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	if err := os.Chmod(filepath.Join(tr.data, "hello.txt"), 0o600); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("0123456789", 50_000)
	w := do(h, req{method: "PUT", path: "/data/hello.txt", body: big, access: AccessReadWrite})
	if w.Code != 201 || w.Header().Get("ETag") == "" {
		t.Fatal(w.Code)
	}
	b, _ := os.ReadFile(filepath.Join(tr.data, "hello.txt"))
	if string(b) != big {
		t.Fatal("content mismatch")
	}
	fi, _ := os.Stat(filepath.Join(tr.data, "hello.txt"))
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode not preserved: %v", fi.Mode())
	}
	// GET returns the same ETag as PUT.
	if g := do(h, req{method: "HEAD", path: "/data/hello.txt"}); g.Header().Get("ETag") != w.Header().Get("ETag") {
		t.Fatalf("etag mismatch %s vs %s", g.Header().Get("ETag"), w.Header().Get("ETag"))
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

func TestCopyMove(t *testing.T) {
	rw := AccessReadWrite
	type tc struct {
		name   string
		mut    func(*Capabilities)
		q      req
		status int
		check  func(t *testing.T, tr tree)
	}
	exists := func(rel string, want bool) func(*testing.T, tree) {
		return func(t *testing.T, tr tree) {
			_, err := os.Lstat(filepath.Join(tr.data, rel))
			if (err == nil) != want {
				t.Fatalf("%s exists=%v want %v", rel, err == nil, want)
			}
		}
	}
	dst := func(d string) map[string]string { return map[string]string{"Destination": d} }
	cases := []tc{
		{"copy path", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/data/copy.txt")}, 201, exists("copy.txt", true)},
		{"copy url", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("http://example.com/data/copy.txt")}, 201, exists("copy.txt", true)},
		{"copy base url", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, base: "/files/ns/x", hdr: dst("http://example.com/files/ns/x/data/c%20d.txt")}, 201, exists("c d.txt", true)},
		{"copy base missing", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, base: "/files/ns/x", hdr: dst("/data/copy.txt")}, 502, exists("copy.txt", false)},
		{"copy base partial", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, base: "/files/ns/x", hdr: dst("/files/ns/xy/data/copy.txt")}, 502, exists("copy.txt", false)},
		{"copy foreign host", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("http://evil.example/data/copy.txt")}, 502, exists("copy.txt", false)},
		{"copy cross mount", nil, req{method: "COPY", path: "/ro/a.txt", access: rw, hdr: dst("/data/a.txt")}, 403, exists("a.txt", false)},
		{"copy cross mount to ro", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/ro/x.txt")}, 502, nil},
		{"copy to virtual root", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/x.txt")}, 502, nil},
		{"copy unknown mount", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/zzz/x.txt")}, 502, nil},
		{"copy dotdot dest", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/data/../ro/x")}, 400, nil},
		{"copy hidden dest", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/data/x.key")}, 404, exists("x.key", false)},
		{"copy hidden src", nil, req{method: "COPY", path: "/data/private.key", access: rw, hdr: dst("/data/x.txt")}, 404, exists("x.txt", false)},
		{"copy no dest", nil, req{method: "COPY", path: "/data/hello.txt", access: rw}, 400, nil},
		{"copy no access", nil, req{method: "COPY", path: "/data/hello.txt", hdr: dst("/data/copy.txt")}, 403, exists("copy.txt", false)},
		{"copy no upload", func(c *Capabilities) { c.AllowUpload = false }, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: dst("/data/copy.txt")}, 403, exists("copy.txt", false)},
		{"copy dir", nil, req{method: "COPY", path: "/data/sub", access: rw, hdr: dst("/data/sub2")}, 201, exists("sub2/Deep/HelloAgain.md", true)},
		{"copy into self", nil, req{method: "COPY", path: "/data/sub", access: rw, hdr: dst("/data/sub/inner")}, 403, exists("sub/inner", false)},
		{"copy same", nil, req{method: "COPY", path: "/data/sub", access: rw, hdr: dst("/data/sub/")}, 403, nil},
		{"copy no overwrite", nil, req{method: "COPY", path: "/data/hello.txt", access: rw, hdr: map[string]string{"Destination": "/data/sub/nested.txt", "Overwrite": "F"}}, 412, nil},
		{"move ok", nil, req{method: "MOVE", path: "/data/hello.txt", access: rw, hdr: dst("/data/moved.txt")}, 201, func(t *testing.T, tr tree) {
			exists("moved.txt", true)(t, tr)
			exists("hello.txt", false)(t, tr)
		}},
		{"move no delete", func(c *Capabilities) { c.AllowDelete = false }, req{method: "MOVE", path: "/data/hello.txt", access: rw, hdr: dst("/data/moved.txt")}, 403, exists("hello.txt", true)},
		{"move no upload", func(c *Capabilities) { c.AllowUpload = false }, req{method: "MOVE", path: "/data/hello.txt", access: rw, hdr: dst("/data/moved.txt")}, 403, exists("hello.txt", true)},
		{"move ro src", nil, req{method: "MOVE", path: "/ro/a.txt", access: rw, hdr: dst("/ro/b.txt")}, 403, nil},
		{"move mount root", nil, req{method: "MOVE", path: "/data/", access: rw, hdr: dst("/data/x")}, 403, exists("x", false)},
		{"move onto mount root", nil, req{method: "MOVE", path: "/data/sub", access: rw, hdr: dst("/data/")}, 403, exists("sub", true)},
		{"move cross mount", nil, req{method: "MOVE", path: "/data/hello.txt", access: rw, hdr: dst("/ro/hello.txt")}, 502, exists("hello.txt", true)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr := newTree(t)
			caps := allCaps()
			if c.mut != nil {
				c.mut(&caps)
			}
			w := do(newHandler(t, tr, caps), c.q)
			if w.Code != c.status {
				t.Fatalf("status %d want %d body=%q", w.Code, c.status, w.Body.String())
			}
			if c.check != nil {
				c.check(t, tr)
			}
			if _, err := os.Stat(filepath.Join(tr.ro, "x.txt")); err == nil {
				t.Fatal("wrote to read-only mount")
			}
		})
	}
}

func TestPropfind(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	w := do(h, req{method: "PROPFIND", path: "/data/", base: "/files/ns/x", hdr: map[string]string{"Depth": "1"}})
	body := w.Body.String()
	if w.Code != 207 {
		t.Fatalf("%d %s", w.Code, body)
	}
	for _, want := range []string{
		"<D:href>/files/ns/x/data/</D:href>",
		"<D:href>/files/ns/x/data/hello.txt</D:href>",
		"<D:href>/files/ns/x/data/sub/</D:href>",
		"<D:href>/files/ns/x/data/name%20with%20%23%3F&amp;%3Cb%3E.txt</D:href>",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s in %s", want, body)
		}
	}
	for _, bad := range []string{"private.key", "link-", tr.base} {
		if strings.Contains(body, bad) {
			t.Fatalf("PROPFIND exposes %s", bad)
		}
	}
	// Missing Depth is treated as 1, not infinity.
	w = do(h, req{method: "PROPFIND", path: "/data/"})
	if w.Code != 207 || strings.Contains(w.Body.String(), "nested.txt") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	// Virtual root lists mounts.
	w = do(h, req{method: "PROPFIND", path: "/", base: "/files/ns/x", hdr: map[string]string{"Depth": "1"}})
	body = w.Body.String()
	if w.Code != 207 || !strings.Contains(body, "<D:href>/files/ns/x/</D:href>") ||
		!strings.Contains(body, "<D:href>/files/ns/x/data/</D:href>") || !strings.Contains(body, "<D:href>/files/ns/x/ro/</D:href>") {
		t.Fatalf("%d %s", w.Code, body)
	}
}

func TestSymlinks(t *testing.T) {
	tr := newTree(t)
	for _, allow := range []bool{false, true} {
		caps := allCaps()
		caps.AllowSymlink = allow
		h := newHandler(t, tr, caps)
		inStatus := 404
		if allow {
			inStatus = 200
		}
		cases := []struct {
			q      req
			status int
		}{
			{req{method: "GET", path: "/data/link-out-abs"}, 404},
			{req{method: "GET", path: "/data/link-out-rel"}, 404},
			{req{method: "GET", path: "/data/sub/link-dir-out/secret.txt"}, 404},
			{req{method: "GET", path: "/data/sub/link-dir-out/"}, 404},
			{req{method: "HEAD", path: "/data/link-out-rel"}, 404},
			{req{method: "PROPFIND", path: "/data/link-out-abs", hdr: map[string]string{"Depth": "0"}}, 404},
			{req{method: "PROPFIND", path: "/data/sub/link-dir-out/", hdr: map[string]string{"Depth": "1"}}, 404},
			{req{method: "PUT", path: "/data/link-out-abs", body: "pwn", access: AccessReadWrite}, -1},
			{req{method: "PUT", path: "/data/sub/link-dir-out/secret.txt", body: "pwn", access: AccessReadWrite}, -1},
			{req{method: "PUT", path: "/data/sub/link-dir-out/new.txt", body: "pwn", access: AccessReadWrite}, -1},
			{req{method: "COPY", path: "/data/link-out-rel", access: AccessReadWrite, hdr: map[string]string{"Destination": "/data/stolen.txt"}}, 404},
			{req{method: "MKCOL", path: "/data/sub/link-dir-out/newdir", access: AccessReadWrite}, -1},
			{req{method: "GET", path: "/data/link-in"}, inStatus},
			{req{method: "GET", path: "/data/link-dir-in/nested.txt"}, inStatus},
		}
		for _, c := range cases {
			w := do(h, c.q)
			if c.status != -1 && w.Code != c.status {
				t.Errorf("allow=%v %s %s: status %d want %d", allow, c.q.method, c.q.path, w.Code, c.status)
			}
			if strings.Contains(w.Body.String(), secret) {
				t.Errorf("allow=%v %s %s leaked secret", allow, c.q.method, c.q.path)
			}
		}
		assertOutsideIntact(t, tr)
		if _, err := os.Stat(filepath.Join(tr.data, "stolen.txt")); err == nil {
			t.Fatal("copied secret into mount")
		}
	}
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

func TestWithAccessDefault(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	if accessFrom(r.Context()) != AccessReadOnly {
		t.Fatal("default must be read-only")
	}
	if accessFrom(WithAccess(r.Context(), Access(42))) != AccessReadOnly {
		t.Fatal("unknown access must be read-only")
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

	// Legitimate hierarchical mount works.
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

	// Symlink in SubPath escaping PV or pool must be rejected.
	for _, tc := range []struct {
		name    string
		pvRel   string
		subPath string
	}{
		{"subpath symlink to sibling pv", "pv-a", "escape-pv"},
		{"subpath absolute symlink", "pv-a", "escape-abs"},
		{"pvRel symlink outside pool", "escape-pool", ""},
		{"pvRel traversal", "../outside", ""},
		{"subpath traversal", "pv-a", "../pv-b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := New(Options{
				Mounts: []Mount{{Name: "data", PoolRoot: pool, PVRel: tc.pvRel, SubPath: tc.subPath}},
			})
			if err == nil {
				_ = h.Close()
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestServedFileSecurityHeaders(t *testing.T) {
	tr := newTree(t)
	mustWrite(t, filepath.Join(tr.data, "evil.html"), "<script>alert(1)</script>")
	h := newHandler(t, tr, allCaps())

	w := do(h, req{method: "GET", path: "/data/evil.html"})
	if w.Code != 200 {
		t.Fatalf("status=%d", w.Code)
	}
	if got := w.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q", got)
	}
	if got := w.Header().Get("Content-Security-Policy"); got != "default-src 'none'; sandbox" {
		t.Errorf("Content-Security-Policy = %q", got)
	}

	// Directory listings must not carry the sandbox CSP.
	w = do(h, req{method: "GET", path: "/data/"})
	if w.Code != 200 {
		t.Fatalf("dir status=%d", w.Code)
	}
	if got := w.Header().Get("Content-Security-Policy"); got != "" {
		t.Errorf("directory listing should not set sandbox CSP, got %q", got)
	}
}

func TestSymlinkToHiddenBlocked(t *testing.T) {
	tr := newTree(t)
	mustSymlink(t, "private.key", filepath.Join(tr.data, "public-alias.txt"))
	mustWrite(t, filepath.Join(tr.data, "secret.key", "nested.txt"), "inside hidden dir")
	mustSymlink(t, "secret.key", filepath.Join(tr.data, "dir-alias"))
	caps := allCaps()
	caps.AllowSymlink = true
	h := newHandler(t, tr, caps)

	if w := do(h, req{method: "GET", path: "/data/public-alias.txt"}); w.Code != 404 {
		t.Errorf("symlink to hidden file: status=%d", w.Code)
	}
	if w := do(h, req{method: "GET", path: "/data/dir-alias/nested.txt"}); w.Code != 404 {
		t.Errorf("symlink to hidden dir: status=%d", w.Code)
	}
	listed := strings.Join(listJSON(t, do(h, req{method: "GET", path: "/data/?json"})), ",")
	if strings.Contains(listed, "public-alias.txt") || strings.Contains(listed, "dir-alias") {
		t.Errorf("listing exposed symlink to hidden target: %s", listed)
	}
	searched := strings.Join(listJSON(t, do(h, req{method: "GET", path: "/data/?q=alias&json"})), ",")
	if searched != "" {
		t.Errorf("search exposed symlink to hidden target: %s", searched)
	}
	w := do(h, req{method: "GET", path: "/data/?zip"})
	if bytes.Contains(w.Body.Bytes(), []byte("hidden key")) {
		t.Error("zip leaked hidden file through symlink")
	}
}

func TestCopyDestinationNormalizedHost(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	w := do(h, req{
		method: "COPY", path: "/data/hello.txt", access: AccessReadWrite,
		hdr: map[string]string{"Destination": "https://EXAMPLE.COM:443/data/copied.txt"},
	})
	if w.Code != 201 {
		t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
	}
}

func TestBoundedLockSystem(t *testing.T) {
	ls := newBoundedLS(2)
	now := time.Now()
	t1, err := ls.Create(now, webdav.LockDetails{Root: "/a", Duration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ls.Create(now, webdav.LockDetails{Root: "/b", Duration: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, err := ls.Create(now, webdav.LockDetails{Root: "/c", Duration: time.Minute}); err == nil {
		t.Fatal("expected error above lock cap")
	}
	if err := ls.Unlock(now, t1); err != nil {
		t.Fatal(err)
	}
	if _, err := ls.Create(now, webdav.LockDetails{Root: "/c", Duration: time.Minute}); err != nil {
		t.Fatalf("expected create after unlock to succeed: %v", err)
	}
	// Expired locks are evicted when cap is reached.
	if _, err := ls.Create(now.Add(2*time.Minute), webdav.LockDetails{Root: "/d", Duration: time.Minute}); err != nil {
		t.Fatalf("expected create after expiry to succeed: %v", err)
	}
}

func TestSearchRespectsCanceledContext(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("GET", "http://example.com/data/?q=hello&json", nil).WithContext(ctx)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if got := listJSON(t, w); len(got) != 0 {
		t.Errorf("canceled search returned %v", got)
	}
}

func TestSymlinkDotDotToHiddenBlocked(t *testing.T) {
	tr := newTree(t)
	mustWrite(t, filepath.Join(tr.data, "secret.key", "sub", "dummy.txt"), "x")
	mustWrite(t, filepath.Join(tr.data, "secret.key", "leak.txt"), secret)
	// a -> secret.key/sub, b -> a/../leak.txt. Lexical path.Clean would collapse
	// a/.. to leak.txt, while the OS kernel resolves a first into secret.key/.
	mustSymlink(t, "secret.key/sub", filepath.Join(tr.data, "a"))
	mustSymlink(t, "a/../leak.txt", filepath.Join(tr.data, "b"))

	caps := allCaps()
	caps.AllowSymlink = true
	h := newHandler(t, tr, caps)

	for _, method := range []string{"GET", "HEAD", "PROPFIND"} {
		w := do(h, req{method: method, path: "/data/b", hdr: map[string]string{"Depth": "0"}})
		if w.Code != http.StatusNotFound {
			t.Errorf("%s /data/b: status=%d want 404 body=%q", method, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), secret) {
			t.Fatalf("%s /data/b leaked hidden file content", method)
		}
	}
}

func TestLockOnDisallowedSymlinkReturns404(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	lockBody := `<?xml version="1.0"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	for _, p := range []string{"/data/link-in", "/data/link-out-rel", "/data/link-out-abs"} {
		w := do(h, req{method: "LOCK", path: p, access: AccessReadWrite, body: lockBody})
		if w.Code != http.StatusNotFound {
			t.Errorf("LOCK %s: status=%d want 404 body=%q", p, w.Code, w.Body.String())
		}
	}
}

func TestCopyOverwriteRequiresAllowDelete(t *testing.T) {
	tr := newTree(t)
	caps := allCaps()
	caps.AllowDelete = false
	h := newHandler(t, tr, caps)

	// Copying to a brand-new destination still works with AllowUpload=true, AllowDelete=false.
	w := do(h, req{
		method: "COPY", path: "/data/hello.txt", access: AccessReadWrite,
		hdr: map[string]string{"Destination": "/data/brand-new.txt"},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("COPY to new path: status=%d body=%q", w.Code, w.Body.String())
	}

	// Overwriting an existing directory or file via COPY must be denied when AllowDelete=false.
	w = do(h, req{
		method: "COPY", path: "/data/hello.txt", access: AccessReadWrite,
		hdr: map[string]string{"Destination": "/data/sub"},
	})
	if w.Code != http.StatusForbidden {
		t.Fatalf("COPY overwrite dir without AllowDelete: status=%d want 403 body=%q", w.Code, w.Body.String())
	}
	if _, err := os.Stat(filepath.Join(tr.data, "sub", "nested.txt")); err != nil {
		t.Fatalf("existing directory was deleted despite AllowDelete=false: %v", err)
	}
}

func TestReaddirPositiveCountContract(t *testing.T) {
	dir := t.TempDir()
	// Create several hidden files and one visible file.
	for i := range 5 {
		mustWrite(t, filepath.Join(dir, "h"+strconv.Itoa(i)+".key"), "secret")
	}
	mustWrite(t, filepath.Join(dir, "visible.txt"), "ok")

	h, err := New(Options{
		Mounts: []Mount{{Name: "a", Dir: dir}, {Name: "b", Dir: dir}},
		Caps:   Capabilities{Hidden: []string{"*.key"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()

	// davFile.Readdir(1) must never return ([], nil); it must skip filtered entries.
	f, err := h.mounts[0].fs.OpenFile(context.Background(), "/", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var got []string
	for {
		chunk, err := f.Readdir(1)
		if len(chunk) == 0 && err == nil {
			t.Fatal("davFile.Readdir(1) returned empty slice with nil error")
		}
		for _, fi := range chunk {
			got = append(got, fi.Name())
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []string{"visible.txt"}) {
		t.Fatalf("davFile.Readdir(1) = %v, want [visible.txt]", got)
	}

	// virtualDir.Readdir(1) paginates one mount at a time and terminates with io.EOF.
	vf, err := h.virtualFS.OpenFile(context.Background(), "/", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	var vgot []string
	for {
		chunk, err := vf.Readdir(1)
		if len(chunk) > 1 {
			t.Fatalf("virtualDir.Readdir(1) returned %d entries", len(chunk))
		}
		for _, fi := range chunk {
			vgot = append(vgot, fi.Name())
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(vgot, []string{"a", "b"}) {
		t.Fatalf("virtualDir.Readdir(1) = %v, want [a b]", vgot)
	}
}

func TestPropfindDoesNotMutateRequestHeader(t *testing.T) {
	tr := newTree(t)
	h := newHandler(t, tr, allCaps())
	r := httptest.NewRequest("PROPFIND", "http://example.com/data/", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusMultiStatus {
		t.Fatalf("status=%d", w.Code)
	}
	if got := r.Header.Get("Depth"); got != "" {
		t.Errorf("PROPFIND mutated caller request Depth header to %q", got)
	}
}
