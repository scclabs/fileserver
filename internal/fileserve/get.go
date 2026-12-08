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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

const maxSearchResults = 1000

var bufioPool = sync.Pool{New: func() any {
	return bufio.NewWriterSize(nil, 32<<10)
}}

// Entry is one item of a directory listing or search result.
type Entry struct {
	Name    string    `json:"name"`
	IsDir   bool      `json:"isDir"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"modTime"`
}

type listing struct {
	Entries []Entry `json:"entries"`
}

type query struct {
	json, zip bool
	q         string
	hasQ      bool
}

func parseQuery(r *http.Request) query {
	if r.URL.RawQuery == "" {
		return query{}
	}
	v := r.URL.Query()
	var q query
	_, q.json = v["json"]
	_, q.zip = v["zip"]
	q.q, q.hasQ = strings.TrimSpace(v.Get("q")), v.Has("q")
	if q.q == "" {
		q.hasQ = false
	}
	return q
}

func etagFor(fi fs.FileInfo) string {
	// Same heuristic as golang.org/x/net/webdav so PUT and GET agree.
	return fmt.Sprintf(`"%x%x"`, fi.ModTime().UnixNano(), fi.Size())
}

func (h *Handler) serveGet(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool, base string) {
	rel := relPath(sub)
	f, err := m.root.Open(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		httpError(w, err)
		return
	}
	if !fi.IsDir() {
		if !fi.Mode().IsRegular() {
			httpStatus(w, http.StatusNotFound)
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		w.Header().Set("ETag", etagFor(fi))
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
		return
	}

	q := parseQuery(r)
	external := h.davPrefix(m, base) + sub
	switch {
	case q.zip:
		if !h.caps.AllowArchive {
			httpStatus(w, http.StatusForbidden)
			return
		}
		name := m.name
		if rel != "." {
			name = path.Base(rel)
		}
		if name == "" {
			name = "archive"
		}
		h.serveZip(w, r, name, []zipSource{{m: m, rel: rel}})
		return
	case q.hasQ:
		if !h.caps.AllowSearch {
			httpStatus(w, http.StatusForbidden)
			return
		}
		entries := make([]Entry, 0, 16)
		m.search(r.Context(), rel, "", strings.ToLower(q.q), &entries)
		h.renderListing(w, r, q.json, external, entries, false)
		return
	}
	if !slash && !q.json {
		redirectSlash(w, r, external)
		return
	}
	infos, err := f.Readdir(-1)
	if err != nil {
		httpError(w, err)
		return
	}
	entries := make([]Entry, 0, len(infos))
	for _, raw := range infos {
		v, ok := m.visible(rel, raw)
		if !ok {
			continue
		}
		entries = append(entries, entryOf(v.Name(), v))
	}
	h.renderListing(w, r, q.json, external, entries, rel != "." || !h.mountAtRoot)
}

func entryOf(name string, fi fs.FileInfo) Entry {
	e := Entry{Name: name, IsDir: fi.IsDir(), ModTime: fi.ModTime().UTC()}
	if !e.IsDir {
		e.Size = fi.Size()
	}
	return e
}

func redirectSlash(w http.ResponseWriter, r *http.Request, external string) {
	loc := (&url.URL{Path: strings.TrimSuffix(external, "/") + "/"}).EscapedPath()
	if r.URL.RawQuery != "" {
		loc += "?" + r.URL.RawQuery
	}
	w.Header().Set("Location", loc)
	w.WriteHeader(http.StatusMovedPermanently)
}

func (h *Handler) serveVirtualGet(w http.ResponseWriter, r *http.Request, base string, slash bool) {
	q := parseQuery(r)
	external := base + "/"
	switch {
	case q.zip:
		if !h.caps.AllowArchive {
			httpStatus(w, http.StatusForbidden)
			return
		}
		srcs := make([]zipSource, 0, len(h.mounts))
		for _, m := range h.mounts {
			srcs = append(srcs, zipSource{m: m, rel: ".", prefix: m.name + "/"})
		}
		h.serveZip(w, r, "archive", srcs)
		return
	case q.hasQ:
		if !h.caps.AllowSearch {
			httpStatus(w, http.StatusForbidden)
			return
		}
		entries := make([]Entry, 0, 16)
		lq := strings.ToLower(q.q)
		for _, m := range h.mounts {
			if r.Context().Err() != nil {
				break
			}
			m.search(r.Context(), ".", m.name+"/", lq, &entries)
		}
		h.renderListing(w, r, q.json, external, entries, false)
		return
	}
	if !slash && base != "" && !q.json {
		redirectSlash(w, r, external)
		return
	}
	entries := make([]Entry, 0, len(h.mounts))
	for _, m := range h.mounts {
		entries = append(entries, entryOf(m.name, m.rootInfo()))
	}
	h.renderListing(w, r, q.json, external, entries, false)
}

// search appends entries whose base name contains lq (lower-cased) below rel.
func (m *mount) search(ctx context.Context, rel, prefix, lq string, out *[]Entry) {
	if len(*out) >= maxSearchResults || ctx.Err() != nil {
		return
	}
	_ = fs.WalkDir(m.root.FS(), rel, func(p string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if err != nil {
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if p == rel {
			return nil
		}
		if m.isHiddenName(d.Name()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		var fi fs.FileInfo
		if d.Type()&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return nil
			}
			if err := m.check(p); err != nil {
				return nil
			}
			if fi, err = m.root.Stat(p); err != nil {
				return nil
			}
		}
		if !strings.Contains(strings.ToLower(d.Name()), lq) {
			return nil
		}
		if fi == nil {
			if fi, err = d.Info(); err != nil {
				return nil
			}
		}
		name := p
		if rel != "." {
			name = strings.TrimPrefix(p, rel+"/")
		}
		*out = append(*out, entryOf(prefix+name, fi))
		if len(*out) >= maxSearchResults {
			return fs.SkipAll
		}
		return nil
	})
}

type zipSource struct {
	m      *mount
	rel    string
	prefix string
}

func (h *Handler) serveZip(w http.ResponseWriter, r *http.Request, name string, srcs []zipSource) {
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name + ".zip"}))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	bw := bufioPool.Get().(*bufio.Writer)
	bw.Reset(w)
	defer func() {
		bw.Reset(nil)
		bufioPool.Put(bw)
	}()
	zw := zip.NewWriter(bw)
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	ctx := r.Context()
	for _, s := range srcs {
		if err := s.m.writeZip(ctx.Err, zw, s.rel, s.prefix, *bp); err != nil {
			return // abort the stream; the client sees a truncated archive
		}
	}
	if err := zw.Close(); err == nil {
		_ = bw.Flush()
	}
}

func (m *mount) writeZip(ctxErr func() error, zw *zip.Writer, rel, prefix string, buf []byte) error {
	return fs.WalkDir(m.root.FS(), rel, func(p string, d fs.DirEntry, err error) error {
		if cerr := ctxErr(); cerr != nil {
			return cerr
		}
		if err != nil {
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if p == rel {
			return nil
		}
		if m.isHiddenName(d.Name()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		name := p
		if rel != "." {
			name = strings.TrimPrefix(p, rel+"/")
		}
		name = prefix + name
		if d.IsDir() {
			fi, err := d.Info()
			if err != nil {
				return fs.SkipDir
			}
			_, err = zw.CreateHeader(&zip.FileHeader{Name: name + "/", Modified: fi.ModTime()})
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return nil
			}
			if err := m.check(p); err != nil {
				return nil
			}
		}
		if !d.Type().IsRegular() && d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		f, err := m.root.Open(p)
		if err != nil {
			return nil
		}
		defer func() { _ = f.Close() }()
		fi, err := f.Stat()
		if err != nil || !fi.Mode().IsRegular() {
			return nil // symlinked directories and specials are skipped
		}
		hdr, err := zip.FileInfoHeader(fi)
		if err != nil {
			return err
		}
		hdr.Name = name
		hdr.Method = zip.Deflate
		zf, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}
		_, err = io.CopyBuffer(writerOnly{zf}, f, buf)
		return err
	})
}

var listingTmpl = template.Must(template.New("listing").Parse(`<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Index of {{.Title}}</title>
<style>body{font-family:system-ui,sans-serif;margin:2em}table{border-collapse:collapse}td,th{padding:.2em 1em;text-align:left}td.n{text-align:right}</style>
</head><body>
<h1>Index of {{.Title}}</h1>
<table><thead><tr><th>Name</th><th>Size</th><th>Modified</th></tr></thead><tbody>
{{if .Parent}}<tr><td><a href="{{.Parent}}">../</a></td><td></td><td></td></tr>{{end}}
{{range .Rows}}<tr><td><a href="{{.Href}}">{{.Name}}{{if .IsDir}}/{{end}}</a></td><td class="n">{{if not .IsDir}}{{.Size}}{{end}}</td><td>{{.Mod}}</td></tr>
{{end}}</tbody></table>
</body></html>
`))

type listingRow struct {
	Href, Name, Mod string
	IsDir           bool
	Size            int64
}

func (h *Handler) renderListing(w http.ResponseWriter, r *http.Request, asJSON bool, external string, entries []Entry, parent bool) {
	slices.SortFunc(entries, func(a, b Entry) int {
		if a.IsDir != b.IsDir {
			if a.IsDir {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	w.Header().Set("Cache-Control", "no-cache")
	if asJSON {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if r.Method == http.MethodHead {
			return
		}
		bw := bufioPool.Get().(*bufio.Writer)
		bw.Reset(w)
		_ = json.NewEncoder(bw).Encode(listing{Entries: entries})
		_ = bw.Flush()
		bw.Reset(nil)
		bufioPool.Put(bw)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if r.Method == http.MethodHead {
		return
	}
	dir := strings.TrimSuffix(external, "/") + "/"
	data := struct {
		Title, Parent string
		Rows          []listingRow
	}{Title: dir}
	if parent {
		data.Parent = (&url.URL{Path: path.Dir(strings.TrimSuffix(dir, "/")) + "/"}).EscapedPath()
		if data.Parent == "//" {
			data.Parent = "/"
		}
	}
	data.Rows = make([]listingRow, 0, len(entries))
	for _, e := range entries {
		p := dir + e.Name
		if e.IsDir {
			p += "/"
		}
		data.Rows = append(data.Rows, listingRow{
			Href:  (&url.URL{Path: p}).EscapedPath(),
			Name:  e.Name,
			IsDir: e.IsDir,
			Size:  e.Size,
			Mod:   e.ModTime.Format(time.RFC3339),
		})
	}
	bw := bufioPool.Get().(*bufio.Writer)
	bw.Reset(w)
	_ = listingTmpl.Execute(bw, data)
	_ = bw.Flush()
	bw.Reset(nil)
	bufioPool.Put(bw)
}
