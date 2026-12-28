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
	"bufio"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultListLimit = 200
	maxListLimit     = 1000
	maxSearchScan    = 10000
)

var bufioPool = sync.Pool{New: func() any {
	return bufio.NewWriterSize(nil, 32<<10)
}}

// Entry is one item of a directory listing or search result.
type Entry struct {
	Name    string    `json:"name"`
	IsDir   bool      `json:"isDir"`
	Size    int64     `json:"size"`
	Mode    string    `json:"mode,omitempty"`
	ModTime time.Time `json:"modTime"`
	ETag    string    `json:"etag,omitempty"`
}

// ListingResponse is the JSON body of directory listings and searches.
type ListingResponse struct {
	Path       string  `json:"path,omitempty"`
	Entries    []Entry `json:"entries"`
	Truncated  bool    `json:"truncated"`
	NextCursor string  `json:"nextCursor,omitempty"`
}

type listParams struct {
	asJSON    bool
	asZip     bool
	download  bool
	q         string
	hasQ      bool
	limit     int
	offset    int
	sortBy    string
	sortDesc  bool
	hasLimit  bool
	hasCursor bool
}

func wantsJSON(r *http.Request, v url.Values) bool {
	if _, ok := v["json"]; ok {
		return true
	}
	if strings.EqualFold(v.Get("format"), "json") {
		return true
	}
	accept := r.Header.Get("Accept")
	if accept == "" {
		return false
	}
	jsonIdx := strings.Index(strings.ToLower(accept), "application/json")
	if jsonIdx < 0 {
		return false
	}
	htmlIdx := strings.Index(strings.ToLower(accept), "text/html")
	return htmlIdx < 0 || jsonIdx < htmlIdx
}

func parseListParams(r *http.Request) (listParams, error) {
	v := r.URL.Query()
	p := listParams{
		asJSON: wantsJSON(r, v),
		limit:  defaultListLimit,
		sortBy: "name",
	}
	_, p.asZip = v["zip"]
	if d := v.Get("download"); d == "1" || strings.EqualFold(d, "true") {
		p.download = true
	}
	if v.Has("q") {
		p.q = strings.TrimSpace(v.Get("q"))
		p.hasQ = p.q != ""
	}
	if rawLimit := strings.TrimSpace(v.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 || n > maxListLimit {
			return p, fmt.Errorf("limit must be between 1 and %d", maxListLimit)
		}
		p.limit = n
		p.hasLimit = true
	}
	if rawCursor := strings.TrimSpace(v.Get("cursor")); rawCursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(rawCursor)
		if err != nil {
			return p, fmt.Errorf("invalid cursor")
		}
		off, err := strconv.Atoi(string(b))
		if err != nil || off < 0 {
			return p, fmt.Errorf("invalid cursor")
		}
		p.offset = off
		p.hasCursor = true
	}
	if sb := strings.ToLower(strings.TrimSpace(v.Get("sort"))); sb != "" {
		switch sb {
		case "name", "size", "mtime":
			p.sortBy = sb
		default:
			return p, fmt.Errorf("sort must be name, size, or mtime")
		}
	}
	if ord := strings.ToLower(strings.TrimSpace(v.Get("order"))); ord != "" {
		switch ord {
		case "asc":
			p.sortDesc = false
		case "desc":
			p.sortDesc = true
		default:
			return p, fmt.Errorf("order must be asc or desc")
		}
	}
	return p, nil
}

func encodeCursor(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(offset)))
}

func etagFor(fi fs.FileInfo) string {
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
	p, err := parseListParams(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	if !fi.IsDir() {
		if !fi.Mode().IsRegular() {
			WriteError(w, http.StatusNotFound, CodeNotFound, "not found")
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		w.Header().Set("ETag", etagFor(fi))
		if p.download {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": fi.Name()}))
		}
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
		return
	}

	external := h.mountPrefix(m, base) + sub
	displayPath := externalDisplayPath(h, m, sub)
	if !strings.HasSuffix(displayPath, "/") {
		displayPath += "/"
	}
	switch {
	case p.asZip:
		h.serveArchiveGet(w, r, m, sub)
		return
	case p.hasQ:
		if !h.caps.AllowSearch {
			WriteError(w, http.StatusForbidden, CodeForbidden, "search is disabled")
			return
		}
		entries := make([]Entry, 0, 16)
		scanTruncated := m.search(r.Context(), rel, "", strings.ToLower(p.q), &entries, maxSearchScan)
		h.renderListing(w, r, p, external, displayPath, entries, scanTruncated, false)
		return
	}
	if !slash && !p.asJSON {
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
	h.renderListing(w, r, p, external, displayPath, entries, false, rel != "." || !h.mountAtRoot)
}

func entryOf(name string, fi fs.FileInfo) Entry {
	e := Entry{
		Name:    name,
		IsDir:   fi.IsDir(),
		Mode:    formatMode(fi.Mode()),
		ModTime: fi.ModTime().UTC(),
	}
	if !e.IsDir {
		e.Size = fi.Size()
		e.ETag = etagFor(fi)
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
	p, err := parseListParams(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	external := base + "/"
	switch {
	case p.asZip:
		h.serveVirtualArchiveGet(w, r)
		return
	case p.hasQ:
		if !h.caps.AllowSearch {
			WriteError(w, http.StatusForbidden, CodeForbidden, "search is disabled")
			return
		}
		entries := make([]Entry, 0, 16)
		lq := strings.ToLower(p.q)
		scanTruncated := false
		for _, m := range h.mounts {
			if r.Context().Err() != nil {
				break
			}
			if m.search(r.Context(), ".", m.name+"/", lq, &entries, maxSearchScan) {
				scanTruncated = true
				break
			}
		}
		h.renderListing(w, r, p, external, "/", entries, scanTruncated, false)
		return
	}
	if !slash && base != "" && !p.asJSON {
		redirectSlash(w, r, external)
		return
	}
	entries := make([]Entry, 0, len(h.mounts))
	for _, m := range h.mounts {
		entries = append(entries, entryOf(m.name, m.rootInfo()))
	}
	h.renderListing(w, r, p, external, "/", entries, false, false)
}

// search appends entries whose base name matches lq (substring or glob when
// lq contains '*', '?', or '[') below rel. It reports true if scanLimit was hit.
func (m *mount) search(ctx context.Context, rel, prefix, lq string, out *[]Entry, scanLimit int) bool {
	if len(*out) >= scanLimit || ctx.Err() != nil {
		return len(*out) >= scanLimit
	}
	isGlob := strings.ContainsAny(lq, "*?[")
	truncated := false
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
		lowerName := strings.ToLower(d.Name())
		matched := false
		if isGlob {
			if ok, _ := path.Match(lq, lowerName); ok {
				matched = true
			}
		}
		if !matched && !strings.Contains(lowerName, lq) {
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
		if len(*out) >= scanLimit {
			truncated = true
			return fs.SkipAll
		}
		*out = append(*out, entryOf(prefix+name, fi))
		return nil
	})
	return truncated
}

func sortEntries(entries []Entry, sortBy string, desc bool) {
	slices.SortFunc(entries, func(a, b Entry) int {
		if a.IsDir != b.IsDir {
			if a.IsDir {
				return -1
			}
			return 1
		}
		var c int
		switch sortBy {
		case "size":
			c = cmp.Compare(a.Size, b.Size)
		case "mtime":
			c = a.ModTime.Compare(b.ModTime)
		default:
			c = strings.Compare(a.Name, b.Name)
		}
		if c == 0 {
			c = strings.Compare(a.Name, b.Name)
		}
		if desc {
			return -c
		}
		return c
	})
}

func (m *mount) rootInfo() fs.FileInfo {
	fi, err := m.root.Stat(".")
	if err != nil {
		return virtualDirInfo{name: m.name}
	}
	return virtualDirInfo{name: m.name, mod: fi.ModTime()}
}

type virtualDirInfo struct {
	name string
	mod  time.Time
}

func (d virtualDirInfo) Name() string       { return d.name }
func (d virtualDirInfo) Size() int64        { return 0 }
func (d virtualDirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o555 }
func (d virtualDirInfo) ModTime() time.Time { return d.mod }
func (d virtualDirInfo) IsDir() bool        { return true }
func (d virtualDirInfo) Sys() any           { return nil }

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

func (h *Handler) renderListing(
	w http.ResponseWriter, r *http.Request, p listParams,
	external, displayPath string, entries []Entry, scanTruncated, parent bool,
) {
	sortEntries(entries, p.sortBy, p.sortDesc)
	w.Header().Set("Cache-Control", "no-cache")
	if p.asJSON {
		page := entries
		truncated := scanTruncated
		nextCursor := ""
		if p.offset >= len(entries) {
			page = []Entry{}
		} else {
			page = entries[p.offset:]
			if len(page) > p.limit {
				page = page[:p.limit]
				truncated = true
				nextCursor = encodeCursor(p.offset + p.limit)
			}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method == http.MethodHead {
			return
		}
		bw := bufioPool.Get().(*bufio.Writer)
		bw.Reset(w)
		_ = json.NewEncoder(bw).Encode(ListingResponse{
			Path:       displayPath,
			Entries:    page,
			Truncated:  truncated,
			NextCursor: nextCursor,
		})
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
		ep := dir + e.Name
		if e.IsDir {
			ep += "/"
		}
		data.Rows = append(data.Rows, listingRow{
			Href:  (&url.URL{Path: ep}).EscapedPath(),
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
