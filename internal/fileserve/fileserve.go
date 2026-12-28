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

// Package fileserve is a kernel-sandboxed HTTP + WebDAV file server engine.
//
// Every filesystem access goes through an *os.Root opened per mount, so "..",
// absolute symlinks and symlink races cannot escape a mount directory. The
// handler is used both in-process by the shared router and inside per-instance
// backend Pods.
package fileserve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/webdav"
)

// Mount is one directory exposed by a Handler.
type Mount struct {
	// Name is the path segment under the instance root. "" means the mount is
	// served at "/" and is only allowed when it is the only mount.
	Name string
	// Dir is the absolute local directory, opened with os.OpenRoot when
	// PoolRoot is empty.
	Dir string
	// PoolRoot, PVRel and SubPath enable hierarchical os.Root containment for
	// shared storage pools: os.OpenRoot(PoolRoot) -> OpenRoot(PVRel) ->
	// OpenRoot(SubPath), preventing symlinks in SubPath from escaping the PV
	// or pool. When PoolRoot is empty, Dir (and optional SubPath) is used.
	PoolRoot string
	PVRel    string
	SubPath  string
	// ReadOnly forbids every write method on this mount.
	ReadOnly bool
}

// Capabilities toggles optional features of a Handler.
type Capabilities struct {
	AllowUpload, AllowDelete, AllowSearch, AllowArchive, AllowSymlink, EnableCORS bool
	// Hidden are glob patterns (path.Match against the base name) hidden from
	// listings, PROPFIND, search and zip. Direct access to a hidden name
	// returns 404.
	Hidden []string
}

// Options configures a Handler.
type Options struct {
	Mounts []Mount
	Caps   Capabilities
}

// Access is the caller's authorization level, decided by the router before
// calling ServeHTTP.
type Access int

const (
	// AccessReadOnly permits only read methods.
	AccessReadOnly Access = iota
	// AccessReadWrite permits write methods subject to Capabilities and mount
	// read-only flags.
	AccessReadWrite
)

type accessKey struct{}
type basePathKey struct{}

// WithAccess returns a context carrying the caller's access level. Requests
// whose context carries no access level are treated as AccessReadOnly.
func WithAccess(ctx context.Context, a Access) context.Context {
	return context.WithValue(ctx, accessKey{}, a)
}

// WithBasePath returns a context carrying the external URL prefix (for example
// "/files/ns/name") used only when rendering links, PROPFIND hrefs and
// Location headers. Request paths passed to ServeHTTP are already stripped.
func WithBasePath(ctx context.Context, prefix string) context.Context {
	return context.WithValue(ctx, basePathKey{}, prefix)
}

func accessFrom(ctx context.Context) Access {
	if a, ok := ctx.Value(accessKey{}).(Access); ok && a == AccessReadWrite {
		return AccessReadWrite
	}
	return AccessReadOnly
}

func basePathFrom(ctx context.Context) string {
	p, _ := ctx.Value(basePathKey{}).(string)
	return strings.TrimRight(p, "/")
}

const (
	maxPathLen       = 4096
	tmpPrefix        = ".fileserve-upload-"
	maxNameLength    = 253
	maxLocksPerMount = 4096
)

var sharedVirtualLS = webdav.NewMemLS()

// WebDAV method names (RFC 4918).
const (
	methodMkcol     = "MKCOL"
	methodCopy      = "COPY"
	methodMove      = "MOVE"
	methodProppatch = "PROPPATCH"
	methodPropfind  = "PROPFIND"
	methodLock      = "LOCK"
	methodUnlock    = "UNLOCK"
)

var mountNameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

// Handler serves files and WebDAV for a fixed set of mounts.
type Handler struct {
	caps        Capabilities
	mounts      []*mount
	byName      map[string]*mount
	mountAtRoot bool
	virtualFS   *virtualFS
	virtualLS   webdav.LockSystem
}

type mount struct {
	name     string
	readOnly bool
	root     *os.Root
	caps     *Capabilities
	ls       webdav.LockSystem
	fs       *rootFS
}

// New validates opts and opens one *os.Root per mount.
func New(opts Options) (*Handler, error) {
	if len(opts.Mounts) == 0 {
		return nil, errors.New("fileserve: at least one mount is required")
	}
	for _, p := range opts.Caps.Hidden {
		if _, err := path.Match(p, ""); err != nil {
			return nil, fmt.Errorf("fileserve: invalid hidden pattern %q: %w", p, err)
		}
	}
	h := &Handler{
		caps:   opts.Caps,
		byName: make(map[string]*mount, len(opts.Mounts)),
	}
	h.caps.Hidden = append([]string(nil), opts.Caps.Hidden...)
	for i, m := range opts.Mounts {
		if m.Name == "" {
			if len(opts.Mounts) != 1 {
				return nil, errors.New("fileserve: an unnamed mount is only allowed as the single mount")
			}
			h.mountAtRoot = true
		} else {
			if len(m.Name) > maxNameLength || !mountNameRE.MatchString(m.Name) || strings.Contains(m.Name, "..") {
				return nil, fmt.Errorf("fileserve: invalid mount name %q", m.Name)
			}
			if _, dup := h.byName[m.Name]; dup {
				return nil, fmt.Errorf("fileserve: duplicate mount name %q", m.Name)
			}
		}
		root, err := openMountRoot(i, m)
		if err != nil {
			_ = h.Close()
			return nil, err
		}
		mt := &mount{
			name:     m.Name,
			readOnly: m.ReadOnly,
			root:     root,
			caps:     &h.caps,
			ls:       newBoundedLS(maxLocksPerMount),
		}
		mt.fs = &rootFS{m: mt}
		h.mounts = append(h.mounts, mt)
		h.byName[m.Name] = mt
	}
	h.virtualFS, h.virtualLS = &virtualFS{h: h}, sharedVirtualLS
	return h, nil
}

func validateRelSubdir(s string) error {
	if s == "" || path.IsAbs(s) || strings.ContainsAny(s, "\x00\\") || path.Clean(s) != s || s == "." || s == ".." || strings.HasPrefix(s, "../") {
		return fmt.Errorf("invalid relative path %q", s)
	}
	return nil
}

func openMountRoot(i int, m Mount) (*os.Root, error) {
	if m.SubPath != "" {
		if err := validateRelSubdir(m.SubPath); err != nil {
			return nil, fmt.Errorf("fileserve: mount %q: subPath: %w", m.Name, err)
		}
	}
	if m.PoolRoot != "" {
		if !filepath.IsAbs(m.PoolRoot) {
			return nil, fmt.Errorf("fileserve: mount %d: poolRoot must be absolute", i)
		}
		if err := validateRelSubdir(m.PVRel); err != nil {
			return nil, fmt.Errorf("fileserve: mount %q: pvRel: %w", m.Name, err)
		}
		poolRoot, err := os.OpenRoot(m.PoolRoot)
		if err != nil {
			return nil, fmt.Errorf("fileserve: mount %q: open pool root: %w", m.Name, err)
		}
		pvRoot, err := poolRoot.OpenRoot(m.PVRel)
		_ = poolRoot.Close()
		if err != nil {
			return nil, fmt.Errorf("fileserve: mount %q: open pv root: %w", m.Name, err)
		}
		if m.SubPath == "" {
			return pvRoot, nil
		}
		subRoot, err := pvRoot.OpenRoot(m.SubPath)
		_ = pvRoot.Close()
		if err != nil {
			return nil, fmt.Errorf("fileserve: mount %q: open subPath root: %w", m.Name, err)
		}
		return subRoot, nil
	}
	if !filepath.IsAbs(m.Dir) {
		return nil, fmt.Errorf("fileserve: mount %d: directory must be absolute", i)
	}
	baseRoot, err := os.OpenRoot(m.Dir)
	if err != nil {
		return nil, fmt.Errorf("fileserve: mount %q: open root: %w", m.Name, err)
	}
	if m.SubPath == "" {
		return baseRoot, nil
	}
	subRoot, err := baseRoot.OpenRoot(m.SubPath)
	_ = baseRoot.Close()
	if err != nil {
		return nil, fmt.Errorf("fileserve: mount %q: open subPath root: %w", m.Name, err)
	}
	return subRoot, nil
}

// boundedLS caps the number of active locks held by an in-memory WebDAV
// LockSystem to prevent memory exhaustion from LOCK floods.
type boundedLS struct {
	inner  webdav.LockSystem
	limit  int
	mu     sync.Mutex
	tokens map[string]time.Time // token -> expiry (zero = infinite)
}

func newBoundedLS(limit int) webdav.LockSystem {
	return &boundedLS{
		inner:  webdav.NewMemLS(),
		limit:  limit,
		tokens: make(map[string]time.Time),
	}
}

func (b *boundedLS) Confirm(now time.Time, name0, name1 string, conditions ...webdav.Condition) (func(), error) {
	return b.inner.Confirm(now, name0, name1, conditions...)
}

func (b *boundedLS) Create(now time.Time, details webdav.LockDetails) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.tokens) >= b.limit {
		for tok, exp := range b.tokens {
			if !exp.IsZero() && !now.Before(exp) {
				delete(b.tokens, tok)
			}
		}
		if len(b.tokens) >= b.limit {
			return "", webdav.ErrLocked
		}
	}
	tok, err := b.inner.Create(now, details)
	if err != nil {
		return "", err
	}
	var exp time.Time
	if details.Duration >= 0 {
		exp = now.Add(details.Duration)
	}
	b.tokens[tok] = exp
	return tok, nil
}

func (b *boundedLS) Refresh(now time.Time, token string, duration time.Duration) (webdav.LockDetails, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d, err := b.inner.Refresh(now, token, duration)
	if err != nil {
		if errors.Is(err, webdav.ErrNoSuchLock) {
			delete(b.tokens, token)
		}
		return d, err
	}
	var exp time.Time
	if duration >= 0 {
		exp = now.Add(duration)
	}
	b.tokens[token] = exp
	return d, nil
}

func (b *boundedLS) Unlock(now time.Time, token string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.tokens, token)
	return b.inner.Unlock(now, token)
}

// Close releases all mount roots.
func (h *Handler) Close() error {
	var errs []error
	for _, m := range h.mounts {
		if err := m.root.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// IsCORSPreflight reports whether r is a CORS preflight request.
func IsCORSPreflight(r *http.Request) bool {
	return r.Method == http.MethodOptions && r.Header.Get("Origin") != "" &&
		r.Header.Get("Access-Control-Request-Method") != ""
}

// WriteCORSPreflight answers a CORS preflight request with the headers
// ServeHTTP would send, without touching any file.
func WriteCORSPreflight(w http.ResponseWriter) {
	hdr := w.Header()
	hdr.Set("Access-Control-Allow-Origin", "*")
	hdr.Set("Access-Control-Expose-Headers", corsExposeHeaders)
	hdr.Set("Access-Control-Allow-Methods", corsMethods)
	hdr.Set("Access-Control-Allow-Headers", corsAllowHeaders)
	hdr.Set("Access-Control-Max-Age", "86400")
	w.WriteHeader(http.StatusNoContent)
}

// IsWriteMethod reports whether method modifies files.
func IsWriteMethod(method string) bool { return isWriteMethod(method) }

const (
	corsMethods       = "GET, HEAD, PUT, DELETE, OPTIONS, PROPFIND, PROPPATCH, MKCOL, COPY, MOVE, LOCK, UNLOCK"
	corsAllowHeaders  = "Authorization, Content-Type, Depth, Destination, Overwrite, Range, If, If-Match, If-None-Match, If-Modified-Since, If-Range, Lock-Token, Timeout"
	corsExposeHeaders = "ETag, Content-Range, Content-Length, Content-Disposition, Content-Type, DAV, Lock-Token, Location, Last-Modified, Accept-Ranges"
)

func isWriteMethod(m string) bool {
	switch m {
	case http.MethodPut, http.MethodDelete, methodMkcol, methodCopy, methodMove, methodProppatch, methodLock, methodUnlock:
		return true
	}
	return false
}

// cleanRequestPath validates and normalizes a decoded URL path. It returns the
// cleaned path (always starting with "/", without trailing slash except for
// "/"), whether the original had a trailing slash, and ok=false when the path
// must be rejected with 400.
func cleanRequestPath(p string) (clean string, trailingSlash, ok bool) {
	if len(p) > maxPathLen || strings.ContainsAny(p, "\x00\\") {
		return "", false, false
	}
	if p == "" {
		return "/", false, true
	}
	// Reject ".." segments outright instead of silently resolving them.
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return "", false, false
		}
	}
	trailingSlash = strings.HasSuffix(p, "/")
	if p[0] != '/' {
		p = "/" + p
	}
	clean = path.Clean(p)
	if len(clean) > maxPathLen {
		return "", false, false
	}
	return clean, trailingSlash, true
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.caps.EnableCORS {
		hdr := w.Header()
		hdr.Set("Access-Control-Allow-Origin", "*")
		hdr.Set("Access-Control-Expose-Headers", corsExposeHeaders)
		if IsCORSPreflight(r) {
			hdr.Set("Access-Control-Allow-Methods", corsMethods)
			hdr.Set("Access-Control-Allow-Headers", corsAllowHeaders)
			hdr.Set("Access-Control-Max-Age", "86400")
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	clean, slash, ok := cleanRequestPath(r.URL.Path)
	if !ok {
		httpStatus(w, http.StatusBadRequest)
		return
	}
	m, sub, found := h.resolve(clean)
	if !found {
		httpStatus(w, http.StatusNotFound)
		return
	}
	base := basePathFrom(r.Context())

	if m == nil { // virtual root
		h.serveVirtualRoot(w, r, base, slash)
		return
	}

	write := isWriteMethod(r.Method)
	if write {
		if status := h.authorizeWrite(r, m); status != 0 {
			httpStatus(w, status)
			return
		}
	}
	rel := relPath(sub)
	if err := m.check(rel); err != nil {
		httpError(w, err)
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		h.serveGet(w, r, m, sub, slash, base)
		return
	}
	switch r.Method {
	case http.MethodOptions, methodPropfind:
		// read methods handled by webdav
	case http.MethodPut, methodMkcol, http.MethodDelete:
		if rel == "." || (r.Method == http.MethodPut && slash) {
			httpStatus(w, http.StatusMethodNotAllowed)
			return
		}
	case methodCopy, methodMove:
		var ok bool
		if r, ok = h.prepareCopyMove(w, r, m, rel, base); !ok {
			return
		}
	case methodProppatch, methodLock, methodUnlock:
	default:
		w.Header().Set("Allow", corsMethods)
		httpStatus(w, http.StatusMethodNotAllowed)
		return
	}

	if r.Method == methodPropfind {
		var status int
		if r, status = normalizeDepth(r); status != 0 {
			httpStatus(w, status)
			return
		}
	}
	h.serveDAV(w, r, &webdav.Handler{FileSystem: m.fs, LockSystem: m.ls}, h.davPrefix(m, base), sub)
}

func (h *Handler) prepareCopyMove(w http.ResponseWriter, r *http.Request, m *mount, rel, base string) (*http.Request, bool) {
	if r.Method == methodMove && rel == "." {
		httpStatus(w, http.StatusForbidden)
		return nil, false
	}
	dst, status := h.destination(r, m, base)
	if status != 0 {
		httpStatus(w, status)
		return nil, false
	}
	drel := relPath(dst)
	if drel == "." || drel == rel || strings.HasPrefix(drel, rel+"/") || rel == "." {
		httpStatus(w, http.StatusForbidden)
		return nil, false
	}
	if err := m.check(drel); err != nil {
		httpError(w, err)
		return nil, false
	}
	r = r.Clone(r.Context())
	r.Header.Set("Destination", (&url.URL{Path: h.davPrefix(m, base) + dst}).EscapedPath())
	return r, true
}

// normalizeDepth rejects infinite-depth PROPFIND (RFC 4918 9.1 allows a 403)
// and treats a missing Depth header as 1 to bound work per request without
// mutating the caller's Request headers.
func normalizeDepth(r *http.Request) (*http.Request, int) {
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Depth"))) {
	case "":
		r2 := new(http.Request)
		*r2 = *r
		r2.Header = r.Header.Clone()
		r2.Header.Set("Depth", "1")
		return r2, 0
	case "0", "1":
		return r, 0
	case "infinity":
		return r, http.StatusForbidden
	default:
		return r, http.StatusBadRequest
	}
}

// serveDAV forwards r to wh with the request path rewritten to prefix+sub so
// webdav strips prefix and renders hrefs including it.
func (h *Handler) serveDAV(w http.ResponseWriter, r *http.Request, wh *webdav.Handler, prefix, sub string) {
	wh.Prefix = prefix
	r2 := new(http.Request)
	*r2 = *r
	u := *r.URL
	u.Path = prefix + sub
	u.RawPath = ""
	r2.URL = &u
	wh.ServeHTTP(w, r2)
}

func (h *Handler) davPrefix(m *mount, base string) string {
	if h.mountAtRoot {
		return base
	}
	return base + "/" + m.name
}

// resolve maps a cleaned request path to a mount and an in-mount path
// ("/..."). m == nil with found == true denotes the virtual root.
func (h *Handler) resolve(clean string) (m *mount, sub string, found bool) {
	if h.mountAtRoot {
		return h.mounts[0], clean, true
	}
	if clean == "/" {
		return nil, "/", true
	}
	name, rest, _ := strings.Cut(clean[1:], "/")
	m, ok := h.byName[name]
	if !ok {
		return nil, "", false
	}
	return m, "/" + rest, true
}

// relPath converts an in-mount path ("/a/b" or "/") to an os.Root relative
// name ("a/b" or ".").
func relPath(sub string) string {
	s := strings.TrimPrefix(path.Clean("/"+sub), "/")
	if s == "" {
		return "."
	}
	return s
}

func (h *Handler) authorizeWrite(r *http.Request, m *mount) int {
	if accessFrom(r.Context()) != AccessReadWrite || m.readOnly {
		return http.StatusForbidden
	}
	c := &h.caps
	switch r.Method {
	case http.MethodDelete:
		if !c.AllowDelete {
			return http.StatusForbidden
		}
	case methodMove:
		if !c.AllowUpload || !c.AllowDelete {
			return http.StatusForbidden
		}
	default:
		if !c.AllowUpload {
			return http.StatusForbidden
		}
	}
	return 0
}

// destination parses the Destination header of COPY/MOVE and returns the
// in-mount destination path. Cross-mount or foreign destinations yield 502.
func (h *Handler) destination(r *http.Request, src *mount, base string) (string, int) {
	hdr := r.Header.Get("Destination")
	if hdr == "" {
		return "", http.StatusBadRequest
	}
	u, err := url.Parse(hdr)
	if err != nil {
		return "", http.StatusBadRequest
	}
	if u.Host != "" && !sameHost(u.Host, r.Host) {
		return "", http.StatusBadGateway
	}
	p := u.Path
	if base != "" {
		rest, ok := strings.CutPrefix(p, base)
		if !ok || (rest != "" && rest[0] != '/') {
			return "", http.StatusBadGateway
		}
		p = rest
	}
	clean, _, ok := cleanRequestPath(p)
	if !ok {
		return "", http.StatusBadRequest
	}
	dm, sub, found := h.resolve(clean)
	if !found || dm == nil {
		return "", http.StatusBadGateway
	}
	if dm != src {
		return "", http.StatusBadGateway
	}
	if dm.readOnly {
		return "", http.StatusForbidden
	}
	return sub, 0
}

func (h *Handler) serveVirtualRoot(w http.ResponseWriter, r *http.Request, base string, slash bool) {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		h.serveVirtualGet(w, r, base, slash)
	case http.MethodOptions:
		w.Header().Set("Allow", "OPTIONS, GET, HEAD, PROPFIND")
		w.Header().Set("DAV", "1, 2")
		w.WriteHeader(http.StatusOK)
	case methodPropfind:
		var status int
		if r, status = normalizeDepth(r); status != 0 {
			httpStatus(w, status)
			return
		}
		h.serveDAV(w, r, &webdav.Handler{FileSystem: h.virtualFS, LockSystem: h.virtualLS}, base, "/")
	default:
		w.Header().Set("Allow", "OPTIONS, GET, HEAD, PROPFIND")
		httpStatus(w, http.StatusMethodNotAllowed)
	}
}

func splitHostPortLower(hostport string) (string, string) {
	if h, p, err := net.SplitHostPort(hostport); err == nil {
		return strings.ToLower(strings.TrimSuffix(h, ".")), p
	}
	return strings.ToLower(strings.TrimSuffix(hostport, ".")), ""
}

func sameHost(dstHost, reqHost string) bool {
	dh, dp := splitHostPortLower(dstHost)
	rh, rp := splitHostPortLower(reqHost)
	if dh != rh {
		return false
	}
	if dp == rp {
		return true
	}
	return (dp == "" && (rp == "80" || rp == "443")) || (rp == "" && (dp == "80" || dp == "443"))
}

func httpStatus(w http.ResponseWriter, status int) {
	http.Error(w, http.StatusText(status), status)
}

// httpError maps filesystem errors to HTTP status codes without leaking
// error details (which may contain paths).
func httpError(w http.ResponseWriter, err error) {
	err = mapErr(err)
	switch {
	case errors.Is(err, os.ErrNotExist):
		httpStatus(w, http.StatusNotFound)
	case errors.Is(err, os.ErrPermission):
		httpStatus(w, http.StatusForbidden)
	case errors.Is(err, os.ErrExist):
		httpStatus(w, http.StatusMethodNotAllowed)
	case errors.Is(err, os.ErrInvalid):
		httpStatus(w, http.StatusBadRequest)
	default:
		httpStatus(w, http.StatusInternalServerError)
	}
}
