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

// Package fileserve is a kernel-sandboxed HTTP + JSON file server engine.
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
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// HeaderProxyAuthorization carries fileserver credentials when requests pass
// through a proxy (such as the Kubernetes API server Service proxy) that owns
// and strips the standard Authorization header.
const HeaderProxyAuthorization = "X-Fileserver-Authorization"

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
	// listings, search, archive and direct access (returns 404).
	Hidden []string
}

// Options configures a Handler.
type Options struct {
	Mounts           []Mount
	Caps             Capabilities
	CORS             CORSConfig
	MaxChecksumBytes int64
	MaxExtractFiles  int
	MaxExtractBytes  int64
	UploadTTL        time.Duration
}

// Access is the caller's authorization level, decided by the router before
// calling ServeHTTP.
type Access int

const (
	// AccessReadOnly permits only read requests.
	AccessReadOnly Access = iota
	// AccessReadWrite permits write requests subject to Capabilities and mount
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
// "/files/ns/name") used when rendering HTML links and Location headers.
// Request paths passed to ServeHTTP are already stripped.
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
	maxPathLen    = 4096
	maxNameLength = 253
	opArchive     = "archive"
	opExtract     = "extract"
)

var mountNameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

// Handler serves files over HTTP + JSON for a fixed set of mounts.
type Handler struct {
	caps             Capabilities
	cors             CORSConfig
	mounts           []*mount
	byName           map[string]*mount
	mountAtRoot      bool
	maxChecksumBytes int64
	maxExtractFiles  int
	maxExtractBytes  int64
	uploadTTL        time.Duration
}

type mount struct {
	name      string
	readOnly  bool
	root      *os.Root
	caps      *Capabilities
	locks     keyedLocks
	lastSweep atomic.Int64
}

type keyedLocks struct {
	mu sync.Mutex
	m  map[string]*refLock
}

type refLock struct {
	mu   sync.Mutex
	refs int
}

func (kl *keyedLocks) lock(key string) func() {
	kl.mu.Lock()
	if kl.m == nil {
		kl.m = make(map[string]*refLock)
	}
	rl := kl.m[key]
	if rl == nil {
		rl = &refLock{}
		kl.m[key] = rl
	}
	rl.refs++
	kl.mu.Unlock()
	rl.mu.Lock()
	return func() {
		rl.mu.Unlock()
		kl.mu.Lock()
		rl.refs--
		if rl.refs == 0 {
			delete(kl.m, key)
		}
		kl.mu.Unlock()
	}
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
		caps:             opts.Caps,
		cors:             opts.CORS,
		byName:           make(map[string]*mount, len(opts.Mounts)),
		maxChecksumBytes: opts.MaxChecksumBytes,
		maxExtractFiles:  opts.MaxExtractFiles,
		maxExtractBytes:  opts.MaxExtractBytes,
		uploadTTL:        opts.UploadTTL,
	}
	h.caps.Hidden = append([]string(nil), opts.Caps.Hidden...)
	h.cors.AllowedOrigins = append([]string(nil), opts.CORS.AllowedOrigins...)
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
		}
		h.mounts = append(h.mounts, mt)
		h.byName[m.Name] = mt
	}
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

// IsReadRequest reports whether r is a read-only request that does not mutate
// files or inspect active write upload sessions.
func IsReadRequest(r *http.Request) bool {
	op := r.URL.Query().Get("op")
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return op != "upload-status"
	case http.MethodOptions:
		return true
	case http.MethodPost:
		return op == opArchive
	default:
		return false
	}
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
		if IsCORSPreflight(r) {
			WriteCORSPreflight(w, r, h.cors)
			return
		}
		ApplyCORS(w, r, h.cors)
	}

	clean, slash, ok := cleanRequestPath(r.URL.Path)
	if !ok {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid path")
		return
	}
	m, sub, found := h.resolve(clean)
	if !found {
		WriteError(w, http.StatusNotFound, CodeNotFound, "not found")
		return
	}
	base := basePathFrom(r.Context())

	if m == nil {
		h.serveVirtualRoot(w, r, base, slash)
		return
	}

	op := r.URL.Query().Get("op")
	if !IsReadRequest(r) {
		if status, code, msg := h.authorizeWrite(r, m, op); status != 0 {
			WriteError(w, status, code, msg)
			return
		}
	}
	rel := relPath(sub)
	if err := m.check(rel); err != nil {
		httpError(w, err)
		return
	}

	switch r.Method {
	case http.MethodOptions:
		w.Header().Set("Allow", corsMethods)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet, http.MethodHead:
		h.serveMountRead(w, r, m, sub, slash, base, op)
	case http.MethodPut:
		h.serveMountPut(w, r, m, sub, slash, op)
	case http.MethodPost:
		h.serveMountPost(w, r, m, sub, slash, base, op)
	case http.MethodPatch:
		h.serveMountPatch(w, r, m, sub, slash, op)
	case http.MethodDelete:
		h.serveMountDelete(w, r, m, sub, op)
	default:
		w.Header().Set("Allow", corsMethods)
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) serveMountRead(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool, base, op string) {
	switch op {
	case "":
		h.serveGet(w, r, m, sub, slash, base)
	case "stat":
		h.serveStat(w, r, m, sub)
	case opArchive:
		h.serveArchiveGet(w, r, m, sub)
	case "upload-status":
		h.serveUploadStatus(w, r, m, sub)
	default:
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
	}
}

func (h *Handler) serveMountPut(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool, op string) {
	switch op {
	case "":
		h.servePut(w, r, m, sub, slash)
	case "upload-part":
		h.serveUploadPart(w, r, m, sub)
	default:
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
	}
}

func (h *Handler) serveMountPost(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool, base, op string) {
	switch op {
	case opArchive:
		h.serveArchivePost(w, r, m, sub)
	case "mkdir":
		h.serveMkdir(w, r, m, sub)
	case "move":
		h.serveMove(w, r, m, sub, base)
	case "copy":
		h.serveCopy(w, r, m, sub, base)
	case opExtract:
		h.serveExtract(w, r, m, sub)
	case "upload-init":
		h.serveUploadInit(w, r, m, sub, slash)
	case "upload-complete":
		h.serveUploadComplete(w, r, m, sub)
	default:
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
	}
}

func (h *Handler) serveMountPatch(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool, op string) {
	switch op {
	case "chmod":
		h.serveChmod(w, r, m, sub)
	case "append":
		h.serveAppend(w, r, m, sub, slash)
	default:
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
	}
}

func (h *Handler) serveMountDelete(w http.ResponseWriter, r *http.Request, m *mount, sub, op string) {
	switch op {
	case "":
		h.serveDelete(w, r, m, sub)
	case "upload-abort":
		h.serveUploadAbort(w, r, m, sub)
	default:
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
	}
}

func (h *Handler) mountPrefix(m *mount, base string) string {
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

func (h *Handler) authorizeWrite(r *http.Request, m *mount, op string) (int, string, string) {
	if accessFrom(r.Context()) != AccessReadWrite || m.readOnly {
		return http.StatusForbidden, CodeForbidden, "read-only access"
	}
	c := &h.caps
	switch {
	case r.Method == http.MethodDelete && op == "":
		if !c.AllowDelete {
			return http.StatusForbidden, CodeForbidden, "delete is disabled"
		}
	case r.Method == http.MethodPost && op == "move":
		if !c.AllowUpload || !c.AllowDelete {
			return http.StatusForbidden, CodeForbidden, "move requires upload and delete capabilities"
		}
	default:
		if !c.AllowUpload {
			return http.StatusForbidden, CodeForbidden, "upload is disabled"
		}
	}
	return 0, "", ""
}

func (h *Handler) serveVirtualRoot(w http.ResponseWriter, r *http.Request, base string, slash bool) {
	op := r.URL.Query().Get("op")
	switch r.Method {
	case http.MethodOptions:
		w.Header().Set("Allow", "GET, HEAD, POST, OPTIONS")
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet, http.MethodHead:
		switch op {
		case "":
			h.serveVirtualGet(w, r, base, slash)
		case "stat":
			h.serveVirtualStat(w, r)
		case opArchive:
			h.serveVirtualArchiveGet(w, r)
		default:
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unknown operation")
		}
	case http.MethodPost:
		if op == opArchive {
			h.serveVirtualArchivePost(w, r)
			return
		}
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "virtual root is read-only")
	default:
		w.Header().Set("Allow", "GET, HEAD, POST, OPTIONS")
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "virtual root is read-only")
	}
}
