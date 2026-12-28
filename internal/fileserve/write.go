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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

const (
	maxControlBodyBytes = 1 << 20 // 1 MiB for JSON control bodies
	maxCopyFiles        = 50000
	maxCopyBytes        = 50 << 30
)

// WriteResponse is returned by PUT, upload-complete, and PATCH ?op=append.
type WriteResponse struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	Mode    string    `json:"mode"`
	ModTime time.Time `json:"modTime"`
	ETag    string    `json:"etag"`
	SHA256  string    `json:"sha256,omitempty"`
}

func boolQuery(r *http.Request, key string, def bool) bool {
	if !r.URL.Query().Has(key) {
		return def
	}
	v := strings.ToLower(strings.TrimSpace(r.URL.Query().Get(key)))
	switch v {
	case "", "1", "true", "yes":
		return true
	case "0", "false", "no":
		return false
	default:
		return def
	}
}

func (h *Handler) servePut(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool) {
	rel := relPath(sub)
	if rel == "." || slash {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot PUT to a directory")
		return
	}
	var desiredMode fs.FileMode
	hasMode := false
	if rawMode := r.Header.Get("X-File-Mode"); rawMode != "" {
		mode, err := parseSafeMode(rawMode)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		desiredMode = mode
		hasMode = true
	}
	var expectedSHA string
	if rawSHA := r.Header.Get("X-Checksum-SHA256"); rawSHA != "" {
		sum, err := parseSHA256Hex(rawSHA)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		expectedSHA = sum
	}
	ifMatch := r.Header.Get("If-Match")
	ifNoneMatch := r.Header.Get("If-None-Match")

	if boolQuery(r, "mkdirs", false) {
		if parent := path.Dir(rel); parent != "." {
			if err := m.mkdirAll(parent); err != nil {
				httpError(w, err)
				return
			}
		}
	}

	var existed bool
	perm := fs.FileMode(0o644)
	if fi, err := m.root.Stat(rel); err == nil {
		if fi.IsDir() {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "target is an existing directory")
			return
		}
		existed = true
		perm = fi.Mode().Perm()
	} else if !errors.Is(mapErr(err), fs.ErrNotExist) {
		httpError(w, err)
		return
	}
	if hasMode {
		perm = desiredMode
	}
	if err := m.checkPreconditions(rel, ifMatch, ifNoneMatch); err != nil {
		if errors.Is(err, errPreconditionFailed) {
			WriteError(w, http.StatusPreconditionFailed, CodePreconditionFailed, "precondition failed")
			return
		}
		httpError(w, err)
		return
	}

	rnd, err := randomHex(8)
	if err != nil {
		WriteError(w, http.StatusInternalServerError, CodeInternalError, "cannot allocate temporary file")
		return
	}
	tmp := path.Join(path.Dir(rel), tmpPrefix+rnd)
	f, err := m.root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		httpError(w, err)
		return
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = m.root.Remove(tmp)
		}
	}()

	hasher := sha256.New()
	bp := bufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(io.MultiWriter(writerOnly{f}, hasher), r.Body, *bp)
	bufPool.Put(bp)
	if copyErr != nil {
		_ = f.Close()
		httpError(w, copyErr)
		return
	}
	if hasMode {
		if err := f.Chmod(perm); err != nil {
			_ = f.Close()
			httpError(w, err)
			return
		}
	}
	if err := f.Close(); err != nil {
		httpError(w, err)
		return
	}

	gotSHA := hex.EncodeToString(hasher.Sum(nil))
	if expectedSHA != "" && gotSHA != expectedSHA {
		WriteError(w, http.StatusUnprocessableEntity, CodeChecksumMismatch, "sha256 checksum mismatch")
		return
	}
	if err := m.checkPreconditions(rel, ifMatch, ifNoneMatch); err != nil {
		if errors.Is(err, errPreconditionFailed) {
			WriteError(w, http.StatusPreconditionFailed, CodePreconditionFailed, "precondition failed")
			return
		}
		httpError(w, err)
		return
	}
	if err := m.root.Rename(tmp, rel); err != nil {
		httpError(w, err)
		return
	}
	cleanup = false

	fi, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	etag := etagFor(fi)
	w.Header().Set("ETag", etag)
	w.Header().Set("X-Checksum-SHA256", gotSHA)
	status := http.StatusCreated
	if existed {
		status = http.StatusOK
	}
	writeJSON(w, status, WriteResponse{
		Path:    externalDisplayPath(h, m, sub),
		Size:    fi.Size(),
		Mode:    formatMode(fi.Mode()),
		ModTime: fi.ModTime().UTC(),
		ETag:    etag,
		SHA256:  gotSHA,
	})
}

type mkdirResponse struct {
	Path    string    `json:"path"`
	IsDir   bool      `json:"isDir"`
	ModTime time.Time `json:"modTime"`
}

func (h *Handler) serveMkdir(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	parents := boolQuery(r, "parents", true)
	if rel == "." {
		if parents {
			fi, err := m.root.Stat(".")
			if err != nil {
				httpError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, mkdirResponse{Path: externalDisplayPath(h, m, sub), IsDir: true, ModTime: fi.ModTime().UTC()})
			return
		}
		WriteError(w, http.StatusConflict, CodeAlreadyExists, "directory already exists")
		return
	}
	existedDir := false
	if fi, err := m.root.Stat(rel); err == nil {
		if !fi.IsDir() {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "a non-directory exists at target path")
			return
		}
		if !parents {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "directory already exists")
			return
		}
		existedDir = true
	} else if !errors.Is(mapErr(err), fs.ErrNotExist) {
		httpError(w, err)
		return
	}

	if !existedDir {
		if parents {
			if err := m.mkdirAll(rel); err != nil {
				httpError(w, err)
				return
			}
		} else {
			if err := m.root.Mkdir(rel, 0o755); err != nil {
				httpError(w, err)
				return
			}
		}
	}
	fi, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	status := http.StatusCreated
	if existedDir {
		status = http.StatusOK
	}
	writeJSON(w, status, mkdirResponse{
		Path:    externalDisplayPath(h, m, sub),
		IsDir:   true,
		ModTime: fi.ModTime().UTC(),
	})
}

type moveCopyRequest struct {
	Destination string `json:"destination"`
	Overwrite   *bool  `json:"overwrite,omitempty"`
	Mkdirs      *bool  `json:"mkdirs,omitempty"`
}

type moveCopyResponse struct {
	From string `json:"from"`
	To   string `json:"to"`
}

func (h *Handler) parseMoveCopyTarget(r *http.Request, src *mount, base string) (dstSub string, overwrite, mkdirs bool, status int, code, msg string) {
	overwrite = boolQuery(r, "overwrite", false)
	mkdirs = boolQuery(r, "mkdirs", false)
	rawDst := strings.TrimSpace(r.Header.Get("X-Destination"))
	if rawDst == "" && r.Body != nil {
		var req moveCopyRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBodyBytes)).Decode(&req); err == nil {
			rawDst = strings.TrimSpace(req.Destination)
			if req.Overwrite != nil {
				overwrite = *req.Overwrite
			}
			if req.Mkdirs != nil {
				mkdirs = *req.Mkdirs
			}
		}
	}
	if rawDst == "" {
		return "", false, false, http.StatusBadRequest, CodeInvalidArgument, "missing X-Destination header or destination field"
	}
	p := rawDst
	if strings.Contains(rawDst, "://") {
		u, err := url.Parse(rawDst)
		if err != nil {
			return "", false, false, http.StatusBadRequest, CodeInvalidArgument, "invalid destination URL"
		}
		if u.Host != "" && !sameHost(u.Host, r.Host) {
			return "", false, false, http.StatusBadRequest, CodeCrossMountUnsupported, "cross-host destination is not allowed"
		}
		p = u.Path
	}
	if base != "" {
		if rest, ok := strings.CutPrefix(p, base); ok && (rest == "" || rest[0] == '/') {
			p = rest
		}
	}
	clean, _, ok := cleanRequestPath(p)
	if !ok {
		return "", false, false, http.StatusBadRequest, CodeInvalidArgument, "invalid destination path"
	}
	dm, sub, found := h.resolve(clean)
	if !found || dm == nil {
		return "", false, false, http.StatusBadRequest, CodeCrossMountUnsupported, "destination mount not found"
	}
	if dm != src {
		return "", false, false, http.StatusBadRequest, CodeCrossMountUnsupported, "cross-mount move/copy is not supported"
	}
	if dm.readOnly {
		return "", false, false, http.StatusForbidden, CodeForbidden, "destination mount is read-only"
	}
	return sub, overwrite, mkdirs, 0, "", ""
}

func (h *Handler) serveMove(w http.ResponseWriter, r *http.Request, m *mount, sub, base string) {
	rel := relPath(sub)
	if rel == "." {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot move mount root")
		return
	}
	dstSub, overwrite, mkdirs, status, code, msg := h.parseMoveCopyTarget(r, m, base)
	if status != 0 {
		WriteError(w, status, code, msg)
		return
	}
	drel := relPath(dstSub)
	if drel == "." || drel == rel || strings.HasPrefix(drel, rel+"/") {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid move destination")
		return
	}
	if err := m.check(drel); err != nil {
		httpError(w, err)
		return
	}
	srcInfo, err := m.root.Lstat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	if dstInfo, derr := m.root.Lstat(drel); derr == nil {
		if !overwrite {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "destination already exists")
			return
		}
		if dstInfo.IsDir() != srcInfo.IsDir() || dstInfo.IsDir() {
			if err := m.root.RemoveAll(drel); err != nil {
				httpError(w, err)
				return
			}
		}
	} else if !errors.Is(mapErr(derr), fs.ErrNotExist) {
		httpError(w, derr)
		return
	}
	if mkdirs {
		if parent := path.Dir(drel); parent != "." {
			if err := m.mkdirAll(parent); err != nil {
				httpError(w, err)
				return
			}
		}
	}
	if err := m.root.Rename(rel, drel); err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, moveCopyResponse{
		From: externalDisplayPath(h, m, sub),
		To:   externalDisplayPath(h, m, dstSub),
	})
}

func (h *Handler) serveCopy(w http.ResponseWriter, r *http.Request, m *mount, sub, base string) {
	rel := relPath(sub)
	if rel == "." {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot copy mount root")
		return
	}
	dstSub, overwrite, mkdirs, status, code, msg := h.parseMoveCopyTarget(r, m, base)
	if status != 0 {
		WriteError(w, status, code, msg)
		return
	}
	drel := relPath(dstSub)
	if drel == "." || drel == rel || strings.HasPrefix(drel, rel+"/") {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid copy destination")
		return
	}
	if err := m.check(drel); err != nil {
		httpError(w, err)
		return
	}
	srcInfo, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	if _, derr := m.root.Lstat(drel); derr == nil {
		if !overwrite {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "destination already exists")
			return
		}
		if !h.caps.AllowDelete {
			WriteError(w, http.StatusForbidden, CodeForbidden, "overwrite requires delete capability")
			return
		}
		if err := m.root.RemoveAll(drel); err != nil {
			httpError(w, err)
			return
		}
	} else if !errors.Is(mapErr(derr), fs.ErrNotExist) {
		httpError(w, derr)
		return
	}
	if mkdirs {
		if parent := path.Dir(drel); parent != "." {
			if err := m.mkdirAll(parent); err != nil {
				httpError(w, err)
				return
			}
		}
	}
	if !srcInfo.IsDir() {
		if !srcInfo.Mode().IsRegular() {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "only regular files and directories can be copied")
			return
		}
		if err := m.copyRegularFile(rel, drel, srcInfo.Mode().Perm()); err != nil {
			httpError(w, err)
			return
		}
	} else {
		if err := m.copyDir(r.Context(), rel, drel); err != nil {
			if errors.Is(err, errExtractLimit) {
				WriteError(w, http.StatusRequestEntityTooLarge, CodeLimitExceeded, "copy exceeds size or file count limit")
				return
			}
			httpError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, moveCopyResponse{
		From: externalDisplayPath(h, m, sub),
		To:   externalDisplayPath(h, m, dstSub),
	})
}

func (m *mount) copyDir(ctx context.Context, rel, drel string) error {
	var copiedFiles int
	var copiedBytes int64
	return fs.WalkDir(m.root.FS(), rel, func(p string, d fs.DirEntry, werr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if werr != nil {
			return werr
		}
		if p != rel && m.isHiddenName(d.Name()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		targetRel := drel
		if p != rel {
			targetRel = path.Join(drel, strings.TrimPrefix(p, rel+"/"))
		}
		if d.IsDir() {
			if err := m.root.Mkdir(targetRel, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return nil
			}
			if err := m.check(p); err != nil {
				return nil
			}
		} else if !d.Type().IsRegular() {
			return nil
		}
		fi, err := m.root.Stat(p)
		if err != nil || !fi.Mode().IsRegular() {
			return nil
		}
		copiedFiles++
		copiedBytes += fi.Size()
		if copiedFiles > maxCopyFiles || copiedBytes > maxCopyBytes {
			return errExtractLimit
		}
		return m.copyRegularFile(p, targetRel, fi.Mode().Perm())
	})
}

func (m *mount) copyRegularFile(srcRel, dstRel string, perm fs.FileMode) error {
	in, err := m.root.Open(srcRel)
	if err != nil {
		return mapErr(err)
	}
	defer func() { _ = in.Close() }()
	rnd, err := randomHex(8)
	if err != nil {
		return err
	}
	tmp := path.Join(path.Dir(dstRel), tmpPrefix+rnd)
	out, err := m.root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm&0o777)
	if err != nil {
		return mapErr(err)
	}
	bp := bufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(writerOnly{out}, in, *bp)
	bufPool.Put(bp)
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		_ = m.root.Remove(tmp)
		if copyErr != nil {
			return mapErr(copyErr)
		}
		return mapErr(closeErr)
	}
	if err := m.root.Rename(tmp, dstRel); err != nil {
		_ = m.root.Remove(tmp)
		return mapErr(err)
	}
	return nil
}

type chmodRequest struct {
	Mode string `json:"mode"`
}

type chmodResponse struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
}

func (h *Handler) serveChmod(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	if rel == "." {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot chmod mount root")
		return
	}
	var req chmodRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBodyBytes)).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid JSON body")
		return
	}
	mode, err := parseSafeMode(req.Mode)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	fi, err := m.root.Lstat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	if !fi.Mode().IsRegular() {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "chmod is only supported for regular files")
		return
	}
	if err := m.root.Chmod(rel, mode); err != nil {
		httpError(w, err)
		return
	}
	fi, err = m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, chmodResponse{
		Path: externalDisplayPath(h, m, sub),
		Mode: formatMode(fi.Mode()),
	})
}

func (h *Handler) serveAppend(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool) {
	rel := relPath(sub)
	if rel == "." || slash {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot append to a directory")
		return
	}
	unlock := m.locks.lock("append:" + rel)
	defer unlock()

	hasExpectedOffset := false
	var expectedOffset int64
	if raw := strings.TrimSpace(r.Header.Get("X-Expected-Offset")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid X-Expected-Offset")
			return
		}
		hasExpectedOffset = true
		expectedOffset = n
	}
	ifMatch := r.Header.Get("If-Match")
	ifNoneMatch := r.Header.Get("If-None-Match")
	if err := m.checkPreconditions(rel, ifMatch, ifNoneMatch); err != nil {
		if errors.Is(err, errPreconditionFailed) {
			WriteError(w, http.StatusPreconditionFailed, CodePreconditionFailed, "precondition failed")
			return
		}
		httpError(w, err)
		return
	}

	var origSize int64
	fi, err := m.root.Stat(rel)
	if err == nil {
		if !fi.Mode().IsRegular() {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "target is not a regular file")
			return
		}
		origSize = fi.Size()
		if hasExpectedOffset && origSize != expectedOffset {
			writeOffsetError(w, origSize, "expected offset does not match current file size")
			return
		}
	} else if errors.Is(mapErr(err), fs.ErrNotExist) {
		if hasExpectedOffset && expectedOffset != 0 {
			writeOffsetError(w, 0, "expected offset does not match current file size")
			return
		}
		if boolQuery(r, "mkdirs", false) {
			if parent := path.Dir(rel); parent != "." {
				if err := m.mkdirAll(parent); err != nil {
					httpError(w, err)
					return
				}
			}
		}
	} else {
		httpError(w, err)
		return
	}

	f, err := m.root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		httpError(w, err)
		return
	}
	bp := bufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(writerOnly{f}, r.Body, *bp)
	bufPool.Put(bp)
	if copyErr != nil {
		_ = f.Truncate(origSize)
		_ = f.Close()
		httpError(w, copyErr)
		return
	}
	if err := f.Close(); err != nil {
		httpError(w, err)
		return
	}
	fi, err = m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	etag := etagFor(fi)
	w.Header().Set("ETag", etag)
	writeJSON(w, http.StatusOK, WriteResponse{
		Path:    externalDisplayPath(h, m, sub),
		Size:    fi.Size(),
		Mode:    formatMode(fi.Mode()),
		ModTime: fi.ModTime().UTC(),
		ETag:    etag,
	})
}

type deleteResponse struct {
	Deleted string `json:"deleted"`
}

func (h *Handler) serveDelete(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	if rel == "." {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot delete mount root")
		return
	}
	fi, err := m.root.Lstat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	if fi.IsDir() {
		if boolQuery(r, "recursive", false) {
			if err := m.root.RemoveAll(rel); err != nil {
				httpError(w, err)
				return
			}
		} else {
			d, err := m.root.Open(rel)
			if err != nil {
				httpError(w, err)
				return
			}
			names, rerr := d.Readdirnames(1)
			_ = d.Close()
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				httpError(w, rerr)
				return
			}
			if len(names) > 0 {
				WriteError(w, http.StatusConflict, CodeDirNotEmpty, "directory is not empty; pass recursive=1 to delete")
				return
			}
			if err := m.root.Remove(rel); err != nil {
				httpError(w, err)
				return
			}
		}
	} else {
		if err := m.root.Remove(rel); err != nil {
			httpError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, deleteResponse{Deleted: externalDisplayPath(h, m, sub)})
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
