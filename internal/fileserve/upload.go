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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultUploadTTL       = 24 * time.Hour
	defaultChunkMaxBytes   = 64 << 20 // 64 MiB suggested chunk ceiling
	uploadSweepMinInterval = 5 * time.Minute
	uploadMetaFilename     = "meta.json"
	uploadDataFilename     = "data"
	uploadIDBytes          = 16
)

var uploadIDRE = regexp.MustCompile(`^[0-9a-f]{32}$`)

type uploadMeta struct {
	Target         string    `json:"target"`
	ExpectedSize   int64     `json:"expectedSize"` // -1 when unknown
	ExpectedSHA256 string    `json:"expectedSHA256,omitempty"`
	Mode           string    `json:"mode,omitempty"`
	Mkdirs         bool      `json:"mkdirs,omitempty"`
	IfMatch        string    `json:"ifMatch,omitempty"`
	IfNoneMatch    string    `json:"ifNoneMatch,omitempty"`
	CreatedAt      time.Time `json:"createdAt"`
	ExpiresAt      time.Time `json:"expiresAt"`
}

// UploadInitRequest is the optional JSON body for POST /<file>?op=upload-init.
type UploadInitRequest struct {
	Size        *int64 `json:"size,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	Mode        string `json:"mode,omitempty"`
	Mkdirs      bool   `json:"mkdirs,omitempty"`
	IfMatch     string `json:"ifMatch,omitempty"`
	IfNoneMatch string `json:"ifNoneMatch,omitempty"`
}

// UploadSessionResponse is returned by upload-init, upload-part, and upload-status.
type UploadSessionResponse struct {
	ID            string    `json:"id"`
	Path          string    `json:"path"`
	Offset        int64     `json:"offset"`
	ExpectedSize  int64     `json:"expectedSize,omitempty"`
	ChunkMaxBytes int64     `json:"chunkMaxBytes,omitempty"`
	ExpiresAt     time.Time `json:"expiresAt"`
}

func (h *Handler) effectiveUploadTTL() time.Duration {
	if h.uploadTTL > 0 {
		return h.uploadTTL
	}
	return defaultUploadTTL
}

func validUploadID(id string) bool {
	return uploadIDRE.MatchString(id)
}

func uploadSessionDir(id string) string {
	return path.Join(uploadDirName, id)
}

func (m *mount) readUploadMeta(id string) (*uploadMeta, error) {
	f, err := m.root.Open(path.Join(uploadSessionDir(id), uploadMetaFilename))
	if err != nil {
		return nil, mapErr(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()
	var meta uploadMeta
	if err := json.NewDecoder(io.LimitReader(f, 64<<10)).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func (m *mount) writeUploadMeta(id string, meta *uploadMeta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	f, err := m.root.OpenFile(path.Join(uploadSessionDir(id), uploadMetaFilename), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return mapErr(err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		return mapErr(werr)
	}
	return mapErr(cerr)
}

func (m *mount) sweepExpiredUploads(now time.Time, ttl time.Duration) {
	last := m.lastSweep.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < uploadSweepMinInterval {
		return
	}
	if !m.lastSweep.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	d, err := m.root.Open(uploadDirName)
	if err != nil {
		return
	}
	names, err := d.Readdirnames(-1)
	_ = d.Close()
	if err != nil {
		return
	}
	for _, id := range names {
		if !validUploadID(id) {
			continue
		}
		expired := false
		if meta, err := m.readUploadMeta(id); err == nil {
			expired = !meta.ExpiresAt.IsZero() && now.After(meta.ExpiresAt)
		} else if fi, serr := m.root.Stat(uploadSessionDir(id)); serr == nil {
			// Unreadable metadata may belong to a session that is just being
			// created, so only its age makes it garbage.
			expired = now.Sub(fi.ModTime()) > ttl
		}
		if expired {
			_ = m.root.RemoveAll(uploadSessionDir(id))
		}
	}
}

func (h *Handler) serveUploadInit(w http.ResponseWriter, r *http.Request, m *mount, sub string, slash bool) {
	rel := relPath(sub)
	if rel == "." || slash {
		WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "cannot initialize upload on a directory")
		return
	}
	var req UploadInitRequest
	if r.Body != nil {
		if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBodyBytes)).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid JSON body")
			return
		}
	}
	expectedSize := int64(-1)
	if req.Size != nil {
		if *req.Size < 0 {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "size must be non-negative")
			return
		}
		expectedSize = *req.Size
	}
	var expectedSHA string
	if req.SHA256 != "" {
		sum, err := parseSHA256Hex(req.SHA256)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		expectedSHA = sum
	}
	modeStr := strings.TrimSpace(req.Mode)
	if modeStr == "" {
		modeStr = strings.TrimSpace(r.Header.Get("X-File-Mode"))
	}
	if modeStr != "" {
		mode, err := parseSafeMode(modeStr)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		modeStr = formatMode(mode)
	}
	ifMatch := req.IfMatch
	if ifMatch == "" {
		ifMatch = r.Header.Get("If-Match")
	}
	ifNoneMatch := req.IfNoneMatch
	if ifNoneMatch == "" {
		ifNoneMatch = r.Header.Get("If-None-Match")
	}
	mkdirs := req.Mkdirs || boolQuery(r, "mkdirs", false)

	if fi, err := m.root.Stat(rel); err == nil && fi.IsDir() {
		WriteError(w, http.StatusConflict, CodeAlreadyExists, "target is an existing directory")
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

	now := time.Now().UTC()
	m.sweepExpiredUploads(now, h.effectiveUploadTTL())

	if err := m.root.Mkdir(uploadDirName, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		httpError(w, err)
		return
	}
	id, err := randomHex(uploadIDBytes)
	if err != nil {
		WriteError(w, http.StatusInternalServerError, CodeInternalError, "cannot create upload id")
		return
	}
	sessDir := uploadSessionDir(id)
	if err := m.root.Mkdir(sessDir, 0o700); err != nil {
		httpError(w, err)
		return
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = m.root.RemoveAll(sessDir)
		}
	}()

	meta := &uploadMeta{
		Target:         rel,
		ExpectedSize:   expectedSize,
		ExpectedSHA256: expectedSHA,
		Mode:           modeStr,
		Mkdirs:         mkdirs,
		IfMatch:        ifMatch,
		IfNoneMatch:    ifNoneMatch,
		CreatedAt:      now,
		ExpiresAt:      now.Add(h.effectiveUploadTTL()),
	}
	if err := m.writeUploadMeta(id, meta); err != nil {
		httpError(w, err)
		return
	}
	df, err := m.root.OpenFile(path.Join(sessDir, uploadDataFilename), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		httpError(w, err)
		return
	}
	if err := df.Close(); err != nil {
		httpError(w, err)
		return
	}
	cleanup = false

	resp := UploadSessionResponse{
		ID:            id,
		Path:          externalDisplayPath(h, m, sub),
		Offset:        0,
		ChunkMaxBytes: defaultChunkMaxBytes,
		ExpiresAt:     meta.ExpiresAt,
	}
	if expectedSize >= 0 {
		resp.ExpectedSize = expectedSize
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (h *Handler) loadUploadSession(w http.ResponseWriter, r *http.Request, m *mount, rel string) (string, *uploadMeta, bool) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if !validUploadID(id) {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid upload id")
		return "", nil, false
	}
	meta, err := m.readUploadMeta(id)
	if err != nil {
		httpError(w, err)
		return "", nil, false
	}
	if meta.Target != rel {
		WriteError(w, http.StatusNotFound, CodeNotFound, "upload session not found for path")
		return "", nil, false
	}
	if !meta.ExpiresAt.IsZero() && time.Now().UTC().After(meta.ExpiresAt) {
		_ = m.root.RemoveAll(uploadSessionDir(id))
		WriteError(w, http.StatusNotFound, CodeNotFound, "upload session expired")
		return "", nil, false
	}
	return id, meta, true
}

func (h *Handler) serveUploadPart(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	id, meta, ok := h.loadUploadSession(w, r, m, rel)
	if !ok {
		return
	}
	rawOff := strings.TrimSpace(r.URL.Query().Get("offset"))
	offset, err := strconv.ParseInt(rawOff, 10, 64)
	if err != nil || offset < 0 {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid offset")
		return
	}
	var chunkSHA string
	if rawSHA := r.Header.Get("X-Checksum-SHA256"); rawSHA != "" {
		sum, err := parseSHA256Hex(rawSHA)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		chunkSHA = sum
	}

	unlock := m.locks.lock("upload:" + id)
	defer unlock()

	dataPath := path.Join(uploadSessionDir(id), uploadDataFilename)
	f, err := m.root.OpenFile(dataPath, os.O_RDWR, 0o600)
	if err != nil {
		httpError(w, err)
		return
	}
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()

	fi, err := f.Stat()
	if err != nil {
		httpError(w, err)
		return
	}
	curSize := fi.Size()
	if offset != curSize {
		writeOffsetError(w, curSize, "upload offset does not match server offset")
		return
	}
	if _, err := f.Seek(curSize, io.SeekStart); err != nil {
		httpError(w, err)
		return
	}

	var reader io.Reader = r.Body
	if meta.ExpectedSize >= 0 {
		remaining := meta.ExpectedSize - curSize
		if remaining < 0 {
			WriteError(w, http.StatusRequestEntityTooLarge, CodeLimitExceeded, "upload exceeds declared size")
			return
		}
		reader = io.LimitReader(r.Body, remaining+1)
	}
	hasher := sha256.New()
	bp := bufPool.Get().(*[]byte)
	n, copyErr := io.CopyBuffer(io.MultiWriter(writerOnly{f}, hasher), reader, *bp)
	bufPool.Put(bp)
	if copyErr != nil {
		_ = f.Truncate(curSize)
		httpError(w, copyErr)
		return
	}
	if meta.ExpectedSize >= 0 && curSize+n > meta.ExpectedSize {
		_ = f.Truncate(curSize)
		WriteError(w, http.StatusRequestEntityTooLarge, CodeLimitExceeded, "upload exceeds declared size")
		return
	}
	if chunkSHA != "" && hex.EncodeToString(hasher.Sum(nil)) != chunkSHA {
		_ = f.Truncate(curSize)
		WriteError(w, http.StatusUnprocessableEntity, CodeChecksumMismatch, "chunk sha256 mismatch")
		return
	}
	// Close before writing the HTTP response so network filesystems (e.g. NFSv3
	// close-to-open) flush all chunk bytes and surface writeback errors before
	// another replica handles the next chunk or upload-complete.
	closed = true
	if err := f.Close(); err != nil {
		httpError(w, err)
		return
	}

	resp := UploadSessionResponse{
		ID:        id,
		Path:      externalDisplayPath(h, m, sub),
		Offset:    curSize + n,
		ExpiresAt: meta.ExpiresAt,
	}
	if meta.ExpectedSize >= 0 {
		resp.ExpectedSize = meta.ExpectedSize
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) serveUploadStatus(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	id, meta, ok := h.loadUploadSession(w, r, m, rel)
	if !ok {
		return
	}
	dataPath := path.Join(uploadSessionDir(id), uploadDataFilename)
	fi, err := m.freshStat(dataPath)
	if err != nil {
		httpError(w, err)
		return
	}
	resp := UploadSessionResponse{
		ID:        id,
		Path:      externalDisplayPath(h, m, sub),
		Offset:    fi.Size(),
		ExpiresAt: meta.ExpiresAt,
	}
	if meta.ExpectedSize >= 0 {
		resp.ExpectedSize = meta.ExpectedSize
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) serveUploadComplete(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	id, meta, ok := h.loadUploadSession(w, r, m, rel)
	if !ok {
		return
	}
	unlock := m.locks.lock("upload:" + id)
	defer unlock()

	sessDir := uploadSessionDir(id)
	dataPath := path.Join(sessDir, uploadDataFilename)
	fi, err := m.freshStat(dataPath)
	if err != nil {
		httpError(w, err)
		return
	}
	if meta.ExpectedSize >= 0 && fi.Size() != meta.ExpectedSize {
		writeOffsetError(w, fi.Size(), "uploaded size does not match expected size")
		return
	}
	var gotSHA string
	maxChecksum := h.maxChecksumBytes
	if maxChecksum <= 0 {
		maxChecksum = defaultMaxChecksumBytes
	}
	if meta.ExpectedSHA256 != "" || fi.Size() <= maxChecksum || strings.EqualFold(r.URL.Query().Get("checksum"), "sha256") {
		var serr error
		gotSHA, serr = m.fileSHA256(dataPath, 0)
		if serr != nil {
			httpError(w, serr)
			return
		}
		if meta.ExpectedSHA256 != "" && gotSHA != meta.ExpectedSHA256 {
			WriteError(w, http.StatusUnprocessableEntity, CodeChecksumMismatch, "sha256 checksum mismatch")
			return
		}
	}
	defer m.targetLock(rel)()
	if err := m.checkPreconditions(rel, meta.IfMatch, meta.IfNoneMatch); err != nil {
		if errors.Is(err, errPreconditionFailed) {
			WriteError(w, http.StatusPreconditionFailed, CodePreconditionFailed, "precondition failed")
			return
		}
		httpError(w, err)
		return
	}

	if meta.Mkdirs {
		if parent := path.Dir(rel); parent != "." {
			if err := m.mkdirAll(parent); err != nil {
				httpError(w, err)
				return
			}
		}
	}
	perm := fs.FileMode(0o644)
	if existing, err := m.root.Stat(rel); err == nil {
		if existing.IsDir() {
			WriteError(w, http.StatusConflict, CodeAlreadyExists, "target is an existing directory")
			return
		}
		perm = existing.Mode().Perm()
	}
	if meta.Mode != "" {
		if parsed, err := parseSafeMode(meta.Mode); err == nil {
			perm = parsed
		}
	}
	if err := m.root.Chmod(dataPath, perm); err != nil {
		httpError(w, err)
		return
	}
	if err := m.root.Rename(dataPath, rel); err != nil {
		httpError(w, err)
		return
	}
	_ = m.root.RemoveAll(sessDir)

	finalInfo, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	etag := etagFor(finalInfo)
	w.Header().Set("ETag", etag)
	w.Header().Set("X-Checksum-SHA256", gotSHA)
	writeJSON(w, http.StatusOK, WriteResponse{
		Path:    externalDisplayPath(h, m, sub),
		Size:    finalInfo.Size(),
		Mode:    formatMode(finalInfo.Mode()),
		ModTime: finalInfo.ModTime().UTC(),
		ETag:    etag,
		SHA256:  gotSHA,
	})
}

type uploadAbortResponse struct {
	Aborted bool `json:"aborted"`
}

func (h *Handler) serveUploadAbort(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	id, _, ok := h.loadUploadSession(w, r, m, rel)
	if !ok {
		return
	}
	unlock := m.locks.lock("upload:" + id)
	defer unlock()
	if err := m.root.RemoveAll(uploadSessionDir(id)); err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, uploadAbortResponse{Aborted: true})
}
