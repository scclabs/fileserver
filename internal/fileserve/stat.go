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
	"errors"
	"net/http"
	"path"
	"strings"
	"time"
)

const defaultMaxChecksumBytes = 1 << 30 // 1 GiB

// FSStats reports filesystem capacity of a mount root.
type FSStats struct {
	TotalBytes uint64 `json:"totalBytes"`
	FreeBytes  uint64 `json:"freeBytes"`
	AvailBytes uint64 `json:"availBytes"`
}

// StatResponse is returned by GET /<path>?op=stat.
type StatResponse struct {
	Name    string    `json:"name"`
	Path    string    `json:"path"`
	IsDir   bool      `json:"isDir"`
	Size    int64     `json:"size"`
	Mode    string    `json:"mode"`
	ModTime time.Time `json:"modTime"`
	ETag    string    `json:"etag,omitempty"`
	SHA256  string    `json:"sha256,omitempty"`
	FS      *FSStats  `json:"fs,omitempty"`
}

func (h *Handler) serveStat(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	rel := relPath(sub)
	fi, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	if !fi.IsDir() && !fi.Mode().IsRegular() {
		WriteError(w, http.StatusNotFound, CodeNotFound, "not found")
		return
	}
	name := fi.Name()
	if rel == "." {
		name = m.name
		if name == "" {
			name = "/"
		}
	}
	displayPath := sub
	if !h.mountAtRoot {
		if sub == "/" {
			displayPath = "/" + m.name
		} else {
			displayPath = "/" + m.name + sub
		}
	}
	resp := StatResponse{
		Name:    name,
		Path:    displayPath,
		IsDir:   fi.IsDir(),
		Mode:    formatMode(fi.Mode()),
		ModTime: fi.ModTime().UTC(),
	}
	if !fi.IsDir() {
		resp.Size = fi.Size()
		resp.ETag = etagFor(fi)
	}
	if fsStats, err := mountStatFS(m.root); err == nil {
		resp.FS = fsStats
	}
	if cs := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("checksum"))); cs != "" {
		if cs != "sha256" {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "unsupported checksum algorithm (expected sha256)")
			return
		}
		if fi.IsDir() {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "checksum is only supported for regular files")
			return
		}
		maxBytes := h.maxChecksumBytes
		if maxBytes <= 0 {
			maxBytes = defaultMaxChecksumBytes
		}
		sum, err := m.fileSHA256(rel, maxBytes)
		if err != nil {
			if errors.Is(err, errFileTooLarge) {
				WriteError(w, http.StatusRequestEntityTooLarge, CodeFileTooLarge, "file exceeds checksum size limit")
				return
			}
			httpError(w, err)
			return
		}
		resp.SHA256 = sum
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if resp.ETag != "" {
			w.Header().Set("ETag", resp.ETag)
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) serveVirtualStat(w http.ResponseWriter, r *http.Request) {
	resp := StatResponse{
		Name:    "/",
		Path:    "/",
		IsDir:   true,
		Mode:    "0555",
		ModTime: time.Time{},
	}
	if len(h.mounts) == 1 {
		if fsStats, err := mountStatFS(h.mounts[0].root); err == nil {
			resp.FS = fsStats
		}
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func externalDisplayPath(h *Handler, m *mount, sub string) string {
	clean := path.Clean("/" + sub)
	if h.mountAtRoot {
		return clean
	}
	if clean == "/" {
		return "/" + m.name
	}
	return "/" + m.name + clean
}
