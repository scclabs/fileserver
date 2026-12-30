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
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
)

const (
	defaultMaxExtractFiles = 50000
	defaultMaxExtractBytes = 50 << 30 // 50 GiB
	maxExtractDepth        = 64
	maxArchiveSelectPaths  = 1000
	maxStripComponents     = 32
)

var (
	errExtractLimit        = errors.New("extract limit exceeded")
	errInvalidArchiveEntry = errors.New("invalid archive entry")
)

type archiveFormat string

const (
	archiveZip   archiveFormat = "zip"
	archiveTar   archiveFormat = "tar"
	archiveTarGz archiveFormat = "tar.gz"
)

func parseDownloadArchiveFormat(r *http.Request) (archiveFormat, error) {
	raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get(opArchive)))
	if raw == "" {
		return archiveZip, nil
	}
	switch raw {
	case "zip":
		return archiveZip, nil
	case "tar.gz", "tgz":
		return archiveTarGz, nil
	default:
		return "", fmt.Errorf("unsupported archive format %q (expected zip or tar.gz)", raw)
	}
}

func parseExtractArchiveFormat(r *http.Request) (archiveFormat, error) {
	raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get(opArchive)))
	switch raw {
	case "", "tar.gz", "tgz":
		return archiveTarGz, nil
	case "tar":
		return archiveTar, nil
	case "zip":
		return archiveZip, nil
	default:
		return "", fmt.Errorf("unsupported archive format %q (expected tar, tar.gz, or zip)", raw)
	}
}

type archiveSource struct {
	m      *mount
	rel    string
	prefix string
}

func (h *Handler) serveArchiveGet(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	if !h.caps.AllowArchive {
		WriteError(w, http.StatusForbidden, CodeForbidden, "archive is disabled")
		return
	}
	format, err := parseDownloadArchiveFormat(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	rel := relPath(sub)
	fi, err := m.root.Stat(rel)
	if err != nil {
		httpError(w, err)
		return
	}
	name := m.name
	if rel != "." {
		name = path.Base(rel)
	}
	if name == "" {
		name = opArchive
	}
	prefix := ""
	if !fi.IsDir() {
		prefix = path.Base(rel)
	}
	h.streamArchive(w, r, format, name, []archiveSource{{m: m, rel: rel, prefix: prefix}})
}

func (h *Handler) serveVirtualArchiveGet(w http.ResponseWriter, r *http.Request) {
	if !h.caps.AllowArchive {
		WriteError(w, http.StatusForbidden, CodeForbidden, "archive is disabled")
		return
	}
	format, err := parseDownloadArchiveFormat(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	srcs := make([]archiveSource, 0, len(h.mounts))
	for _, m := range h.mounts {
		srcs = append(srcs, archiveSource{m: m, rel: ".", prefix: m.name + "/"})
	}
	h.streamArchive(w, r, format, opArchive, srcs)
}

type archivePostRequest struct {
	Paths []string `json:"paths"`
}

func (h *Handler) serveArchivePost(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	if !h.caps.AllowArchive {
		WriteError(w, http.StatusForbidden, CodeForbidden, "archive is disabled")
		return
	}
	format, err := parseDownloadArchiveFormat(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	var req archivePostRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBodyBytes)).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid JSON body")
		return
	}
	if len(req.Paths) == 0 || len(req.Paths) > maxArchiveSelectPaths {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, fmt.Sprintf("paths must contain between 1 and %d items", maxArchiveSelectPaths))
		return
	}
	baseRel := relPath(sub)
	baseInfo, err := m.root.Stat(baseRel)
	if err != nil {
		httpError(w, err)
		return
	}
	if !baseInfo.IsDir() {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "archive base path must be a directory")
		return
	}
	srcs := make([]archiveSource, 0, len(req.Paths))
	for _, raw := range req.Paths {
		cleanRel, err := cleanRelativeSelection(raw)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		targetRel := cleanRel
		if baseRel != "." {
			targetRel = path.Join(baseRel, cleanRel)
		}
		if err := m.check(targetRel); err != nil {
			httpError(w, err)
			return
		}
		fi, err := m.root.Stat(targetRel)
		if err != nil {
			httpError(w, err)
			return
		}
		prefix := cleanRel
		if fi.IsDir() {
			prefix += "/"
		}
		srcs = append(srcs, archiveSource{m: m, rel: targetRel, prefix: prefix})
	}
	name := m.name
	if baseRel != "." {
		name = path.Base(baseRel)
	}
	if name == "" {
		name = opArchive
	}
	h.streamArchive(w, r, format, name, srcs)
}

func (h *Handler) serveVirtualArchivePost(w http.ResponseWriter, r *http.Request) {
	if !h.caps.AllowArchive {
		WriteError(w, http.StatusForbidden, CodeForbidden, "archive is disabled")
		return
	}
	format, err := parseDownloadArchiveFormat(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	var req archivePostRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBodyBytes)).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid JSON body")
		return
	}
	if len(req.Paths) == 0 || len(req.Paths) > maxArchiveSelectPaths {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, fmt.Sprintf("paths must contain between 1 and %d items", maxArchiveSelectPaths))
		return
	}
	srcs := make([]archiveSource, 0, len(req.Paths))
	for _, raw := range req.Paths {
		cleanRel, err := cleanRelativeSelection(raw)
		if err != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
			return
		}
		m, sub, found := h.resolve("/" + cleanRel)
		if !found || m == nil {
			WriteError(w, http.StatusNotFound, CodeNotFound, "selected path not found")
			return
		}
		targetRel := relPath(sub)
		if err := m.check(targetRel); err != nil {
			httpError(w, err)
			return
		}
		fi, err := m.root.Stat(targetRel)
		if err != nil {
			httpError(w, err)
			return
		}
		prefix := cleanRel
		if fi.IsDir() {
			prefix += "/"
		}
		srcs = append(srcs, archiveSource{m: m, rel: targetRel, prefix: prefix})
	}
	h.streamArchive(w, r, format, opArchive, srcs)
}

func cleanRelativeSelection(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimSuffix(s, "/")
	if s == "" || len(s) > maxPathLen || strings.HasPrefix(s, "/") || strings.ContainsAny(s, "\x00\\") {
		return "", fmt.Errorf("invalid path %q", raw)
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid path %q", raw)
		}
	}
	clean := path.Clean(s)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("invalid path %q", raw)
	}
	return clean, nil
}

func (h *Handler) streamArchive(w http.ResponseWriter, r *http.Request, format archiveFormat, name string, srcs []archiveSource) {
	ext := ".zip"
	ctype := "application/zip"
	if format == archiveTarGz {
		ext = ".tar.gz"
		ctype = "application/gzip"
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name + ext}))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if err := writeArchive(w, r, format, srcs); err != nil {
		// The 200 status is already sent: abort the connection so that the client
		// does not mistake a truncated archive for a complete one.
		panic(http.ErrAbortHandler)
	}
}

func writeArchive(w io.Writer, r *http.Request, format archiveFormat, srcs []archiveSource) error {
	bw := bufioPool.Get().(*bufio.Writer)
	bw.Reset(w)
	defer func() {
		bw.Reset(nil)
		bufioPool.Put(bw)
	}()
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	ctx := r.Context()

	if format == archiveTarGz {
		gw := gzip.NewWriter(bw)
		tw := tar.NewWriter(gw)
		for _, s := range srcs {
			if err := s.m.writeTar(ctx.Err, tw, s.rel, s.prefix, *bp); err != nil {
				return err
			}
		}
		if err := tw.Close(); err != nil {
			return err
		}
		if err := gw.Close(); err != nil {
			return err
		}
		return bw.Flush()
	}

	zw := zip.NewWriter(bw)
	for _, s := range srcs {
		if err := s.m.writeZip(ctx.Err, zw, s.rel, s.prefix, *bp); err != nil {
			return err
		}
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

func (m *mount) writeZip(ctxErr func() error, zw *zip.Writer, rel, prefix string, buf []byte) error {
	topInfo, err := m.root.Stat(rel)
	if err != nil {
		return err
	}
	if !topInfo.IsDir() {
		return m.writeZipFile(zw, rel, prefix, buf)
	}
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
			if prefix != "" {
				fi, ferr := d.Info()
				if ferr == nil {
					_, _ = zw.CreateHeader(&zip.FileHeader{Name: strings.TrimSuffix(prefix, "/") + "/", Modified: fi.ModTime()})
				}
			}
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
		} else if !d.Type().IsRegular() {
			return nil
		}
		return m.writeZipFile(zw, p, name, buf)
	})
}

func (m *mount) writeZipFile(zw *zip.Writer, rel, archiveName string, buf []byte) error {
	f, err := m.open(rel)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	hdr, err := zip.FileInfoHeader(fi)
	if err != nil {
		return err
	}
	hdr.Name = archiveName
	hdr.Method = zip.Deflate
	zf, err := zw.CreateHeader(hdr)
	if err != nil {
		return err
	}
	_, err = io.CopyBuffer(writerOnly{zf}, f, buf)
	return err
}

func (m *mount) writeTar(ctxErr func() error, tw *tar.Writer, rel, prefix string, buf []byte) error {
	topInfo, err := m.root.Stat(rel)
	if err != nil {
		return err
	}
	if !topInfo.IsDir() {
		return m.writeTarFile(tw, rel, prefix, buf)
	}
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
			if prefix != "" {
				fi, ferr := d.Info()
				if ferr == nil {
					hdr := &tar.Header{
						Typeflag: tar.TypeDir,
						Name:     strings.TrimSuffix(prefix, "/") + "/",
						Mode:     int64(fi.Mode().Perm()),
						ModTime:  fi.ModTime(),
					}
					return tw.WriteHeader(hdr)
				}
			}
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
			hdr := &tar.Header{
				Typeflag: tar.TypeDir,
				Name:     name + "/",
				Mode:     int64(fi.Mode().Perm()),
				ModTime:  fi.ModTime(),
			}
			return tw.WriteHeader(hdr)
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
		return m.writeTarFile(tw, p, name, buf)
	})
}

func (m *mount) writeTarFile(tw *tar.Writer, rel, archiveName string, buf []byte) error {
	f, err := m.open(rel)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	return writeTarEntry(tw, f, fi, archiveName, buf)
}

// writeTarEntry writes exactly the size declared in the header, so a file that
// grows meanwhile (such as a log) is cut at its size when the entry started.
func writeTarEntry(tw *tar.Writer, f *os.File, fi fs.FileInfo, archiveName string, buf []byte) error {
	hdr := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     archiveName,
		Size:     fi.Size(),
		Mode:     int64(fi.Mode().Perm()),
		ModTime:  fi.ModTime(),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	n, err := io.CopyBuffer(writerOnly{tw}, io.LimitReader(f, hdr.Size), buf)
	if err == nil && n < hdr.Size {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// ExtractResponse is returned by POST /<dir>/?op=extract.
type ExtractResponse struct {
	ExtractedFiles int   `json:"extractedFiles"`
	ExtractedDirs  int   `json:"extractedDirs"`
	TotalBytes     int64 `json:"totalBytes"`
}

func (h *Handler) extractLimits() (int, int64) {
	maxFiles := h.maxExtractFiles
	if maxFiles <= 0 {
		maxFiles = defaultMaxExtractFiles
	}
	maxBytes := h.maxExtractBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxExtractBytes
	}
	return maxFiles, maxBytes
}

func (h *Handler) serveExtract(w http.ResponseWriter, r *http.Request, m *mount, sub string) {
	format, err := parseExtractArchiveFormat(r)
	if err != nil {
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		return
	}
	strip := 0
	if rawStrip := strings.TrimSpace(r.URL.Query().Get("strip")); rawStrip != "" {
		n, err := strconv.Atoi(rawStrip)
		if err != nil || n < 0 || n > maxStripComponents {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "strip must be between 0 and 32")
			return
		}
		strip = n
	}
	overwrite := boolQuery(r, "overwrite", true)
	preserveMode := boolQuery(r, "preserveMode", true)

	baseRel := relPath(sub)
	if boolQuery(r, "mkdirs", true) && baseRel != "." {
		if err := m.mkdirAll(baseRel); err != nil {
			httpError(w, err)
			return
		}
	}
	fi, err := m.root.Stat(baseRel)
	if err != nil {
		httpError(w, err)
		return
	}
	if !fi.IsDir() {
		WriteError(w, http.StatusConflict, CodeAlreadyExists, "extract destination must be a directory")
		return
	}

	maxFiles, maxBytes := h.extractLimits()
	var res ExtractResponse
	switch format {
	case archiveTar:
		res, err = h.extractTar(r.Body, m, baseRel, strip, overwrite, preserveMode, maxFiles, maxBytes)
	case archiveTarGz:
		gz, gerr := gzip.NewReader(r.Body)
		if gerr != nil {
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid gzip archive")
			return
		}
		defer func() { _ = gz.Close() }()
		res, err = h.extractTar(gz, m, baseRel, strip, overwrite, preserveMode, maxFiles, maxBytes)
	case archiveZip:
		res, err = h.extractZip(r.Body, m, baseRel, strip, overwrite, preserveMode, maxFiles, maxBytes)
	}
	if err != nil {
		switch {
		case errors.Is(err, errExtractLimit):
			WriteError(w, http.StatusRequestEntityTooLarge, CodeLimitExceeded, "archive exceeds file count, byte or depth limit")
		case errors.Is(err, errInvalidArchiveEntry):
			WriteError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		default:
			httpError(w, err)
		}
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func sanitizeArchiveEntryPath(m *mount, baseRel, rawName string, strip int) (string, bool, error) {
	if rawName == "" || len(rawName) > maxPathLen || strings.ContainsAny(rawName, "\x00\\") {
		return "", false, fmt.Errorf("%w: illegal path characters", errInvalidArchiveEntry)
	}
	if strings.HasPrefix(rawName, "/") {
		return "", false, fmt.Errorf("%w: absolute path is forbidden", errInvalidArchiveEntry)
	}
	trimmed := strings.TrimSuffix(rawName, "/")
	if trimmed == "" || trimmed == "." {
		return "", true, nil
	}
	parts := strings.Split(trimmed, "/")
	cleanParts := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", false, fmt.Errorf("%w: path traversal segment", errInvalidArchiveEntry)
		}
		cleanParts = append(cleanParts, seg)
	}
	if len(cleanParts) <= strip {
		return "", true, nil
	}
	cleanParts = cleanParts[strip:]
	if len(cleanParts) > maxExtractDepth {
		return "", false, errExtractLimit
	}
	if slices.ContainsFunc(cleanParts, m.isHiddenName) {
		return "", false, fmt.Errorf("%w: hidden or reserved entry name", errInvalidArchiveEntry)
	}
	rel := strings.Join(cleanParts, "/")
	if baseRel != "." {
		rel = path.Join(baseRel, rel)
	}
	if err := m.check(rel); err != nil {
		return "", false, fmt.Errorf("%w: forbidden path", errInvalidArchiveEntry)
	}
	return rel, false, nil
}

func sanitizeFileMode(mode fs.FileMode, preserve bool) fs.FileMode {
	if !preserve {
		return 0o644
	}
	if mode&0o111 != 0 {
		return 0o755
	}
	return 0o644
}

func (h *Handler) extractTar(
	src io.Reader, m *mount, baseRel string,
	strip int, overwrite, preserveMode bool,
	maxFiles int, maxBytes int64,
) (ExtractResponse, error) {
	tr := tar.NewReader(src)
	var res ExtractResponse
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return res, nil
		}
		if err != nil {
			return res, fmt.Errorf("%w: corrupt tar stream", errInvalidArchiveEntry)
		}
		switch hdr.Typeflag {
		case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			continue
		}
		rel, skip, err := sanitizeArchiveEntryPath(m, baseRel, hdr.Name, strip)
		if err != nil {
			return res, err
		}
		if skip {
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			res.ExtractedDirs++
			if res.ExtractedDirs > maxFiles {
				return res, errExtractLimit
			}
			if err := m.mkdirAll(rel); err != nil {
				return res, err
			}
		case tar.TypeReg:
			res.ExtractedFiles++
			if res.ExtractedFiles > maxFiles {
				return res, errExtractLimit
			}
			if hdr.Size < 0 || res.TotalBytes+hdr.Size > maxBytes {
				return res, errExtractLimit
			}
			perm := sanitizeFileMode(fs.FileMode(hdr.Mode), preserveMode)
			n, err := m.extractFileStream(rel, tr, perm, overwrite, maxBytes-res.TotalBytes, *bp)
			if err != nil {
				return res, err
			}
			res.TotalBytes += n
		case tar.TypeSymlink:
			if !m.caps.AllowSymlink {
				return res, fmt.Errorf("%w: symlinks are not allowed", errInvalidArchiveEntry)
			}
			if err := m.extractSymlink(rel, hdr.Linkname, overwrite); err != nil {
				return res, err
			}
			res.ExtractedFiles++
			if res.ExtractedFiles > maxFiles {
				return res, errExtractLimit
			}
		default:
			return res, fmt.Errorf("%w: unsupported archive entry type", errInvalidArchiveEntry)
		}
	}
}

func (h *Handler) extractZip(
	src io.Reader, m *mount, baseRel string,
	strip int, overwrite, preserveMode bool,
	maxFiles int, maxBytes int64,
) (ExtractResponse, error) {
	rnd, err := randomHex(8)
	if err != nil {
		return ExtractResponse{}, err
	}
	tmp := tmpPrefix + "zip-" + rnd
	tf, err := m.root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return ExtractResponse{}, err
	}
	defer func() {
		_ = tf.Close()
		_ = m.root.Remove(tmp)
	}()

	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	written, err := io.CopyBuffer(writerOnly{tf}, io.LimitReader(src, maxBytes+1), *bp)
	if err != nil {
		return ExtractResponse{}, err
	}
	if written > maxBytes {
		return ExtractResponse{}, errExtractLimit
	}
	zr, err := zip.NewReader(tf, written)
	if err != nil {
		return ExtractResponse{}, fmt.Errorf("%w: invalid zip archive", errInvalidArchiveEntry)
	}
	var res ExtractResponse
	for _, zf := range zr.File {
		rel, skip, err := sanitizeArchiveEntryPath(m, baseRel, zf.Name, strip)
		if err != nil {
			return res, err
		}
		if skip {
			continue
		}
		mode := zf.Mode()
		if mode&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return res, fmt.Errorf("%w: symlinks are not allowed", errInvalidArchiveEntry)
			}
			rc, err := zf.Open()
			if err != nil {
				return res, err
			}
			linkBytes, rerr := io.ReadAll(io.LimitReader(rc, maxPathLen+1))
			_ = rc.Close()
			if rerr != nil || len(linkBytes) > maxPathLen {
				return res, fmt.Errorf("%w: invalid symlink target", errInvalidArchiveEntry)
			}
			if err := m.extractSymlink(rel, string(linkBytes), overwrite); err != nil {
				return res, err
			}
			res.ExtractedFiles++
			if res.ExtractedFiles > maxFiles {
				return res, errExtractLimit
			}
			continue
		}
		if zf.FileInfo().IsDir() || strings.HasSuffix(zf.Name, "/") {
			res.ExtractedDirs++
			if res.ExtractedDirs > maxFiles {
				return res, errExtractLimit
			}
			if err := m.mkdirAll(rel); err != nil {
				return res, err
			}
			continue
		}
		if !mode.IsRegular() && mode.Type() != 0 {
			return res, fmt.Errorf("%w: unsupported zip entry mode", errInvalidArchiveEntry)
		}
		res.ExtractedFiles++
		if res.ExtractedFiles > maxFiles {
			return res, errExtractLimit
		}
		rc, err := zf.Open()
		if err != nil {
			return res, err
		}
		perm := sanitizeFileMode(mode, preserveMode)
		n, err := m.extractFileStream(rel, rc, perm, overwrite, maxBytes-res.TotalBytes, *bp)
		_ = rc.Close()
		if err != nil {
			return res, err
		}
		res.TotalBytes += n
	}
	return res, nil
}

func (m *mount) extractFileStream(rel string, src io.Reader, perm fs.FileMode, overwrite bool, remainingBytes int64, buf []byte) (int64, error) {
	if parent := path.Dir(rel); parent != "." {
		if err := m.mkdirAll(parent); err != nil {
			return 0, err
		}
	}
	if fi, err := m.root.Lstat(rel); err == nil {
		if fi.IsDir() {
			return 0, &fs.PathError{Op: opExtract, Path: rel, Err: fs.ErrExist}
		}
		if !overwrite {
			return 0, &fs.PathError{Op: opExtract, Path: rel, Err: fs.ErrExist}
		}
	}
	rnd, err := randomHex(8)
	if err != nil {
		return 0, err
	}
	tmp := path.Join(path.Dir(rel), tmpPrefix+rnd)
	f, err := m.root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return 0, mapErr(err)
	}
	n, copyErr := io.CopyBuffer(writerOnly{f}, io.LimitReader(src, remainingBytes+1), buf)
	closeErr := f.Close()
	if copyErr != nil || closeErr != nil || n > remainingBytes {
		_ = m.root.Remove(tmp)
		if n > remainingBytes {
			return n, errExtractLimit
		}
		if copyErr != nil {
			return n, mapErr(copyErr)
		}
		return n, mapErr(closeErr)
	}
	if err := m.root.Chmod(tmp, perm); err != nil {
		_ = m.root.Remove(tmp)
		return n, mapErr(err)
	}
	if err := m.root.Rename(tmp, rel); err != nil {
		_ = m.root.Remove(tmp)
		return n, mapErr(err)
	}
	return n, nil
}

func (m *mount) extractSymlink(rel, linkTarget string, overwrite bool) error {
	if linkTarget == "" || strings.HasPrefix(linkTarget, "/") || strings.ContainsAny(linkTarget, "\x00\\") {
		return fmt.Errorf("%w: invalid symlink target", errInvalidArchiveEntry)
	}
	resolved := path.Clean(path.Join(path.Dir(rel), linkTarget))
	if resolved == ".." || strings.HasPrefix(resolved, "../") {
		return fmt.Errorf("%w: symlink escapes root", errInvalidArchiveEntry)
	}
	if resolved != "." {
		if err := m.checkHidden(resolved); err != nil {
			return fmt.Errorf("%w: symlink points to hidden path", errInvalidArchiveEntry)
		}
	}
	if parent := path.Dir(rel); parent != "." {
		if err := m.mkdirAll(parent); err != nil {
			return err
		}
	}
	if _, err := m.root.Lstat(rel); err == nil {
		if !overwrite {
			return &fs.PathError{Op: opExtract, Path: rel, Err: fs.ErrExist}
		}
		if err := m.root.Remove(rel); err != nil {
			return mapErr(err)
		}
	}
	return mapErr(m.root.Symlink(linkTarget, rel))
}
