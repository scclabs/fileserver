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

// Package ffsclient is a Go HTTP client for the fileserver HTTP + JSON File API.
package ffsclient

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/scclabs/fileserver/internal/fileserve"
)

const (
	// DefaultResumableThreshold is the file size above which UploadFile uses
	// chunked resumable uploads automatically.
	DefaultResumableThreshold = 32 << 20 // 32 MiB
	// DefaultChunkSize is the default chunk size for resumable uploads.
	DefaultChunkSize = 16 << 20 // 16 MiB
	defaultRetryMax  = 90 * time.Second
	opArchive        = "archive"
)

// APIError represents an HTTP error returned by fileserver.
type APIError struct {
	StatusCode    int
	Code          string
	Message       string
	CurrentOffset *int64
	RetryAfter    time.Duration
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("fileserver %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("fileserver %d: %s", e.StatusCode, e.Message)
}

// ExitCode maps HTTP error classes to stable CLI exit codes for Agents.
func (e *APIError) ExitCode() int {
	switch e.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return 3
	case http.StatusNotFound:
		return 4
	case http.StatusConflict, http.StatusPreconditionFailed:
		return 5
	case http.StatusInsufficientStorage:
		return 6
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return 7
	default:
		return 1
	}
}

// Client talks to one fileserver instance over HTTP + JSON.
type Client struct {
	BaseURL      string
	HostHeader   string
	AuthHeader   string
	HTTPClient   *http.Client
	Username     string
	Password     string
	BearerToken  string
	APIKey       string
	Headers      map[string]string
	RetryTimeout time.Duration
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

func (c *Client) retryTimeout() time.Duration {
	if c.RetryTimeout > 0 {
		return c.RetryTimeout
	}
	return defaultRetryMax
}

func (c *Client) endpoint(remotePath string, q url.Values) string {
	base := strings.TrimRight(c.BaseURL, "/")
	p := strings.TrimSpace(remotePath)
	if p == "" {
		p = "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	escaped := (&url.URL{Path: p}).EscapedPath()
	u := base + escaped
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	return u
}

func (c *Client) applyHeaders(req *http.Request) {
	if c.HostHeader != "" {
		req.Host = c.HostHeader
	}
	authHdr := c.AuthHeader
	if authHdr == "" {
		authHdr = "Authorization"
	}
	switch {
	case c.BearerToken != "":
		req.Header.Set(authHdr, "Bearer "+c.BearerToken)
	case c.Username != "" || c.Password != "":
		creds := base64.StdEncoding.EncodeToString([]byte(c.Username + ":" + c.Password))
		req.Header.Set(authHdr, "Basic "+creds)
	}
	if c.APIKey != "" {
		req.Header.Set("X-Api-Key", c.APIKey)
	}
	for k, v := range c.Headers {
		req.Header.Set(k, v)
	}
}

func parseAPIError(resp *http.Response) *APIError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	apiErr := &APIError{
		StatusCode: resp.StatusCode,
		Message:    strings.TrimSpace(string(body)),
	}
	if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
		if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
			apiErr.RetryAfter = time.Duration(secs) * time.Second
		}
	}
	var env fileserve.ErrorBody
	if err := json.Unmarshal(body, &env); err == nil && env.Error.Code != "" {
		apiErr.Code = env.Error.Code
		apiErr.Message = env.Error.Message
		apiErr.CurrentOffset = env.Error.CurrentOffset
	}
	if apiErr.Message == "" {
		apiErr.Message = http.StatusText(resp.StatusCode)
	}
	return apiErr
}

// doRetry executes reqFactory, retrying 503/504 with Retry-After until retryTimeout.
func (c *Client) doRetry(ctx context.Context, reqFactory func() (*http.Request, error)) (*http.Response, error) {
	deadline := time.Now().Add(c.retryTimeout())
	for {
		req, err := reqFactory()
		if err != nil {
			return nil, err
		}
		c.applyHeaders(req)
		resp, err := c.httpClient().Do(req)
		if err != nil {
			return nil, err
		}
		if (resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout) &&
			resp.Header.Get("Retry-After") != "" {
			apiErr := parseAPIError(resp)
			_ = resp.Body.Close()
			wait := apiErr.RetryAfter
			if wait <= 0 {
				wait = 2 * time.Second
			}
			if wait > 5*time.Second {
				wait = 5 * time.Second
			}
			if time.Now().Add(wait).After(deadline) {
				return nil, apiErr
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			apiErr := parseAPIError(resp)
			_ = resp.Body.Close()
			return nil, apiErr
		}
		return resp, nil
	}
}

// ListOptions controls pagination and sorting for List and Search.
type ListOptions struct {
	Limit  int
	Cursor string
	Sort   string
	Order  string
}

func (o ListOptions) addTo(q url.Values) {
	q.Set("format", "json")
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	if o.Cursor != "" {
		q.Set("cursor", o.Cursor)
	}
	if o.Sort != "" {
		q.Set("sort", o.Sort)
	}
	if o.Order != "" {
		q.Set("order", o.Order)
	}
}

// List lists entries in dirPath.
func (c *Client) List(ctx context.Context, dirPath string, opts ListOptions) (*fileserve.ListingResponse, error) {
	q := url.Values{}
	opts.addTo(q)
	if !strings.HasSuffix(dirPath, "/") {
		dirPath += "/"
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(dirPath, q), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out fileserve.ListingResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Search searches recursively under dirPath for entries matching query.
func (c *Client) Search(ctx context.Context, dirPath, query string, opts ListOptions) (*fileserve.ListingResponse, error) {
	q := url.Values{}
	opts.addTo(q)
	q.Set("q", query)
	if !strings.HasSuffix(dirPath, "/") {
		dirPath += "/"
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(dirPath, q), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out fileserve.ListingResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Stat returns metadata and filesystem capacity for remotePath.
func (c *Client) Stat(ctx context.Context, remotePath string, checksum bool) (*fileserve.StatResponse, error) {
	q := url.Values{"op": {"stat"}}
	if checksum {
		q.Set("checksum", "sha256")
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(remotePath, q), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out fileserve.StatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Cat streams remotePath (or a byte range / tail of it) to dst.
func (c *Client) Cat(ctx context.Context, remotePath string, offset, length, tail int64, dst io.Writer) error {
	var rangeHdr string
	switch {
	case tail > 0:
		st, err := c.Stat(ctx, remotePath, false)
		if err != nil {
			return err
		}
		if st.IsDir {
			return errors.New("cannot cat a directory")
		}
		if st.Size == 0 {
			return nil
		}
		start := max(st.Size-tail, 0)
		rangeHdr = fmt.Sprintf("bytes=%d-", start)
	case offset > 0 || length > 0:
		if offset < 0 {
			offset = 0
		}
		if length > 0 {
			rangeHdr = fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
		} else {
			rangeHdr = fmt.Sprintf("bytes=%d-", offset)
		}
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(remotePath, nil), nil)
		if err != nil {
			return nil, err
		}
		if rangeHdr != "" {
			req.Header.Set("Range", rangeHdr)
		}
		return req, nil
	})
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.Copy(dst, resp.Body)
	return err
}

// PutOptions configures single-request uploads.
type PutOptions struct {
	Mkdirs      bool
	Mode        string
	SHA256      string
	IfMatch     string
	IfNoneMatch string
}

// Put uploads src directly to remotePath.
func (c *Client) Put(ctx context.Context, remotePath string, src io.Reader, opts PutOptions) (*fileserve.WriteResponse, error) {
	q := url.Values{}
	if opts.Mkdirs {
		q.Set("mkdirs", "1")
	}
	// Warm up an isolated backend before sending a non-replayable stream.
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.endpoint(remotePath, q), src)
	if err != nil {
		return nil, err
	}
	if opts.Mode != "" {
		req.Header.Set("X-File-Mode", opts.Mode)
	}
	if opts.SHA256 != "" {
		req.Header.Set("X-Checksum-SHA256", opts.SHA256)
	}
	if opts.IfMatch != "" {
		req.Header.Set("If-Match", opts.IfMatch)
	}
	if opts.IfNoneMatch != "" {
		req.Header.Set("If-None-Match", opts.IfNoneMatch)
	}
	c.applyHeaders(req)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, parseAPIError(resp)
	}
	var out fileserve.WriteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UploadOptions controls UploadFile behavior.
type UploadOptions struct {
	Mkdirs             bool
	Mode               string
	Checksum           bool
	IfMatch            string
	IfNoneMatch        string
	Resume             bool
	ResumeStateDir     string
	ResumableThreshold int64
	ChunkSize          int64
}

type resumeState struct {
	ID         string `json:"id"`
	Size       int64  `json:"size"`
	ModTimeNS  int64  `json:"modTimeNS"`
	SHA256     string `json:"sha256,omitempty"`
	RemotePath string `json:"remotePath"`
	// ETag identifies the remote version a partial download comes from.
	ETag string `json:"etag,omitempty"`
}

func (c *Client) resumeStateFile(dir, remotePath, localPath string) string {
	if dir == "" {
		base, err := os.UserCacheDir()
		if err != nil || base == "" {
			return ""
		}
		dir = filepath.Join(base, "kubectl-ffs", "uploads")
	}
	absLocal, err := filepath.Abs(localPath)
	if err != nil {
		absLocal = localPath
	}
	h := sha256.Sum256([]byte(c.BaseURL + "\x00" + c.HostHeader + "\x00" + remotePath + "\x00" + absLocal))
	return filepath.Join(dir, hex.EncodeToString(h[:16])+".json")
}

func loadResumeState(file string) (*resumeState, error) {
	if file == "" {
		return nil, os.ErrNotExist
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var st resumeState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func saveResumeState(file string, st *resumeState) {
	if file == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return
	}
	if b, err := json.Marshal(st); err == nil {
		_ = os.WriteFile(file, b, 0o600)
	}
}

func removeResumeState(file string) {
	if file != "" {
		_ = os.Remove(file)
	}
}

// UploadStatus queries the server's recorded byte offset for an upload session.
func (c *Client) UploadStatus(ctx context.Context, remotePath, id string) (*fileserve.UploadSessionResponse, error) {
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(remotePath, url.Values{
			"op": {"upload-status"},
			"id": {id},
		}), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out fileserve.UploadSessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

func localFileSHA256(localPath string) (string, error) {
	f, err := os.Open(localPath)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// UploadFile uploads a local regular file, automatically using chunked
// resumable uploads when the file exceeds ResumableThreshold or Resume is true.
func (c *Client) UploadFile(ctx context.Context, remotePath, localPath string, opts UploadOptions) (*fileserve.WriteResponse, error) {
	fi, err := os.Stat(localPath)
	if err != nil {
		return nil, err
	}
	if fi.IsDir() {
		return nil, fmt.Errorf("%s is a directory", localPath)
	}
	mode := opts.Mode
	if mode == "" && fi.Mode().Perm()&0o111 != 0 {
		mode = "0755"
	}
	var sum string
	if opts.Checksum {
		if sum, err = localFileSHA256(localPath); err != nil {
			return nil, err
		}
	}
	threshold := opts.ResumableThreshold
	if threshold <= 0 {
		threshold = DefaultResumableThreshold
	}
	if opts.Resume || fi.Size() >= threshold {
		return c.uploadResumable(ctx, remotePath, localPath, fi, sum, mode, opts)
	}
	// Warm up backend if needed via Stat on root so PUT never hits cold-start 503.
	_, _ = c.Stat(ctx, "/", false)
	f, err := os.Open(localPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return c.Put(ctx, remotePath, f, PutOptions{
		Mkdirs:      opts.Mkdirs,
		Mode:        mode,
		SHA256:      sum,
		IfMatch:     opts.IfMatch,
		IfNoneMatch: opts.IfNoneMatch,
	})
}

func (c *Client) uploadResumable(
	ctx context.Context, remotePath, localPath string,
	fi fs.FileInfo, sha, mode string, opts UploadOptions,
) (*fileserve.WriteResponse, error) {
	totalSize := fi.Size()
	modNS := fi.ModTime().UnixNano()
	chunkSize := opts.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	var sess fileserve.UploadSessionResponse
	var stateFile string
	if opts.Resume || opts.ResumeStateDir != "" {
		stateFile = c.resumeStateFile(opts.ResumeStateDir, remotePath, localPath)
		if prev, err := loadResumeState(stateFile); err == nil &&
			prev.ID != "" && prev.Size == totalSize && prev.ModTimeNS == modNS && prev.SHA256 == sha {
			if existing, serr := c.UploadStatus(ctx, remotePath, prev.ID); serr == nil {
				sess = *existing
			} else {
				removeResumeState(stateFile)
			}
		}
	}

	if sess.ID == "" {
		initReq := fileserve.UploadInitRequest{
			Size:        &totalSize,
			SHA256:      sha,
			Mode:        mode,
			Mkdirs:      opts.Mkdirs,
			IfMatch:     opts.IfMatch,
			IfNoneMatch: opts.IfNoneMatch,
		}
		initBytes, err := json.Marshal(initReq)
		if err != nil {
			return nil, err
		}
		resp, err := c.doRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost,
				c.endpoint(remotePath, url.Values{"op": {"upload-init"}}), bytes.NewReader(initBytes))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			return req, nil
		})
		if err != nil {
			return nil, err
		}
		if err := json.NewDecoder(resp.Body).Decode(&sess); err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
		_ = resp.Body.Close()
		saveResumeState(stateFile, &resumeState{
			ID:         sess.ID,
			Size:       totalSize,
			ModTimeNS:  modNS,
			SHA256:     sha,
			RemotePath: remotePath,
		})
	}

	f, err := os.Open(localPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	buf := make([]byte, chunkSize)
	offset := sess.Offset
	for offset < totalSize {
		n := min(chunkSize, totalSize-offset)
		chunk := buf[:n]
		if _, err := f.ReadAt(chunk, offset); err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		chunkSum := sha256.Sum256(chunk)
		chunkHex := hex.EncodeToString(chunkSum[:])
		q := url.Values{
			"op":     {"upload-part"},
			"id":     {sess.ID},
			"offset": {strconv.FormatInt(offset, 10)},
		}
		partResp, err := c.doRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.endpoint(remotePath, q), bytes.NewReader(chunk))
			if err != nil {
				return nil, err
			}
			req.Header.Set("X-Checksum-SHA256", chunkHex)
			return req, nil
		})
		if err != nil {
			if apiErr, ok := errors.AsType[*APIError](err); ok &&
				apiErr.Code == fileserve.CodeOffsetMismatch && apiErr.CurrentOffset != nil {
				offset = *apiErr.CurrentOffset
				continue
			}
			return nil, err
		}
		var updated fileserve.UploadSessionResponse
		if err := json.NewDecoder(partResp.Body).Decode(&updated); err != nil {
			_ = partResp.Body.Close()
			return nil, err
		}
		_ = partResp.Body.Close()
		offset = updated.Offset
	}

	completeResp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(remotePath, url.Values{
			"op": {"upload-complete"},
			"id": {sess.ID},
		}), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = completeResp.Body.Close() }()
	var out fileserve.WriteResponse
	if err := json.NewDecoder(completeResp.Body).Decode(&out); err != nil {
		return nil, err
	}
	removeResumeState(stateFile)
	return &out, nil
}

// UploadDir streams localDir as a tar.gz archive directly into POST ?op=extract.
func (c *Client) UploadDir(ctx context.Context, remoteDir, localDir string, overwrite bool) (*fileserve.ExtractResponse, error) {
	// Warm up backend before streaming a pipe body.
	_, _ = c.Stat(ctx, "/", false)

	pr, pw := io.Pipe()
	go func() {
		gw := gzip.NewWriter(pw)
		tw := tar.NewWriter(gw)
		err := filepath.WalkDir(localDir, func(p string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			rel, err := filepath.Rel(localDir, p)
			if err != nil || rel == "." {
				return err
			}
			slashRel := filepath.ToSlash(rel)
			fi, err := d.Info()
			if err != nil {
				return err
			}
			if d.IsDir() {
				return tw.WriteHeader(&tar.Header{
					Typeflag: tar.TypeDir,
					Name:     slashRel + "/",
					Mode:     int64(fi.Mode().Perm()),
					ModTime:  fi.ModTime(),
				})
			}
			if !fi.Mode().IsRegular() {
				return nil
			}
			if err := tw.WriteHeader(&tar.Header{
				Typeflag: tar.TypeReg,
				Name:     slashRel,
				Size:     fi.Size(),
				Mode:     int64(fi.Mode().Perm()),
				ModTime:  fi.ModTime(),
			}); err != nil {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			// Send exactly the declared size even if the file is being appended to.
			_, cerr := io.CopyN(tw, f, fi.Size())
			_ = f.Close()
			if errors.Is(cerr, io.EOF) {
				cerr = io.ErrUnexpectedEOF
			}
			return cerr
		})
		if cerr := tw.Close(); err == nil {
			err = cerr
		}
		if cerr := gw.Close(); err == nil {
			err = cerr
		}
		_ = pw.CloseWithError(err)
	}()

	if !strings.HasSuffix(remoteDir, "/") {
		remoteDir += "/"
	}
	q := url.Values{
		"op":        {"extract"},
		opArchive:   {"tar.gz"},
		"mkdirs":    {"1"},
		"overwrite": {strconv.FormatBool(overwrite)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(remoteDir, q), pr)
	if err != nil {
		_ = pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/gzip")
	c.applyHeaders(req)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, parseAPIError(resp)
	}
	var out fileserve.ExtractResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DownloadFile downloads remotePath to localPath. With resume it continues a
// partial download of the same remote version, skips the transfer when the
// local file already has the remote content, and otherwise starts over.
func (c *Client) DownloadFile(ctx context.Context, remotePath, localPath string, resume bool) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return 0, err
	}
	stateFile := c.resumeStateFile("", "download\x00"+remotePath, localPath)
	var startOffset int64
	etag := ""
	if resume {
		if fi, err := os.Stat(localPath); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 {
			if st, err := loadResumeState(stateFile); err == nil && st.ETag != "" {
				startOffset, etag = fi.Size(), st.ETag
			} else if c.sameContent(ctx, remotePath, localPath, fi.Size()) {
				return fi.Size(), nil
			}
		}
	}
	get := func() (*http.Response, error) {
		return c.doRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(remotePath, nil), nil)
			if err != nil {
				return nil, err
			}
			if startOffset > 0 {
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-", startOffset))
				req.Header.Set("If-Range", etag)
			}
			return req, nil
		})
	}
	resp, err := get()
	if apiErr, ok := errors.AsType[*APIError](err); ok &&
		startOffset > 0 && apiErr.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		startOffset = 0
		resp, err = get()
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	written := int64(0)
	if startOffset > 0 && resp.StatusCode == http.StatusPartialContent {
		flags = os.O_WRONLY | os.O_APPEND
		written = startOffset
	}
	f, err := os.OpenFile(localPath, flags, 0o644)
	if err != nil {
		return 0, err
	}
	if written == 0 {
		removeResumeState(stateFile)
		if tag := resp.Header.Get("ETag"); tag != "" {
			saveResumeState(stateFile, &resumeState{RemotePath: remotePath, ETag: tag})
		}
	}
	n, cerr := io.Copy(f, resp.Body)
	if err := f.Close(); cerr == nil {
		cerr = err
	}
	if cerr == nil {
		removeResumeState(stateFile)
	}
	return written + n, cerr
}

// sameContent reports whether the local file of the given size has the same
// checksum as remotePath.
func (c *Client) sameContent(ctx context.Context, remotePath, localPath string, size int64) bool {
	st, err := c.Stat(ctx, remotePath, false)
	if err != nil || st.IsDir || st.Size != size {
		return false
	}
	if st, err = c.Stat(ctx, remotePath, true); err != nil || st.SHA256 == "" {
		return false
	}
	f, err := os.Open(localPath)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return hex.EncodeToString(h.Sum(nil)) == st.SHA256
}

// DownloadDir streams remoteDir as tar.gz and safely extracts it into localDir.
func (c *Client) DownloadDir(ctx context.Context, remoteDir, localDir string) (int, error) {
	if !strings.HasSuffix(remoteDir, "/") {
		remoteDir += "/"
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(remoteDir, url.Values{
			"op":      {opArchive},
			opArchive: {"tar.gz"},
		}), nil)
	})
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		return 0, err
	}
	root, err := os.OpenRoot(localDir)
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()

	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return 0, err
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	count := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, err
		}
		clean := strings.TrimSuffix(path.Clean("/"+hdr.Name), "/")
		clean = strings.TrimPrefix(clean, "/")
		if clean == "" || clean == "." || strings.HasPrefix(clean, "..") || strings.Contains(clean, "\\") {
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := mkdirAllRoot(root, clean); err != nil {
				return count, err
			}
		case tar.TypeReg:
			if parent := path.Dir(clean); parent != "." {
				if err := mkdirAllRoot(root, parent); err != nil {
					return count, err
				}
			}
			perm := fs.FileMode(0o644)
			if fs.FileMode(hdr.Mode)&0o111 != 0 {
				perm = 0o755
			}
			f, err := root.OpenFile(clean, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm)
			if err != nil {
				return count, err
			}
			_, cerr := io.Copy(f, tr)
			if err := f.Close(); cerr == nil {
				cerr = err
			}
			if cerr != nil {
				return count, cerr
			}
			_ = root.Chmod(clean, perm)
			count++
		}
	}
}

func mkdirAllRoot(root *os.Root, rel string) error {
	cur := ""
	for part := range strings.SplitSeq(rel, "/") {
		if part == "" || part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else {
			cur += "/" + part
		}
		if err := root.Mkdir(cur, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
	}
	return nil
}

// Mkdir creates a remote directory.
func (c *Client) Mkdir(ctx context.Context, remotePath string, parents bool) error {
	q := url.Values{"op": {"mkdir"}, "parents": {strconv.FormatBool(parents)}}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(remotePath, q), nil)
	})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// Move moves/renames srcPath to dstPath within the same mount.
func (c *Client) Move(ctx context.Context, srcPath, dstPath string, overwrite, mkdirs bool) error {
	return c.moveOrCopy(ctx, "move", srcPath, dstPath, overwrite, mkdirs)
}

// Copy copies srcPath to dstPath within the same mount.
func (c *Client) Copy(ctx context.Context, srcPath, dstPath string, overwrite, mkdirs bool) error {
	return c.moveOrCopy(ctx, "copy", srcPath, dstPath, overwrite, mkdirs)
}

func (c *Client) moveOrCopy(ctx context.Context, op, srcPath, dstPath string, overwrite, mkdirs bool) error {
	if !strings.HasPrefix(dstPath, "/") {
		dstPath = "/" + dstPath
	}
	q := url.Values{"op": {op}}
	if overwrite {
		q.Set("overwrite", "1")
	}
	if mkdirs {
		q.Set("mkdirs", "1")
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(srcPath, q), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Destination", dstPath)
		return req, nil
	})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// Chmod updates a regular file's permission bits.
func (c *Client) Chmod(ctx context.Context, remotePath, mode string) error {
	body, _ := json.Marshal(map[string]string{"mode": mode})
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.endpoint(remotePath, url.Values{"op": {"chmod"}}), bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil
	})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// AppendOptions configures PATCH ?op=append.
type AppendOptions struct {
	Mkdirs         bool
	ExpectedOffset *int64
	IfMatch        string
}

// Append appends src to remotePath (creating it if missing).
func (c *Client) Append(ctx context.Context, remotePath string, src io.Reader, opts AppendOptions) (*fileserve.WriteResponse, error) {
	q := url.Values{"op": {"append"}}
	if opts.Mkdirs {
		q.Set("mkdirs", "1")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.endpoint(remotePath, q), src)
	if err != nil {
		return nil, err
	}
	if opts.ExpectedOffset != nil {
		req.Header.Set("X-Expected-Offset", strconv.FormatInt(*opts.ExpectedOffset, 10))
	}
	if opts.IfMatch != "" {
		req.Header.Set("If-Match", opts.IfMatch)
	}
	c.applyHeaders(req)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, parseAPIError(resp)
	}
	var out fileserve.WriteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes a remote file or directory.
func (c *Client) Delete(ctx context.Context, remotePath string, recursive bool) error {
	q := url.Values{}
	if recursive {
		q.Set("recursive", "1")
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodDelete, c.endpoint(remotePath, q), nil)
	})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// ReleaseResponse is returned by POST /?op=release.
type ReleaseResponse struct {
	Released bool   `json:"released"`
	Reason   string `json:"reason,omitempty"`
}

// Release immediately deletes the isolated backend Pod of the target instance.
func (c *Client) Release(ctx context.Context, force bool) (*ReleaseResponse, error) {
	q := url.Values{"op": {"release"}}
	if force {
		q.Set("force", "1")
	}
	resp, err := c.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint("/", q), nil)
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out ReleaseResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}
