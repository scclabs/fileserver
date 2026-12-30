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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
)

const (
	copyBufSize     = 128 << 10
	opCheck         = "check"
	maxSymlinkDepth = 40
	tmpPrefix       = ".fileserve-upload-"
	uploadDirName   = ".fileserve-uploads"
)

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, copyBufSize)
	return &b
}}

// isHiddenName reports whether a single path component is hidden.
func (m *mount) isHiddenName(name string) bool {
	if name == uploadDirName || strings.HasPrefix(name, tmpPrefix) {
		return true
	}
	for _, p := range m.caps.Hidden {
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}

// checkHidden enforces hidden patterns on rel without any filesystem syscalls.
func (m *mount) checkHidden(rel string) error {
	if rel == "." {
		return nil
	}
	if len(rel) > maxPathLen {
		return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrInvalid}
	}
	for i := 0; ; {
		j := strings.IndexByte(rel[i:], '/')
		end := len(rel)
		if j >= 0 {
			end = i + j
		}
		if m.isHiddenName(rel[i:end]) {
			return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
		}
		if j < 0 {
			return nil
		}
		i = end + 1
	}
}

// check enforces hidden patterns and the symlink policy on rel (an os.Root
// relative name). When AllowSymlink is true, symlink targets are resolved
// component-by-component within the root (never lexically collapsing sym/..)
// so a symlink cannot bypass hidden patterns. Missing components are not an
// error here; the subsequent operation reports them.
func (m *mount) check(rel string) error {
	_, err := m.realPath(rel)
	return err
}

// realPath is check returning the symlink-free name of rel, up to and
// including its first missing component.
func (m *mount) realPath(rel string) (string, error) {
	if err := m.checkHidden(rel); err != nil {
		return "", err
	}
	if rel == "." {
		return rel, nil
	}
	const maxSteps = 4096
	queue := strings.Split(rel, "/")
	stack := make([]string, 0, len(queue))
	links := 0
	for steps := 0; len(queue) > 0; steps++ {
		if steps >= maxSteps {
			return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
		}
		comp := queue[0]
		queue = queue[1:]
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			if len(stack) == 0 {
				return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if m.isHiddenName(comp) {
			return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
		}
		next := comp
		if len(stack) > 0 {
			next = strings.Join(stack, "/") + "/" + comp
		}
		fi, err := m.root.Lstat(next)
		if err != nil {
			err = mapErr(err)
			if errors.Is(err, fs.ErrNotExist) {
				depth := len(stack) + 1
				for _, rem := range queue {
					switch rem {
					case "", ".":
					case "..":
						depth--
						if depth < 0 {
							return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
						}
					default:
						if m.isHiddenName(rem) {
							return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
						}
						depth++
					}
				}
				return next, nil
			}
			return "", err
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			links++
			if links > maxSymlinkDepth {
				return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			target, err := m.root.Readlink(next)
			if err != nil {
				return "", mapErr(err)
			}
			if strings.HasPrefix(target, "/") {
				return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			tParts := strings.Split(target, "/")
			if len(tParts)+len(queue) > maxPathLen {
				return "", &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			merged := make([]string, 0, len(tParts)+len(queue))
			merged = append(merged, tParts...)
			merged = append(merged, queue...)
			queue = merged
			continue
		}
		stack = append(stack, comp)
	}
	if len(stack) == 0 {
		return ".", nil
	}
	return strings.Join(stack, "/"), nil
}

// visible filters a directory entry for listings. It returns the FileInfo to
// report (resolving in-root symlinks when allowed) and false when the entry
// must be omitted.
func (m *mount) visible(dirRel string, fi fs.FileInfo) (fs.FileInfo, bool) {
	if m.isHiddenName(fi.Name()) {
		return nil, false
	}
	if fi.Mode()&fs.ModeSymlink == 0 {
		return fi, true
	}
	if !m.caps.AllowSymlink {
		return nil, false
	}
	entryRel := path.Join(dirRel, fi.Name())
	if err := m.check(entryRel); err != nil {
		return nil, false
	}
	target, err := m.root.Stat(entryRel)
	if err != nil {
		return nil, false
	}
	return renamedInfo{FileInfo: target, name: fi.Name()}, true
}

type renamedInfo struct {
	fs.FileInfo
	name string
}

func (r renamedInfo) Name() string { return r.name }

// mkdirAll creates rel and any missing parent directories within m.root after
// enforcing hidden and symlink checks.
func (m *mount) mkdirAll(rel string) error {
	if rel == "." || rel == "" {
		return nil
	}
	if err := m.check(rel); err != nil {
		return err
	}
	parts := strings.Split(rel, "/")
	cur := ""
	for _, p := range parts {
		if cur == "" {
			cur = p
		} else {
			cur += "/" + p
		}
		fi, err := m.root.Lstat(cur)
		if err == nil {
			if fi.IsDir() {
				continue
			}
			if fi.Mode()&fs.ModeSymlink != 0 && m.caps.AllowSymlink {
				if st, serr := m.root.Stat(cur); serr == nil && st.IsDir() {
					continue
				}
			}
			return &fs.PathError{Op: "mkdir", Path: cur, Err: fs.ErrExist}
		}
		if err := m.root.Mkdir(cur, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return mapErr(err)
		}
	}
	return nil
}

// parseSafeMode parses an octal permission string ("0755", "644") and ensures
// only regular RWX permission bits (0000-0777) are present.
func parseSafeMode(raw string) (fs.FileMode, error) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 4 {
		return 0, fmt.Errorf("invalid file mode %q", raw)
	}
	v, err := strconv.ParseUint(s, 8, 32)
	if err != nil || v > 0o777 {
		return 0, fmt.Errorf("invalid file mode %q", raw)
	}
	return fs.FileMode(v), nil
}

func formatMode(m fs.FileMode) string {
	return fmt.Sprintf("%04o", m.Perm())
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func parseSHA256Hex(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) != 64 {
		return "", errors.New("sha256 must be 64 hex characters")
	}
	if _, err := hex.DecodeString(s); err != nil {
		return "", errors.New("sha256 must be valid hex")
	}
	return s, nil
}

// isSpecial reports whether fi is a FIFO, socket or device.
func isSpecial(fi fs.FileInfo) bool { return !fi.IsDir() && !fi.Mode().IsRegular() }

// open opens rel for reading. Special files are reported as missing instead of
// opened, because open(2) on a FIFO blocks until a writer shows up.
func (m *mount) open(rel string) (*os.File, error) {
	if fi, err := m.root.Stat(rel); err == nil && isSpecial(fi) {
		return nil, &fs.PathError{Op: "open", Path: rel, Err: fs.ErrNotExist}
	}
	return m.root.Open(rel)
}

func (m *mount) fileSHA256(rel string, maxBytes int64) (string, error) {
	f, err := m.open(rel)
	if err != nil {
		return "", mapErr(err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", mapErr(err)
	}
	if !fi.Mode().IsRegular() {
		return "", &fs.PathError{Op: "checksum", Path: rel, Err: fs.ErrInvalid}
	}
	if maxBytes > 0 && fi.Size() > maxBytes {
		return "", errFileTooLarge
	}
	h := sha256.New()
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	if _, err := io.CopyBuffer(h, f, *bp); err != nil {
		return "", mapErr(err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

var (
	errFileTooLarge       = errors.New("file exceeds checksum size limit")
	errPreconditionFailed = errors.New("precondition failed")
)

type writerOnly struct{ io.Writer }

// targetLock serializes the final precondition check and rename onto rel, so
// that concurrent conditional writes have one winner.
func (m *mount) targetLock(rel string) func() { return m.locks.lock("target:" + rel) }

// setMode applies the mode a client asked for (required) or keeps the one of
// the file being replaced.
func setMode(f *os.File, perm fs.FileMode, required, replaced bool) error {
	if required {
		return f.Chmod(perm)
	}
	if replaced {
		keepMode(f, perm)
	}
	return nil
}

// keepMode restores permission bits the umask cleared from a new file. It is
// best effort: some network filesystems do not support chmod.
func keepMode(f *os.File, perm fs.FileMode) {
	if fi, err := f.Stat(); err == nil && fi.Mode().Perm() != perm {
		_ = f.Chmod(perm)
	}
}

// freshStat returns up-to-date metadata for rel. Opening before fstat triggers
// NFS close-to-open attribute revalidation across multi-replica router Pods; if
// Open fails with ErrPermission on an unreadable entry, it falls back to Stat.
// Special files are never opened (see open).
func (m *mount) freshStat(rel string) (fs.FileInfo, error) {
	if fi, err := m.root.Stat(rel); err == nil && isSpecial(fi) {
		return fi, nil
	}
	f, err := m.root.Open(rel)
	if err == nil {
		fi, serr := f.Stat()
		_ = f.Close()
		if serr == nil {
			return fi, nil
		}
		return nil, mapErr(serr)
	}
	if errors.Is(mapErr(err), fs.ErrPermission) {
		fi, serr := m.root.Stat(rel)
		return fi, mapErr(serr)
	}
	return nil, mapErr(err)
}

// checkPreconditions enforces HTTP If-Match and If-None-Match against the
// current state of rel.
func (m *mount) checkPreconditions(rel, ifMatch, ifNoneMatch string) error {
	if ifMatch == "" && ifNoneMatch == "" {
		return nil
	}
	fi, err := m.freshStat(rel)
	exists := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var currentETag string
	if exists {
		currentETag = etagFor(fi)
	}
	if ifMatch != "" {
		if !exists || !etagHeaderMatches(ifMatch, currentETag) {
			return errPreconditionFailed
		}
	}
	if ifNoneMatch != "" {
		if exists && etagHeaderMatches(ifNoneMatch, currentETag) {
			return errPreconditionFailed
		}
	}
	return nil
}

func etagHeaderMatches(hdr, current string) bool {
	hdr = strings.TrimSpace(hdr)
	if hdr == "*" {
		return true
	}
	stripWeak := func(s string) string {
		return strings.TrimPrefix(strings.TrimSpace(s), "W/")
	}
	cur := stripWeak(current)
	for part := range strings.SplitSeq(hdr, ",") {
		p := strings.TrimSpace(part)
		if p == "*" || stripWeak(p) == cur {
			return true
		}
	}
	return false
}
