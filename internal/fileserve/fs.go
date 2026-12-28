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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/webdav"
)

const (
	copyBufSize     = 128 << 10
	opCheck         = "check"
	opOpen          = "open"
	maxSymlinkDepth = 40
)

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, copyBufSize)
	return &b
}}

// mapErr normalizes errors from os.Root: escapes, symlink loops and
// "not a directory" all become fs.ErrNotExist so they surface as 404.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) || errors.Is(err, fs.ErrExist) {
		return err
	}
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		if errors.Is(pe.Err, syscall.ENOTDIR) || errors.Is(pe.Err, syscall.ELOOP) ||
			strings.Contains(pe.Err.Error(), "escapes from parent") {
			return &fs.PathError{Op: pe.Op, Path: pe.Path, Err: fs.ErrNotExist}
		}
	}
	return err
}

// isHiddenName reports whether a single path component is hidden.
func (m *mount) isHiddenName(name string) bool {
	if strings.HasPrefix(name, tmpPrefix) {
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
	if err := m.checkHidden(rel); err != nil {
		return err
	}
	if rel == "." {
		return nil
	}
	const maxSteps = 4096
	queue := strings.Split(rel, "/")
	stack := make([]string, 0, len(queue))
	links := 0
	for steps := 0; len(queue) > 0; steps++ {
		if steps >= maxSteps {
			return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
		}
		comp := queue[0]
		queue = queue[1:]
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			if len(stack) == 0 {
				return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if m.isHiddenName(comp) {
			return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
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
							return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
						}
					default:
						if m.isHiddenName(rem) {
							return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
						}
						depth++
					}
				}
				return nil
			}
			return err
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			if !m.caps.AllowSymlink {
				return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			links++
			if links > maxSymlinkDepth {
				return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			target, err := m.root.Readlink(next)
			if err != nil {
				return mapErr(err)
			}
			if strings.HasPrefix(target, "/") {
				return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			tParts := strings.Split(target, "/")
			if len(tParts)+len(queue) > maxPathLen {
				return &fs.PathError{Op: opCheck, Path: rel, Err: fs.ErrNotExist}
			}
			merged := make([]string, 0, len(tParts)+len(queue))
			merged = append(merged, tParts...)
			merged = append(merged, queue...)
			queue = merged
			continue
		}
		stack = append(stack, comp)
	}
	return nil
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

// rootFS implements webdav.FileSystem on top of a mount's *os.Root.
type rootFS struct{ m *mount }

var _ webdav.FileSystem = (*rootFS)(nil)

func (f *rootFS) name(name string) (string, error) {
	if strings.ContainsAny(name, "\x00\\") || len(name) > maxPathLen {
		return "", &fs.PathError{Op: opOpen, Path: "", Err: fs.ErrInvalid}
	}
	rel := relPath(name)
	if err := f.m.check(rel); err != nil {
		return "", err
	}
	return rel, nil
}

func (f *rootFS) Mkdir(_ context.Context, name string, perm os.FileMode) error {
	rel, err := f.name(name)
	if err != nil {
		return err
	}
	if rel == "." {
		return &fs.PathError{Op: "mkdir", Path: name, Err: fs.ErrExist}
	}
	return mapErr(f.m.root.Mkdir(rel, perm))
}

func (f *rootFS) OpenFile(_ context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	rel, err := f.name(name)
	if err != nil {
		return nil, err
	}
	if flag&(os.O_WRONLY|os.O_RDWR) != 0 && flag&os.O_CREATE != 0 && flag&os.O_TRUNC != 0 {
		return f.m.createAtomic(rel, perm)
	}
	file, err := f.m.root.OpenFile(rel, flag, perm)
	if err != nil {
		return nil, mapErr(err)
	}
	return &davFile{File: file, m: f.m, rel: rel}, nil
}

func (f *rootFS) RemoveAll(_ context.Context, name string) error {
	if !f.m.caps.AllowDelete {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrPermission}
	}
	rel, err := f.name(name)
	if err != nil {
		return err
	}
	if rel == "." {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrPermission}
	}
	return mapErr(f.m.root.RemoveAll(rel))
}

func (f *rootFS) Rename(_ context.Context, oldName, newName string) error {
	oldRel, err := f.name(oldName)
	if err != nil {
		return err
	}
	newRel, err := f.name(newName)
	if err != nil {
		return err
	}
	if oldRel == "." || newRel == "." {
		return &fs.PathError{Op: "rename", Path: oldName, Err: fs.ErrPermission}
	}
	return mapErr(f.m.root.Rename(oldRel, newRel))
}

func (f *rootFS) Stat(_ context.Context, name string) (os.FileInfo, error) {
	rel, err := f.name(name)
	if err != nil {
		return nil, err
	}
	fi, err := f.m.root.Stat(rel)
	return fi, mapErr(err)
}

// davFile wraps an *os.File so directory reads honour hidden patterns and the
// symlink policy.
type davFile struct {
	*os.File
	m   *mount
	rel string
}

func (d *davFile) Readdir(count int) ([]fs.FileInfo, error) {
	for {
		infos, err := d.File.Readdir(count)
		out := infos[:0]
		for _, fi := range infos {
			if v, ok := d.m.visible(d.rel, fi); ok {
				out = append(out, v)
			}
		}
		if count <= 0 || len(out) > 0 || err != nil {
			return out, err
		}
	}
}

// createAtomic returns a File that writes to a temp file in the target's
// directory and renames it into place on a successful Close.
func (m *mount) createAtomic(rel string, perm os.FileMode) (webdav.File, error) {
	if rel == "." {
		return nil, &fs.PathError{Op: opOpen, Path: rel, Err: fs.ErrExist}
	}
	if fi, err := m.root.Stat(rel); err == nil {
		if fi.IsDir() {
			return nil, &fs.PathError{Op: opOpen, Path: rel, Err: fs.ErrExist}
		}
		perm = fi.Mode().Perm()
	}
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmp := path.Join(path.Dir(rel), tmpPrefix+hex.EncodeToString(rnd[:]))
	file, err := m.root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm&os.ModePerm)
	if err != nil {
		return nil, mapErr(err)
	}
	return &uploadFile{File: file, m: m, tmp: tmp, dst: rel}, nil
}

type uploadFile struct {
	*os.File
	m      *mount
	tmp    string
	dst    string
	failed bool
	closed bool
}

type writerOnly struct{ io.Writer }

func (u *uploadFile) Write(p []byte) (int, error) {
	n, err := u.File.Write(p)
	if err != nil {
		u.failed = true
	}
	return n, err
}

// ReadFrom streams src into the temp file using a pooled 128 KiB buffer.
func (u *uploadFile) ReadFrom(src io.Reader) (int64, error) {
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	n, err := io.CopyBuffer(writerOnly{u.File}, src, *bp)
	if err != nil {
		u.failed = true
	}
	return n, err
}

func (u *uploadFile) Readdir(int) ([]fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "readdir", Path: u.dst, Err: syscall.ENOTDIR}
}

var errUploadAborted = errors.New("fileserve: upload aborted")

func (u *uploadFile) Close() error {
	if u.closed {
		return nil
	}
	u.closed = true
	err := u.File.Close()
	if err == nil && u.failed {
		err = errUploadAborted
	}
	if err == nil {
		err = u.m.root.Rename(u.tmp, u.dst)
	}
	if err != nil {
		_ = u.m.root.Remove(u.tmp)
		return mapErr(err)
	}
	return nil
}

// virtualFS is the read-only virtual root listing mount names.
type virtualFS struct{ h *Handler }

var errReadOnlyRoot = &fs.PathError{Op: "write", Path: "/", Err: fs.ErrPermission}

func (v *virtualFS) Mkdir(context.Context, string, os.FileMode) error { return errReadOnlyRoot }
func (v *virtualFS) RemoveAll(context.Context, string) error          { return errReadOnlyRoot }
func (v *virtualFS) Rename(context.Context, string, string) error     { return errReadOnlyRoot }

func (v *virtualFS) Stat(_ context.Context, name string) (os.FileInfo, error) {
	rel := relPath(name)
	if rel == "." {
		return virtualDirInfo{name: "/"}, nil
	}
	m, ok := v.h.byName[rel]
	if !ok {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
	}
	return m.rootInfo(), nil
}

func (v *virtualFS) OpenFile(ctx context.Context, name string, flag int, _ os.FileMode) (webdav.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC) != 0 {
		return nil, errReadOnlyRoot
	}
	fi, err := v.Stat(ctx, name)
	if err != nil {
		return nil, err
	}
	vf := &virtualDir{info: fi}
	if relPath(name) == "." {
		for _, m := range v.h.mounts {
			vf.children = append(vf.children, m.rootInfo())
		}
	}
	return vf, nil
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

type virtualDir struct {
	info     fs.FileInfo
	children []fs.FileInfo
	pos      int
}

func (d *virtualDir) Close() error                   { return nil }
func (d *virtualDir) Read([]byte) (int, error)       { return 0, syscall.EISDIR }
func (d *virtualDir) Write([]byte) (int, error)      { return 0, errReadOnlyRoot }
func (d *virtualDir) Seek(int64, int) (int64, error) { return 0, nil }
func (d *virtualDir) Stat() (fs.FileInfo, error)     { return d.info, nil }

func (d *virtualDir) Readdir(count int) ([]fs.FileInfo, error) {
	if count <= 0 {
		out := d.children[d.pos:]
		d.pos = len(d.children)
		return out, nil
	}
	if d.pos >= len(d.children) {
		return nil, io.EOF
	}
	end := min(d.pos+count, len(d.children))
	out := d.children[d.pos:end]
	d.pos = end
	return out, nil
}
