package rclone

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/operations"
)

// ErrNotExist is io/fs's: test errors with errors.Is(err, fs.ErrNotExist).
var ErrNotExist = iofs.ErrNotExist

// WritableFS is a standard Go filesystem (io/fs) that can also be written,
// with methods shaped like the os package's. FS (a remote, directly) and
// Files (a drive on a node, through its actors) are both one.
//
// Names are io/fs names: slash-separated, unrooted, "." for the top.
type WritableFS interface {
	iofs.StatFS
	iofs.ReadDirFS
	iofs.ReadFileFS
	iofs.SubFS

	// Create opens name for writing, replacing it; it is stored on Close.
	Create(name string) (io.WriteCloser, error)
	// WriteFile writes data to name, replacing it. perm is ignored: remotes
	// have no permissions.
	WriteFile(name string, data []byte, perm iofs.FileMode) error
	// Remove removes a file or an empty directory.
	Remove(name string) error
	// Mkdir creates a directory, and its parents ("." creates the remote's
	// root - a bucket, say). perm is ignored.
	Mkdir(name string, perm iofs.FileMode) error
}

// FS is a remote as a standard Go filesystem, read and written directly
// through rclone - no mount, no actor. A remote is "remote:path", with a
// remote from Options or a drive, or an on-the-fly one such as
// ":s3,provider=Other,endpoint='http://host:9000':bucket" or a drive on
// another node, ":ergo,node='storage@host',drive=media:". Safe for
// concurrent use.
type FS struct {
	remote string
	ctx    context.Context
}

var _ WritableFS = (*FS)(nil)

// NewFS returns the filesystem of a remote.
func NewFS(remote string) *FS {
	return &FS{remote: remote, ctx: context.Background()}
}

// WithContext returns the same filesystem with operations bound to ctx.
func (f *FS) WithContext(ctx context.Context) *FS {
	return &FS{remote: f.remote, ctx: ctx}
}

// Remote is the remote the filesystem works on.
func (f *FS) Remote() string { return f.remote }

func (f *FS) backend() (fs.Fs, error) {
	// Backends are cached across calls, like rclone does.
	b, err := cache.Get(f.ctx, f.remote)
	if err != nil && !errors.Is(err, fs.ErrorIsFile) {
		return nil, fmt.Errorf("rclone: %s: %w", f.remote, err)
	}
	return b, nil
}

// Open opens a file for reading, or a directory (with ReadDir).
func (f *FS) Open(name string) (iofs.File, error) {
	info, err := f.Stat(name)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if info.IsDir() {
		entries, err := f.ReadDir(name)
		if err != nil {
			return nil, err
		}
		return &dirFile{info: info.(fileInfo), entries: entries}, nil
	}
	b, err := f.backend()
	if err != nil {
		return nil, pathError("open", name, err)
	}
	p := rpath(name)
	return newFile(info.(fileInfo), 4<<20, func(off, n int64) ([]byte, error) {
		return readRange(f.ctx, b, p, off, n)
	}), nil
}

// Stat describes a file or directory.
func (f *FS) Stat(name string) (iofs.FileInfo, error) {
	if iofs.ValidPath(name) == false {
		return nil, pathError("stat", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	st, err := statPath(f.ctx, b, rpath(name))
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return st.info(), nil
}

// ReadDir lists a directory, sorted by name.
func (f *FS) ReadDir(name string) ([]iofs.DirEntry, error) {
	if iofs.ValidPath(name) == false {
		return nil, pathError("readdir", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return nil, pathError("readdir", name, err)
	}
	stats, err := listDir(f.ctx, b, rpath(name))
	if err != nil {
		return nil, pathError("readdir", name, err)
	}
	return dirEntries(stats), nil
}

// ReadFile reads a whole file.
func (f *FS) ReadFile(name string) ([]byte, error) {
	if iofs.ValidPath(name) == false {
		return nil, pathError("readfile", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return nil, pathError("readfile", name, err)
	}
	data, err := readRange(f.ctx, b, rpath(name), 0, -1)
	if err != nil {
		return nil, pathError("readfile", name, err)
	}
	return data, nil
}

// Sub is the filesystem of a directory.
func (f *FS) Sub(dir string) (iofs.FS, error) {
	if iofs.ValidPath(dir) == false {
		return nil, pathError("sub", dir, iofs.ErrInvalid)
	}
	if dir == "." {
		return f, nil
	}
	remote := f.remote
	if strings.HasSuffix(remote, ":") || strings.HasSuffix(remote, "/") {
		remote += dir
	} else {
		remote += "/" + dir
	}
	return &FS{remote: remote, ctx: f.ctx}, nil
}

// Create opens name for writing; what is written streams to the remote, and
// Close waits for it to be stored.
func (f *FS) Create(name string) (io.WriteCloser, error) {
	if iofs.ValidPath(name) == false || name == "." {
		return nil, pathError("create", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return nil, pathError("create", name, err)
	}
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := operations.Rcat(f.ctx, b, rpath(name), pr, time.Now(), nil)
		pr.CloseWithError(err)
		done <- err
	}()
	return &streamWriter{name: name, pw: pw, done: done}, nil
}

// WriteFile writes data to name.
func (f *FS) WriteFile(name string, data []byte, perm iofs.FileMode) error {
	if iofs.ValidPath(name) == false || name == "." {
		return pathError("write", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return pathError("write", name, err)
	}
	return pathError("write", name, writeFile(f.ctx, b, rpath(name), data, time.Now()))
}

// Remove removes a file or an empty directory.
func (f *FS) Remove(name string) error {
	if iofs.ValidPath(name) == false {
		return pathError("remove", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return pathError("remove", name, err)
	}
	return pathError("remove", name, removePath(f.ctx, b, rpath(name)))
}

// Mkdir creates a directory and its parents.
func (f *FS) Mkdir(name string, perm iofs.FileMode) error {
	if iofs.ValidPath(name) == false {
		return pathError("mkdir", name, iofs.ErrInvalid)
	}
	b, err := f.backend()
	if err != nil {
		return pathError("mkdir", name, err)
	}
	return pathError("mkdir", name, b.Mkdir(f.ctx, rpath(name)))
}

// The operations on an rclone backend, shared by FS and the requests a
// drive's node answers for Files and the ergo backend.

// rpath turns an io/fs name into an rclone path ("." is the root, "").
func rpath(name string) string {
	if name == "." {
		return ""
	}
	return name
}

func statPath(ctx context.Context, b fs.Fs, p string) (fileStat, error) {
	if p == "" {
		return fileStat{IsDir: true}, nil
	}
	obj, err := b.NewObject(ctx, p)
	if err == nil {
		return fileStat{Path: obj.Remote(), Size: obj.Size(), ModTime: obj.ModTime(ctx)}, nil
	}
	if !errors.Is(err, fs.ErrorObjectNotFound) && !errors.Is(err, fs.ErrorIsDir) && !errors.Is(err, fs.ErrorNotAFile) {
		return fileStat{}, err
	}
	// Not a file: a directory if its parent lists it.
	entries, lerr := b.List(ctx, parentOf(p))
	if lerr == nil {
		for _, e := range entries {
			if d, ok := e.(fs.Directory); ok && d.Remote() == p {
				return fileStat{Path: p, IsDir: true, ModTime: d.ModTime(ctx)}, nil
			}
		}
	}
	return fileStat{}, ErrNotExist
}

func parentOf(p string) string {
	dir := path.Dir(p)
	if dir == "." {
		return ""
	}
	return dir
}

func listDir(ctx context.Context, b fs.Fs, p string) ([]fileStat, error) {
	entries, err := b.List(ctx, p)
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil, ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	out := make([]fileStat, 0, len(entries))
	for _, e := range entries {
		st := fileStat{Path: e.Remote(), Size: e.Size(), ModTime: e.ModTime(ctx)}
		if _, ok := e.(fs.Directory); ok {
			st.IsDir, st.Size = true, 0
		}
		out = append(out, st)
	}
	return out, nil
}

// readRange reads n bytes at off (n < 0: to the end).
func readRange(ctx context.Context, b fs.Fs, p string, off, n int64) ([]byte, error) {
	obj, err := b.NewObject(ctx, p)
	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorIsDir) || errors.Is(err, fs.ErrorNotAFile) {
		return nil, ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	var opts []fs.OpenOption
	switch {
	case n > 0:
		opts = append(opts, &fs.RangeOption{Start: off, End: off + n - 1})
	case n == 0:
		return nil, nil
	case off > 0:
		opts = append(opts, &fs.SeekOption{Offset: off})
	}
	rc, err := obj.Open(ctx, opts...)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func writeFile(ctx context.Context, b fs.Fs, p string, data []byte, modTime time.Time) error {
	_, err := operations.Rcat(ctx, b, p, io.NopCloser(bytes.NewReader(data)), modTime, nil)
	return err
}

// removePath removes a file, or else an empty directory.
func removePath(ctx context.Context, b fs.Fs, p string) error {
	obj, err := b.NewObject(ctx, p)
	if err == nil {
		return operations.DeleteFile(ctx, obj)
	}
	if !errors.Is(err, fs.ErrorObjectNotFound) && !errors.Is(err, fs.ErrorIsDir) && !errors.Is(err, fs.ErrorNotAFile) {
		return err
	}
	// Some backends (buckets) don't fail to remove a directory that isn't
	// there, so check first.
	if _, err := statPath(ctx, b, p); err != nil {
		return err
	}
	if err := b.Rmdir(ctx, p); err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			return ErrNotExist
		}
		return err
	}
	return nil
}

func pathError(op, name string, err error) error {
	if err == nil {
		return nil
	}
	var pe *iofs.PathError
	if errors.As(err, &pe) {
		return err
	}
	return &iofs.PathError{Op: op, Path: name, Err: err}
}

// fileStat describes a file or directory on the wire.
type fileStat struct {
	Path    string
	Size    int64
	ModTime time.Time
	IsDir   bool
}

func (s fileStat) info() fileInfo {
	name := path.Base(s.Path)
	if s.Path == "" {
		name = "."
	}
	return fileInfo{name: name, size: s.Size, modTime: s.ModTime, dir: s.IsDir}
}

func dirEntries(stats []fileStat) []iofs.DirEntry {
	out := make([]iofs.DirEntry, len(stats))
	for i, s := range stats {
		out[i] = s.info()
	}
	slices.SortFunc(out, func(a, b iofs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return out
}

// fileInfo is an fs.FileInfo and an fs.DirEntry.
type fileInfo struct {
	name    string
	size    int64
	modTime time.Time
	dir     bool
}

func (i fileInfo) Name() string       { return i.name }
func (i fileInfo) Size() int64        { return i.size }
func (i fileInfo) ModTime() time.Time { return i.modTime }
func (i fileInfo) IsDir() bool        { return i.dir }
func (i fileInfo) Sys() any           { return nil }
func (i fileInfo) Mode() iofs.FileMode {
	if i.dir {
		return iofs.ModeDir | 0o755
	}
	return 0o644
}
func (i fileInfo) Type() iofs.FileMode          { return i.Mode().Type() }
func (i fileInfo) Info() (iofs.FileInfo, error) { return i, nil }
func (i fileInfo) String() string               { return iofs.FormatFileInfo(i) }

// file is an open file, read in chunks through readAt: one ranged read per
// chunk, so a large file is never read whole. It is an io.ReadSeeker and an
// io.ReaderAt (what http.FS wants).
type file struct {
	info   fileInfo
	chunk  int64
	readAt func(off, n int64) ([]byte, error)
	off    int64
	buf    []byte
	bufOff int64
	closed bool
}

func newFile(info fileInfo, chunk int64, readAt func(off, n int64) ([]byte, error)) *file {
	return &file{info: info, chunk: chunk, readAt: readAt}
}

func (f *file) Stat() (iofs.FileInfo, error) { return f.info, nil }
func (f *file) Close() error                 { f.closed = true; f.buf = nil; return nil }

func (f *file) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.off)
	f.off += int64(n)
	if err == io.EOF && n > 0 {
		err = nil
	}
	return n, err
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, iofs.ErrClosed
	}
	if off < 0 {
		return 0, iofs.ErrInvalid
	}
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		if pos >= f.info.size {
			return n, io.EOF
		}
		if pos < f.bufOff || pos >= f.bufOff+int64(len(f.buf)) {
			data, err := f.readAt(pos, f.chunk)
			if err != nil {
				return n, err
			}
			if len(data) == 0 {
				return n, io.EOF
			}
			f.buf, f.bufOff = data, pos
		}
		n += copy(p[n:], f.buf[pos-f.bufOff:])
	}
	return n, nil
}

func (f *file) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += f.off
	case io.SeekEnd:
		offset += f.info.size
	default:
		return 0, iofs.ErrInvalid
	}
	if offset < 0 {
		return 0, iofs.ErrInvalid
	}
	f.off = offset
	return offset, nil
}

// dirFile is an open directory.
type dirFile struct {
	info    fileInfo
	entries []iofs.DirEntry
	pos     int
}

func (d *dirFile) Stat() (iofs.FileInfo, error) { return d.info, nil }
func (d *dirFile) Close() error                 { return nil }
func (d *dirFile) Read([]byte) (int, error) {
	return 0, &iofs.PathError{Op: "read", Path: d.info.name, Err: errors.New("is a directory")}
}

func (d *dirFile) ReadDir(n int) ([]iofs.DirEntry, error) {
	rest := d.entries[d.pos:]
	if n <= 0 {
		d.pos = len(d.entries)
		return rest, nil
	}
	if len(rest) == 0 {
		return nil, io.EOF
	}
	if n > len(rest) {
		n = len(rest)
	}
	d.pos += n
	return rest[:n], nil
}

// streamWriter is a file being written: a pipe into the upload.
type streamWriter struct {
	name string
	pw   *io.PipeWriter
	done chan error
}

func (w *streamWriter) Write(p []byte) (int, error) { return w.pw.Write(p) }

func (w *streamWriter) Close() error {
	w.pw.Close()
	return pathError("write", w.name, <-w.done)
}
