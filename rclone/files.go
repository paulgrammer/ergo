package rclone

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path"
	"time"

	"ergo.services/ergo/gen"
)

// Files is a drive on a node - this one or another - as a standard Go
// filesystem (WritableFS), through that node's actors: the drive doesn't
// have to be mounted, and only the drive's node holds the credentials. It
// decides who may read and write (Drive.Access).
//
// Files sends from a process, so use it, and the files it opens, from that
// process only (in its callbacks). Opened files are read in chunks of
// FilesChunkSize, so large files are never sent whole; a file being written
// is sent on Close, in one message.
type Files struct {
	process gen.Process
	node    gen.Atom
	drive   string
	prefix  string
}

// FilesChunkSize is how much of a file one request reads.
const FilesChunkSize = 1 << 20

var _ WritableFS = Files{}

// FilesOf is a drive on the local node.
func FilesOf(process gen.Process, drive string) Files {
	return FilesOn(process, process.Node().Name(), drive)
}

// FilesOn is a drive on another node.
func FilesOn(process gen.Process, node gen.Atom, drive string) Files {
	return Files{process: process, node: node, drive: drive}
}

func (f Files) full(name string) string {
	return path.Join(f.prefix, rpath(name))
}

func (f Files) do(op, name string, r requestFile) (reply, error) {
	if iofs.ValidPath(name) == false {
		return reply{}, pathError(op, name, iofs.ErrInvalid)
	}
	r.Op, r.Path, r.Drive = op, f.full(name), f.drive
	out, err := callReply(f.process, f.node, r)
	if err == nil && out.Error != "" {
		err = errors.New(out.Error)
		if out.NotExist {
			err = ErrNotExist
		}
	}
	return out, pathError(op, name, err)
}

// Open opens a file for reading, or a directory (with ReadDir).
func (f Files) Open(name string) (iofs.File, error) {
	info, err := f.Stat(name)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		entries, err := f.ReadDir(name)
		if err != nil {
			return nil, err
		}
		return &dirFile{info: info.(fileInfo), entries: entries}, nil
	}
	return newFile(info.(fileInfo), FilesChunkSize, func(off, n int64) ([]byte, error) {
		r, err := f.do(opRead, name, requestFile{Offset: off, Length: n})
		return r.Data, err
	}), nil
}

// Stat describes a file or directory.
func (f Files) Stat(name string) (iofs.FileInfo, error) {
	r, err := f.do(opStat, name, requestFile{})
	if err != nil {
		return nil, err
	}
	info := r.Files[0].info()
	if name == "." {
		info.name = "."
	}
	return info, nil
}

// ReadDir lists a directory, sorted by name.
func (f Files) ReadDir(name string) ([]iofs.DirEntry, error) {
	r, err := f.do(opList, name, requestFile{})
	if err != nil {
		return nil, err
	}
	return dirEntries(r.Files), nil
}

// ReadFile reads a whole file, in one message.
func (f Files) ReadFile(name string) ([]byte, error) {
	r, err := f.do(opRead, name, requestFile{Length: -1})
	return r.Data, err
}

// Sub is a directory of the drive.
func (f Files) Sub(dir string) (iofs.FS, error) {
	if iofs.ValidPath(dir) == false {
		return nil, pathError("sub", dir, iofs.ErrInvalid)
	}
	f.prefix = f.full(dir)
	return f, nil
}

// Create opens name for writing; the file is sent on Close.
func (f Files) Create(name string) (io.WriteCloser, error) {
	if iofs.ValidPath(name) == false || name == "." {
		return nil, pathError("create", name, iofs.ErrInvalid)
	}
	return &bufferWriter{close: func(data []byte) error { return f.WriteFile(name, data, 0) }}, nil
}

// WriteFile writes data to name.
func (f Files) WriteFile(name string, data []byte, perm iofs.FileMode) error {
	_, err := f.do(opWrite, name, requestFile{Data: data})
	return err
}

// Remove removes a file or an empty directory.
func (f Files) Remove(name string) error {
	_, err := f.do(opRemove, name, requestFile{})
	return err
}

// Mkdir creates a directory and its parents.
func (f Files) Mkdir(name string, perm iofs.FileMode) error {
	_, err := f.do(opMkdir, name, requestFile{})
	return err
}

type bufferWriter struct {
	buf   bytes.Buffer
	close func([]byte) error
	done  bool
}

func (w *bufferWriter) Write(p []byte) (int, error) {
	if w.done {
		return 0, iofs.ErrClosed
	}
	return w.buf.Write(p)
}

func (w *bufferWriter) Close() error {
	if w.done {
		return iofs.ErrClosed
	}
	w.done = true
	return w.close(w.buf.Bytes())
}

// fileOp runs a file request on the drive's node, against its remote.
func fileOp(ctx context.Context, remote string, r requestFile) reply {
	var out reply
	b, err := NewFS(remote).WithContext(ctx).backend()
	if err == nil {
		switch r.Op {
		case opStat:
			var st fileStat
			if st, err = statPath(ctx, b, r.Path); err == nil {
				out.Files = []fileStat{st}
			}
		case opList:
			out.Files, err = listDir(ctx, b, r.Path)
		case opRead:
			out.Data, err = readRange(ctx, b, r.Path, r.Offset, r.Length)
		case opWrite:
			modTime := r.ModTime
			if modTime.IsZero() {
				modTime = time.Now()
			}
			err = writeFile(ctx, b, r.Path, r.Data, modTime)
		case opRemove:
			err = removePath(ctx, b, r.Path)
		case opMkdir:
			err = b.Mkdir(ctx, r.Path)
		case opRmdir:
			err = b.Rmdir(ctx, r.Path)
		default:
			err = fmt.Errorf("rclone: unknown file operation %q", r.Op)
		}
	}
	if err != nil {
		out.Error = err.Error()
		out.NotExist = errors.Is(err, ErrNotExist)
	}
	return out
}
