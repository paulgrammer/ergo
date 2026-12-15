package rclone

// The "ergo" backend: an rclone remote whose storage is a drive on another
// Ergo node. Every operation is a request to that node's rclone application,
// which does it with its own credentials - so a node can mount or use a drive
// it has no credentials for:
//
//	:ergo,node='storage@host',drive='media':reports
//
// The node with the drive decides who may read and write (Drive.Access).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	"ergo.services/ergo/gen"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/hash"
)

// BackendName is the rclone backend that reaches drives on other nodes.
const BackendName = "ergo"

// DriveRemote is the rclone remote for the drive on node, at root inside it
// ("" for the whole drive): use it as a Drive's Remote to mount that drive
// here, or with NewFS. A gen.Atom formats with quotes, so build the string
// here rather than with fmt.
func DriveRemote(node gen.Atom, drive, root string) string {
	quote := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	return fmt.Sprintf(":%s,node=%s,drive=%s:%s", BackendName, quote(string(node)), quote(drive), root)
}

func init() {
	// rclone looks for docs of every backend it registers and logs an error
	// for one that isn't its own: quiet for that one call.
	ci := fs.GetConfig(context.TODO())
	level := ci.LogLevel
	ci.LogLevel = fs.LogLevelCritical
	defer func() { ci.LogLevel = level }()

	fs.Register(&fs.RegInfo{
		Name:        BackendName,
		Description: "A drive on another Ergo node running the rclone application",
		NewFs:       newErgoFs,
		Options: []fs.Option{{
			Name:     "node",
			Help:     "The Ergo node that has the drive, e.g. storage@host.",
			Required: true,
		}, {
			Name:     "drive",
			Help:     "The drive's name on that node.",
			Required: true,
		}, {
			Name:     "from",
			Help:     "The local Ergo node to send from. Default: the one running the rclone application.",
			Advanced: true,
		}},
	})
}

// nodes are the local nodes running the application, for the backend to
// send its requests from.
var nodes = struct {
	sync.Mutex
	byName map[gen.Atom]gen.Node
}{byName: map[gen.Atom]gen.Node{}}

func registerNode(n gen.Node) {
	nodes.Lock()
	nodes.byName[n.Name()] = n
	nodes.Unlock()
}

func unregisterNode(n gen.Node) {
	nodes.Lock()
	delete(nodes.byName, n.Name())
	nodes.Unlock()
}

func localNode(name string) (gen.Node, error) {
	nodes.Lock()
	defer nodes.Unlock()
	if name != "" {
		if n, ok := nodes.byName[gen.Atom(name)]; ok {
			return n, nil
		}
		return nil, fmt.Errorf("rclone: no local node %q runs the application", name)
	}
	if len(nodes.byName) != 1 {
		return nil, fmt.Errorf("rclone: %d local nodes run the application; set from= to pick one", len(nodes.byName))
	}
	for _, n := range nodes.byName {
		return n, nil
	}
	return nil, nil
}

type ergoOptions struct {
	Node  string `config:"node"`
	Drive string `config:"drive"`
	From  string `config:"from"`
}

type ergoFs struct {
	name     string
	root     string
	opt      ergoOptions
	features *fs.Features
}

func newErgoFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	var opt ergoOptions
	if err := configstruct.Set(m, &opt); err != nil {
		return nil, err
	}
	if opt.Node == "" || opt.Drive == "" {
		return nil, errors.New("rclone ergo backend: node and drive are required")
	}
	f := &ergoFs{name: name, root: strings.Trim(root, "/"), opt: opt}
	f.features = (&fs.Features{CanHaveEmptyDirectories: true}).Fill(ctx, f)

	// Pointing at a file: rclone wants the parent and ErrorIsFile.
	if f.root != "" {
		if r, err := f.call(requestFile{Op: opStat, Path: f.root}); err == nil && len(r.Files) == 1 && r.Files[0].IsDir == false {
			f.root = strings.Trim(path.Dir(f.root), "/.")
			return f, fs.ErrorIsFile
		}
	}
	return f, nil
}

func (f *ergoFs) Name() string { return f.name }
func (f *ergoFs) Root() string { return f.root }
func (f *ergoFs) String() string {
	return fmt.Sprintf("drive %s on %s:%s", f.opt.Drive, f.opt.Node, f.root)
}
func (f *ergoFs) Precision() time.Duration { return time.Second }
func (f *ergoFs) Hashes() hash.Set         { return hash.Set(hash.None) }
func (f *ergoFs) Features() *fs.Features   { return f.features }

func (f *ergoFs) full(p string) string {
	return strings.Trim(path.Join(f.root, p), "/")
}

// rel turns a path on the drive back into one relative to the root.
func (f *ergoFs) rel(p string) string {
	if f.root == "" {
		return p
	}
	return strings.TrimPrefix(strings.TrimPrefix(p, f.root), "/")
}

func (f *ergoFs) call(r requestFile) (reply, error) {
	n, err := localNode(f.opt.From)
	if err != nil {
		return reply{}, err
	}
	r.Drive = f.opt.Drive
	to := gen.ProcessID{Name: nameMounter, Node: gen.Atom(f.opt.Node)}
	v, err := n.CallWithTimeout(to, r, int(DefaultCallTimeout.Seconds()))
	if err != nil {
		return reply{}, err
	}
	out, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("rclone: unexpected reply from the drive's node")
	}
	if out.Error != "" {
		if out.NotExist {
			return out, ErrNotExist
		}
		return out, errors.New(out.Error)
	}
	return out, nil
}

func (f *ergoFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	r, err := f.call(requestFile{Op: opList, Path: f.full(dir)})
	if errors.Is(err, ErrNotExist) {
		return nil, fs.ErrorDirNotFound
	}
	if err != nil {
		return nil, err
	}
	entries := make(fs.DirEntries, 0, len(r.Files))
	for _, info := range r.Files {
		remote := f.rel(info.Path)
		if info.IsDir {
			entries = append(entries, fs.NewDir(remote, info.ModTime))
			continue
		}
		entries = append(entries, &ergoObject{fs: f, remote: remote, size: info.Size, modTime: info.ModTime})
	}
	return entries, nil
}

func (f *ergoFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	r, err := f.call(requestFile{Op: opStat, Path: f.full(remote)})
	if errors.Is(err, ErrNotExist) {
		return nil, fs.ErrorObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	info := r.Files[0]
	return &ergoObject{fs: f, remote: remote, size: info.Size, modTime: info.ModTime}, nil
}

func (f *ergoFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	o := &ergoObject{fs: f, remote: src.Remote()}
	return o, o.Update(ctx, in, src, options...)
}

func (f *ergoFs) Mkdir(ctx context.Context, dir string) error {
	_, err := f.call(requestFile{Op: opMkdir, Path: f.full(dir)})
	return err
}

func (f *ergoFs) Rmdir(ctx context.Context, dir string) error {
	_, err := f.call(requestFile{Op: opRmdir, Path: f.full(dir)})
	if errors.Is(err, ErrNotExist) {
		return fs.ErrorDirNotFound
	}
	return err
}

type ergoObject struct {
	fs      *ergoFs
	remote  string
	size    int64
	modTime time.Time
}

func (o *ergoObject) Fs() fs.Info                           { return o.fs }
func (o *ergoObject) String() string                        { return o.remote }
func (o *ergoObject) Remote() string                        { return o.remote }
func (o *ergoObject) Size() int64                           { return o.size }
func (o *ergoObject) ModTime(ctx context.Context) time.Time { return o.modTime }
func (o *ergoObject) Storable() bool                        { return true }

func (o *ergoObject) Hash(ctx context.Context, t hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

func (o *ergoObject) SetModTime(ctx context.Context, t time.Time) error {
	return fs.ErrorCantSetModTime
}

func (o *ergoObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	req := requestFile{Op: opRead, Path: o.fs.full(o.remote), Length: -1}
	for _, option := range options {
		switch x := option.(type) {
		case *fs.RangeOption:
			offset, limit := x.Decode(o.size)
			req.Offset, req.Length = offset, limit
		case *fs.SeekOption:
			req.Offset = x.Offset
		}
	}
	r, err := o.fs.call(req)
	if errors.Is(err, ErrNotExist) {
		return nil, fs.ErrorObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(r.Data)), nil
}

// Update sends the whole file in one message: the drive's node streams it to
// the remote.
func (o *ergoObject) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	data, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	modTime := src.ModTime(ctx)
	if _, err := o.fs.call(requestFile{Op: opWrite, Path: o.fs.full(o.remote), Data: data, ModTime: modTime}); err != nil {
		return err
	}
	o.size, o.modTime = int64(len(data)), modTime
	return nil
}

func (o *ergoObject) Remove(ctx context.Context) error {
	_, err := o.fs.call(requestFile{Op: opRemove, Path: o.fs.full(o.remote)})
	if errors.Is(err, ErrNotExist) {
		return fs.ErrorObjectNotFound
	}
	return err
}

var (
	_ fs.Fs     = (*ergoFs)(nil)
	_ fs.Object = (*ergoObject)(nil)
)
