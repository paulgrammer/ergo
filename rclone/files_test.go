package rclone

import (
	"errors"
	"io"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"ergo.services/ergo/gen"
)

// Direct access, no mount: FS is an io/fs.FS over a remote.
func TestFS(t *testing.T) {
	f := NewFS(":memory:fs-test")
	if err := f.WriteFile("a/b.txt", []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := f.Create("c.txt")
	if err != nil {
		t.Fatal(err)
	}
	io.WriteString(w, "world!")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fstest.TestFS(f, "a/b.txt", "c.txt"); err != nil {
		t.Fatal(err)
	}
	if b, err := fs.ReadFile(f, "a/b.txt"); err != nil || string(b) != "hello" {
		t.Errorf("read %q %v", b, err)
	}
	if info, err := fs.Stat(f, "c.txt"); err != nil || info.Size() != 6 || info.Name() != "c.txt" {
		t.Errorf("stat: %v %v", info, err)
	}
	if info, err := fs.Stat(f, "a"); err != nil || info.IsDir() == false {
		t.Errorf("stat dir: %v %v", info, err)
	}
	if got := walk(t, f); got != ".,a/,a/b.txt,c.txt" {
		t.Errorf("walk: %s", got)
	}
	sub, err := fs.Sub(f, "a")
	if err != nil {
		t.Fatal(err)
	}
	if b, err := fs.ReadFile(sub, "b.txt"); err != nil || string(b) != "hello" {
		t.Errorf("sub read %q %v", b, err)
	}

	if err := f.Remove("c.txt"); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		func() error { _, err := f.Stat("c.txt"); return err }(),
		func() error { _, err := f.Open("c.txt"); return err }(),
		f.Remove("c.txt"),
	} {
		if errors.Is(err, fs.ErrNotExist) == false {
			t.Errorf("missing file: %v", err)
		}
	}
	if _, err := f.Open("../x"); errors.Is(err, fs.ErrInvalid) == false {
		t.Errorf("invalid path: %v", err)
	}
}

// walk lists every path under fsys, directories with a trailing slash.
func walk(t *testing.T, fsys fs.FS) string {
	t.Helper()
	var out []string
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && p != "." {
			p += "/"
		}
		out = append(out, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return strings.Join(out, ",")
}

// Files through the actors: a drive with no Path is not mounted, and its
// files are reached from this node and from another one.
func TestFiles_ThroughActors(t *testing.T) {
	f := newFake()
	o := Options{
		Remotes: map[string]Remote{"files-mem": {Type: "memory"}},
		Drives:  []Drive{{Name: "docs", Remote: "files-mem:docs"}},
	}
	f.install(&o)
	node, port := startNode(t, "files@localhost", o)
	pid, _ := spawnProbe(t, node)

	if mounts, _ := f.counts(); mounts != 0 {
		t.Error("a drive with no Path was mounted")
	}
	list := run(t, node, pid, func(p gen.Process) any { l, _ := List(p); return l }).([]MountInfo)
	if len(list) != 1 || list[0].State != StateDirect {
		t.Fatalf("list: %+v", list)
	}

	got := run(t, node, pid, func(p gen.Process) any {
		files := FilesOf(p, "docs")
		if err := files.WriteFile("notes/today.txt", []byte("local write"), 0o644); err != nil {
			return err
		}
		data, err := files.ReadFile("notes/today.txt")
		if err != nil {
			return err
		}
		return string(data)
	})
	if got != "local write" {
		t.Fatalf("local: %v", got)
	}

	// From another node, over the Ergo network.
	co := Options{}
	newFake().install(&co)
	other, _ := startNode(t, "files-client@localhost", co)
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := other.Network().AddRoute("^files@localhost$", route, 10); err != nil {
		t.Fatal(err)
	}
	opid, _ := spawnProbe(t, other)
	got = run(t, other, opid, func(p gen.Process) any {
		files := FilesOn(p, node.Name(), "docs")
		if err := files.WriteFile("remote.txt", []byte("from another node"), 0o644); err != nil {
			return err
		}
		info, err := files.Stat("remote.txt")
		if err != nil {
			return err
		}
		if err := fstest.TestFS(files, "notes/today.txt", "remote.txt"); err != nil {
			return err
		}
		all := walk(t, files)
		if err := files.Remove("notes/today.txt"); err != nil {
			return err
		}
		_, missing := files.ReadFile("notes/today.txt")
		_, noDrive := FilesOn(p, node.Name(), "nope").ReadFile("x")
		return []any{info, all, missing, noDrive}
	})
	res, ok := got.([]any)
	if ok == false {
		t.Fatalf("remote: %v", got)
	}
	if info := res[0].(fs.FileInfo); info.Size() != int64(len("from another node")) {
		t.Errorf("remote stat: %v", info)
	}
	if res[1] != ".,notes/,notes/today.txt,remote.txt" {
		t.Errorf("remote list: %v", res[1])
	}
	if err, _ := res[2].(error); errors.Is(err, fs.ErrNotExist) == false {
		t.Errorf("read a removed file: %v", res[2])
	}
	if err, _ := res[3].(error); err == nil || strings.Contains(err.Error(), "no drive") == false {
		t.Errorf("unknown drive: %v", res[3])
	}

	// The file written remotely is in the remote, for FS too.
	if info, err := NewFS("files-mem:docs").Stat("remote.txt"); err != nil || info.Size() == 0 {
		t.Errorf("FS sees: %v %v", info, err)
	}
}

// The credentials stay on the node with the drive; other nodes may read or
// write as its Access says, and manage drives as MountFrom says.
func TestFiles_Access(t *testing.T) {
	o := Options{
		Remotes: map[string]Remote{"acl-mem": {Type: "memory"}},
		Drives: []Drive{{Name: "media", Remote: "acl-mem:media", Access: &Access{
			Read:  []string{"^ro@"},
			Write: []string{"^rw@"},
		}}},
		MountFrom: []string{}, // nobody else
	}
	newFake().install(&o)
	owner, port := startNode(t, "owner@localhost", o)

	client := func(name gen.Atom) (gen.Node, gen.PID) {
		co := Options{}
		newFake().install(&co)
		n, _ := startNode(t, name, co)
		route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
		if err := n.Network().AddRoute("^owner@localhost$", route, 10); err != nil {
			t.Fatal(err)
		}
		pid, _ := spawnProbe(t, n)
		return n, pid
	}
	errOf := func(n gen.Node, pid gen.PID, f func(Files) error) error {
		err, _ := run(t, n, pid, func(p gen.Process) any { return f(FilesOn(p, owner.Name(), "media")) }).(error)
		return err
	}
	write := func(f Files) error { return f.WriteFile("x.txt", []byte("x"), 0o644) }
	read := func(f Files) error { _, err := f.ReadFile("x.txt"); return err }
	list := func(f Files) error { _, err := f.ReadDir("."); return err }

	rw, rwPID := client("rw@localhost")
	ro, roPID := client("ro@localhost")
	other, otherPID := client("other@localhost")

	if err := errOf(rw, rwPID, write); err != nil {
		t.Fatalf("writer write: %v", err)
	}
	if err := errOf(rw, rwPID, read); err != nil {
		t.Errorf("writer read: %v", err)
	}
	if err := errOf(ro, roPID, read); err != nil {
		t.Errorf("reader read: %v", err)
	}
	if err := errOf(ro, roPID, list); err != nil {
		t.Errorf("reader list: %v", err)
	}
	for name, err := range map[string]error{
		"reader write":  errOf(ro, roPID, write),
		"reader remove": errOf(ro, roPID, func(f Files) error { return f.Remove("x.txt") }),
		"other read":    errOf(other, otherPID, read),
	} {
		if err == nil || strings.Contains(err.Error(), "may not") == false {
			t.Errorf("%s: %v", name, err)
		}
	}
	// MountFrom is empty: no other node manages drives here.
	err, _ := run(t, rw, rwPID, func(p gen.Process) any {
		_, err := MountOn(p, owner.Name(), Drive{Name: "more", Remote: "acl-mem:more"})
		return err
	}).(error)
	if err == nil || strings.Contains(err.Error(), "may not manage") == false {
		t.Errorf("MountOn: %v", err)
	}
}
