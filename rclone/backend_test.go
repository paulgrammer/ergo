package rclone

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fspath"
)

// A node with no credentials uses a drive on another node through the ergo
// backend: rclone itself (here FS; a mount works the same way) sees an
// ordinary remote.
func TestBackend_DriveOnAnotherNode(t *testing.T) {
	o := Options{
		Remotes: map[string]Remote{"be-mem": {Type: "memory"}},
		Drives: []Drive{{Name: "media", Remote: "be-mem:be-media", Access: &Access{
			Read: []string{"^be-reader@"}, Write: []string{"^be-client@"},
		}}},
	}
	newFake().install(&o)
	owner, port := startNode(t, "be-owner@localhost", o)
	for _, name := range []gen.Atom{"be-client@localhost", "be-reader@localhost"} {
		co := Options{}
		newFake().install(&co)
		n, _ := startNode(t, name, co)
		route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
		if err := n.Network().AddRoute("^be-owner@localhost$", route, 10); err != nil {
			t.Fatal(err)
		}
	}
	remote := func(from, root string) string {
		// from= picks the local node, as all three run in this process.
		return fmt.Sprintf(":ergo,node='%s',drive=media,from='%s':%s", string(owner.Name()), from, root)
	}

	ctx := context.Background()
	s := NewFS(remote("be-client@localhost", ""))
	if err := s.WriteFile("docs/a.txt", []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := walk(t, s); got != ".,docs/,docs/a.txt" {
		t.Fatalf("walk: %s", got)
	}
	if info, err := s.Stat("docs/a.txt"); err != nil || info.Size() != 10 {
		t.Errorf("stat: %v %v", info, err)
	}

	// A range, as a mount reads.
	f, err := fs.NewFs(ctx, remote("be-client@localhost", "docs"))
	if err != nil {
		t.Fatal(err)
	}
	obj, err := f.NewObject(ctx, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := obj.Open(ctx, &fs.RangeOption{Start: 2, End: 5})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	if string(b) != "2345" {
		t.Errorf("range read %q", b)
	}
	if _, err := f.NewObject(ctx, "missing.txt"); errors.Is(err, fs.ErrorObjectNotFound) == false {
		t.Errorf("missing object: %v", err)
	}

	// The data is on the owner's remote.
	if info, err := NewFS("be-mem:be-media").Stat("docs/a.txt"); err != nil || info.Size() != 10 {
		t.Errorf("owner sees: %v %v", info, err)
	}

	// A read-only node reads, but can't write.
	ro := NewFS(remote("be-reader@localhost", ""))
	if _, err := ro.Stat("docs/a.txt"); err != nil {
		t.Errorf("reader stat: %v", err)
	}
	if err := ro.WriteFile("nope.txt", []byte("x"), 0o644); err == nil || strings.Contains(err.Error(), "may not") == false {
		t.Errorf("reader write: %v", err)
	}

	if err := s.Remove("docs/a.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stat("docs/a.txt"); errors.Is(err, ErrNotExist) == false {
		t.Errorf("after delete: %v", err)
	}
}

func TestDriveRemote(t *testing.T) {
	for _, c := range []struct {
		node        gen.Atom
		drive, root string
		want        string
	}{
		{"worker@worker-a", "media", "", ":ergo,node='worker@worker-a',drive='media':"},
		{"n@h", "it's", "a/b", ":ergo,node='n@h',drive='it''s':a/b"},
	} {
		if got := DriveRemote(c.node, c.drive, c.root); got != c.want {
			t.Errorf("DriveRemote(%s, %s, %s) = %s, want %s", c.node, c.drive, c.root, got, c.want)
		}
	}
	// rclone parses it back.
	p, err := fspath.Parse(DriveRemote("n@h", "it's", "a"))
	if err != nil || p.Name != ":ergo" || p.Config["node"] != "n@h" || p.Config["drive"] != "it's" || p.Path != "a" {
		t.Errorf("parsed: %+v %v", p, err)
	}
}
