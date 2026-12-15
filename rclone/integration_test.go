//go:build integration && linux

package rclone

// Mounts a bucket on an S3 store through FUSE. Needs a Linux host with FUSE
// and an S3 endpoint; test/docker-compose.yml provides both (RustFS):
//
//	docker compose -f test/docker-compose.yml run --rm test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"ergo.services/ergo/gen"
	"github.com/rclone/rclone/fs"
	"golang.org/x/sys/unix"
)

// The test process serves the FUSE mounts, so it must not open their files
// itself: Go's runtime poller would wait on a FUSE request that this same
// process has to answer, and the network the mount needs stalls with it.
// Other processes use the mounts, as they do in production.

func readMounted(path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "cat", path).Output()
}

func writeMounted(path string, data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", `cat > "$0"`, path)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	return nil
}

func s3Remote(t *testing.T) Remote {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_ENDPOINT not set")
	}
	return Remote{Type: "s3", Params: map[string]string{
		"provider":          "Other",
		"endpoint":          endpoint,
		"access_key_id":     os.Getenv("S3_ACCESS_KEY"),
		"secret_access_key": os.Getenv("S3_SECRET_KEY"),
		"region":            "us-east-1",
	}}
}

func isMountPoint(t *testing.T, path string) bool {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if fields := strings.Fields(s.Text()); len(fields) > 4 && fields[4] == path {
			return true
		}
	}
	return false
}

func TestIntegration_MountS3(t *testing.T) {
	remote := s3Remote(t)
	o := Options{
		Remotes:       map[string]Remote{"itest": remote},
		Drives:        []Drive{{Name: "bucket", Remote: "itest:itest-bucket", Path: "/mnt/itest", Options: map[string]string{"vfs_cache_mode": "writes"}}},
		RetryInterval: time.Second,
	}
	node, _ := startNode(t, "itest@localhost", o)
	pid, events := spawnProbe(t, node)

	// The store may still be starting: create the bucket when it answers.
	ctx := context.Background()
	var bucket fs.Fs
	eventually(t, "the bucket", func() bool {
		f, err := fs.NewFs(ctx, "itest:itest-bucket")
		if err == nil && f.Mkdir(ctx, "") == nil {
			bucket = f
			return true
		}
		return false
	})
	eventually(t, "the mount", func() bool { return isMountPoint(t, "/mnt/itest") })

	// Write through the mount, read it back.
	want := "written through a FUSE mount, " + time.Now().String()
	if err := writeMounted("/mnt/itest/hello.txt", []byte(want)); err != nil {
		t.Fatal(err)
	}
	if got, err := readMounted("/mnt/itest/hello.txt"); err != nil || string(got) != want {
		t.Fatalf("read back: %q %v", got, err)
	}

	// An external unmount: the drive is mounted again.
	if err := unix.Unmount("/mnt/itest", unix.MNT_DETACH); err != nil {
		t.Fatal(err)
	}
	nextOf[MountDown](t, events)
	eventually(t, "remounted", func() bool { return isMountPoint(t, "/mnt/itest") })

	// A drive added at run time on the same bucket, read-only.
	got := run(t, node, pid, func(p gen.Process) any {
		info, err := Mount(p, Drive{Name: "ro", Remote: "itest:itest-bucket", Path: "/mnt/itest-ro", ReadOnly: true})
		if err != nil {
			return err
		}
		return info
	})
	if _, ok := got.(MountInfo); ok == false {
		t.Fatalf("Mount: %v", got)
	}
	eventuallyWithin(t, 30*time.Second, "the file in the second mount", func() bool {
		b, err := readMounted("/mnt/itest-ro/hello.txt")
		return err == nil && string(b) == want
	})
	if err := writeMounted("/mnt/itest-ro/nope.txt", []byte("x")); err == nil {
		t.Error("wrote to a read-only drive")
	}

	// Unmount: uploads finish first, then the mount is gone.
	for _, name := range []string{"bucket", "ro"} {
		if err, _ := run(t, node, pid, func(p gen.Process) any { return Unmount(p, name) }).(error); err != nil {
			t.Fatalf("unmount %s: %v", name, err)
		}
	}
	if isMountPoint(t, "/mnt/itest") || isMountPoint(t, "/mnt/itest-ro") {
		t.Error("still mounted after Unmount")
	}

	// The object is in the bucket, as written.
	obj, err := bucket.NewObject(ctx, "hello.txt")
	if err != nil {
		t.Fatalf("object: %v", err)
	}
	r, err := obj.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if b, _ := io.ReadAll(r); string(b) != want {
		t.Errorf("object holds %q", b)
	}
}

// Direct access to S3, no mount: Files through the actor, and FS.
func TestIntegration_FilesS3(t *testing.T) {
	remote := s3Remote(t)
	o := Options{
		Remotes: map[string]Remote{"ifiles": remote},
		Drives:  []Drive{{Name: "docs", Remote: "ifiles:ifiles-bucket"}},
	}
	node, _ := startNode(t, "ifiles@localhost", o)
	pid, _ := spawnProbe(t, node)

	s := NewFS("ifiles:ifiles-bucket")
	eventually(t, "the bucket", func() bool { return s.Mkdir(".", 0o755) == nil })

	got := run(t, node, pid, func(p gen.Process) any {
		files := FilesOf(p, "docs")
		if err := files.WriteFile("reports/q1.txt", []byte("direct to s3"), 0o644); err != nil {
			return err
		}
		data, err := files.ReadFile("reports/q1.txt")
		if err != nil {
			return err
		}
		if err := fstest.TestFS(files, "reports/q1.txt"); err != nil {
			return err
		}
		return string(data) + " " + walk(t, files)
	})
	if got != "direct to s3 .,reports/,reports/q1.txt" {
		t.Fatalf("files: %v", got)
	}
	if info, err := s.Stat("reports/q1.txt"); err != nil || info.Size() != 12 {
		t.Errorf("FS stat: %v %v", info, err)
	}
	if isMountPoint(t, "/mnt") {
		t.Error("something got mounted")
	}
}

// A node with no S3 credentials mounts a drive that lives on another node:
// the ergo backend sends every operation to the owner, which uses its own.
func TestIntegration_MountWithoutCredentials(t *testing.T) {
	remote := s3Remote(t)
	oo := Options{
		Remotes: map[string]Remote{"iowner": remote},
		Drives: []Drive{{Name: "shared", Remote: "iowner:ishared-bucket", Access: &Access{
			Write: []string{"^iclient@"},
		}}},
	}
	owner, port := startNode(t, "iowner@localhost", oo)
	bucket := NewFS("iowner:ishared-bucket")
	eventually(t, "the bucket", func() bool { return bucket.Mkdir(".", 0o755) == nil })

	client, _ := startNode(t, "iclient@localhost", Options{}) // no remotes, no credentials
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := client.Network().AddRoute("^iowner@localhost$", route, 10); err != nil {
		t.Fatal(err)
	}
	pid, _ := spawnProbe(t, client)
	got := run(t, client, pid, func(p gen.Process) any {
		_, err := Mount(p, Drive{
			Name:    "shared",
			Remote:  ":ergo,node='iowner@localhost',drive=shared,from='iclient@localhost':",
			Path:    "/mnt/ishared",
			Options: map[string]string{"vfs_cache_mode": "writes", "vfs_write_back": "0s", "dir_cache_time": "1s"},
		})
		return err
	})
	if err, _ := got.(error); err != nil {
		t.Fatal(err)
	}

	if err := writeMounted("/mnt/ishared/from-client.txt", []byte("no credentials here")); err != nil {
		t.Fatal(err)
	}
	// The owner wrote it to S3.
	eventually(t, "the object in the bucket", func() bool {
		info, err := bucket.Stat("from-client.txt")
		return err == nil && info.Size() == int64(len("no credentials here"))
	})
	// And a file the owner writes is read through the client's mount.
	if err := bucket.WriteFile("from-owner.txt", []byte("hello client"), 0o644); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the owner's file in the mount", func() bool {
		b, err := readMounted("/mnt/ishared/from-owner.txt")
		return err == nil && string(b) == "hello client"
	})
	if err, _ := run(t, client, pid, func(p gen.Process) any { return Unmount(p, "shared") }).(error); err != nil {
		t.Fatal(err)
	}
	_ = owner
}
