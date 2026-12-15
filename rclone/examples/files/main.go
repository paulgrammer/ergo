// Command files writes files from one node and reads them from another,
// through the rclone application's actors, directly on an S3 bucket (RustFS):
// no FUSE mount, no rclone binary.
//
// Only one node has the S3 credentials. It owns the drive, and the others
// send it requests, as Ergo's "owning resources" pattern has it:
//
//	storage  has the credentials and the drive "media" (the bucket). Its
//	         Access lets writer@ write and reader@ read; nobody else.
//	writer   writes a report every few seconds with rclone.FilesOn.
//	reader   reads new reports with the io/fs API (fs.WalkDir, fs.ReadFile)
//	         over rclone.FilesOn; its one attempt to write is refused.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/rclone"
)

func main() {
	role := flag.String("role", "", "storage, writer or reader")
	storage := flag.String("storage", "storage@storage", "the storage node's name")
	storageHost := flag.String("storage-host", "storage", "the storage node's host")
	flag.Parse()

	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "rclone-files"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	switch *role {
	case "storage":
		nopt.Applications = []gen.ApplicationBehavior{rclone.CreateApp(rclone.Options{
			Remotes: map[string]rclone.Remote{"store": store()},
			// No Path: the drive is used directly, not mounted.
			Drives: []rclone.Drive{{
				Name:   "media",
				Remote: "store:media",
				Access: &rclone.Access{Read: []string{"^reader@"}, Write: []string{"^writer@"}},
			}},
		})}
		node, err := ergo.StartNode(gen.Atom("storage@"+host), nopt)
		fail(err)
		createBucket(node)
		node.Wait()

	case "writer", "reader":
		// The application runs here too, with no remotes and no drives: it
		// registers the types the storage node answers with.
		nopt.Applications = []gen.ApplicationBehavior{rclone.CreateApp(rclone.Options{})}
		node, err := ergo.StartNode(gen.Atom(*role+"@"+host), nopt)
		fail(err)
		route := gen.NetworkRoute{Route: gen.Route{Host: *storageHost, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*storage)+"$", route, 10))
		factory := func() gen.ProcessBehavior { return &producer{} }
		if *role == "reader" {
			factory = func() gen.ProcessBehavior { return &consumer{} }
		}
		_, err = node.SpawnRegister(gen.Atom(*role), factory, gen.ProcessOptions{}, gen.Atom(*storage))
		fail(err)
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be storage, writer or reader")
		os.Exit(2)
	}
}

// createBucket makes the bucket once the store answers. Only this node can:
// it is the one with the credentials.
func createBucket(node gen.Node) {
	for {
		err := rclone.NewFS("store:media").Mkdir(".", 0o755)
		if err == nil {
			node.Log().Info("bucket media is ready")
			return
		}
		node.Log().Warning("waiting for the store: %s", err)
		time.Sleep(2 * time.Second)
	}
}

type tick struct{}

// producer writes a report to the storage node's "media" drive every few
// seconds.
type producer struct {
	act.Actor
	files rclone.Files
	n     int
}

func (p *producer) Init(args ...any) error {
	p.files = rclone.FilesOn(p, args[0].(gen.Atom), "media")
	p.Send(p.PID(), tick{})
	return nil
}

func (p *producer) HandleMessage(from gen.PID, message any) error {
	defer p.SendAfter(p.PID(), tick{}, 3*time.Second)
	name := fmt.Sprintf("reports/%s.txt", time.Now().UTC().Format("150405"))
	body := fmt.Sprintf("report #%d, written by %s at %s\n", p.n+1, p.Node().Name(), time.Now().UTC().Format(time.RFC3339))
	if err := p.files.WriteFile(name, []byte(body), 0o644); err != nil {
		p.Log().Warning("write %s: %s", name, err)
		return nil
	}
	p.n++
	p.Log().Info("wrote %s", name)
	return nil
}

// consumer reads new reports from the storage node's "media" drive.
type consumer struct {
	act.Actor
	files rclone.Files
	seen  map[string]bool
	tried bool
}

func (c *consumer) Init(args ...any) error {
	c.files = rclone.FilesOn(c, args[0].(gen.Atom), "media")
	c.seen = map[string]bool{}
	c.Send(c.PID(), tick{})
	return nil
}

func (c *consumer) HandleMessage(from gen.PID, message any) error {
	defer c.SendAfter(c.PID(), tick{}, 2*time.Second)

	if c.tried == false {
		// The drive's Access lets this node read, not write.
		err := c.files.WriteFile("from-reader.txt", []byte("x"), 0o644)
		c.Log().Info("a write from the reader: %v", err)
		c.tried = true
	}

	// Files is an fs.FS: the standard library walks and reads it.
	err := fs.WalkDir(c.files, "reports", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || c.seen[name] {
			return err
		}
		data, err := fs.ReadFile(c.files, name)
		if err != nil {
			return err
		}
		c.seen[name] = true
		c.Log().Info("read %s (%d bytes): %s", name, len(data), strings.TrimSpace(string(data)))
		return nil
	})
	switch {
	case errors.Is(err, fs.ErrNotExist):
		c.Log().Info("no reports yet")
	case err != nil:
		c.Log().Warning("read the reports: %s", err)
	}
	return nil
}

// store is the S3 remote, from the environment.
func store() rclone.Remote {
	return rclone.Remote{Type: "s3", Params: map[string]string{
		"provider":          "Other",
		"endpoint":          os.Getenv("S3_ENDPOINT"),
		"access_key_id":     os.Getenv("S3_ACCESS_KEY"),
		"secret_access_key": os.Getenv("S3_SECRET_KEY"),
		"region":            "us-east-1",
	}}
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
