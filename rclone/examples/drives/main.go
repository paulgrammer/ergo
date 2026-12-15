// Command drives mounts an S3 bucket (RustFS) as a directory on two workers,
// with FUSE through rclone as a library - no rclone binary. A file written in
// one worker's directory is read in the other's.
//
// Only worker-a has the S3 credentials:
//
//	worker-a    owns the drive "media" (the bucket), mounts it at /mnt/media,
//	            and lets worker-b use it (Access).
//	worker-b    has no remotes and no credentials. It starts with no mounts.
//	controller  has no credentials either. It mounts worker-a's drive on
//	            worker-b with rclone.MountOn, through the ergo backend
//	            (:ergo,node='worker@worker-a',drive=media:), then logs both
//	            workers' mounts.
package main

import (
	"flag"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/rclone"
)

// The mount options: cache writes locally and upload them a couple of
// seconds after a file is closed, and look for files written elsewhere every
// couple of seconds.
var mountOptions = map[string]string{
	"vfs_cache_mode": "writes",
	"vfs_write_back": "2s",
	"dir_cache_time": "2s",
	"allow_other":    "true",
}

func main() {
	role := flag.String("role", "", "owner, worker or controller")
	mount := flag.String("mount", "/mnt/media", "where to mount the bucket (owner)")
	users := flag.String("users", "^worker@worker-b$", "the nodes that may use the drive (owner)")
	owner := flag.String("owner", "worker@worker-a", "the node with the drive (controller)")
	mountOn := flag.String("mount-on", "worker@worker-b", "the worker to mount the drive on (controller)")
	flag.Parse()

	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "rclone-drives"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	switch *role {
	case "owner":
		nopt.Applications = []gen.ApplicationBehavior{rclone.CreateApp(rclone.Options{
			Remotes: map[string]rclone.Remote{"store": store()},
			Drives: []rclone.Drive{{
				Name: "media", Remote: "store:media", Path: *mount, Options: mountOptions,
				Access: &rclone.Access{Read: []string{*users}, Write: []string{*users}},
			}},
		})}
		node, err := ergo.StartNode(gen.Atom("worker@"+host), nopt)
		fail(err)
		createBucket(node)
		node.Wait()

	case "worker":
		// No remotes: whatever this worker mounts comes from other nodes.
		nopt.Applications = []gen.ApplicationBehavior{rclone.CreateApp(rclone.Options{})}
		node, err := ergo.StartNode(gen.Atom("worker@"+host), nopt)
		fail(err)
		node.Wait()

	case "controller":
		nopt.Applications = []gen.ApplicationBehavior{rclone.CreateApp(rclone.Options{})}
		node, err := ergo.StartNode(gen.Atom("controller@"+host), nopt)
		fail(err)
		list := []string{*owner, *mountOn}
		for _, w := range list {
			_, h, _ := strings.Cut(w, "@")
			route := gen.NetworkRoute{Route: gen.Route{Host: h, Port: gen.DefaultPort}}
			fail(node.Network().AddRoute("^"+regexp.QuoteMeta(w)+"$", route, 10))
		}
		_, err = node.SpawnRegister("controller", func() gen.ProcessBehavior { return &controller{} }, gen.ProcessOptions{},
			gen.Atom(*owner), gen.Atom(*mountOn), list)
		fail(err)
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be owner, worker or controller")
		os.Exit(2)
	}
}

// createBucket makes the bucket once the store answers. Only the owner can:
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

// controller mounts the owner's drive on a worker, and reports the workers'
// mounts.
type controller struct {
	act.Actor
	owner   gen.Atom
	target  gen.Atom
	workers []string
	mounted bool
}

func (c *controller) Init(args ...any) error {
	c.owner, c.target, c.workers = args[0].(gen.Atom), args[1].(gen.Atom), args[2].([]string)
	c.Send(c.PID(), tick{})
	return nil
}

func (c *controller) HandleMessage(from gen.PID, message any) error {
	switch {
	case c.mounted == false:
		// The worker reaches the drive through its owner: the ergo backend
		// sends every operation there, and the owner uses its credentials.
		info, err := rclone.MountOn(c, c.target, rclone.Drive{
			Name:    "media",
			Remote:  rclone.DriveRemote(c.owner, "media", ""),
			Path:    "/mnt/media",
			Options: mountOptions,
		})
		if err != nil {
			c.Log().Warning("mount on %s: %s", c.target, err)
			break
		}
		c.mounted = true
		c.Log().Info("mounted %s at %s on %s", info.Remote, info.Path, c.target)

	default:
		for _, w := range c.workers {
			mounts, err := rclone.ListOn(c, gen.Atom(w))
			if err != nil {
				c.Log().Warning("%s: %s", w, err)
				continue
			}
			for _, m := range mounts {
				c.Log().Info("%s: %s at %s is %s since %s (%d uploads pending)",
					w, m.Remote, m.Path, m.State, m.Since.Format(time.TimeOnly), m.Uploads)
			}
		}
		c.SendAfter(c.PID(), tick{}, 30*time.Second)
		return nil
	}
	c.SendAfter(c.PID(), tick{}, 2*time.Second)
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
