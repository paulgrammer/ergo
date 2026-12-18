// Command image is one node with its CSI plugin run from the driver's
// official image: the cri application has the container runtime run the
// hostpath driver (csi-driver-host-path) in a pod, as a Kubernetes DaemonSet
// would, and keeps it running.
//
// The node is both the controller node and a node that mounts. Once the
// plugin is up, it creates the volume "notes", mounts it at /mnt/notes,
// writes hello.txt, unmounts it, mounts it again read-only to read the file
// back, and deletes the volume. The pod goes when the node stops.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/cri"
	"github.com/paulgrammer/ergo/csi"
)

func main() {
	image := flag.String("image", "registry.k8s.io/sig-storage/hostpathplugin:v1.15.0", "the hostpath driver's image")
	socket := flag.String("socket", "/run/csi/hostpath.sock", "where the driver serves CSI")
	target := flag.String("target", "/mnt/notes", "where to mount the volume")
	flag.Parse()

	options := csi.Options{
		Plugins: []csi.Plugin{{
			Name:     "hostpath",
			Endpoint: *socket,
			Image:    *image,
			Args: []string{
				"--drivername=hostpath.csi.k8s.io",
				"--endpoint=unix://" + *socket,
				"--nodeid=storage",
				"--statedir=/var/lib/csi-hostpath",
				"--enable-attach=true",
			},
			// The container shares the targets' directory with the node,
			// and keeps its volumes on the node.
			Paths: []string{filepath.Dir(*target), "/var/lib/csi-hostpath"},
		}},
		ProbeInterval: 2 * time.Second,
		RetryInterval: time.Second,
	}

	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	// cri first: csi depends on it.
	nopt.Applications = []gen.ApplicationBehavior{
		cri.CreateApp(cri.Options{}),
		csi.CreateApp(options),
	}
	host, _ := os.Hostname()
	node, err := ergo.StartNode(gen.Atom("storage@"+host), nopt)
	fail(err)

	done := make(chan error, 1)
	_, err = node.Spawn(func() gen.ProcessBehavior { return &user{} }, gen.ProcessOptions{}, *target, done)
	fail(err)
	err = <-done
	node.Stop()
	fail(err)
}

type tick struct{}

// user creates, mounts, writes, reads and deletes the volume. Until the
// plugin is up (its image is pulled first), creating fails; it tries again
// every second.
type user struct {
	act.Actor
	target string
	done   chan error
}

func (u *user) Init(args ...any) error {
	u.target, u.done = args[0].(string), args[1].(chan error)
	_, err := u.SendAfter(u.PID(), tick{}, time.Second)
	return err
}

func (u *user) HandleMessage(from gen.PID, message any) error {
	info, err := csi.Create(u, csi.Volume{
		Name:         "notes",
		Plugin:       "hostpath",
		CapacityMin:  16 << 20,
		Capabilities: []csi.Capability{{AccessMode: csi.SingleNodeWriter}},
	})
	if err != nil {
		u.Log().Info("waiting for the plugin: %s", err)
		_, err = u.SendAfter(u.PID(), tick{}, time.Second)
		return err
	}
	if pod, err := cri.Get(u, "csi-plugin-hostpath"); err == nil {
		u.Log().Info("the plugin runs in pod %s: %s, container %.12s", pod.Name, pod.Containers[0].Image, pod.Containers[0].ID)
	}
	u.Log().Info("created volume notes (%s, %d bytes)", info.ID, info.Capacity)
	u.done <- u.run()
	return gen.TerminateReasonNormal
}

func (u *user) run() error {
	file := filepath.Join(u.target, "hello.txt")
	text := "hello from " + string(u.Node().Name()) + " at " + time.Now().Format(time.TimeOnly)

	if _, err := csi.Mount(u, "notes", u.target, false); err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	u.Log().Info("mounted notes at %s", u.target)
	if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	u.Log().Info("wrote %q", text)
	if err := csi.Unmount(u, "notes", u.target); err != nil {
		return fmt.Errorf("unmount: %w", err)
	}

	if _, err := csi.Mount(u, "notes", u.target, true); err != nil {
		return fmt.Errorf("mount read-only: %w", err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	u.Log().Info("read %q back, read-only", data)
	if err := os.WriteFile(file, []byte("again"), 0o644); err == nil {
		return fmt.Errorf("the read-only mount took a write")
	}
	if err := csi.Unmount(u, "notes", u.target); err != nil {
		return fmt.Errorf("unmount: %w", err)
	}

	if err := csi.Delete(u, "notes"); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	u.Log().Info("deleted volume notes")
	return nil
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
