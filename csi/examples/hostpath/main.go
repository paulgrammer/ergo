// Command hostpath shares a volume of the CSI hostpath driver
// (csi-driver-host-path) between two workers, one after the other. The
// driver runs in its own container; every node reaches it on the same unix
// socket.
//
//	controller  keeps the volume registry and creates the volume "shared"
//	            at start. Only the workers may mount it (Access).
//	worker-a    (-role writer) mounts "shared" at /mnt/data/worker-a,
//	            writes hello.txt, and unmounts it.
//	worker-b    (-role reader) mounts it at /mnt/data/worker-b, once
//	            worker-a let it go: the volume is single-node-writer, so the
//	            controller refuses one worker while the other has it. It reads
//	            hello.txt back, and unmounts.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/csi"
)

func main() {
	role := flag.String("role", "", "controller, writer or reader")
	controller := flag.String("controller", "controller@controller", "the controller node (writer, reader)")
	socket := flag.String("socket", "/csi/csi.sock", "the hostpath driver's socket")
	flag.Parse()

	host, _ := os.Hostname()
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "csi-hostpath"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	options := csi.Options{
		Plugins:       []csi.Plugin{{Name: "hostpath", Endpoint: *socket}},
		ProbeInterval: 5 * time.Second,
	}

	switch *role {
	case "controller":
		options.Volumes = []csi.Volume{{
			Name:        "shared",
			Plugin:      "hostpath",
			CapacityMin: 64 << 20,
			Access:      &csi.Access{Write: []string{"^worker@"}},
		}}
		nopt.Applications = []gen.ApplicationBehavior{csi.CreateApp(options)}
		node, err := ergo.StartNode(gen.Atom("controller@"+host), nopt)
		fail(err)
		node.Wait()

	case "writer", "reader":
		options.Controller = gen.Atom(*controller)
		nopt.Applications = []gen.ApplicationBehavior{csi.CreateApp(options)}
		node, err := ergo.StartNode(gen.Atom("worker@"+host), nopt)
		fail(err)
		_, h, _ := strings.Cut(*controller, "@")
		route := gen.NetworkRoute{Route: gen.Route{Host: h, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*controller)+"$", route, 10))
		target := filepath.Join("/mnt/data", host)
		_, err = node.SpawnRegister("worker", func() gen.ProcessBehavior { return &worker{} }, gen.ProcessOptions{},
			*role, target, host)
		fail(err)
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be controller, writer or reader")
		os.Exit(2)
	}
}

type tick struct{}

// worker mounts the volume, writes or reads hello.txt, and unmounts it,
// trying again every couple of seconds until it's done.
type worker struct {
	act.Actor
	role   string
	target string
	host   string
}

func (w *worker) Init(args ...any) error {
	w.role, w.target, w.host = args[0].(string), args[1].(string), args[2].(string)
	_, err := w.SendAfter(w.PID(), tick{}, 2*time.Second)
	return err
}

func (w *worker) HandleMessage(from gen.PID, message any) error {
	if w.step() {
		w.Log().Info("done; the volume is free for the next worker")
		return nil
	}
	_, err := w.SendAfter(w.PID(), tick{}, 2*time.Second)
	return err
}

// step runs once through; true once the work is done.
func (w *worker) step() bool {
	if _, err := csi.Mount(w, "shared", w.target, false); err != nil {
		w.Log().Warning("mount: %s", err)
		return false
	}
	w.Log().Info("mounted shared at %s", w.target)
	defer func() {
		if err := csi.Unmount(w, "shared", w.target); err != nil {
			w.Log().Warning("unmount: %s", err)
			return
		}
		w.Log().Info("unmounted shared from %s", w.target)
	}()

	file := filepath.Join(w.target, "hello.txt")
	if w.role == "writer" {
		text := fmt.Sprintf("hello from %s at %s", w.host, time.Now().Format(time.TimeOnly))
		if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
			w.Log().Warning("write: %s", err)
			return false
		}
		w.Log().Info("wrote %q", text)
		return true
	}
	data, err := os.ReadFile(file)
	if err != nil {
		w.Log().Info("nothing written yet: %s", err)
		return false
	}
	w.Log().Info("read %q", data)
	return true
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
