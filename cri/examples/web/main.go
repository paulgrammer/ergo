// Command web is one node that keeps an nginx pod running, with its port 80
// mapped to port 8080 of the host.
//
// The pod is in the application's Options, so it starts with the node and
// is restarted whenever it exits. Once it is up, the node fetches its page,
// then kills nginx with a command run in its container, to show the
// restart: the pod exits, waits out its backoff, starts again, and serves
// the page again. The node keeps running; the pod with it.
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/cri"
)

func main() {
	endpoint := flag.String("endpoint", cri.DefaultEndpoint, "the runtime's CRI socket")
	image := flag.String("image", "docker.io/library/nginx:1.27-alpine", "the web server's image")
	port := flag.Int("port", 8080, "the host port")
	flag.Parse()

	options := cri.Options{
		Endpoint: *endpoint,
		Pods: []cri.Pod{{
			Name:  "web",
			Ports: []cri.Port{{Container: 80, Host: int32(*port)}},
			Containers: []cri.Container{{
				Name:  "nginx",
				Image: *image,
			}},
		}},
		RetryInterval: time.Second,
		MaxBackoff:    10 * time.Second,
	}

	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Applications = []gen.ApplicationBehavior{cri.CreateApp(options)}
	host, _ := os.Hostname()
	node, err := ergo.StartNode(gen.Atom("web@"+host), nopt)
	fail(err)
	// The host port answers on the host's addresses: its name resolves to
	// one.
	url := fmt.Sprintf("http://%s:%d/", host, *port)
	_, err = node.Spawn(func() gen.ProcessBehavior { return &watcher{} }, gen.ProcessOptions{}, url)
	fail(err)
	node.Wait()
}

type fetch struct{}

type kill struct{}

// watcher logs the pod's events. The first time the pod is up, it fetches
// its page and kills nginx; after the restart, it fetches the page again.
type watcher struct {
	act.Actor
	url    string
	starts int
}

func (w *watcher) Init(args ...any) error {
	w.url = args[0].(string)
	pods, err := cri.Monitor(w)
	if err != nil {
		return err
	}
	for _, p := range pods {
		w.Log().Info("pod %s is %s", p.Name, p.State)
	}
	return nil
}

func (w *watcher) HandleEvent(ev gen.MessageEvent) error {
	switch e := ev.Message.(type) {
	case cri.RuntimeUp:
		w.Log().Info("runtime %s %s is up", e.Info.Name, e.Info.Version)
	case cri.RuntimeDown:
		w.Log().Warning("runtime is down: %s", e.Info.Error)
	case cri.PodStarted:
		w.starts++
		w.Log().Info("PodStarted: %s at %s, restarts %d, container %s", e.Info.Name, e.Info.IP, e.Info.Restarts, short(e.Info.Containers[0].ID))
		if _, err := w.SendAfter(w.PID(), fetch{}, time.Second); err != nil {
			return err
		}
		if w.starts == 1 {
			if _, err := w.SendAfter(w.PID(), kill{}, 3*time.Second); err != nil {
				return err
			}
		}
	case cri.PodExited:
		w.Log().Info("PodExited: %s/%s with code %d (%s)", e.Name, e.Container, e.Code, e.Reason)
	case cri.PodRestarting:
		w.Log().Info("PodRestarting: %s/%s in %s", e.Name, e.Container, e.Backoff)
	}
	return nil
}

func (w *watcher) HandleMessage(from gen.PID, message any) error {
	switch message.(type) {
	case fetch:
		c := http.Client{Timeout: 5 * time.Second}
		resp, err := c.Get(w.url)
		if err != nil {
			w.Log().Warning("fetch: %s", err)
			return nil
		}
		body, _ := io.ReadAll(resp.Body)
		if err := resp.Body.Close(); err != nil {
			w.Log().Warning("fetch: %s", err)
		}
		title := string(body)
		if i := strings.Index(title, "<title>"); i >= 0 {
			title = title[i+len("<title>"):]
			title, _, _ = strings.Cut(title, "</title>")
		}
		w.Log().Info("GET %s: %s, %q", w.url, resp.Status, title)

	case kill:
		w.Log().Info("killing nginx in pod web")
		res, err := cri.ExecSync(w, "web", "nginx", []string{"kill", "1"}, 10*time.Second)
		if err != nil {
			w.Log().Warning("kill: %s", err)
			return nil
		}
		if res.ExitCode != 0 {
			w.Log().Warning("kill exited with %d: %s", res.ExitCode, res.Stderr)
		}
	}
	return nil
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
