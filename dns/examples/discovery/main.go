// Command discovery shows the dns application: programs that don't speak
// Ergo find Ergo nodes and services through plain DNS.
//
//	discovery dns     the DNS node. It answers for ergo.internal from the etcd
//	                  registrar, serves "web" (the workers whose radar says
//	                  they're ready) and "metrics" (every node's radar), and
//	                  forwards other names to Docker's DNS. Its own radar
//	                  reports the questions it answers.
//	discovery worker  a node with radar and the "web" application: an HTTP
//	                  server on :8080. Its tags come from $TAGS. It also takes
//	                  commands on :8080: /down and /up flip its readiness, and
//	                  /drain and /undrain take its application out of rotation
//	                  and back.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"ergo.services/registrar/etcd"

	"github.com/paulgrammer/ergo/dns"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: discovery dns|worker")
		os.Exit(2)
	}
	hostname, _ := os.Hostname()
	switch os.Args[1] {
	case "dns":
		start("dns@"+hostname, radar.CreateApp(radar.Options{Host: "0.0.0.0"}), dns.CreateApp(dns.Options{
			Listen: "0.0.0.0:53",
			Radar:  true, // its own health and metrics, scraped like the workers'

			Services: map[string]dns.Service{
				// Workers that are ready, by radar's readiness probe.
				"web": {Application: "web", Port: 8080, Check: "http://{addr}:9090/health/ready"},
				// Every node's metrics, for Prometheus' SRV discovery.
				"metrics": {Application: "radar", Port: 9090, Check: "http://{addr}:9090/health/live"},
			},
			// Everything else: Docker's DNS, so this server can be a
			// container's only resolver.
			Forward: []string{"127.0.0.11:53"},
		}))
	case "worker":
		var tags []gen.Atom
		for _, t := range strings.Fields(os.Getenv("TAGS")) {
			tags = append(tags, gen.Atom(t))
		}
		start("worker@"+hostname,
			radar.CreateApp(radar.Options{Host: "0.0.0.0"}),
			&webApp{tags: tags},
		)
	default:
		fmt.Fprintln(os.Stderr, "usage: discovery dns|worker")
		os.Exit(2)
	}
}

func start(name string, apps ...gen.ApplicationBehavior) {
	registrar, err := etcd.Create(etcd.Options{Endpoints: []string{"etcd:2379"}, Cluster: "discovery"})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	nopt := gen.NodeOptions{Applications: apps}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "discovery"
	nopt.Network.Registrar = registrar
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: 15000}}
	node, err := ergo.StartNode(gen.Atom(name), nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	node.Wait()
}

// webApp is the "web" application: what the dns node calls web.
type webApp struct {
	app.Application
	tags []gen.Atom
}

func (a *webApp) Load(args ...any) (gen.ApplicationSpec, error) {
	return gen.ApplicationSpec{
		Name: "web",
		Mode: gen.ApplicationModeTransient,
		// Tags go to the registrar: canary.web.app.ergo.internal finds the
		// canaries.
		Tags:    a.tags,
		Depends: gen.ApplicationDepends{Applications: []gen.Atom{"radar"}},
		Group:   []gen.ApplicationMemberSpec{{Name: "web", Factory: func() gen.ProcessBehavior { return &web{} }}},
	}, nil
}

// web serves HTTP, and reports its readiness to radar.
type web struct {
	act.Actor
	server *http.Server
}

type command string

func (w *web) Init(args ...any) error {
	if err := radar.RegisterService(w, "web", radar.ProbeReadiness, 0); err != nil {
		return err
	}
	node, pid, name := w.Node(), w.PID(), w.Node().Name()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(rw http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(rw, "hello from %s\n", name)
	})
	for _, c := range []string{"down", "up", "drain", "undrain"} {
		mux.HandleFunc("/"+c, func(rw http.ResponseWriter, r *http.Request) {
			node.Send(pid, command(c))
			fmt.Fprintf(rw, "%s: %s\n", name, c)
		})
	}
	w.server = &http.Server{Addr: ":8080", Handler: mux}
	go w.server.ListenAndServe()
	return nil
}

func (w *web) HandleMessage(from gen.PID, message any) error {
	var err error
	switch message.(command) {
	case "down":
		err = radar.ServiceDown(w, "web") // not ready: out of web.svc
	case "up":
		err = radar.ServiceUp(w, "web")
	case "drain":
		err = w.Application().SetWeight(-1) // out of rotation: out of web.app and web.svc
	case "undrain":
		err = w.Application().SetWeight(0)
	}
	w.Log().Info("%s: %v", message, err)
	return nil
}

func (w *web) Terminate(reason error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	w.server.Shutdown(ctx)
}
