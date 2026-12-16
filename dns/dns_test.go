package dns

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	mdns "github.com/miekg/dns"
)

func TestNames(t *testing.T) {
	const z = "ergo.internal."
	if got := NodeName("Exec@Host-A.example.com", z); got != "exec.host-a.example.com.node.ergo.internal." {
		t.Errorf("NodeName: %s", got)
	}
	for name, want := range map[string]query{
		"ergo.internal.":                          {kind: "apex"},
		"exec.host-a.node.ergo.internal.":         {kind: "node", node: "exec@host-a"},
		"exec.host-a.example.node.ergo.internal.": {kind: "node", node: "exec@host-a.example"},
		"web.app.ergo.internal.":                  {kind: "app", app: "web"},
		"canary.web.app.ergo.internal.":           {kind: "app", app: "web", tag: "canary"},
		"web.svc.ergo.internal.":                  {kind: "svc", service: "web"},
		"_web._tcp.ergo.internal.":                {kind: "srv", service: "web"},
	} {
		if got, ok := parse(name, z); ok == false || got != want {
			t.Errorf("%s: %+v %v", name, got, ok)
		}
	}
	for _, name := range []string{"x.ergo.internal.", "a.b.c.app.ergo.internal.", "web._tcp.ergo.internal.", "example.com."} {
		if _, ok := parse(name, z); ok {
			t.Errorf("%s parsed", name)
		}
	}
}

func cluster() *fakeRegistrar {
	reg := newFakeRegistrar()
	reg.setRoute("worker@w1", "10.0.0.1")
	reg.setRoute("worker@w2", "localhost")
	reg.setRoute("worker@w3", "10.0.0.3")
	running := gen.ApplicationStateRunning
	reg.setApp(gen.ApplicationRoute{Node: "worker@w1", Name: "web", State: running})
	reg.setApp(gen.ApplicationRoute{Node: "worker@w2", Name: "web", State: running, Tags: []gen.Atom{"canary"}, Weight: 5})
	reg.setApp(gen.ApplicationRoute{Node: "worker@w3", Name: "web", State: running, Weight: -1}) // out of rotation
	reg.setApp(gen.ApplicationRoute{Node: "worker@w1", Name: "api", State: gen.ApplicationStateLoaded})
	return reg
}

func TestRecords(t *testing.T) {
	reg := cluster()
	var mu sync.Mutex
	down := map[gen.Atom]bool{}
	_, addr := startNode(t, "dns@localhost", reg, Options{
		Services: map[string]Service{
			"web": {Application: "web", Port: 8080, Probe: func(ctx context.Context, node gen.Atom, a netip.Addr) error {
				mu.Lock()
				defer mu.Unlock()
				if down[node] {
					return errors.New("down")
				}
				return nil
			}},
		},
	})

	check := func(name string, qtype uint16, rcode int, want ...string) {
		t.Helper()
		r := ask(t, addr, name, qtype)
		got := answers(r)
		slices.Sort(got)
		slices.Sort(want)
		if r.Rcode != rcode || slices.Equal(got, want) == false {
			t.Errorf("%s %s: %s %q, want %s %q", name, mdns.TypeToString[qtype], mdns.RcodeToString[r.Rcode], got, mdns.RcodeToString[rcode], want)
		}
		if r.Authoritative == false {
			t.Errorf("%s: not authoritative", name)
		}
	}
	ok, nx := mdns.RcodeSuccess, mdns.RcodeNameError

	check("worker.w1.node.ergo.internal", mdns.TypeA, ok, "10.0.0.1")
	check("WORKER.W1.Node.Ergo.Internal", mdns.TypeA, ok, "10.0.0.1")
	check("worker.w1.node.ergo.internal", mdns.TypeAAAA, ok) // the name, without IPv6
	check("worker.w2.node.ergo.internal", mdns.TypeA, ok, "127.0.0.1")
	check("worker.w9.node.ergo.internal", mdns.TypeA, nx)
	check("web.app.ergo.internal", mdns.TypeA, ok, "10.0.0.1", "127.0.0.1")
	check("canary.web.app.ergo.internal", mdns.TypeA, ok, "127.0.0.1")
	check("stable.web.app.ergo.internal", mdns.TypeA, nx)
	check("api.app.ergo.internal", mdns.TypeA, nx) // loaded, not running
	check("nope.ergo.internal", mdns.TypeA, nx)
	check("other.svc.ergo.internal", mdns.TypeA, nx)
	check("ergo.internal", mdns.TypeSOA, ok, ask(t, addr, "ergo.internal", mdns.TypeSOA).Answer[0].String())

	// Services: the instances that pass their check, once checked.
	eventually(t, "web's instances", func() bool { return len(answers(ask(t, addr, "web.svc.ergo.internal", mdns.TypeA))) == 2 })
	check("_web._tcp.ergo.internal", mdns.TypeSRV, ok,
		"8080 worker.w1.node.ergo.internal.", "8080 worker.w2.node.ergo.internal.")
	srv := ask(t, addr, "_web._tcp.ergo.internal", mdns.TypeSRV)
	if len(srv.Extra) < 2 { // w2 is localhost: maybe ::1 as well
		t.Errorf("SRV without the targets' addresses: %v", srv.Extra)
	}
	mu.Lock()
	down["worker@w1"] = true
	mu.Unlock()
	eventually(t, "w1 out of web", func() bool {
		got := answers(ask(t, addr, "web.svc.ergo.internal", mdns.TypeA))
		return slices.Equal(got, []string{"127.0.0.1"})
	})
	// Taking w2 out of rotation (a negative weight) removes it too.
	reg.setApp(gen.ApplicationRoute{Node: "worker@w2", Name: "web", State: gen.ApplicationStateRunning, Weight: -1})
	eventually(t, "web empty", func() bool { return len(ask(t, addr, "web.svc.ergo.internal", mdns.TypeA).Answer) == 0 })
	check("web.svc.ergo.internal", mdns.TypeA, ok) // known, nobody healthy

	// TCP, and names outside the zone without Forward.
	if r := askNet(t, "tcp", addr, "worker.w1.node.ergo.internal", mdns.TypeA); len(r.Answer) != 1 {
		t.Errorf("tcp: %v", r)
	}
	if r := ask(t, addr, "example.com", mdns.TypeA); r.Rcode != mdns.RcodeRefused {
		t.Errorf("outside the zone: %s", mdns.RcodeToString[r.Rcode])
	}
}

func TestHTTPCheck(t *testing.T) {
	var mu sync.Mutex
	status := http.StatusOK
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/ready/worker@w2" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(status)
	}))
	defer ts.Close()
	port := ts.URL[strings.LastIndex(ts.URL, ":")+1:]

	_, addr := startNode(t, "dns@localhost", cluster(), Options{
		Zone: "test",
		Services: map[string]Service{
			"canary": {Application: "web", Tags: []gen.Atom{"canary"}, Port: 80, Check: "http://{addr}:" + port + "/ready/{node}"},
		},
	})
	eventually(t, "the canary", func() bool {
		return slices.Equal(answers(ask(t, addr, "canary.svc.test", mdns.TypeA)), []string{"127.0.0.1"})
	})
	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	eventually(t, "the canary out", func() bool { return len(ask(t, addr, "canary.svc.test", mdns.TypeA).Answer) == 0 })
}

func TestForward(t *testing.T) {
	upstream := &mdns.Server{Addr: "127.0.0.1:" + itoa(freePort(t)), Net: "udp", Handler: mdns.HandlerFunc(func(w mdns.ResponseWriter, r *mdns.Msg) {
		m := new(mdns.Msg)
		m.SetReply(r)
		rr, _ := mdns.NewRR(r.Question[0].Name + " 60 IN A 192.0.2.7")
		m.Answer = append(m.Answer, rr)
		w.WriteMsg(m)
	})}
	started := make(chan struct{})
	upstream.NotifyStartedFunc = func() { close(started) }
	go upstream.ListenAndServe()
	<-started
	defer upstream.Shutdown()

	_, addr := startNode(t, "dns@localhost", cluster(), Options{Forward: []string{"127.0.0.1:1", upstream.Addr}})
	r := ask(t, addr, "example.com", mdns.TypeA)
	if slices.Equal(answers(r), []string{"192.0.2.7"}) == false || r.Rcode != mdns.RcodeSuccess {
		t.Fatalf("forwarded: %v", r)
	}
	// The zone is still answered here.
	if got := answers(ask(t, addr, "worker.w1.node.ergo.internal", mdns.TypeA)); slices.Equal(got, []string{"10.0.0.1"}) == false {
		t.Errorf("zone: %v", got)
	}
}

// An overlay network's addresses come first.
type overlayMembers struct{ Addrs map[gen.Atom]string }

type publisher struct {
	act.Actor
	token gen.Ref
}

func (p *publisher) Init(args ...any) error { return nil }

func (p *publisher) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case string:
		token, err := p.RegisterEvent(gen.Atom(r), gen.EventOptions{Buffer: 1})
		p.token = token
		return fmt.Sprint(err), nil
	case overlayMembers:
		return fmt.Sprint(p.SendEvent("overlay", p.token, r)), nil
	}
	return nil, nil
}

func TestOverlay(t *testing.T) {
	node, addr := startNode(t, "dns@localhost", cluster(), Options{
		Overlay: &Overlay{
			Event: gen.Event{Name: "overlay", Node: "dns@localhost"},
			Addrs: func(m any) map[gen.Atom][]netip.Addr {
				members, ok := m.(overlayMembers)
				if ok == false {
					return nil
				}
				out := map[gen.Atom][]netip.Addr{}
				for n, a := range members.Addrs {
					out[n] = []netip.Addr{netip.MustParseAddr(a)}
				}
				return out
			},
		},
	})
	// The event doesn't exist yet: the zone retries until it does.
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &publisher{} }, gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := node.Call(pid, "overlay"); err != nil || v != "<nil>" {
		t.Fatalf("register: %v %v", v, err)
	}
	if v, _ := node.Call(pid, overlayMembers{Addrs: map[gen.Atom]string{"Worker@W1": "100.64.0.1"}}); v != "<nil>" {
		t.Fatalf("publish: %v", v)
	}
	eventually(t, "the overlay address", func() bool {
		return slices.Equal(answers(ask(t, addr, "worker.w1.node.ergo.internal", mdns.TypeA)), []string{"100.64.0.1"})
	})
	// Not on the overlay: the registrar's route.
	if got := answers(ask(t, addr, "worker.w2.node.ergo.internal", mdns.TypeA)); slices.Equal(got, []string{"127.0.0.1"}) == false {
		t.Errorf("w2: %v", got)
	}
	// The publisher goes away: the last addresses stay.
	node.Kill(pid)
	time.Sleep(300 * time.Millisecond)
	if got := answers(ask(t, addr, "worker.w1.node.ergo.internal", mdns.TypeA)); slices.Equal(got, []string{"100.64.0.1"}) == false {
		t.Errorf("after the publisher left: %v", got)
	}
}

// Ergo's built-in registrar can't resolve applications: SERVFAIL, not a
// wrong NXDOMAIN.
func TestBuiltinRegistrar(t *testing.T) {
	_, addr := startNode(t, "dns@localhost", nil, Options{})
	if r := ask(t, addr, "web.app.ergo.internal", mdns.TypeA); r.Rcode != mdns.RcodeServerFailure {
		t.Errorf("app: %s", mdns.RcodeToString[r.Rcode])
	}
	if r := ask(t, addr, "dns.localhost.node.ergo.internal", mdns.TypeA); slices.Equal(answers(r), []string{"127.0.0.1"}) == false {
		t.Errorf("itself: %v", answers(r))
	}
}

func TestValidate(t *testing.T) {
	for _, o := range []Options{
		{Services: map[string]Service{"Web": {Application: "web"}}},
		{Services: map[string]Service{"web": {}}},
		{Services: map[string]Service{"web": {Application: "web", Check: "ftp://x"}}},
		{Overlay: &Overlay{}},
	} {
		if validate(applyDefaults(o)) == nil {
			t.Errorf("valid: %+v", o)
		}
	}
	if o := applyDefaults(Options{Zone: "Corp.Example"}); o.Zone != "corp.example." {
		t.Errorf("zone: %s", o.Zone)
	}
}
