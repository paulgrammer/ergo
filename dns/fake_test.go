package dns

import (
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	mdns "github.com/miekg/dns"
)

// fakeRegistrar holds routes and application routes the tests set.
type fakeRegistrar struct {
	mu     sync.Mutex
	routes map[gen.Atom][]gen.Route
	apps   map[gen.Atom]gen.ApplicationRoutes
}

func newFakeRegistrar() *fakeRegistrar {
	return &fakeRegistrar{routes: map[gen.Atom][]gen.Route{}, apps: map[gen.Atom]gen.ApplicationRoutes{}}
}

func (f *fakeRegistrar) setRoute(node gen.Atom, host string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[node] = []gen.Route{{Host: host, Port: 15000}}
}

func (f *fakeRegistrar) setApp(route gen.ApplicationRoute) {
	f.mu.Lock()
	defer f.mu.Unlock()
	routes := f.apps[route.Name]
	for i, r := range routes {
		if r.Node == route.Node {
			routes[i] = route
			return
		}
	}
	f.apps[route.Name] = append(routes, route)
}

func (f *fakeRegistrar) Register(gen.NodeRegistrar, gen.RegisterRoutes) (gen.StaticRoutes, error) {
	return gen.StaticRoutes{}, nil
}
func (f *fakeRegistrar) Resolver() gen.Resolver                                { return f }
func (f *fakeRegistrar) RegisterProxy(gen.Atom) error                          { return gen.ErrUnsupported }
func (f *fakeRegistrar) UnregisterProxy(gen.Atom) error                        { return gen.ErrUnsupported }
func (f *fakeRegistrar) RegisterApplicationRoute(r gen.ApplicationRoute) error { return nil }
func (f *fakeRegistrar) UnregisterApplicationRoute(gen.Atom) error             { return nil }
func (f *fakeRegistrar) Nodes() ([]gen.Atom, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var nodes []gen.Atom
	for n := range f.routes {
		nodes = append(nodes, n)
	}
	return nodes, nil
}
func (f *fakeRegistrar) Config(...string) (map[string]any, error) { return nil, gen.ErrUnsupported }
func (f *fakeRegistrar) ConfigItem(string) (any, error)           { return nil, gen.ErrUnsupported }
func (f *fakeRegistrar) Event() (gen.Event, error)                { return gen.Event{}, gen.ErrUnsupported }
func (f *fakeRegistrar) Info() gen.RegistrarInfo {
	return gen.RegistrarInfo{SupportRegisterApplication: true}
}
func (f *fakeRegistrar) Terminate()           {}
func (f *fakeRegistrar) Version() gen.Version { return gen.Version{Name: "fake"} }
func (f *fakeRegistrar) Resolve(node gen.Atom) ([]gen.Route, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.routes[node]
	if ok == false {
		return nil, gen.ErrNoRoute
	}
	return r, nil
}
func (f *fakeRegistrar) ResolveProxy(gen.Atom) ([]gen.ProxyRoute, error) {
	return nil, gen.ErrUnsupported
}
func (f *fakeRegistrar) ResolveApplication(name gen.Atom) (gen.ApplicationRoutes, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append(gen.ApplicationRoutes(nil), f.apps[name]...), nil
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startNode starts a node with the dns application listening on a free
// port, and returns the node and the server's address.
// startNode starts a node running dns, after the applications before.
func startNode(t *testing.T, name gen.Atom, reg gen.Registrar, o Options, before ...gen.ApplicationBehavior) (gen.Node, string) {
	t.Helper()
	if o.Listen == "" {
		o.Listen = net.JoinHostPort("127.0.0.1", itoa(freePort(t)))
	}
	if o.RefreshInterval == 0 {
		o.RefreshInterval = 100 * time.Millisecond
	}
	nopt := gen.NodeOptions{Applications: append(before, CreateApp(o))}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "dns-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: uint16(freePort(t)), PortRange: 1}}
	if reg != nil {
		nopt.Network.Registrar = reg
	}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	return node, o.Listen
}

func itoa(i int) string   { return strconv.Itoa(i) }
func fmtInt(i int) string { return strconv.Itoa(i) }

func ask(t *testing.T, server, name string, qtype uint16) *mdns.Msg {
	t.Helper()
	return askNet(t, "udp", server, name, qtype)
}

func askNet(t *testing.T, network, server, name string, qtype uint16) *mdns.Msg {
	t.Helper()
	m := new(mdns.Msg)
	m.SetQuestion(mdns.Fqdn(name), qtype)
	c := &mdns.Client{Net: network, Timeout: 3 * time.Second}
	r, _, err := c.Exchange(m, server)
	if err != nil {
		t.Fatalf("%s %s: %s", name, mdns.TypeToString[qtype], err)
	}
	return r
}

// answers returns the answer section as text values: addresses, or
// "weight port target" for SRV.
func answers(r *mdns.Msg) []string {
	var out []string
	for _, rr := range r.Answer {
		switch v := rr.(type) {
		case *mdns.A:
			out = append(out, v.A.String())
		case *mdns.AAAA:
			out = append(out, v.AAAA.String())
		case *mdns.SRV:
			out = append(out, fmtInt(int(v.Port))+" "+v.Target)
		default:
			out = append(out, rr.String())
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
