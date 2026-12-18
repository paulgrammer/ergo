package tailscale

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// fakePlane stands in for tsnet so the actors can be tested under -race and
// without a control server. Tailnet addresses are mapped to loopback ones:
// dial goes to whatever was registered for the address, listen opens a
// loopback listener.
type fakePlane struct {
	mu         sync.Mutex
	starts     int
	stops      int
	failStarts int
	running    bool
	selfInfo   Info
	peerList   []Peer
	// options are what the plane was made with; advertised the routes
	// advertise was given, in order.
	options    Options
	advertised [][]netip.Prefix

	state     func(bool, string)
	netmap    func()
	watchDone chan error

	// dials maps "tailnet-addr:port" to the loopback address it reaches.
	dials map[string]string
	// listeners are what listen opened, by the address asked for.
	listeners map[string]net.Listener
}

func newFakePlane() *fakePlane {
	return &fakePlane{
		selfInfo:  Info{Hostname: "fake-host", DNSName: "fake-host.tail.ts.net.", Addrs: []string{"100.64.0.1", "fd7a:115c:a1e0::1"}},
		dials:     map[string]string{},
		listeners: map[string]net.Listener{},
	}
}

func (f *fakePlane) install(o *Options) {
	o.newPlane = func(o Options) plane {
		f.mu.Lock()
		f.options = o
		f.mu.Unlock()
		return f
	}
}

// advertise records the routes, and approves them at once, as Headscale's
// autoApprovers do: the node serves them, and the netmap changes.
func (f *fakePlane) advertise(ctx context.Context, routes []netip.Prefix) error {
	f.mu.Lock()
	f.advertised = append(f.advertised, routes)
	f.selfInfo.Routes = nil
	for _, r := range routes {
		f.selfInfo.Routes = append(f.selfInfo.Routes, r.String())
	}
	netmap := f.netmap
	f.mu.Unlock()
	if netmap != nil {
		netmap()
	}
	return nil
}

func (f *fakePlane) start(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failStarts > 0 {
		f.failStarts--
		return errors.New("fake start failure")
	}
	f.starts++
	f.running = true
	f.watchDone = make(chan error, 1)
	return nil
}

func (f *fakePlane) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stops++
	f.running = false
	for addr, l := range f.listeners {
		l.Close()
		delete(f.listeners, addr)
	}
}

func (f *fakePlane) watch(ctx context.Context, state func(bool, string), netmap func()) error {
	f.mu.Lock()
	f.state, f.netmap = state, netmap
	done := f.watchDone
	f.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil
	case err := <-done:
		return err
	}
}

func (f *fakePlane) self(ctx context.Context) (Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.selfInfo, nil
}

func (f *fakePlane) peers(ctx context.Context) ([]Peer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Peer(nil), f.peerList...), nil
}

func (f *fakePlane) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	f.mu.Lock()
	target, ok := f.dials[addr]
	f.mu.Unlock()
	if ok == false {
		return nil, fmt.Errorf("fake: no route to %s", addr)
	}
	var d net.Dialer
	return d.DialContext(ctx, "tcp", target)
}

func (f *fakePlane) listen(network, addr string) (net.Listener, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.listeners[addr] = l
	f.mu.Unlock()
	return l, nil
}

func (f *fakePlane) httpClient() (*http.Client, error) {
	return http.DefaultClient, nil
}

// setPeers replaces the peers and reports a netmap change.
func (f *fakePlane) setPeers(peers ...Peer) {
	f.mu.Lock()
	f.peerList = peers
	netmap := f.netmap
	f.mu.Unlock()
	if netmap != nil {
		netmap()
	}
}

// setState reports a backend state change.
func (f *fakePlane) setState(running bool, name string) {
	f.mu.Lock()
	state := f.state
	f.mu.Unlock()
	state(running, name)
}

// exit makes the running data plane go away: watch returns err.
func (f *fakePlane) exit(err error) {
	f.mu.Lock()
	done := f.watchDone
	f.mu.Unlock()
	done <- err
}

// route makes dial to "addr:port" reach target.
func (f *fakePlane) route(addr string, port uint16, target string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials[net.JoinHostPort(addr, fmt.Sprint(port))] = target
}

func (f *fakePlane) listener(addr string) net.Listener {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listeners[addr]
}

func (f *fakePlane) counts() (starts, stops int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts, f.stops
}

func (f *fakePlane) watching() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state != nil && f.running
}

// fakePeer serves an identity for a peer at a tailnet address, reachable
// through the fake plane.
func fakePeer(t *testing.T, f *fakePlane, id, addr string, ident identity, tags ...string) Peer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := serveIdentity(l, ident)
	t.Cleanup(func() { srv.Close() })
	f.route(addr, DefaultIdentityPort, l.Addr().String())
	return Peer{ID: id, Hostname: id, Addrs: []string{addr}, Tags: tags, Online: true, Remote: "192.0.2.1:41641"}
}

// testOptions returns Options running on f.
func testOptions(f *fakePlane) Options {
	o := Options{AuthKey: "tskey-auth-SECRET", Dir: "unused", DiscoveryInterval: 100 * time.Millisecond}
	f.install(&o)
	return o
}

// probe is an actor that subscribes to the Tailscale events and runs helper
// calls on request, since every helper needs a gen.Process.
type probe struct {
	act.Actor
	events chan any
}

type probeRun func(gen.Process) any

// probeResult wraps a probeRun result: a nil reply means "reply later" to Ergo.
type probeResult struct{ v any }

func (p *probe) Init(args ...any) error {
	p.events = args[0].(chan any)
	info, err := Monitor(p)
	if err != nil {
		return err
	}
	p.events <- info
	return nil
}

func (p *probe) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return probeResult{request.(probeRun)(p)}, nil
}

func (p *probe) HandleEvent(message gen.MessageEvent) error {
	p.events <- message.Message
	return nil
}

func startNode(t *testing.T, options Options) gen.Node {
	t.Helper()
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Mode = gen.NetworkModeDisabled
	node, err := ergo.StartNode(gen.Atom("tailscale-test@localhost"), nopt)
	if err != nil {
		t.Fatalf("start node: %s", err)
	}
	t.Cleanup(node.Stop)
	return node
}

func spawnProbe(t *testing.T, node gen.Node) (gen.PID, chan any) {
	t.Helper()
	events := make(chan any, 16)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		t.Fatalf("spawn probe: %s", err)
	}
	return pid, events
}

func next(t *testing.T, events chan any) any {
	t.Helper()
	select {
	case v := <-events:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a tailscale event")
	}
	return nil
}

func run(t *testing.T, node gen.Node, pid gen.PID, f func(gen.Process) any) any {
	t.Helper()
	v, err := node.Call(pid, probeRun(f))
	if err != nil {
		t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// inspect returns what an actor of the application reports to Inspect.
func inspect(t *testing.T, node gen.Node, name gen.Atom) map[string]string {
	t.Helper()
	pid, err := node.ProcessPID(name)
	if err != nil {
		return nil
	}
	info, err := node.Inspect(pid)
	if err != nil {
		return nil
	}
	return info
}

// nextUp skips events until Tailscale is up: the probe may subscribe before
// the start, which runs on its own goroutine, is done.
func nextUp(t *testing.T, events chan any) Info {
	t.Helper()
	for {
		switch m := next(t, events).(type) {
		case Info:
			if m.State == StateUp {
				return m
			}
		case MessageUp:
			return m.Info
		}
	}
}

// nextOf skips events until one of type T. A subscriber can get the same
// MessageUp twice, from the event buffer and as an event, when it subscribes
// as it is published.
func nextOf[T any](t *testing.T, events chan any) T {
	t.Helper()
	for {
		if m, ok := next(t, events).(T); ok {
			return m
		}
	}
}

func freeTCPPort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}
