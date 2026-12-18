package cni

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/net/registrar"
	"github.com/paulgrammer/ergo/raft"
)

// Test timing: fast enough to keep the tests short, slow enough that -race
// on a busy machine doesn't cost the raft leader its quorum.
const (
	testTick     = 50 * time.Millisecond
	testElection = 10
	testGroup    = "pods"
)

var testCluster = netip.MustParsePrefix("10.244.0.0/16")

// fakeBackend stands in for nebula or tailscale: it records the subnets it
// is given, and routes them once approved (at once, unless hold is set).
type fakeBackend struct {
	mu        sync.Mutex
	announced []netip.Prefix
	hold      bool
	fail      error
}

func (f *fakeBackend) application() gen.Atom { return "" }

func (f *fakeBackend) announce(process gen.Process, subnet netip.Prefix) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.announced = append(f.announced, subnet)
	return nil
}

func (f *fakeBackend) ready(process gen.Process, subnet netip.Prefix) (bool, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hold || slices.Contains(f.announced, subnet) == false {
		return false, "fake backend: not routed yet"
	}
	return true, ""
}

func (f *fakeBackend) event(process gen.Process) gen.Event {
	return gen.Event{Name: "fake_backend", Node: process.Node().Name()}
}

func (f *fakeBackend) set(change func(f *fakeBackend)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *fakeBackend) last() netip.Prefix {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.announced) == 0 {
		return netip.Prefix{}
	}
	return f.announced[len(f.announced)-1]
}

// fakeHost records what the network actor sets up on the host.
type fakeHost struct {
	mu         sync.Mutex
	forwarding int
	masq       [][2]netip.Prefix
	unmasq     int
}

func (h *fakeHost) enableForwarding() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.forwarding++
	return nil
}

func (h *fakeHost) masquerade(pods, cluster netip.Prefix) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.masq = append(h.masq, [2]netip.Prefix{pods, cluster})
	return nil
}

func (h *fakeHost) unmasquerade() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unmasq++
	return nil
}

func (h *fakeHost) snapshot() (forwarding int, masq [][2]netip.Prefix, unmasq int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.forwarding, slices.Clone(h.masq), h.unmasq
}

// testNode is a node with raft and cni, a fake backend and a fake host.
type testNode struct {
	gen.Node
	name    gen.Atom
	backend *fakeBackend
	host    *fakeHost
	options Options
	probe   gen.PID
	events  chan any
}

// cluster runs nodes in this process, routed to each other by name.
type cluster struct {
	t     *testing.T
	ports map[gen.Atom]uint16
	dirs  map[gen.Atom]string
	nodes map[gen.Atom]*testNode
	peers []gen.Atom
}

var nodeSeq atomic.Int64

// testNames makes node names unique to this run.
func testNames(bases ...string) []gen.Atom {
	var out []gen.Atom
	for _, b := range bases {
		out = append(out, gen.Atom(fmt.Sprintf("%s-%d-%d@localhost", b, os.Getpid(), nodeSeq.Add(1))))
	}
	return out
}

// newCluster reserves ports for the raft group's peers.
func newCluster(t *testing.T, peers ...gen.Atom) *cluster {
	c := &cluster{t: t, ports: map[gen.Atom]uint16{}, dirs: map[gen.Atom]string{}, nodes: map[gen.Atom]*testNode{}, peers: peers}
	for _, p := range peers {
		c.ports[p] = freePort(t)
		c.dirs[p] = tempDir(t)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

// testOptions are cni options for the fakes, with short intervals and a
// configuration directory and plugins of the test's own.
func testOptions(t *testing.T) Options {
	t.Helper()
	bin := tempDir(t)
	for _, p := range plugins {
		if err := os.WriteFile(filepath.Join(bin, p), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return Options{
		Group:         testGroup,
		ClusterCIDR:   testCluster,
		Backend:       BackendNebula,
		ConfDir:       tempDir(t),
		BinDir:        bin,
		RetryInterval: 100 * time.Millisecond,
		CheckInterval: 200 * time.Millisecond,
	}
}

// start starts a peer with raft and cni. before are applications started
// first (radar).
func (c *cluster) start(name gen.Atom, options Options, before ...gen.ApplicationBehavior) *testNode {
	c.t.Helper()
	b, h := &fakeBackend{}, &fakeHost{}
	if prev, ok := c.nodes[name]; ok {
		b, h = prev.backend, prev.host
	}
	options.newBackend = func(Options) backend { return b }
	options.newHost = func(Options) host { return h }

	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	// ergo v1.999.330 sets a field that accepted connections read only after
	// it has started the network: a peer dialing in during the start is a
	// data race. Start the network once the node is up, then the
	// applications, which register their types with it as they load.
	nopt.Network.Mode = gen.NetworkModeDisabled
	network := gen.NetworkOptions{
		Cookie:    "cni-test",
		Acceptors: []gen.AcceptorOptions{{Host: "localhost", Port: c.ports[name], PortRange: 1}},
		Registrar: registrar.Create(registrar.Options{Port: registrarPort(c.t)}),
	}
	var node gen.Node
	var err error
	// The port of a node just stopped may take a moment to free.
	for range 50 {
		if node, err = ergo.StartNode(name, nopt); err != nil {
			break
		}
		if err = node.NetworkStart(network); err == nil {
			break
		}
		node.Stop()
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("start %s: %s", name, err)
	}
	for other, port := range c.ports {
		if other == name {
			continue
		}
		route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
		if err := node.Network().AddRoute("^"+regexp.QuoteMeta(string(other))+"$", route, 10); err != nil {
			c.t.Fatal(err)
		}
	}
	ropt := raft.Options{
		Groups:        []raft.Group{{Name: testGroup, Peers: c.peers}},
		Dir:           c.dirs[name],
		TickInterval:  testTick,
		ElectionTicks: testElection,
	}
	for _, a := range append(before, raft.CreateApp(ropt), CreateApp(options)) {
		appName, err := node.ApplicationLoad(a)
		if err != nil {
			c.t.Fatalf("load an application on %s: %s", name, err)
		}
		if err := node.ApplicationStart(appName, gen.ApplicationOptions{}); err != nil {
			c.t.Fatalf("start %s on %s: %s", appName, name, err)
		}
	}
	events := make(chan any, 1024)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		c.t.Fatalf("spawn probe: %s", err)
	}
	n := &testNode{Node: node, name: name, backend: b, host: h, options: applyDefaults(options), probe: pid, events: events}
	c.nodes[name] = n
	return n
}

func (c *cluster) stop(name gen.Atom) {
	c.nodes[name].Stop()
	delete(c.nodes, name)
}

// run runs f as the probe process on the node.
func (n *testNode) run(t *testing.T, f func(gen.Process) any) any {
	t.Helper()
	v, err := n.CallWithTimeout(n.probe, probeRun(f), 60)
	if err != nil {
		t.Fatalf("call the probe on %s: %s", n.name, err)
	}
	return v.(probeResult).v
}

func (n *testNode) info(t *testing.T) Info {
	t.Helper()
	info, _ := n.run(t, func(p gen.Process) any { i, _ := GetInfo(p); return i }).(Info)
	return info
}

// waitReady waits until the node's network is ready, and returns its lease.
func (n *testNode) waitReady(t *testing.T) Lease {
	t.Helper()
	var info Info
	eventually(t, string(n.name)+" ready", func() bool {
		info = n.info(t)
		return info.Ready
	})
	return info.Lease
}

// monitor subscribes the probe to the node's cni event.
func (n *testNode) monitor(t *testing.T) Info {
	t.Helper()
	got := n.run(t, func(p gen.Process) any {
		info, err := Monitor(p)
		if err != nil {
			return err
		}
		return info
	})
	info, ok := got.(Info)
	if ok == false {
		t.Fatalf("monitor: %v", got)
	}
	return info
}

// probe runs functions as a process and collects events.
type probe struct {
	act.Actor
	events chan any
}

type probeRun func(gen.Process) any
type probeResult struct{ v any }

func (p *probe) Init(args ...any) error {
	p.events = args[0].(chan any)
	return nil
}

func (p *probe) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return probeResult{request.(probeRun)(p)}, nil
}

func (p *probe) HandleEvent(message gen.MessageEvent) error {
	select {
	case p.events <- message.Message:
	default:
	}
	return nil
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // only its port is wanted
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

var (
	registrarOnce sync.Once
	registrarAt   uint16
)

// registrarPort is the port of this test process's own registrar. On the
// default port, the nodes would meet those of other test processes on the
// host.
func registrarPort(t *testing.T) uint16 {
	registrarOnce.Do(func() { registrarAt = freePort(t) })
	return registrarAt
}

func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cni")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return dir
}

func next(t *testing.T, events chan any) any {
	t.Helper()
	select {
	case v := <-events:
		return v
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for an event")
	}
	return nil
}

// nextOf skips events until one of type T.
func nextOf[T any](t *testing.T, events chan any) T {
	t.Helper()
	for {
		if v, ok := next(t, events).(T); ok {
			return v
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
