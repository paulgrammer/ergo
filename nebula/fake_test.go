package nebula

import (
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// fakePlane stands in for embedded Nebula so the actors can be tested under
// -race and without tun devices. exit() makes the running data plane "crash"
// the way Nebula would: wait returns with an error.
type fakePlane struct {
	mu       sync.Mutex
	starts   int
	stops    int
	reloads  int
	done     chan error
	failNext bool
	applied  []Credentials
	key      []byte
}

func newFakePlane() *fakePlane {
	return &fakePlane{}
}

func (f *fakePlane) install(o *Options) {
	o.newPlane = func(Options) plane { return f }
}

func (f *fakePlane) start() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext {
		return errors.New("fake start failure")
	}
	f.starts++
	f.done = make(chan error, 1)
	return nil
}

func (f *fakePlane) wait() error {
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	if done == nil {
		return nil
	}
	return <-done
}

func (f *fakePlane) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stops++
	if f.done != nil {
		select {
		case f.done <- nil:
		default:
		}
	}
}

func (f *fakePlane) reload() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reloads++
	return nil
}

func (f *fakePlane) info() Info {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.applied) > 0 {
		c := f.applied[len(f.applied)-1]
		return Info{Name: string(c.Node), Addrs: []string{c.Addr}, Groups: c.Groups, Unsafe: c.Unsafe}
	}
	return Info{Name: "fake-host", Addrs: []string{"100.64.0.9/24"}, Groups: []string{"g"}}
}

func (f *fakePlane) peers() []Peer {
	return []Peer{{Name: "peer", Addrs: []string{"100.64.0.1"}, Remote: "127.0.0.1:4242"}}
}

func (f *fakePlane) publicKey() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.key == nil {
		pub, _, err := NewHostKey()
		if err != nil {
			return nil, err
		}
		f.key = pub
	}
	return f.key, nil
}

// apply behaves like the engine: a running data plane takes new credentials
// in place, unless the address changed.
func (f *fakePlane) apply(c Credentials) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	running := f.starts > f.stops
	changed := len(f.applied) > 0 && f.applied[len(f.applied)-1].Addr != c.Addr
	f.applied = append(f.applied, c)
	if running && changed {
		return errRestart
	}
	if running {
		f.reloads++
	}
	return nil
}

func (f *fakePlane) exit(err error) {
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	done <- err
}

func (f *fakePlane) counts() (starts, stops, reloads int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts, f.stops, f.reloads
}

func (f *fakePlane) appliedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.applied)
}

// testPKI is a CA plus helpers to sign hosts with it.
type testPKI struct {
	ca, caKey []byte
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	ca, caKey, err := NewCA("test-ca", []netip.Prefix{netip.MustParsePrefix("100.64.0.0/24")}, time.Hour)
	if err != nil {
		t.Fatalf("NewCA: %s", err)
	}
	return testPKI{ca: ca, caKey: caKey}
}

func (p testPKI) host(t *testing.T, name, addr string, groups ...string) (certPEM, keyPEM []byte) {
	t.Helper()
	c, k, err := SignHost(p.ca, p.caKey, name, netip.MustParsePrefix(addr), groups, 24*time.Hour)
	if err != nil {
		t.Fatalf("SignHost %s: %s", name, err)
	}
	return c, k
}

// configured returns Options with a valid inline PKI, running on f.
func configured(t *testing.T, f *fakePlane) Options {
	t.Helper()
	p := newTestPKI(t)
	c, k := p.host(t, "fake-host", "100.64.0.9/24", "g")
	o := Options{CA: p.ca, Cert: c, Key: k}
	f.install(&o)
	return o
}

// probe is an actor that subscribes to the Nebula event and runs helper calls
// on request, since every helper needs a gen.Process.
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
	nopt := gen.NodeOptions{
		Applications: []gen.ApplicationBehavior{CreateApp(options)},
	}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Mode = gen.NetworkModeDisabled
	node, err := ergo.StartNode(gen.Atom("nebula-test@localhost"), nopt)
	if err != nil {
		t.Fatalf("start node: %s", err)
	}
	t.Cleanup(node.Stop)
	return node
}

func ergoStart(name gen.Atom, options gen.NodeOptions) (gen.Node, error) {
	return ergo.StartNode(name, options)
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
		t.Fatal("timed out waiting for a nebula event")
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

func (f *fakePlane) lastApplied() Credentials {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.applied) == 0 {
		return Credentials{}
	}
	return f.applied[len(f.applied)-1]
}
