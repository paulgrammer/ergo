package secrets

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// fakeBackend is an in-memory Leaser the tests change under the keeper.
type fakeBackend struct {
	mu      sync.Mutex
	secrets map[string]Fetched
	err     error
	block   chan struct{} // Fetch waits on it, when set
	fetches int
	renews  int
	revoked []string
	// renewTo is what Renew returns; zero: the lease's full duration.
	renewTo  time.Duration
	renewErr error
	leaseSeq int
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{secrets: map[string]Fetched{}}
}

func (f *fakeBackend) set(path string, data map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secrets[path] = Fetched{Data: data}
}

func (f *fakeBackend) setLeased(path string, data map[string]string, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secrets[path] = Fetched{Data: data, Lease: Lease{Duration: d, Renewable: true}}
}

func (f *fakeBackend) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeBackend) Fetch(ctx context.Context, path string) (Fetched, error) {
	f.mu.Lock()
	block := f.block
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return Fetched{}, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches++
	if f.err != nil {
		return Fetched{}, f.err
	}
	s, ok := f.secrets[path]
	if ok == false {
		return Fetched{}, ErrNotFound
	}
	if s.Lease.Duration > 0 {
		// A dynamic secret: new credentials, a new lease, every fetch.
		f.leaseSeq++
		data := map[string]string{}
		for k, v := range s.Data {
			data[k] = v
		}
		data["serial"] = string(rune('a' + f.leaseSeq))
		s = Fetched{Data: data, Lease: Lease{ID: path + "/" + data["serial"], Duration: s.Lease.Duration, Renewable: true}}
	}
	return s, nil
}

func (f *fakeBackend) Renew(ctx context.Context, lease string, inc time.Duration) (time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews++
	if f.renewErr != nil {
		return 0, f.renewErr
	}
	if f.renewTo > 0 {
		return f.renewTo, nil
	}
	return inc, nil
}

func (f *fakeBackend) Revoke(ctx context.Context, lease string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoked = append(f.revoked, lease)
	return nil
}

func (f *fakeBackend) counts() (fetches, renews int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetches, f.renews
}

// probe runs functions as a process and collects the events it watches.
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
	p.events <- message.Message
	return nil
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

func startNode(t *testing.T, name gen.Atom, options Options) (gen.Node, uint16) {
	t.Helper()
	port := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Cookie = "secrets-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	return node, port
}

// client starts a node with no secrets that reaches owner at port.
func client(t *testing.T, name, owner gen.Atom, port uint16) (gen.Node, gen.PID, chan any) {
	t.Helper()
	n, _ := startNode(t, name, Options{})
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := n.Network().AddRoute("^"+string(owner)+"$", route, 10); err != nil {
		t.Fatal(err)
	}
	pid, events := spawnProbe(t, n)
	return n, pid, events
}

func spawnProbe(t *testing.T, node gen.Node) (gen.PID, chan any) {
	t.Helper()
	events := make(chan any, 64)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		t.Fatalf("spawn probe: %s", err)
	}
	return pid, events
}

func run(t *testing.T, node gen.Node, pid gen.PID, f func(gen.Process) any) any {
	t.Helper()
	v, err := node.CallWithTimeout(pid, probeRun(f), 60)
	if err != nil {
		t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

// nextChanged waits for a Changed about name that isn't about a version in
// skip (a watcher may first see the version it already read).
func nextChanged(t *testing.T, events chan any, name string, skip ...string) Changed {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case v := <-events:
			c, ok := v.(Changed)
			if ok && c.Name == name && (c.Error != "" || slices.Contains(skip, c.Version) == false) {
				return c
			}
		case <-deadline:
			t.Fatalf("timed out waiting for a change of %q", name)
		}
	}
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

var errFake = errors.New("fake backend failure")
