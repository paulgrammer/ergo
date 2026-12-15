package rclone

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// fakeMounter stands in for FUSE, so the actor runs anywhere.
type fakeMounter struct {
	mu       sync.Mutex
	mounted  map[string]*fakeMount // by path
	mounts   int
	unmounts int
	fail     map[string]error // by drive name
}

type fakeMount struct {
	ended chan error
	once  sync.Once
}

func newFake() *fakeMounter {
	return &fakeMounter{mounted: map[string]*fakeMount{}, fail: map[string]error{}}
}

func (f *fakeMounter) install(o *Options) { o.newMounter = func() mounter { return f } }

func (f *fakeMounter) mount(d Drive, o options) (mounted, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail[d.Name]; err != nil {
		return nil, err
	}
	if _, busy := f.mounted[d.Path]; busy {
		return nil, fmt.Errorf("%s is busy", d.Path)
	}
	m := &fakeMount{ended: make(chan error, 1)}
	f.mounted[d.Path] = m
	f.mounts++
	return &fakeLive{f: f, path: d.Path, m: m}, nil
}

// exit makes the mount at path end, as an external unmount would.
func (f *fakeMounter) exit(path string, err error) {
	f.mu.Lock()
	m := f.mounted[path]
	delete(f.mounted, path)
	f.mu.Unlock()
	m.once.Do(func() { m.ended <- err })
}

func (f *fakeMounter) isMounted(path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.mounted[path]
	return ok
}

func (f *fakeMounter) counts() (mounts, unmounts int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mounts, f.unmounts
}

type fakeLive struct {
	f    *fakeMounter
	path string
	m    *fakeMount
}

func (l *fakeLive) done() <-chan error { return l.m.ended }
func (l *fakeLive) uploads() int       { return 0 }
func (l *fakeLive) unmount(sync, timeout time.Duration) error {
	l.f.mu.Lock()
	delete(l.f.mounted, l.path)
	l.f.unmounts++
	l.f.mu.Unlock()
	l.m.once.Do(func() { l.m.ended <- nil })
	return nil
}

// probe runs functions as a process and collects mount events.
type probe struct {
	act.Actor
	events chan any
}

type probeRun func(gen.Process) any
type probeResult struct{ v any }

func (p *probe) Init(args ...any) error {
	p.events = args[0].(chan any)
	_, err := p.MonitorEvent(Event(p))
	return err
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
	nopt.Network.Cookie = "rclone-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	return node, port
}

func spawnProbe(t *testing.T, node gen.Node) (gen.PID, chan any) {
	t.Helper()
	events := make(chan any, 32)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		t.Fatalf("spawn probe: %s", err)
	}
	return pid, events
}

func run(t *testing.T, node gen.Node, pid gen.PID, f func(gen.Process) any) any {
	t.Helper()
	v, err := node.Call(pid, probeRun(f))
	if err != nil {
		t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

func next(t *testing.T, events chan any) any {
	t.Helper()
	select {
	case v := <-events:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a mount event")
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
	eventuallyWithin(t, 10*time.Second, what, cond)
}

func eventuallyWithin(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

var errFake = errors.New("fake mount failure")
