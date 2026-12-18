package cri

import (
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/net/registrar"
)

// probe is a process on a test node: it runs functions for the test, as a
// process, and passes on the events it gets.
type probe struct {
	act.Actor
	events chan any
}

type probeRun func(p gen.Process) any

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
	default: // nobody reads them in this test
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
// host, and their names would clash.
func registrarPort(t *testing.T) uint16 {
	registrarOnce.Do(func() { registrarAt = freePort(t) })
	return registrarAt
}

func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "cri")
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

// testOptions returns options for the fake runtime, with short intervals
// and a log directory of the test's own.
func testOptions(t *testing.T, f *fakeRuntime) Options {
	t.Helper()
	return Options{
		Endpoint:      f.endpoint(),
		LogDir:        tempDir(t),
		StopTimeout:   time.Second,
		RetryInterval: 50 * time.Millisecond,
		MaxBackoff:    400 * time.Millisecond,
		CallTimeout:   5 * time.Second,
	}
}

type testNode struct {
	gen.Node
	port   uint16
	probe  gen.PID
	events chan any
}

func startNode(t *testing.T, name gen.Atom, options Options, apps ...gen.ApplicationBehavior) *testNode {
	t.Helper()
	return startNodeOn(t, name, freePort(t), options, apps...)
}

// startNodeOn starts a node with the application, and apps before it. Its
// network starts once the node is up: ergo v1.999.330 sets a field that
// accepted connections read only after it has started the network, so a
// peer dialing in during the start is a data race.
func startNodeOn(t *testing.T, name gen.Atom, port uint16, options Options, apps ...gen.ApplicationBehavior) *testNode {
	t.Helper()
	nopt := gen.NodeOptions{Applications: append(apps, CreateApp(options))}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	network := gen.NetworkOptions{
		Cookie:    "cri-test",
		Acceptors: []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}},
		Registrar: registrar.Create(registrar.Options{Port: registrarPort(t)}),
	}
	// Other applications (radar) register their types as they start, which
	// needs the network: no peers dial in to those nodes.
	late := len(apps) == 0
	if late {
		nopt.Network.Mode = gen.NetworkModeDisabled
	} else {
		nopt.Network = network
	}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	if late {
		if err := node.NetworkStart(network); err != nil {
			t.Fatalf("start the network of %s: %s", name, err)
		}
		if err := node.Network().RegisterTypes(networkTypes()); err != nil {
			t.Fatal(err)
		}
	}
	n := &testNode{Node: node, port: port, events: make(chan any, 256)}
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, n.events)
	if err != nil {
		t.Fatalf("spawn probe: %s", err)
	}
	n.probe = pid
	return n
}

// route lets from reach to by name.
func route(t *testing.T, from *testNode, to gen.Atom, port uint16) {
	t.Helper()
	r := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := from.Network().AddRoute("^"+string(to)+"$", r, 10); err != nil {
		t.Fatal(err)
	}
}

func (n *testNode) run(t *testing.T, f func(gen.Process) any) any {
	t.Helper()
	v, err := n.CallWithTimeout(n.probe, probeRun(f), 60)
	if err != nil {
		t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

// monitor subscribes the probe to the node's events.
func (n *testNode) monitor(t *testing.T) {
	t.Helper()
	if err, _ := n.run(t, func(p gen.Process) any { _, err := Monitor(p); return err }).(error); err != nil {
		t.Fatal(err)
	}
}

func (n *testNode) runPod(t *testing.T, pod Pod) (PodInfo, error) {
	t.Helper()
	var info PodInfo
	err, _ := n.run(t, func(p gen.Process) any {
		var err error
		info, err = Run(p, pod)
		return err
	}).(error)
	return info, err
}

func (n *testNode) mustRun(t *testing.T, pod Pod) PodInfo {
	t.Helper()
	info, err := n.runPod(t, pod)
	if err != nil {
		t.Fatalf("run %s: %s", pod.Name, err)
	}
	return info
}

func (n *testNode) get(t *testing.T, name string) (PodInfo, error) {
	t.Helper()
	var info PodInfo
	err, _ := n.run(t, func(p gen.Process) any {
		var err error
		info, err = Get(p, name)
		return err
	}).(error)
	return info, err
}

func (n *testNode) mustGet(t *testing.T, name string) PodInfo {
	t.Helper()
	info, err := n.get(t, name)
	if err != nil {
		t.Fatalf("get %s: %s", name, err)
	}
	return info
}

func (n *testNode) list(t *testing.T) []PodInfo {
	t.Helper()
	l, _ := n.run(t, func(p gen.Process) any { l, _ := List(p); return l }).([]PodInfo)
	return l
}

// waitState waits until a pod is in a state.
func (n *testNode) waitState(t *testing.T, name string, state State) PodInfo {
	t.Helper()
	var info PodInfo
	eventually(t, "pod "+name+" "+string(state), func() bool {
		var err error
		info, err = n.get(t, name)
		return err == nil && info.State == state
	})
	return info
}

func (n *testNode) waitRuntime(t *testing.T) RuntimeInfo {
	t.Helper()
	var info RuntimeInfo
	eventually(t, "runtime up", func() bool {
		info, _ = n.run(t, func(p gen.Process) any { i, _ := Runtime(p); return i }).(RuntimeInfo)
		return info.Up
	})
	return info
}

func next(t *testing.T, events chan any) any {
	t.Helper()
	select {
	case v := <-events:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for an event")
	}
	return nil
}

// nextOf skips events until one of type T that keep accepts (nil: any).
func nextOf[T any](t *testing.T, events chan any, keep func(T) bool) T {
	t.Helper()
	for {
		if v, ok := next(t, events).(T); ok && (keep == nil || keep(v)) {
			return v
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func wantError(t *testing.T, err error, contains string) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error, want one with %q", contains)
	}
	if contains != "" && strings.Contains(err.Error(), contains) == false {
		t.Fatalf("error %q, want one with %q", err, contains)
	}
}
