package exec

import (
	"bytes"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// probe runs functions as a process, and collects the Output and Exited
// messages of the sessions it starts.
type probe struct {
	act.Actor
	out chan any
	ack *atomic.Bool
}

type probeRun func(gen.Process) any
type probeResult struct{ v any }

func (p *probe) Init(args ...any) error {
	p.out, p.ack = args[0].(chan any), args[1].(*atomic.Bool)
	return nil
}

func (p *probe) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return probeResult{request.(probeRun)(p)}, nil
}

func (p *probe) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case Output:
		p.out <- m
		if p.ack.Load() {
			Ack(p, m)
		}
	case Exited:
		p.out <- m
	}
	return nil
}

type tester struct {
	t    *testing.T
	node gen.Node
	pid  gen.PID
	out  chan any
	ack  *atomic.Bool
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
	nopt.Network.Cookie = "exec-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	return node, port
}

func newTester(t *testing.T, node gen.Node) *tester {
	t.Helper()
	x := &tester{t: t, node: node, out: make(chan any, 1024), ack: &atomic.Bool{}}
	x.ack.Store(true)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, x.out, x.ack)
	if err != nil {
		t.Fatal(err)
	}
	x.pid = pid
	return x
}

// client starts a node with no commands that reaches owner at port.
func client(t *testing.T, name, owner gen.Atom, port uint16) *tester {
	t.Helper()
	n, _ := startNode(t, name, Options{})
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := n.Network().AddRoute("^"+string(owner)+"$", route, 10); err != nil {
		t.Fatal(err)
	}
	return newTester(t, n)
}

func (x *tester) run(f func(gen.Process) any) any {
	x.t.Helper()
	v, err := x.node.CallWithTimeout(x.pid, probeRun(f), 120)
	if err != nil {
		x.t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

func (x *tester) runOn(node gen.Atom, cmd Cmd) (Result, error) {
	x.t.Helper()
	var res Result
	var err error
	x.run(func(p gen.Process) any { res, err = RunOn(p, node, cmd); return nil })
	return res, err
}

func (x *tester) startOn(node gen.Atom, cmd Cmd) gen.PID {
	x.t.Helper()
	var pid gen.PID
	var err error
	x.run(func(p gen.Process) any { pid, err = StartOn(p, node, cmd); return nil })
	if err != nil {
		x.t.Fatalf("start %+v: %s", cmd, err)
	}
	return pid
}

func (x *tester) do(f func(p gen.Process) error) {
	x.t.Helper()
	if err, _ := x.run(func(p gen.Process) any { return f(p) }).(error); err != nil {
		x.t.Fatal(err)
	}
}

// collect reads the session's output until it exits.
func (x *tester) collect(within time.Duration) (stdout, stderr []byte, e Exited) {
	x.t.Helper()
	deadline := time.After(within)
	var out, errb bytes.Buffer
	for {
		select {
		case m := <-x.out:
			switch m := m.(type) {
			case Output:
				if m.Stderr {
					errb.Write(m.Data)
				} else {
					out.Write(m.Data)
				}
			case Exited:
				return out.Bytes(), errb.Bytes(), m
			}
		case <-deadline:
			x.t.Fatalf("no Exited within %s; stdout so far: %q", within, out.String())
		}
	}
}

// waitOutput reads output until it contains want.
func (x *tester) waitOutput(want string, within time.Duration) string {
	x.t.Helper()
	deadline := time.After(within)
	var out bytes.Buffer
	for {
		select {
		case m := <-x.out:
			switch m := m.(type) {
			case Output:
				out.Write(m.Data)
				if bytes.Contains(out.Bytes(), []byte(want)) {
					return out.String()
				}
			case Exited:
				x.t.Fatalf("exited (%+v) before %q; output: %q", m, want, out.String())
			}
		case <-deadline:
			x.t.Fatalf("no %q within %s; output: %q", want, within, out.String())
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
