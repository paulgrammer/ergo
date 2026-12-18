package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// Test timing: fast enough to keep the tests short, slow enough that -race
// on a busy machine doesn't cost the leader its quorum.
const (
	testTick     = 50 * time.Millisecond
	testElection = 10
)

// logMachine is a StateMachine of our own: it keeps the commands applied, in
// order. Apply returns how many there are; a command "fail" is refused.
type logMachine struct {
	mu       sync.Mutex
	commands []string
}

func (m *logMachine) Apply(index uint64, command []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if string(command) == "fail" {
		return nil, errors.New("refused")
	}
	m.commands = append(m.commands, string(command))
	return binary.AppendUvarint(nil, uint64(len(m.commands))), nil
}

// Query "count" returns how many commands were applied; "last" the last one.
func (m *logMachine) Query(query []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch string(query) {
	case "count":
		return []byte(strconv.Itoa(len(m.commands))), nil
	case "last":
		if len(m.commands) == 0 {
			return nil, nil
		}
		return []byte(m.commands[len(m.commands)-1]), nil
	}
	return nil, errors.New("unknown query")
}

func (m *logMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b []byte
	for _, c := range m.commands {
		b = binary.AppendUvarint(b, uint64(len(c)))
		b = append(b, c...)
	}
	return b, nil
}

func (m *logMachine) Restore(snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commands = nil
	for len(snapshot) > 0 {
		size, n := binary.Uvarint(snapshot)
		m.commands = append(m.commands, string(snapshot[n:n+int(size)]))
		snapshot = snapshot[n+int(size):]
	}
	return nil
}

// cluster runs nodes in this process, each with the raft application, and
// routes between them, so they find each other without a registrar.
type cluster struct {
	t       *testing.T
	ports   map[gen.Atom]uint16
	nodes   map[gen.Atom]gen.Node
	probes  map[gen.Atom]gen.PID
	events  map[gen.Atom]chan any
	options map[gen.Atom]Options
}

var nodeSeq atomic.Int64

// testNames makes node names unique to this run, so a registrar another test
// process runs doesn't find them taken.
func testNames(bases ...string) []gen.Atom {
	var out []gen.Atom
	for _, b := range bases {
		out = append(out, gen.Atom(fmt.Sprintf("%s-%d-%d@localhost", b, os.Getpid(), nodeSeq.Add(1))))
	}
	return out
}

// newCluster reserves ports for names; start them with start.
func newCluster(t *testing.T, names ...gen.Atom) *cluster {
	c := &cluster{
		t:       t,
		ports:   map[gen.Atom]uint16{},
		nodes:   map[gen.Atom]gen.Node{},
		probes:  map[gen.Atom]gen.PID{},
		events:  map[gen.Atom]chan any{},
		options: map[gen.Atom]Options{},
	}
	for _, n := range names {
		c.ports[n] = freePort(t)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

// testOptions are Options with test timing, for a KV group "kv" of peers.
func testOptions(peers ...gen.Atom) Options {
	return Options{
		Groups:        []Group{{Name: "kv", Peers: peers}},
		TickInterval:  testTick,
		ElectionTicks: testElection,
	}
}

func (c *cluster) start(name gen.Atom, options Options) gen.Node {
	c.t.Helper()
	c.options[name] = options
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	network := gen.NetworkOptions{
		Cookie:    "raft-test",
		Acceptors: []gen.AcceptorOptions{{Host: "localhost", Port: c.ports[name], PortRange: 1}},
	}
	// ergo v1.999.330 sets a field that accepted connections read only after
	// it has started the network (node.Start, coreEventsToken): a peer
	// dialing in at that moment is a data race. Start the network once the
	// node is up instead.
	nopt.Network.Mode = gen.NetworkModeDisabled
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
	if err := node.Network().RegisterTypes(NetworkTypes()); err != nil {
		c.t.Fatal(err)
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
	events := make(chan any, 1024)
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, events)
	if err != nil {
		c.t.Fatalf("spawn probe: %s", err)
	}
	c.nodes[name], c.probes[name], c.events[name] = node, pid, events
	return node
}

func (c *cluster) stop(name gen.Atom) {
	c.nodes[name].Stop()
	delete(c.nodes, name)
	delete(c.probes, name)
}

// restart starts a stopped node again with the options it had.
func (c *cluster) restart(name gen.Atom) gen.Node {
	return c.start(name, c.options[name])
}

// run runs f as the probe process on a node.
func (c *cluster) run(name gen.Atom, f func(gen.Process) any) any {
	c.t.Helper()
	v, err := c.nodes[name].CallWithTimeout(c.probes[name], probeRun(f), 30)
	if err != nil {
		c.t.Fatalf("call the probe on %s: %s", name, err)
	}
	return v.(probeResult).v
}

func (c *cluster) status(name gen.Atom, group string) GroupStatus {
	c.t.Helper()
	got := c.run(name, func(p gen.Process) any {
		s, err := Status(p, group)
		if err != nil {
			return GroupStatus{}
		}
		return s
	})
	return got.(GroupStatus)
}

// leader waits until every running node agrees on a leader, and returns it.
func (c *cluster) leader(group string) gen.Atom {
	c.t.Helper()
	var leader gen.Atom
	eventually(c.t, "a leader all agree on", func() bool {
		leader = ""
		for name := range c.nodes {
			s := c.status(name, group)
			if s.Role == RoleNone {
				continue
			}
			if s.Leader == "" || (leader != "" && s.Leader != leader) {
				return false
			}
			leader = s.Leader
		}
		_, running := c.nodes[leader]
		return leader != "" && running
	})
	return leader
}

// follower returns a running member that doesn't lead.
func (c *cluster) follower(group string, leader gen.Atom) gen.Atom {
	for name := range c.nodes {
		if name != leader && c.status(name, group).Role != RoleNone {
			return name
		}
	}
	c.t.Fatal("no follower")
	return ""
}

func (c *cluster) put(name gen.Atom, key, value string) uint64 {
	c.t.Helper()
	got := c.run(name, func(p gen.Process) any {
		rev, err := Put(p, "kv", key, []byte(value))
		if err != nil {
			return err
		}
		return rev
	})
	rev, ok := got.(uint64)
	if ok == false {
		c.t.Fatalf("put %s on %s: %v", key, name, got)
	}
	return rev
}

// get reads a key on a node; "" if it's missing.
func (c *cluster) get(name gen.Atom, key string) string {
	c.t.Helper()
	v, err := c.tryGet(name, key)
	if err != nil {
		c.t.Fatalf("get %s on %s: %s", key, name, err)
	}
	return v
}

// tryGet reads a key on a node, which may not be able to answer yet.
func (c *cluster) tryGet(name gen.Atom, key string) (string, error) {
	c.t.Helper()
	got := c.run(name, func(p gen.Process) any {
		kv, err := Get(p, "kv", key)
		if errors.Is(err, ErrNotFound) {
			return ""
		}
		if err != nil {
			return err
		}
		return string(kv.Value)
	})
	if err, ok := got.(error); ok {
		return "", err
	}
	return got.(string), nil
}

func (c *cluster) inspect(name gen.Atom, group string) map[string]string {
	c.t.Helper()
	node := c.nodes[name]
	pid, err := node.ProcessPID(processName(group))
	if err != nil {
		return nil
	}
	info, err := node.Inspect(pid)
	if err != nil {
		return nil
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
	defer func() { _ = l.Close() }()
	return uint16(l.Addr().(*net.TCPAddr).Port)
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
	deadline := time.Now().Add(20 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
