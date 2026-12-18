package raft

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
)

// Three nodes elect a leader; a command proposed on a follower is applied
// everywhere and read back on another node, with our own state machine.
func TestCluster_StateMachine(t *testing.T) {
	names := testNames("sm-a", "sm-b", "sm-c")
	c := newCluster(t, names...)
	machines := map[gen.Atom]*logMachine{}
	for _, n := range names {
		m := &logMachine{}
		machines[n] = m
		o := testOptions(names...)
		o.Groups = []Group{{Name: "log", Peers: names, Machine: func() StateMachine { return m }}}
		c.start(n, o)
	}
	leader := c.leader("log")
	follower := c.follower("log", leader)

	for i := 1; i <= 3; i++ {
		got := c.run(follower, func(p gen.Process) any {
			out, err := Propose(p, "log", []byte(fmt.Sprintf("cmd-%d", i)))
			if err != nil {
				return err
			}
			n, _ := binary.Uvarint(out)
			return n
		})
		if got != uint64(i) {
			t.Fatalf("Propose %d through %s: %v", i, follower, got)
		}
	}
	// Apply's error comes back to the caller.
	if err, _ := c.run(leader, func(p gen.Process) any { _, err := Propose(p, "log", []byte("fail")); return err }).(error); err == nil ||
		err.Error() != "refused" {
		t.Errorf("a refused command: %v", err)
	}
	// A read on any node sees the writes.
	for _, n := range names {
		got := c.run(n, func(p gen.Process) any {
			out, err := Query(p, "log", []byte("last"))
			return fmt.Sprintf("%s %v", out, err)
		})
		if got != "cmd-3 <nil>" {
			t.Errorf("Query on %s: %v", n, got)
		}
	}
	// The KV calls are refused on a group with its own machine.
	if err, _ := c.run(leader, func(p gen.Process) any { _, err := Put(p, "log", "k", nil); return err }).(error); err != errNotKV {
		t.Errorf("Put on a state machine group: %v", err)
	}

	s := c.status(follower, "log")
	if s.Leader != leader || s.Role != RoleFollower || len(s.Voters) != 3 || s.Applied < 3 || s.Term == 0 {
		t.Errorf("status: %+v", s)
	}
	// Status from another node, across the wire.
	remote := c.run(leader, func(p gen.Process) any {
		s, err := StatusOn(p, follower, "log")
		return fmt.Sprint(s.Node, s.Role, err)
	})
	if remote != fmt.Sprint(follower, RoleFollower, nil) {
		t.Errorf("StatusOn: %v", remote)
	}
	if err, _ := c.run(leader, func(p gen.Process) any { _, err := Status(p, "nope"); return err }).(error); err != ErrNotRunning {
		t.Errorf("Status of a group not running: %v", err)
	}
}

// Stopping the leader elects another, and nothing committed is lost.
func TestCluster_Failover(t *testing.T) {
	names := testNames("fo-a", "fo-b", "fo-c")
	c := newCluster(t, names...)
	for _, n := range names {
		c.start(n, testOptions(names...))
	}
	leader := c.leader("kv")
	for i := range 10 {
		c.put(leader, "key"+strconv.Itoa(i), "v"+strconv.Itoa(i))
	}

	c.stop(leader)
	next := c.leader("kv")
	if next == leader {
		t.Fatalf("the stopped node %s still leads", leader)
	}
	for name := range c.nodes {
		for i := range 10 {
			if got := c.get(name, "key"+strconv.Itoa(i)); got != "v"+strconv.Itoa(i) {
				t.Fatalf("%s: key%d = %q after failover", name, i, got)
			}
		}
	}
	c.put(next, "after", "failover")

	// The old leader comes back empty (memory store) and is caught up.
	c.restart(leader)
	eventually(t, "the old leader catches up", func() bool { v, _ := c.tryGet(leader, "after"); return v == "failover" })
}

// Nodes restarted from their files keep the log: the whole cluster stops and
// comes back with its data, and a follower that missed writes catches up.
func TestCluster_RestartFromFiles(t *testing.T) {
	names := testNames("rs-a", "rs-b", "rs-c")
	c := newCluster(t, names...)
	for _, n := range names {
		o := testOptions(names...)
		o.Dir = t.TempDir()
		c.start(n, o)
	}
	leader := c.leader("kv")
	follower := c.follower("kv", leader)
	c.put(leader, "a", "1")

	c.stop(follower)
	c.put(leader, "b", "2")
	c.restart(follower)
	eventually(t, "the follower catches up", func() bool {
		s := c.status(follower, "kv")
		if s.Leader == "" || s.Applied < c.status(leader, "kv").Commit {
			return false
		}
		v, _ := c.tryGet(follower, "b")
		return v == "2"
	})

	for _, n := range names {
		c.stop(n)
	}
	for _, n := range names {
		c.restart(n)
	}
	leader = c.leader("kv")
	for _, n := range names {
		if c.get(n, "a") != "1" || c.get(n, "b") != "2" {
			t.Fatalf("%s lost data across a restart", n)
		}
	}
	if rev := c.put(leader, "c", "3"); rev == 0 {
		t.Error("no revision")
	}
}

// A node that missed more than the log keeps gets the leader's snapshot, in
// chunks.
func TestCluster_SnapshotInstall(t *testing.T) {
	names := testNames("sn-a", "sn-b", "sn-c")
	c := newCluster(t, names...)
	for _, n := range names {
		o := testOptions(names...)
		o.Dir = t.TempDir()
		o.SnapshotEntries = 10
		o.MaxMessageSize = 1024
		c.start(n, o)
	}
	leader := c.leader("kv")
	lagging := c.follower("kv", leader)
	c.put(leader, "first", "1")
	c.stop(lagging)

	value := strings.Repeat("x", 300)
	for i := range 60 {
		c.put(leader, fmt.Sprintf("key%02d", i), value)
	}
	if c.inspect(leader, "kv")["snapshot_index"] == "0" {
		t.Fatal("the leader made no snapshot")
	}

	c.restart(lagging)
	eventually(t, "the snapshot installed", func() bool {
		info := c.inspect(lagging, "kv")
		return info["snapshots_installed"] != "" && info["snapshots_installed"] != "0"
	})
	if chunks, _ := strconv.Atoi(c.inspect(lagging, "kv")["snapshot_chunks_received"]); chunks < 2 {
		t.Errorf("the snapshot came in %d chunks", chunks)
	}
	list := c.run(lagging, func(p gen.Process) any { l, err := List(p, "kv", "key"); return fmt.Sprint(len(l), err) })
	if list != "60 <nil>" {
		t.Errorf("list on the node caught up by snapshot: %v", list)
	}
	if c.get(lagging, "first") != "1" {
		t.Error("lost a key from before the snapshot")
	}
	// Restarted again, it loads its snapshot from disk.
	c.stop(lagging)
	c.restart(lagging)
	c.leader("kv")
	if c.get(lagging, "key59") != value {
		t.Error("lost the snapshot across a restart")
	}
}

// A read right after a write sees it, on every node.
func TestCluster_LinearizableReads(t *testing.T) {
	names := testNames("rd-a", "rd-b", "rd-c")
	c := newCluster(t, names...)
	for _, n := range names {
		c.start(n, testOptions(names...))
	}
	c.leader("kv")
	for i := range 20 {
		writer := names[i%3]
		reader := names[(i+1)%3]
		c.put(writer, "counter", strconv.Itoa(i))
		if got := c.get(reader, "counter"); got != strconv.Itoa(i) {
			t.Fatalf("read %d on %s after a write on %s: %q", i, reader, writer, got)
		}
	}
}

func TestValidate(t *testing.T) {
	ok := applyDefaults(testOptions("a@h", "b@h"))
	if err := validate(ok); err != nil {
		t.Fatal(err)
	}
	for name, o := range map[string]Options{
		"no groups":   applyDefaults(Options{}),
		"bad name":    applyDefaults(Options{Groups: []Group{{Name: "a b"}}}),
		"reserved":    applyDefaults(Options{Groups: []Group{{Name: "sup"}}}),
		"twice":       applyDefaults(Options{Groups: []Group{{Name: "g"}, {Name: "g"}}}),
		"peer twice":  applyDefaults(Options{Groups: []Group{{Name: "g", Peers: []gen.Atom{"a@h", "a@h"}}}}),
		"not a node":  applyDefaults(Options{Groups: []Group{{Name: "g", Peers: []gen.Atom{"a"}}}}),
		"bad pattern": applyDefaults(Options{Groups: []Group{{Name: "g"}}, ManageFrom: []string{"("}}),
		"ticks":       applyDefaults(Options{Groups: []Group{{Name: "g"}}, ElectionTicks: 1, HeartbeatTicks: 1}),
	} {
		if err := validate(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if slices.Contains([]uint64{nodeID("a@h"), nodeID("b@h")}, 0) || nodeID("a@h") == nodeID("b@h") {
		t.Error("node IDs")
	}
}
