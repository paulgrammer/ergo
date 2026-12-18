package raft

import (
	"fmt"
	"testing"

	"ergo.services/ergo/gen"
)

// The key-value store: revisions, compare-and-swap, deletes, prefix lists,
// and watch events on a node that didn't make the writes.
func TestKV(t *testing.T) {
	names := testNames("kv-a", "kv-b", "kv-c")
	c := newCluster(t, names...)
	for _, n := range names {
		c.start(n, testOptions(names...))
	}
	leader := c.leader("kv")
	follower := c.follower("kv", leader)

	// The follower watches; the leader writes.
	got := c.run(follower, func(p gen.Process) any { l, err := Watch(p, "kv", "app/"); return fmt.Sprint(len(l), err) })
	if got != "0 <nil>" {
		t.Fatalf("Watch: %v", got)
	}
	events := c.events[follower]
	// Watching again from the same process keeps the subscription.
	if got := c.run(follower, func(p gen.Process) any { _, err := Watch(p, "kv", "app/"); return err }); got != nil {
		t.Fatalf("Watch again: %v", got)
	}

	r1 := c.put(leader, "app/a", "1")
	r2 := c.put(leader, "app/b", "2")
	c.put(leader, "other", "x")
	if r2 <= r1 {
		t.Errorf("revisions %d then %d", r1, r2)
	}
	if e := nextOf[KVChanged](t, events); e.Key != "app/a" || string(e.Value) != "1" || e.Revision != r1 || e.Group != "kv" {
		t.Errorf("first event: %+v", e)
	}
	if e := nextOf[KVChanged](t, events); e.Key != "app/b" || e.Revision != r2 {
		t.Errorf("second event: %+v", e)
	}

	type result struct {
		rev uint64
		err error
	}
	cas := func(key string, rev uint64, value string) result {
		v := c.run(follower, func(p gen.Process) any {
			r, err := CompareAndSwap(p, "kv", key, rev, []byte(value))
			return result{r, err}
		})
		return v.(result)
	}
	// A stale revision is refused and changes nothing; the current one wins.
	if r := cas("app/a", r1+100, "stale"); r.err != ErrRevisionMismatch {
		t.Errorf("stale CAS: %+v", r)
	}
	r3 := cas("app/a", r1, "3")
	if r3.err != nil || r3.rev <= r2 {
		t.Fatalf("CAS: %+v", r3)
	}
	if r := cas("app/a", r1, "again"); r.err != ErrRevisionMismatch {
		t.Errorf("CAS on the old revision twice: %+v", r)
	}
	// Revision 0: only if the key doesn't exist.
	if r := cas("app/a", 0, "new"); r.err != ErrRevisionMismatch {
		t.Errorf("create over an existing key: %+v", r)
	}
	if r := cas("app/c", 0, "created"); r.err != nil {
		t.Errorf("create: %+v", r)
	}

	kv := c.run(leader, func(p gen.Process) any { kv, _ := Get(p, "kv", "app/a"); return kv }).(KV)
	if string(kv.Value) != "3" || kv.Revision != r3.rev {
		t.Errorf("Get after CAS: %+v", kv)
	}

	list := c.run(follower, func(p gen.Process) any { l, _ := List(p, "kv", "app/"); return l }).([]KV)
	if len(list) != 3 || list[0].Key != "app/a" || list[1].Key != "app/b" || list[2].Key != "app/c" {
		t.Errorf("List: %+v", list)
	}

	del := c.run(leader, func(p gen.Process) any { r, err := Delete(p, "kv", "app/b"); return result{r, err} }).(result)
	if del.err != nil || del.rev == 0 {
		t.Errorf("Delete: %+v", del)
	}
	if err := c.run(leader, func(p gen.Process) any { _, err := Delete(p, "kv", "app/b"); return err }); err != ErrNotFound {
		t.Errorf("Delete twice: %v", err)
	}
	if v, err := c.tryGet(follower, "app/b"); v != "" || err != nil {
		t.Errorf("deleted key: %q %v", v, err)
	}
	for {
		e := nextOf[KVChanged](t, events)
		if e.Deleted {
			if e.Key != "app/b" || e.Revision != del.rev {
				t.Errorf("delete event: %+v", e)
			}
			break
		}
	}
	// Propose and Query are for groups with their own machine.
	if err := c.run(leader, func(p gen.Process) any { _, err := Propose(p, "kv", []byte("x")); return err }); err == nil {
		t.Error("Propose on the key-value store accepted")
	}
}

// A Watch whose list fails drops its subscription, so a retry fails the same
// way rather than with ErrTaken, and succeeds once the node can answer.
func TestKV_WatchRetry(t *testing.T) {
	names := testNames("wr-a", "wr-b")
	c := newCluster(t, names...)
	c.start(names[0], testOptions(names[0]))
	c.start(names[1], testOptions()) // not a member until added
	c.leader("kv")
	watch := func() any {
		return c.run(names[1], func(p gen.Process) any { _, err := Watch(p, "kv", ""); return err })
	}
	for range 2 {
		if err := watch(); err != ErrNotMember {
			t.Fatalf("Watch on a node not in the group: %v", err)
		}
	}
	if err := c.run(names[0], func(p gen.Process) any { return AddLearner(p, "kv", names[1]) }); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Watch once the node is a learner", func() bool { return watch() == nil })
	c.put(names[0], "k", "v")
	if e := nextOf[KVChanged](t, c.events[names[1]]); e.Key != "k" {
		t.Errorf("event after the retried Watch: %+v", e)
	}
}
