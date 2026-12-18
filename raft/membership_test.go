package raft

import (
	"slices"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
	"go.etcd.io/raft/v3/raftpb"
)

// A node joins as a learner, is promoted to voter, another is removed, and
// only the nodes in ManageFrom may change the members from afar.
func TestMembership(t *testing.T) {
	names := testNames("mb-a", "mb-b", "mb-c", "mb-d")
	peers, joiner := names[:3], names[3]
	c := newCluster(t, append(slices.Clone(peers), joiner)...)
	options := func(peers ...gen.Atom) Options {
		o := testOptions(peers...)
		o.ManageFrom = []string{"^mb-a-"}
		return o
	}
	for _, n := range peers {
		c.start(n, options(peers...))
	}
	// Not in Peers: it waits to be added.
	c.start(joiner, options())
	leader := c.leader("kv")
	c.put(leader, "before", "joining")

	if s := c.status(joiner, "kv"); s.Role != RoleNone {
		t.Fatalf("the joiner before it is added: %+v", s)
	}
	if err := c.run(joiner, func(p gen.Process) any { _, err := Put(p, "kv", "k", nil); return err }); err != ErrNotMember {
		t.Errorf("Put on a node not added: %v", err)
	}

	// From afar: the joiner is not in ManageFrom, mb-a is.
	err, _ := c.run(joiner, func(p gen.Process) any { return AddLearnerOn(p, peers[1], "kv", joiner) }).(error)
	if err == nil || strings.Contains(err.Error(), "may not manage") == false {
		t.Fatalf("a change from a node not in ManageFrom: %v", err)
	}
	if err := c.run(peers[0], func(p gen.Process) any { return AddLearnerOn(p, peers[1], "kv", joiner) }); err != nil {
		t.Fatalf("AddLearnerOn: %v", err)
	}
	eventually(t, "the learner caught up", func() bool {
		s := c.status(joiner, "kv")
		if s.Role != RoleLearner {
			return false
		}
		v, _ := c.tryGet(joiner, "before")
		return v == "joining"
	})
	if s := c.status(leader, "kv"); len(s.Voters) != 3 || slices.Equal(s.Learners, []gen.Atom{joiner}) == false {
		t.Errorf("members with a learner: %+v", s)
	}

	// Promoted, locally on a member.
	if err := c.run(leader, func(p gen.Process) any { return AddVoter(p, "kv", joiner) }); err != nil {
		t.Fatalf("AddVoter: %v", err)
	}
	eventually(t, "four voters", func() bool {
		s := c.status(joiner, "kv")
		return len(s.Voters) == 4 && len(s.Learners) == 0 && s.Role == RoleFollower
	})

	// Remove a voter that doesn't lead.
	var gone gen.Atom
	for _, n := range peers {
		if n != leader && n != peers[0] {
			gone = n
			break
		}
	}
	if gone == "" {
		gone = c.follower("kv", leader)
	}
	if err := c.run(leader, func(p gen.Process) any { return RemoveMember(p, "kv", gone) }); err != nil {
		t.Fatalf("RemoveMember: %v", err)
	}
	eventually(t, "the node removed", func() bool {
		s := c.status(leader, "kv")
		return len(s.Voters) == 3 && slices.Contains(s.Voters, gone) == false
	})
	c.stop(gone)
	// Three voters left, one of them the joiner: writes still commit, and
	// reach the joiner.
	c.put(c.leader("kv"), "after", "removal")
	eventually(t, "the joiner has the write", func() bool { v, _ := c.tryGet(joiner, "after"); return v == "removal" })

	// The leadership moves to the joiner on request.
	if err := c.run(c.leader("kv"), func(p gen.Process) any { return TransferLeadership(p, "kv", joiner) }); err != nil {
		t.Fatalf("TransferLeadership: %v", err)
	}
	if l := c.leader("kv"); l != joiner {
		t.Errorf("leader after the transfer: %s", l)
	}
}

// A peer that hasn't learned the members yet is starting, not outside the
// group: it answers ErrNoLeader. A node the members leave out is not a member.
func TestMembership_Starting(t *testing.T) {
	a := &groupActor{confState: &raftpb.ConfState{}, id: 1, expectMember: true}
	if err := a.membership(); err != ErrNoLeader {
		t.Errorf("a peer before it knows the members: %v", err)
	}
	a.expectMember = false
	if err := a.membership(); err != ErrNotMember {
		t.Errorf("a node not in Peers, with no state: %v", err)
	}
	a.expectMember = true
	a.confState = &raftpb.ConfState{Voters: []uint64{2, 3}}
	if err := a.membership(); err != ErrNotMember {
		t.Errorf("a node the members leave out: %v", err)
	}

	// One peer of three up: no leader, but a member.
	names := testNames("st-a", "st-b", "st-c")
	c := newCluster(t, names...)
	c.start(names[0], testOptions(names...))
	for range 5 {
		if err := c.run(names[0], func(p gen.Process) any { _, err := Put(p, "kv", "k", nil); return err }); err != ErrNoLeader {
			t.Fatalf("Put on a peer alone: %v", err)
		}
	}
}
