package raft

import (
	"ergo.services/ergo/gen"
)

// StateMachine is what a group's log is applied to, on every node in the
// group. The group's actor calls it, one call at a time, so it needs no
// locking of its own.
type StateMachine interface {
	// Apply runs a committed command. It must be deterministic: every node
	// applies the same commands in the same order and must end in the same
	// state. index is the entry's position in the log, the same on every
	// node. The result and the error go back to the caller of Propose; an
	// error should leave the state as it was.
	Apply(index uint64, command []byte) ([]byte, error)
	// Query answers a read. It must not change the state.
	Query(query []byte) ([]byte, error)
	// Snapshot returns the whole state, so the log before it can be dropped.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot: on start, and when a node
	// too far behind is sent the leader's.
	Restore(snapshot []byte) error
}

// Role is a node's part in a group.
type Role string

const (
	// RoleLeader: the node leads the group.
	RoleLeader Role = "leader"
	// RoleFollower: a voter following the leader.
	RoleFollower Role = "follower"
	// RoleCandidate: the node asks for votes to lead.
	RoleCandidate Role = "candidate"
	// RolePreCandidate: the node checks it could win an election before
	// starting one (PreVote).
	RolePreCandidate Role = "pre-candidate"
	// RoleLearner: the node gets the log but does not vote.
	RoleLearner Role = "learner"
	// RoleNone: the node is not a member of the group (not added yet, or
	// removed).
	RoleNone Role = "none"
)

// GroupStatus describes a group as one node sees it.
type GroupStatus struct {
	Group string
	// Node is the node that answered.
	Node gen.Atom
	Role Role
	// Leader is the leader's node; empty while there is none.
	Leader gen.Atom
	Term   uint64
	// Commit is the last entry known to be committed; Applied the last one
	// applied to the state machine on this node.
	Commit  uint64
	Applied uint64
	// Voters and Learners are the members, by node name.
	Voters   []gen.Atom
	Learners []gen.Atom
}

// LeaderChanged is published to the group's event when the node learns of a
// new leader, or loses it (Leader is empty). Subscribe with Monitor.
type LeaderChanged struct {
	Group  string
	Leader gen.Atom
	Term   uint64
}

// KV is a key of the built-in key-value store, with its value and revision:
// the index of the log entry that last wrote it.
type KV struct {
	Key      string
	Value    []byte
	Revision uint64
}

// KVChanged is published to the group's event on every node when a write to
// the key-value store is applied. Subscribe with Watch or Monitor.
type KVChanged struct {
	Group    string
	Key      string
	Value    []byte
	Revision uint64
	Deleted  bool
}
