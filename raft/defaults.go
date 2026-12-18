package raft

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "raft"

	// DefaultTickInterval is how often raft's logical clock ticks.
	DefaultTickInterval = 100 * time.Millisecond
	// DefaultElectionTicks is how many ticks a follower waits without hearing
	// from a leader before it starts an election (randomized up to twice
	// that).
	DefaultElectionTicks = 10
	// DefaultHeartbeatTicks is how many ticks pass between the leader's
	// heartbeats.
	DefaultHeartbeatTicks = 1
	// DefaultSnapshotEntries is how many entries are applied between two
	// snapshots of the state machine. The log before a snapshot is dropped.
	DefaultSnapshotEntries = 10000
	// DefaultTrailingEntries is how many entries are kept before a snapshot,
	// so a follower a little behind catches up from the log instead of a
	// snapshot. Never more than Options.SnapshotEntries.
	DefaultTrailingEntries = 5000
	// DefaultMaxMessageSize bounds a message between nodes: the entries
	// replicated at once, and the size of a snapshot chunk.
	DefaultMaxMessageSize = 1 << 20

	// DefaultProposalTimeout is how long a proposal, a read or a leadership
	// transfer waits before it fails with ErrTimeout.
	DefaultProposalTimeout = 10 * time.Second
	// DefaultCallTimeout is how long the helpers wait for the group's actor.
	// It is longer than DefaultProposalTimeout, so the actor's own answer
	// comes first.
	DefaultCallTimeout = 15 * time.Second

	// DefaultRadarInterval is how often the groups are reported to radar
	// (Options.Radar).
	DefaultRadarInterval = 2 * time.Second

	nameSup   gen.Atom = "raft_sup"
	nameRadar gen.Atom = "raft_radar"

	// outboxSize is how many messages wait for a peer before more are
	// dropped (raft sends them again).
	outboxSize = 1024
)

// processName is the name of a group's actor, on every node in the group.
// Its events go by the same name.
func processName(group string) gen.Atom {
	return gen.Atom("raft_" + group)
}
