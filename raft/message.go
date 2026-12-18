package raft

import (
	"ergo.services/ergo/gen"
)

// messageRaft carries a raft message (raftpb.Message, marshaled) between the
// group's actors. From names the sender, so a node that joined later learns
// which node a raft ID is.
type messageRaft struct {
	From gen.Atom
	Data []byte
}

// messageSnapshot is a chunk of a snapshot the leader sends a follower too
// far behind for the log. Header is the raft message without the snapshot's
// data; Index tells one snapshot from the next.
type messageSnapshot struct {
	From   gen.Atom
	Index  uint64
	Seq    int
	Total  int
	Header []byte
	Data   []byte
}

// requestPropose asks the group's actor to run a command through the log. KV
// marks a command for the built-in key-value store.
type requestPropose struct {
	Command []byte
	KV      bool
}

// requestQuery asks for a linearizable read of the state machine.
type requestQuery struct {
	Query []byte
	KV    bool
}

// requestStatus asks for the group's status.
type requestStatus struct {
	// Group is unused today; EDF does not encode a struct without fields.
	Group string
}

// requestMembership asks for a membership change. Op is one of opAddVoter,
// opAddLearner and opRemove.
type requestMembership struct {
	Op   string
	Node gen.Atom
}

const (
	opAddVoter   = "add-voter"
	opAddLearner = "add-learner"
	opRemove     = "remove"
)

// requestTransfer asks to move the leadership to Node.
type requestTransfer struct {
	Node gen.Atom
}

// reply is the group actor's answer. Error carries a failure across the
// wire; the package's errors come back as themselves.
type reply struct {
	Data   []byte
	Status GroupStatus
	Error  string
}

// messageTick drives raft's clock.
type messageTick struct{}

// messageUnreachable tells the actor a message to a peer was not delivered.
type messageUnreachable struct {
	id uint64
}

// messageSnapshotSent tells the actor how sending a snapshot went.
type messageSnapshotSent struct {
	id uint64
	ok bool
}

// NetworkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. A struct comes after the types
// it holds. The application registers them as it loads; a node that loads it
// with the network off (and starts the network later) registers them itself
// with node.Network().RegisterTypes(raft.NetworkTypes()) once the network is
// up. Errors cross the wire as text, so there are none to register.
func NetworkTypes() []any {
	return []any{
		Role(""),
		GroupStatus{},
		LeaderChanged{},
		KV{},
		KVChanged{},
		messageRaft{},
		messageSnapshot{},
		requestPropose{},
		requestQuery{},
		requestStatus{},
		requestMembership{},
		requestTransfer{},
		reply{},
	}
}
