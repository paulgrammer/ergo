package raft

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"time"

	"ergo.services/ergo/gen"
)

// nodeID is a node's raft ID: the FNV-64a hash of its name. Every node
// computes the same ID for a name, so none has to be handed out.
func nodeID(node gen.Atom) uint64 {
	h := fnv.New64a()
	h.Write([]byte(node))
	return h.Sum64()
}

// envelope wraps what goes in a log entry: the command, and who proposed it,
// so the node that did answers its caller when the entry is applied. A
// proposal made on a follower is forwarded to the leader by raft, and comes
// back to the follower in the log like any other entry.
type envelope struct {
	ID   uint64
	Node gen.Atom
	// KV marks a command for the built-in key-value store.
	KV      bool
	Command []byte
}

func (e envelope) encode() []byte {
	b := make([]byte, 0, 16+len(e.Node)+len(e.Command))
	b = binary.AppendUvarint(b, e.ID)
	b = binary.AppendUvarint(b, uint64(len(e.Node)))
	b = append(b, e.Node...)
	flags := byte(0)
	if e.KV {
		flags = 1
	}
	b = append(b, flags)
	return append(b, e.Command...)
}

var errBadEnvelope = errors.New("raft: malformed log entry")

func decodeEnvelope(b []byte) (envelope, error) {
	var e envelope
	id, n := binary.Uvarint(b)
	if n <= 0 {
		return e, errBadEnvelope
	}
	b = b[n:]
	size, n := binary.Uvarint(b)
	if n <= 0 || uint64(len(b)-n) < size+1 {
		return e, errBadEnvelope
	}
	b = b[n:]
	e.ID = id
	e.Node = gen.Atom(b[:size])
	e.KV = b[size] == 1
	e.Command = b[size+1:]
	return e, nil
}

// waiter is a caller waiting for its answer: a proposal until its entry is
// applied, a read until the state has caught up with its read index, a
// transfer until the leadership moved.
type waiter struct {
	to       gen.PID
	ref      gen.Ref
	deadline time.Time

	// reads
	query    []byte
	kv       bool
	index    uint64
	indexSet bool

	// transfers
	target uint64
}

var (
	// ErrNotRunning is returned when the raft application, or the group,
	// doesn't run on the node.
	ErrNotRunning = errors.New("raft: the group is not running on the node")
	// ErrNoLeader is returned when the group has no leader to take a
	// proposal or a read: an election is under way, or too few nodes are
	// up.
	ErrNoLeader = errors.New("raft: the group has no leader")
	// ErrLeaderChanged is returned when the leader changed (a new term began)
	// while a proposal or a read waited. The proposal may still be applied.
	ErrLeaderChanged = errors.New("raft: the leader changed; the proposal may or may not be applied")
	// ErrTimeout is returned when a proposal, a read or a leadership
	// transfer took longer than DefaultProposalTimeout. A proposal may still
	// be applied.
	ErrTimeout = errors.New("raft: timed out; a proposal may or may not be applied")
	// ErrNotMember is returned when this node is not a member of the group
	// (not added yet, or removed).
	ErrNotMember = errors.New("raft: this node is not a member of the group")
	// ErrRevisionMismatch is returned by CompareAndSwap when the key's
	// revision is not the one given.
	ErrRevisionMismatch = errors.New("raft: the key's revision does not match")
	// ErrNotFound is returned for a key that is not in the key-value store.
	ErrNotFound = errors.New("raft: no such key")

	errNoOptions = errors.New("raft: missing options in the application env")
	errNotKV     = errors.New("raft: the group has its own state machine, not the key-value store")
	errStopped   = errors.New("raft: the group's actor stopped")
)

// knownErrors come back across the wire as themselves.
var knownErrors = []error{
	ErrNoLeader, ErrLeaderChanged, ErrTimeout, ErrNotMember, ErrRevisionMismatch, ErrNotFound, errNotKV,
}

func errorFrom(s string) error {
	if s == "" {
		return nil
	}
	for _, err := range knownErrors {
		if err.Error() == s {
			return err
		}
	}
	return errors.New(s)
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
