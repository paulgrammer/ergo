package raft

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the raft application.
type Options struct {
	// Groups are the raft groups this node takes part in. Each is a separate
	// replicated log with its own leader, run by its own actor.
	Groups []Group

	// Dir keeps each group's log, state and snapshots on disk, in
	// Dir/<group>: a bbolt database and a snapshot file. Default (""): in
	// memory, lost when the node stops - fine for tests and examples, but a
	// node that comes back empty is a new member that has forgotten its
	// votes.
	Dir string

	// ManageFrom are the other nodes allowed to change membership, transfer
	// leadership and propose on this node: regular expressions matched
	// against the node name, like "^controller@". Default (nil): every node
	// that connected. An empty, non-nil list allows none. StatusOn is open
	// to every node.
	ManageFrom []string

	// TickInterval is how often raft's logical clock ticks. Default:
	// DefaultTickInterval.
	TickInterval time.Duration
	// ElectionTicks is how many ticks a follower waits for the leader before
	// it starts an election. Default: DefaultElectionTicks.
	ElectionTicks int
	// HeartbeatTicks is how many ticks pass between heartbeats. Default:
	// DefaultHeartbeatTicks.
	HeartbeatTicks int
	// SnapshotEntries is how many entries are applied between two snapshots.
	// Default: DefaultSnapshotEntries.
	SnapshotEntries uint64
	// MaxMessageSize bounds a message between nodes, in bytes: the entries
	// replicated at once, and a snapshot chunk. Default:
	// DefaultMaxMessageSize.
	MaxMessageSize int

	// Radar reports the groups to the radar application
	// (ergo.services/application/radar), which must run on the node too: a
	// readiness signal per group ("raft_<group>", up while a leader is known
	// and this node has applied what is committed), and Prometheus metrics.
	// List radar before raft in the node's Applications. Off by default.
	Radar bool
	// RadarInterval is how often the groups are reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration

	// memory keeps the in-memory stores (Dir "") across restarts of a
	// group's actor, so a restarted actor doesn't forget its votes.
	memory *memoryStores
}

// Group is a raft group: a replicated log and the state machine it drives.
type Group struct {
	// Name identifies the group. Every node in it uses the same name.
	Name string
	// Peers are the initial voters, by node name, this node included. They
	// are used only to start a group with no state: a node whose state is
	// empty and that is listed here starts the group with them. A node not
	// listed waits to be added (AddLearner, AddVoter) by a member.
	Peers []gen.Atom
	// Machine makes the state machine the log is applied to. Default (nil):
	// the built-in key-value store (Get, Put, ...).
	Machine func() StateMachine
}

var groupName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

func applyDefaults(o Options) Options {
	if o.TickInterval <= 0 {
		o.TickInterval = DefaultTickInterval
	}
	if o.ElectionTicks <= 0 {
		o.ElectionTicks = DefaultElectionTicks
	}
	if o.HeartbeatTicks <= 0 {
		o.HeartbeatTicks = DefaultHeartbeatTicks
	}
	if o.SnapshotEntries == 0 {
		o.SnapshotEntries = DefaultSnapshotEntries
	}
	if o.MaxMessageSize <= 0 {
		o.MaxMessageSize = DefaultMaxMessageSize
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	if o.memory == nil {
		o.memory = &memoryStores{stores: map[string]*memoryStore{}}
	}
	return o
}

func validate(o Options) error {
	if len(o.Groups) == 0 {
		return errors.New("raft: no Groups")
	}
	if o.ElectionTicks <= o.HeartbeatTicks {
		return errors.New("raft: ElectionTicks must be more than HeartbeatTicks")
	}
	if o.MaxMessageSize < 1024 {
		return errors.New("raft: MaxMessageSize must be at least 1024")
	}
	if err := validPatterns("ManageFrom", o.ManageFrom); err != nil {
		return err
	}
	names := make(map[string]bool)
	for _, g := range o.Groups {
		if groupName.MatchString(g.Name) == false {
			return fmt.Errorf("raft: invalid group name %q", g.Name)
		}
		if g.Name == "sup" || g.Name == "radar" {
			return fmt.Errorf("raft: the group name %q is reserved", g.Name)
		}
		if names[g.Name] {
			return fmt.Errorf("raft: two groups are named %q", g.Name)
		}
		names[g.Name] = true
		if err := validatePeers(g.Peers); err != nil {
			return fmt.Errorf("raft: group %q: %w", g.Name, err)
		}
	}
	return nil
}

// validatePeers refuses node names that are empty, repeated, or that hash to
// the same raft ID.
func validatePeers(peers []gen.Atom) error {
	ids := make(map[uint64]gen.Atom)
	for _, p := range peers {
		if strings.Contains(string(p), "@") == false {
			return fmt.Errorf("peer %q is not a node name (name@host)", p)
		}
		id := nodeID(p)
		if other, taken := ids[id]; taken {
			if other == p {
				return fmt.Errorf("peer %s is listed twice", p)
			}
			return fmt.Errorf("peers %s and %s have the same raft ID", other, p)
		}
		ids[id] = p
	}
	return nil
}

func validPatterns(field string, patterns []string) error {
	for _, p := range patterns {
		if _, err := regexp.Compile(p); err != nil {
			return fmt.Errorf("raft: %s: %w", field, err)
		}
	}
	return nil
}

// allowed reports whether node matches one of patterns. A nil list allows
// every node.
func allowed(patterns []string, node gen.Atom) bool {
	if patterns == nil {
		return true
	}
	for _, p := range patterns {
		if ok, _ := regexp.MatchString(p, string(node)); ok {
			return true
		}
	}
	return false
}

// memoryStores are the in-memory stores of one application, by group.
type memoryStores struct {
	mu     sync.Mutex
	stores map[string]*memoryStore
}

func (m *memoryStores) get(group string) *memoryStore {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.stores[group]
	if ok == false {
		s = newMemoryStore()
		m.stores[group] = s
	}
	return s
}
