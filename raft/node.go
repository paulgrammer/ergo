package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func factoryNode() gen.ProcessBehavior {
	return &groupActor{}
}

// groupActor runs one raft group on the node. It drives etcd's RawNode,
// which has no goroutines of its own: Tick on a timer, Step when a message
// arrives, then each Ready is persisted, sent and applied before Advance.
// Everything about the group - the log, the state machine, the callers
// waiting - is only touched here.
type groupActor struct {
	act.Actor

	options Options
	group   Group
	name    gen.Atom // the actor's name and its event's
	self    gen.Atom
	id      uint64
	token   gen.Ref

	store   store
	storage *etcdraft.MemoryStorage
	rn      *etcdraft.RawNode
	machine StateMachine
	kv      *kvMachine // the machine, when it is the key-value store

	// names are the nodes behind raft IDs: the peers, those named in
	// membership changes, and those that sent us messages.
	names     map[uint64]gen.Atom
	confState *raftpb.ConfState
	applied   uint64
	snapIndex uint64
	term      uint64
	lead      uint64

	nextID    uint64
	proposals map[uint64]*waiter
	reads     map[uint64]*waiter
	transfers []*waiter

	// expectMember is set when this node is one of the Peers or has state
	// of its own: until the members are known (the log is applied), it is
	// starting, not outside the group.
	expectMember bool

	outboxes   map[gen.Atom]*outbox
	assemblies map[gen.Atom]*assembly
	chunks     int // snapshot chunks received
	installed  int // snapshots installed from a leader
}

// snapshotData is what a raft snapshot holds: the state machine's snapshot,
// and the nodes behind the raft IDs, which a node that joins later can't
// learn from a log that was dropped.
type snapshotData struct {
	Members map[uint64]gen.Atom
	Machine []byte
}

func (a *groupActor) Init(args ...any) error {
	a.options = args[0].(Options)
	a.group = args[1].(Group)
	a.name = processName(a.group.Name)
	a.self = a.Node().Name()
	a.id = nodeID(a.self)
	a.names = map[uint64]gen.Atom{a.id: a.self}
	for _, p := range a.group.Peers {
		a.names[nodeID(p)] = p
	}
	a.confState = &raftpb.ConfState{}
	a.proposals = map[uint64]*waiter{}
	a.reads = map[uint64]*waiter{}
	a.outboxes = map[gen.Atom]*outbox{}
	a.assemblies = map[gen.Atom]*assembly{}
	a.nextID = uint64(time.Now().UnixNano())

	if a.group.Machine == nil {
		a.kv = newKV(a.group.Name)
		a.machine = a.kv
	} else if a.machine = a.group.Machine(); a.machine == nil {
		return fmt.Errorf("raft: group %q: Machine returned nil", a.group.Name)
	}

	token, err := a.RegisterEvent(a.name, gen.EventOptions{})
	if err != nil {
		return err
	}
	a.token = token

	if a.store, err = openStore(a.options, a.group.Name); err != nil {
		return err
	}
	if err := a.start(); err != nil {
		if cerr := a.store.close(); cerr != nil {
			a.Log().Error("raft: %s: close the store: %s", a.group.Name, cerr)
		}
		return err
	}
	_, err = a.SendAfter(a.PID(), messageTick{}, a.options.TickInterval)
	return err
}

// start loads what the store holds into raft, or starts the group if there
// is nothing and this node is one of its Peers.
func (a *groupActor) start() error {
	snap, hs, entries, err := a.store.load()
	if err != nil {
		return err
	}
	a.storage = etcdraft.NewMemoryStorage()
	fresh := etcdraft.IsEmptySnap(snap) && etcdraft.IsEmptyHardState(hs) && len(entries) == 0
	a.expectMember = fresh == false || slices.Contains(a.group.Peers, a.self)
	if etcdraft.IsEmptySnap(snap) == false {
		if err := a.storage.ApplySnapshot(snap); err != nil {
			return fmt.Errorf("raft: group %q: %w", a.group.Name, err)
		}
		if err := a.restore(snap); err != nil {
			return err
		}
	}
	if etcdraft.IsEmptyHardState(hs) == false {
		if err := a.storage.SetHardState(hs); err != nil {
			return err
		}
		a.term = hs.GetTerm()
	}
	entries = slices.DeleteFunc(entries, func(e *raftpb.Entry) bool { return e.GetIndex() <= a.snapIndex })
	if err := a.storage.Append(entries); err != nil {
		return err
	}

	o := a.options
	a.rn, err = etcdraft.NewRawNode(&etcdraft.Config{
		ID:              a.id,
		ElectionTick:    o.ElectionTicks,
		HeartbeatTick:   o.HeartbeatTicks,
		Storage:         a.storage,
		Applied:         a.applied,
		MaxSizePerMsg:   uint64(o.MaxMessageSize) / 2,
		MaxInflightMsgs: 256,
		// A node that can't hear a majority steps down, and a node that was
		// partitioned away doesn't force an election when it comes back.
		CheckQuorum:       true,
		PreVote:           true,
		ReadOnlyOption:    etcdraft.ReadOnlySafe,
		StepDownOnRemoval: true,
		Logger:            raftLogger{log: a.Log(), group: a.group.Name},
	})
	if err != nil {
		return fmt.Errorf("raft: group %q: %w", a.group.Name, err)
	}
	if fresh && slices.Contains(a.group.Peers, a.self) {
		// Every peer writes the same first entries: the peers, sorted.
		peers := slices.Sorted(slices.Values(a.group.Peers))
		var list []etcdraft.Peer
		for _, p := range peers {
			list = append(list, etcdraft.Peer{ID: nodeID(p), Context: []byte(p)})
		}
		if err := a.rn.Bootstrap(list); err != nil {
			return fmt.Errorf("raft: group %q: %w", a.group.Name, err)
		}
		a.Log().Info("raft: %s: started the group with %v", a.group.Name, peers)
	}
	return nil
}

// restore replaces the state machine and the members with a snapshot's.
func (a *groupActor) restore(snap *raftpb.Snapshot) error {
	var data snapshotData
	if err := gob.NewDecoder(bytes.NewReader(snap.GetData())).Decode(&data); err != nil {
		return fmt.Errorf("raft: group %q: read the snapshot: %w", a.group.Name, err)
	}
	for id, node := range data.Members {
		a.learn(node, id)
	}
	if err := a.machine.Restore(data.Machine); err != nil {
		return fmt.Errorf("raft: group %q: restore the snapshot: %w", a.group.Name, err)
	}
	meta := snap.GetMetadata()
	a.applied, a.snapIndex = meta.GetIndex(), meta.GetIndex()
	a.confState = proto.Clone(raftpb.EnsureConfState(meta.GetConfState())).(*raftpb.ConfState)
	return nil
}

func (a *groupActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageTick:
		a.rn.Tick()
		a.expire()
		if _, err := a.SendAfter(a.PID(), messageTick{}, a.options.TickInterval); err != nil {
			return err // raft can't run without its clock
		}

	case messageRaft:
		msg := &raftpb.Message{}
		if err := proto.Unmarshal(m.Data, msg); err != nil {
			a.Log().Warning("raft: %s: a bad message from %s: %s", a.group.Name, m.From, err)
			return nil
		}
		a.step(m.From, msg)

	case messageSnapshot:
		msg, err := a.receiveChunk(m)
		if err != nil {
			a.Log().Warning("raft: %s: a bad snapshot chunk from %s: %s", a.group.Name, m.From, err)
			return nil
		}
		if msg == nil {
			return nil
		}
		a.Log().Info("raft: %s: received snapshot %d from %s", a.group.Name, m.Index, m.From)
		a.step(m.From, msg)

	case messageUnreachable:
		a.rn.ReportUnreachable(m.id)

	case messageSnapshotSent:
		status := etcdraft.SnapshotFinish
		if m.ok == false {
			status = etcdraft.SnapshotFailure
		}
		a.rn.ReportSnapshot(m.id, status)

	default:
		return nil
	}
	return a.ready()
}

// step hands a peer's message to raft.
func (a *groupActor) step(node gen.Atom, msg *raftpb.Message) {
	if msg.GetTo() != a.id || etcdraft.IsLocalMsg(msg.GetType()) {
		return
	}
	a.learn(node, msg.GetFrom())
	if err := a.rn.Step(msg); err != nil {
		a.Log().Debug("raft: %s: step %s from %s: %s", a.group.Name, msg.GetType(), node, err)
	}
}

func (a *groupActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == a.self
	switch request.(type) {
	case requestPropose, requestMembership, requestTransfer:
		if local == false && allowed(a.options.ManageFrom, from.Node) == false {
			return reply{Error: fmt.Sprintf("raft: %s may not manage group %q on %s", from.Node, a.group.Name, a.self)}, nil
		}
	}
	w := &waiter{to: from, ref: ref, deadline: time.Now().Add(DefaultProposalTimeout)}

	switch r := request.(type) {
	case requestStatus:
		return reply{Status: a.status()}, nil

	case requestPropose:
		if err := a.canServe(r.KV); err != nil {
			a.count(err)
			return reply{Error: err.Error()}, nil
		}
		a.nextID++
		e := envelope{ID: a.nextID, Node: a.self, KV: r.KV, Command: r.Command}
		if err := a.rn.Propose(e.encode()); err != nil {
			a.count(ErrNoLeader)
			return reply{Error: ErrNoLeader.Error()}, nil
		}
		a.proposals[e.ID] = w

	case requestQuery:
		if err := a.canServe(r.KV); err != nil {
			return reply{Error: err.Error()}, nil
		}
		if a.rn.BasicStatus().Lead == etcdraft.None {
			return reply{Error: ErrNoLeader.Error()}, nil
		}
		a.nextID++
		w.query, w.kv = r.Query, r.KV
		a.reads[a.nextID] = w
		a.rn.ReadIndex(binary.BigEndian.AppendUint64(nil, a.nextID))

	case requestMembership:
		cc, err := a.confChange(r)
		if err != nil {
			return reply{Error: err.Error()}, nil
		}
		if err := a.rn.ProposeConfChange(cc); err != nil {
			return reply{Error: ErrNoLeader.Error()}, nil
		}
		a.proposals[a.nextID] = w

	case requestTransfer:
		if err := a.membership(); err != nil {
			return reply{Error: err.Error()}, nil
		}
		target := nodeID(r.Node)
		if slices.Contains(a.confState.GetVoters(), target) == false {
			return reply{Error: fmt.Sprintf("raft: %s is not a voter of group %q", r.Node, a.group.Name)}, nil
		}
		if a.lead == target {
			return reply{}, nil
		}
		w.target = target
		a.transfers = append(a.transfers, w)
		a.rn.TransferLeader(target)

	default:
		return nil, nil
	}
	// Answered once the entry is applied, the read served or the leader
	// changed.
	return nil, a.ready()
}

// canServe checks this node can take a proposal or a read now.
func (a *groupActor) canServe(kv bool) error {
	if err := a.membership(); err != nil {
		return err
	}
	return a.machineFor(kv)
}

// membership checks this node is a member of the group. A node that should
// be one but hasn't learned the members yet (it is starting: its first
// entries aren't applied, or it hasn't heard from the group) gets
// ErrNoLeader, to try again shortly; ErrNotMember is for a node the members
// known leave out.
func (a *groupActor) membership() error {
	if a.member(a.id) {
		return nil
	}
	if len(a.confState.GetVoters()) == 0 && a.expectMember {
		return ErrNoLeader
	}
	return ErrNotMember
}

// machineFor checks a command is meant for the group's kind of machine.
func (a *groupActor) machineFor(kv bool) error {
	switch {
	case kv && a.kv == nil:
		return errNotKV
	case kv == false && a.kv != nil:
		return errors.New("raft: the group runs the key-value store; use Get, Put, Delete and CompareAndSwap")
	}
	return nil
}

// confChange turns a membership request into a raft ConfChangeV2. Its
// context carries the node's name, so every member learns the node behind
// the raft ID, and the proposal's ID, to answer the caller.
func (a *groupActor) confChange(r requestMembership) (*raftpb.ConfChangeV2, error) {
	if err := a.membership(); err != nil {
		return nil, err
	}
	if strings.Contains(string(r.Node), "@") == false {
		return nil, fmt.Errorf("raft: %q is not a node name (name@host)", r.Node)
	}
	id := nodeID(r.Node)
	if known, ok := a.names[id]; ok && known != r.Node {
		return nil, fmt.Errorf("raft: %s has the same raft ID as %s", r.Node, known)
	}
	var typ raftpb.ConfChangeType
	switch r.Op {
	case opAddVoter:
		typ = raftpb.ConfChangeAddNode
	case opAddLearner:
		typ = raftpb.ConfChangeAddLearnerNode
	case opRemove:
		typ = raftpb.ConfChangeRemoveNode
		if voters := a.confState.GetVoters(); len(voters) == 1 && voters[0] == id {
			return nil, errors.New("raft: can't remove the last voter")
		}
	default:
		return nil, fmt.Errorf("raft: unknown membership change %q", r.Op)
	}
	a.nextID++
	e := envelope{ID: a.nextID, Node: a.self, Command: []byte(r.Node)}
	return &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: typ.Enum(), NodeId: new(id)}},
		Context: e.encode(),
	}, nil
}

// ready handles everything raft has for us, in the order raft requires:
// persist, send, apply, then Advance.
func (a *groupActor) ready() error {
	for a.rn.HasReady() {
		rd := a.rn.Ready()
		if etcdraft.IsEmptySnap(rd.Snapshot) == false {
			if err := a.store.install(rd.Snapshot); err != nil {
				return err
			}
			if err := a.storage.ApplySnapshot(rd.Snapshot); err != nil {
				return fmt.Errorf("raft: group %q: %w", a.group.Name, err)
			}
			if err := a.restore(rd.Snapshot); err != nil {
				return err
			}
			a.installed++
		}
		if err := a.store.save(rd.HardState, rd.Entries); err != nil {
			return err
		}
		if etcdraft.IsEmptyHardState(rd.HardState) == false {
			if err := a.storage.SetHardState(rd.HardState); err != nil {
				return err
			}
		}
		if err := a.storage.Append(rd.Entries); err != nil {
			return err
		}
		a.send(rd.Messages)
		if err := a.apply(rd.CommittedEntries); err != nil {
			return err
		}
		for _, rs := range rd.ReadStates {
			if len(rs.RequestCtx) != 8 {
				continue
			}
			if w, ok := a.reads[binary.BigEndian.Uint64(rs.RequestCtx)]; ok {
				w.index, w.indexSet = rs.Index, true
			}
		}
		a.rn.Advance(rd)
	}
	a.serveReads()
	a.observe()
	return a.maybeSnapshot()
}

func (a *groupActor) apply(entries []*raftpb.Entry) error {
	for _, e := range entries {
		index := e.GetIndex()
		if index <= a.applied {
			continue // in a snapshot already restored
		}
		switch e.GetType() {
		case raftpb.EntryNormal:
			if len(e.GetData()) > 0 {
				a.applyCommand(index, e.GetData())
			}

		case raftpb.EntryConfChange:
			// Only the first entries of a group, written by Bootstrap.
			cc := &raftpb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return fmt.Errorf("raft: group %q: entry %d: %w", a.group.Name, index, err)
			}
			a.learn(gen.Atom(cc.GetContext()), cc.GetNodeId())
			a.confState = a.rn.ApplyConfChange(cc)

		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return fmt.Errorf("raft: group %q: entry %d: %w", a.group.Name, index, err)
			}
			env, err := decodeEnvelope(cc.GetContext())
			if err == nil {
				for _, c := range cc.GetChanges() {
					a.learn(gen.Atom(env.Command), c.GetNodeId())
				}
			}
			a.confState = a.rn.ApplyConfChange(cc)
			a.Log().Info("raft: %s: members now: voters %v, learners %v", a.group.Name,
				a.nodes(a.confState.GetVoters()), a.nodes(a.confState.GetLearners()))
			if err == nil && env.Node == a.self {
				a.answer(env.ID, nil, nil)
			}
		}
		a.applied = index
	}
	return nil
}

// applyCommand applies a command to the state machine, and answers its
// caller if it was proposed here.
func (a *groupActor) applyCommand(index uint64, data []byte) {
	env, err := decodeEnvelope(data)
	if err != nil {
		a.Log().Error("raft: %s: entry %d: %s", a.group.Name, index, err)
		return
	}
	var out []byte
	err = a.machineFor(env.KV)
	if err == nil {
		out, err = a.machine.Apply(index, env.Command)
	}
	if a.kv != nil {
		for _, c := range a.kv.drain() {
			a.publish(c)
		}
	}
	if env.Node == a.self {
		a.answer(env.ID, out, err)
	}
}

// answer replies to the caller of a proposal made here.
func (a *groupActor) answer(id uint64, out []byte, err error) {
	w, ok := a.proposals[id]
	if ok == false {
		return // proposed before a restart, or already failed
	}
	delete(a.proposals, id)
	a.respond(w, reply{Data: out, Error: errorText(err)})
	a.count(err)
}

// serveReads answers the reads whose read index this node has applied.
func (a *groupActor) serveReads() {
	for _, id := range slices.Sorted(maps.Keys(a.reads)) {
		w := a.reads[id]
		if w.indexSet == false || w.index > a.applied {
			continue
		}
		delete(a.reads, id)
		out, err := a.machine.Query(w.query)
		a.respond(w, reply{Data: out, Error: errorText(err)})
	}
}

// observe follows the term and the leader. A new term fails what waits on
// the old one; a new leader is published.
func (a *groupActor) observe() {
	st := a.rn.BasicStatus()
	if term := st.GetTerm(); term > a.term {
		a.term = term
		a.failAll(ErrLeaderChanged)
	}
	if st.Lead == a.lead {
		return
	}
	a.lead = st.Lead
	leader := a.names[st.Lead]
	if st.Lead == etcdraft.None {
		a.Log().Info("raft: %s: no leader (term %d)", a.group.Name, a.term)
	} else {
		a.Log().Info("raft: %s: %s leads (term %d)", a.group.Name, leader, a.term)
	}
	a.publish(LeaderChanged{Group: a.group.Name, Leader: leader, Term: a.term})
	a.transfers = slices.DeleteFunc(a.transfers, func(w *waiter) bool {
		if w.target != st.Lead {
			return false
		}
		a.respond(w, reply{})
		return true
	})
}

// failAll fails the proposals and reads waiting.
func (a *groupActor) failAll(err error) {
	for _, id := range slices.Sorted(maps.Keys(a.proposals)) {
		a.answer(id, nil, err)
	}
	for _, id := range slices.Sorted(maps.Keys(a.reads)) {
		a.respond(a.reads[id], reply{Error: err.Error()})
		delete(a.reads, id)
	}
}

// expire fails what waited too long.
func (a *groupActor) expire() {
	now := time.Now()
	for _, id := range slices.Sorted(maps.Keys(a.proposals)) {
		if now.After(a.proposals[id].deadline) {
			a.answer(id, nil, ErrTimeout)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(a.reads)) {
		if w := a.reads[id]; now.After(w.deadline) {
			delete(a.reads, id)
			a.respond(w, reply{Error: ErrTimeout.Error()})
		}
	}
	a.transfers = slices.DeleteFunc(a.transfers, func(w *waiter) bool {
		if now.After(w.deadline) == false {
			return false
		}
		a.respond(w, reply{Error: ErrTimeout.Error()})
		return true
	})
}

// maybeSnapshot snapshots the state machine every SnapshotEntries applied
// entries, and drops the log before it but for a trailing part.
func (a *groupActor) maybeSnapshot() error {
	if a.applied-a.snapIndex < a.options.SnapshotEntries {
		return nil
	}
	machine, err := a.machine.Snapshot()
	if err != nil {
		return fmt.Errorf("raft: group %q: snapshot: %w", a.group.Name, err)
	}
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(snapshotData{Members: maps.Clone(a.names), Machine: machine}); err != nil {
		return err
	}
	snap, err := a.storage.CreateSnapshot(a.applied, a.confState, b.Bytes())
	if err != nil {
		return fmt.Errorf("raft: group %q: snapshot: %w", a.group.Name, err)
	}
	keepFrom := uint64(1)
	if trailing := min(DefaultTrailingEntries, a.options.SnapshotEntries); a.applied > trailing {
		keepFrom = a.applied - trailing
	}
	if first, _ := a.storage.FirstIndex(); keepFrom > first {
		if err := a.storage.Compact(keepFrom); err != nil {
			return fmt.Errorf("raft: group %q: compact: %w", a.group.Name, err)
		}
	}
	if err := a.store.compact(snap, keepFrom); err != nil {
		return err
	}
	a.snapIndex = a.applied
	a.Log().Debug("raft: %s: snapshot at %d", a.group.Name, a.applied)
	return nil
}

func (a *groupActor) respond(w *waiter, r reply) {
	if err := a.SendResponse(w.to, w.ref, r); err != nil {
		a.Log().Debug("raft: %s: answer %s: %s", a.group.Name, w.to, err)
	}
}

func (a *groupActor) publish(message any) {
	if err := a.SendEvent(a.name, a.token, message); err != nil {
		a.Log().Debug("raft: %s: publish %T: %s", a.group.Name, message, err)
	}
}

// count counts a proposal's result, when radar is on.
func (a *groupActor) count(err error) {
	if a.options.Radar {
		countProposal(a, a.group.Name, err)
	}
}

func (a *groupActor) member(id uint64) bool {
	cs := a.confState
	return slices.Contains(cs.GetVoters(), id) || slices.Contains(cs.GetLearners(), id) ||
		slices.Contains(cs.GetVotersOutgoing(), id) || slices.Contains(cs.GetLearnersNext(), id)
}

// nodes names raft IDs, sorted.
func (a *groupActor) nodes(ids []uint64) []gen.Atom {
	out := make([]gen.Atom, 0, len(ids))
	for _, id := range ids {
		name, ok := a.names[id]
		if ok == false {
			name = gen.Atom(strconv.FormatUint(id, 16))
		}
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func (a *groupActor) status() GroupStatus {
	st := a.rn.BasicStatus()
	role := RoleNone
	if a.member(a.id) {
		switch st.RaftState {
		case etcdraft.StateLeader:
			role = RoleLeader
		case etcdraft.StateCandidate:
			role = RoleCandidate
		case etcdraft.StatePreCandidate:
			role = RolePreCandidate
		default:
			role = RoleFollower
			if slices.Contains(a.confState.GetLearners(), a.id) {
				role = RoleLearner
			}
		}
	}
	return GroupStatus{
		Group:    a.group.Name,
		Node:     a.self,
		Role:     role,
		Leader:   a.names[st.Lead],
		Term:     st.GetTerm(),
		Commit:   st.GetCommit(),
		Applied:  a.applied,
		Voters:   a.nodes(a.confState.GetVoters()),
		Learners: a.nodes(a.confState.GetLearners()),
	}
}

func (a *groupActor) HandleInspect(from gen.PID, item ...string) map[string]string {
	s := a.status()
	return map[string]string{
		"role":                     string(s.Role),
		"leader":                   string(s.Leader),
		"term":                     strconv.FormatUint(s.Term, 10),
		"commit":                   strconv.FormatUint(s.Commit, 10),
		"applied":                  strconv.FormatUint(s.Applied, 10),
		"snapshot_index":           strconv.FormatUint(a.snapIndex, 10),
		"snapshot_chunks_received": strconv.Itoa(a.chunks),
		"snapshots_installed":      strconv.Itoa(a.installed),
		"proposals_waiting":        strconv.Itoa(len(a.proposals)),
		"reads_waiting":            strconv.Itoa(len(a.reads)),
	}
}

func (a *groupActor) Terminate(reason error) {
	a.failAll(errStopped)
	for _, w := range a.transfers {
		a.respond(w, reply{Error: errStopped.Error()})
	}
	for _, o := range a.outboxes {
		o.close()
	}
	if a.store != nil {
		if err := a.store.close(); err != nil {
			a.Log().Error("raft: %s: close the store: %s", a.group.Name, err)
		}
	}
}
