package raft

import (
	"errors"

	"ergo.services/ergo/gen"
)

// Propose runs a command through the group's log and returns what the state
// machine's Apply returned, once the entry is committed and applied on this
// node. On a follower, raft forwards the proposal to the leader.
func Propose(process gen.Process, group string, command []byte) ([]byte, error) {
	return callData(process, group, requestPropose{Command: command})
}

// Query runs a read on the state machine of this node, after it has applied
// every entry committed when the read began (raft's ReadIndex): it sees every
// write that completed before it, also when this node is a follower.
func Query(process gen.Process, group string, query []byte) ([]byte, error) {
	return callData(process, group, requestQuery{Query: query})
}

// Status returns the group as the local node sees it.
func Status(process gen.Process, group string) (GroupStatus, error) {
	return StatusOn(process, process.Node().Name(), group)
}

// StatusOn returns the group as another node sees it.
func StatusOn(process gen.Process, node gen.Atom, group string) (GroupStatus, error) {
	r, err := callReply(process, node, group, requestStatus{Group: group})
	if err != nil {
		return GroupStatus{}, err
	}
	return r.Status, errorFrom(r.Error)
}

// AddVoter adds a node to the group as a voter, or promotes a learner. The
// node must run the application with the group (without being in its
// Peers). Add it as a learner first, and promote it once it has caught up,
// so the group doesn't count on a vote that can't come yet.
func AddVoter(process gen.Process, group string, node gen.Atom) error {
	return AddVoterOn(process, process.Node().Name(), group, node)
}

// AddVoterOn asks a member on another node to add a voter. That node's
// ManageFrom must allow this one.
func AddVoterOn(process gen.Process, at gen.Atom, group string, node gen.Atom) error {
	return membership(process, at, group, opAddVoter, node)
}

// AddLearner adds a node to the group as a learner: it gets the log but
// doesn't vote.
func AddLearner(process gen.Process, group string, node gen.Atom) error {
	return AddLearnerOn(process, process.Node().Name(), group, node)
}

// AddLearnerOn asks a member on another node to add a learner.
func AddLearnerOn(process gen.Process, at gen.Atom, group string, node gen.Atom) error {
	return membership(process, at, group, opAddLearner, node)
}

// RemoveMember removes a voter or a learner from the group.
func RemoveMember(process gen.Process, group string, node gen.Atom) error {
	return RemoveMemberOn(process, process.Node().Name(), group, node)
}

// RemoveMemberOn asks a member on another node to remove a member.
func RemoveMemberOn(process gen.Process, at gen.Atom, group string, node gen.Atom) error {
	return membership(process, at, group, opRemove, node)
}

// TransferLeadership asks the leader to hand the leadership to another
// voter, and returns once it has.
func TransferLeadership(process gen.Process, group string, to gen.Atom) error {
	_, err := callData(process, group, requestTransfer{Node: to})
	return err
}

// Monitor subscribes the process to the group's event on the local node:
// LeaderChanged, and KVChanged for the key-value store, arrive in
// HandleEvent. It returns the group's status.
//
// Like Watch, it may be called again from the same process, and a failure
// drops a subscription the call made.
func Monitor(process gen.Process, group string) (GroupStatus, error) {
	subscribed, err := subscribe(process, group)
	if err != nil {
		return GroupStatus{}, err
	}
	status, err := Status(process, group)
	if err != nil && subscribed {
		_ = process.DemonitorEvent(Event(process, group))
	}
	return status, err
}

// subscribe monitors the group's event, and reports whether this call did:
// a process already subscribed stays so.
func subscribe(process gen.Process, group string) (bool, error) {
	_, err := process.MonitorEvent(Event(process, group))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, gen.ErrTargetExist), errors.Is(err, gen.ErrTaken):
		return false, nil
	case errors.Is(err, gen.ErrEventUnknown):
		return false, ErrNotRunning
	}
	return false, err
}

// Event is the group's event on the process's node, for MonitorEvent and
// LinkEvent.
func Event(process gen.Process, group string) gen.Event {
	return gen.Event{Name: processName(group), Node: process.Node().Name()}
}

func membership(process gen.Process, at gen.Atom, group, op string, node gen.Atom) error {
	r, err := callReply(process, at, group, requestMembership{Op: op, Node: node})
	if err != nil {
		return err
	}
	return errorFrom(r.Error)
}

func callData(process gen.Process, group string, request any) ([]byte, error) {
	r, err := callReply(process, process.Node().Name(), group, request)
	if err != nil {
		return nil, err
	}
	return r.Data, errorFrom(r.Error)
}

func callReply(process gen.Process, node gen.Atom, group string, request any) (reply, error) {
	to := gen.ProcessID{Name: processName(group), Node: node}
	v, err := process.CallWithTimeout(to, request, int(DefaultCallTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("raft: unexpected reply from the group")
	}
	return r, nil
}
