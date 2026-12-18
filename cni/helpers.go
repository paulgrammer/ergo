package cni

import (
	"errors"
	"slices"
	"strings"

	"ergo.services/ergo/gen"
)

var kinds = map[string]error{
	kindNoSubnet:  ErrNoSubnet,
	kindExhausted: ErrExhausted,
	kindNotFound:  ErrNotFound,
}

// Subnet returns the local node's lease. It waits for one while the node
// claims it, and fails with ErrNoSubnet if none comes in time.
func Subnet(process gen.Process) (Lease, error) {
	return SubnetOn(process, process.Node().Name())
}

// SubnetOn returns another node's lease, asking that node over the Ergo
// network.
func SubnetOn(process gen.Process, node gen.Atom) (Lease, error) {
	r, err := call(process, node, requestSubnet{})
	if errors.Is(err, gen.ErrTimeout) {
		return Lease{}, ErrNoSubnet
	}
	return r.Lease, err
}

// Leases returns every node's lease, sorted by node, read from the raft
// group: the latest, even from a node that is behind.
func Leases(process gen.Process) ([]Lease, error) {
	r, err := call(process, process.Node().Name(), requestLeases{})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(r.Leases, func(a, b Lease) int { return strings.Compare(string(a.Node), string(b.Node)) })
	return r.Leases, nil
}

// Release frees the subnet of a node that is gone for good, so another node
// can claim it. A node that still runs the application claims a subnet
// again (maybe another one), so stop it first. A node can't release its
// own. ErrNotFound if the node holds none.
func Release(process gen.Process, node gen.Atom) error {
	_, err := call(process, process.Node().Name(), requestRelease{Node: string(node)})
	return err
}

// GetInfo returns the pod network on the local node: its lease and whether it
// is ready.
func GetInfo(process gen.Process) (Info, error) {
	return GetInfoOn(process, process.Node().Name())
}

// GetInfoOn returns the pod network on another node.
func GetInfoOn(process gen.Process, node gen.Atom) (Info, error) {
	r, err := call(process, node, requestInfo{})
	return r.Info, err
}

// Monitor subscribes the process to the local node's event: SubnetAssigned,
// NetworkReady and NetworkDown arrive in HandleEvent. It returns the
// network as it is now.
func Monitor(process gen.Process) (Info, error) {
	if _, err := process.MonitorEvent(Event(process)); err != nil {
		return Info{}, err
	}
	return GetInfo(process)
}

// Event is the cni event of the process's node, for MonitorEvent and
// LinkEvent.
func Event(process gen.Process) gen.Event {
	return gen.Event{Name: EventName, Node: process.Node().Name()}
}

func call(process gen.Process, node gen.Atom, request any) (reply, error) {
	to := gen.ProcessID{Name: nameLease, Node: node}
	v, err := process.CallWithTimeout(to, request, int(callTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("cni: unexpected reply")
	}
	if r.Error != "" {
		return r, replyError{message: r.Error, kind: kinds[r.Kind]}
	}
	return r, nil
}

// replyError is an error that came in a reply, maybe from another node. It
// matches its sentinel with errors.Is.
type replyError struct {
	message string
	kind    error
}

func (e replyError) Error() string { return e.message }
func (e replyError) Unwrap() error { return e.kind }

// failure turns an error into a reply, keeping its sentinel.
func failure(err error) reply {
	r := reply{Error: err.Error()}
	for kind, sentinel := range kinds {
		if errors.Is(err, sentinel) {
			r.Kind = kind
			break
		}
	}
	return r
}
