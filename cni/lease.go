package cni

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/raft"
)

// The leases live in the raft group's key-value store:
//
//	cni/subnets/<subnet>  the node holding the subnet
//	cni/nodes/<node>      the node's lease (nodeRecord, JSON)
//
// A subnet is claimed by creating its key with CompareAndSwap at revision
// 0, which only one node can do; the node's key follows. A node that
// stopped between the two finds its subnet key and writes its node key
// then.

func subnetKey(subnet netip.Prefix) string { return keySubnets + subnet.String() }
func nodeKey(node gen.Atom) string         { return keyNodes + string(node) }

// nodeRecord is the value of a node's key.
type nodeRecord struct {
	Subnet netip.Prefix `json:"subnet"`
	Since  time.Time    `json:"since"`
}

func decodeLease(kv raft.KV) (Lease, error) {
	var r nodeRecord
	if err := json.Unmarshal(kv.Value, &r); err != nil {
		return Lease{}, fmt.Errorf("cni: lease %s: %w", kv.Key, err)
	}
	return Lease{Node: gen.Atom(strings.TrimPrefix(kv.Key, keyNodes)), Subnet: r.Subnet, Since: r.Since}, nil
}

// leaser claims the node's subnet in the raft group and keeps it, follows
// the leases through the group's event, answers the helpers, and publishes
// EventName: SubnetAssigned itself, NetworkReady and NetworkDown for the
// network actor.
type leaser struct {
	act.Actor

	options Options
	token   gen.Ref

	lease    *Lease
	watching bool
	pending  bool // a messageClaim is on its way

	// What the group holds, as last read and changed since.
	nodes   map[gen.Atom]Lease
	holders map[netip.Prefix]gen.Atom

	waiting []waiter // Subnet calls waiting for the lease

	ready     bool
	reason    string
	conflicts uint64
	lastError string
}

type waiter struct {
	from gen.PID
	ref  gen.Ref
}

func factoryLease() gen.ProcessBehavior {
	return &leaser{}
}

func (l *leaser) Init(args ...any) error {
	options, ok := args[0].(Options)
	if ok == false {
		return errNoOptions
	}
	l.options = options
	l.nodes = map[gen.Atom]Lease{}
	l.holders = map[netip.Prefix]gen.Atom{}
	l.reason = "no subnet yet"
	// Buffer the last event, so a process subscribing late learns the state.
	token, err := l.RegisterEvent(EventName, gen.EventOptions{Buffer: 1})
	if err != nil {
		return fmt.Errorf("cni: register event %q: %w", EventName, err)
	}
	l.token = token
	l.claimLater(0)
	return nil
}

func (l *leaser) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageClaim:
		l.pending = false
		if err := l.claim(); err != nil {
			if l.lastError != err.Error() {
				l.Log().Warning("cni: claim a subnet in group %q: %s (retrying every %s)", l.options.Group, err, l.options.RetryInterval)
			}
			l.lastError = err.Error()
			if l.lease == nil {
				l.state(false, err.Error())
			}
			l.claimLater(l.options.RetryInterval)
			return nil
		}
		l.lastError = ""

	case messageNetStarted:
		if l.lease != nil {
			if err := l.Send(from, messageLease{lease: *l.lease}); err != nil {
				l.Log().Debug("cni: hand the lease to %s: %s", from, err)
			}
		}

	case messageNetState:
		l.state(m.ready, m.reason)

	case gen.MessageDownEvent:
		// The group's actor went away: watch again once it is back.
		l.watching = false
		l.Log().Warning("cni: lost the events of raft group %q: %s", l.options.Group, m.Reason)
		l.claimLater(l.options.RetryInterval)
	}
	return nil
}

func (l *leaser) HandleEvent(message gen.MessageEvent) error {
	switch m := message.Message.(type) {
	case raft.KVChanged:
		if strings.HasPrefix(m.Key, keyPrefix) == false {
			return nil
		}
		l.changed(m)
	case raft.LeaderChanged:
		if l.lease == nil && m.Leader != "" {
			l.claimLater(0)
		}
	}
	return nil
}

func (l *leaser) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case requestSubnet:
		if l.lease != nil {
			return reply{Lease: *l.lease}, nil
		}
		// Answered with SendResponse once there is a lease.
		l.waiting = append(l.waiting, waiter{from: from, ref: ref})
		return nil, nil
	case requestInfo:
		return reply{Info: l.info()}, nil
	case requestLeases:
		leases, err := l.list()
		if err != nil {
			return failure(err), nil
		}
		return reply{Leases: leases}, nil
	case requestRelease:
		if err := l.release(gen.Atom(r.Node)); err != nil {
			return failure(err), nil
		}
		return reply{}, nil
	case requestInspect:
		return l.stats(), nil
	}
	return gen.ErrUnsupported, nil
}

func (l *leaser) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return l.HandleCall(from, ref, request)
}

func (l *leaser) HandleInspect(from gen.PID, item ...string) map[string]string {
	s := l.stats()
	subnet := ""
	if l.lease != nil {
		subnet = l.lease.Subnet.String()
	}
	return map[string]string{
		"group":      l.options.Group,
		"subnet":     subnet,
		"ready":      strconv.FormatBool(l.ready),
		"reason":     l.reason,
		"leases":     strconv.Itoa(s.leases),
		"free":       strconv.Itoa(s.free),
		"conflicts":  strconv.FormatUint(s.conflicts, 10),
		"last_error": l.lastError,
	}
}

// stats is what the radar reporter reads.
type stats struct {
	ready     bool
	leases    int
	free      int
	conflicts uint64
}

func (l *leaser) stats() stats {
	return stats{
		ready:     l.ready,
		leases:    len(l.nodes),
		free:      subnetCount(l.options) - len(l.holders),
		conflicts: l.conflicts,
	}
}

func (l *leaser) info() Info {
	info := Info{Node: l.Node().Name(), Ready: l.ready, Reason: l.reason}
	if l.lease != nil {
		info.Lease = *l.lease
	}
	return info
}

func (l *leaser) claimLater(after time.Duration) {
	if l.pending {
		return
	}
	l.pending = true
	var err error
	if after == 0 {
		err = l.Send(l.PID(), messageClaim{})
	} else {
		_, err = l.SendAfter(l.PID(), messageClaim{}, after)
	}
	if err != nil {
		l.pending = false
		l.Log().Error("cni: schedule a claim: %s", err)
	}
}

// claim makes sure the node holds a subnet: the one it holds already, or a
// free one.
func (l *leaser) claim() error {
	group, self := l.options.Group, l.Node().Name()
	if l.watching == false {
		if _, err := l.MonitorEvent(raft.Event(l, group)); err != nil && errors.Is(err, gen.ErrTaken) == false {
			return fmt.Errorf("watch the group: %w", err)
		}
		l.watching = true
	}
	kvs, err := raft.List(l, group, keyPrefix)
	if err != nil {
		return err
	}
	l.load(kvs)

	// The subnet the node holds already.
	if mine, ok := l.nodes[self]; ok && inCluster(l.options, mine.Subnet) == nil {
		switch holder, held := l.holders[mine.Subnet]; {
		case held && holder == self:
			l.assign(mine)
			return nil
		case held == false:
			// Released, or never written: take it back if it is still free.
			_, err := raft.CompareAndSwap(l, group, subnetKey(mine.Subnet), 0, []byte(self))
			if err == nil {
				l.holders[mine.Subnet] = self
				l.assign(mine)
				return nil
			}
			if errors.Is(err, raft.ErrRevisionMismatch) == false {
				return err
			}
			l.conflicts++
		}
		l.Log().Warning("cni: subnet %s went to another node; claiming another", mine.Subnet)
		if _, err := raft.Delete(l, group, nodeKey(self)); err != nil && errors.Is(err, raft.ErrNotFound) == false {
			return err
		}
		delete(l.nodes, self)
	}

	// A subnet claimed before the node's key was written.
	for _, subnet := range slices.SortedFunc(maps.Keys(l.holders), comparePrefix) {
		if l.holders[subnet] == self && inCluster(l.options, subnet) == nil {
			return l.record(subnet)
		}
	}

	// A free one, in order. Losing a race for one moves on to the next.
	for i := range subnetCount(l.options) {
		subnet := subnetAt(l.options, i)
		if _, taken := l.holders[subnet]; taken {
			continue
		}
		_, err := raft.CompareAndSwap(l, group, subnetKey(subnet), 0, []byte(self))
		if errors.Is(err, raft.ErrRevisionMismatch) {
			l.conflicts++
			l.holders[subnet] = "" // someone's; the event says whose
			continue
		}
		if err != nil {
			return err
		}
		l.holders[subnet] = self
		return l.record(subnet)
	}
	return ErrExhausted
}

// record writes the node's key for a subnet it holds, and takes the lease.
func (l *leaser) record(subnet netip.Prefix) error {
	r := nodeRecord{Subnet: subnet, Since: time.Now().UTC().Truncate(time.Second)}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := raft.Put(l, l.options.Group, nodeKey(l.Node().Name()), b); err != nil {
		return err
	}
	lease := Lease{Node: l.Node().Name(), Subnet: r.Subnet, Since: r.Since}
	l.nodes[lease.Node] = lease
	l.assign(lease)
	return nil
}

// assign takes a lease: publishes it, answers the Subnet calls waiting, and
// hands it to the network actor.
func (l *leaser) assign(lease Lease) {
	if l.lease != nil && l.lease.Subnet == lease.Subnet {
		return
	}
	l.lease = &lease
	l.Log().Info("cni: subnet %s (group %q)", lease.Subnet, l.options.Group)
	l.publish(SubnetAssigned{Lease: lease})
	for _, w := range l.waiting {
		if err := l.SendResponse(w.from, w.ref, reply{Lease: lease}); err != nil {
			l.Log().Debug("cni: answer %s: %s", w.from, err)
		}
	}
	l.waiting = nil
	if err := l.Send(nameNet, messageLease{lease: lease}); err != nil {
		// The network actor is restarting; it asks for the lease once up.
		l.Log().Debug("cni: hand the lease to %s: %s", nameNet, err)
	}
}

// load replaces what the group holds with a fresh read.
func (l *leaser) load(kvs []raft.KV) {
	clear(l.nodes)
	clear(l.holders)
	for _, kv := range kvs {
		l.apply(kv.Key, kv.Value, false)
	}
}

func (l *leaser) apply(key string, value []byte, deleted bool) {
	switch {
	case strings.HasPrefix(key, keySubnets):
		subnet, err := netip.ParsePrefix(strings.TrimPrefix(key, keySubnets))
		if err != nil {
			return
		}
		if deleted {
			delete(l.holders, subnet)
			return
		}
		l.holders[subnet] = gen.Atom(value)
	case strings.HasPrefix(key, keyNodes):
		node := gen.Atom(strings.TrimPrefix(key, keyNodes))
		if deleted {
			delete(l.nodes, node)
			return
		}
		lease, err := decodeLease(raft.KV{Key: key, Value: value})
		if err != nil {
			return
		}
		l.nodes[node] = lease
	}
}

// changed follows a write to the leases. One that takes this node's subnet
// away - Release, or a write by hand - makes it claim again.
func (l *leaser) changed(m raft.KVChanged) {
	l.apply(m.Key, m.Value, m.Deleted)
	if l.lease == nil {
		return
	}
	self := l.Node().Name()
	switch m.Key {
	case nodeKey(self):
		if m.Deleted {
			l.claimLater(0)
		}
	case subnetKey(l.lease.Subnet):
		if m.Deleted || gen.Atom(m.Value) != self {
			l.claimLater(0)
		}
	}
}

// list reads every lease from the group.
func (l *leaser) list() ([]Lease, error) {
	kvs, err := raft.List(l, l.options.Group, keyNodes)
	if err != nil {
		return nil, err
	}
	leases := make([]Lease, 0, len(kvs))
	for _, kv := range kvs {
		lease, err := decodeLease(kv)
		if err != nil {
			continue
		}
		leases = append(leases, lease)
	}
	return leases, nil
}

// release frees another node's subnet. Raft may answer that the leader
// changed or that there is none, as when the node released was a voter that
// just stopped; the deletes are safe to repeat, so it tries again a few
// times. A retry that finds nothing left means an earlier try did the work.
func (l *leaser) release(node gen.Atom) error {
	if node == l.Node().Name() {
		return errors.New("cni: a node can't release its own subnet while the application runs on it")
	}
	found := false
	var err error
	for attempt := 1; ; attempt++ {
		var f bool
		f, err = l.releaseOnce(node)
		found = found || f
		switch {
		case err == nil:
			l.Log().Info("cni: released the subnet of %s", node)
			return nil
		case errors.Is(err, ErrNotFound) && found:
			l.Log().Info("cni: released the subnet of %s", node)
			return nil
		case attempt == releaseAttempts:
			return err
		case errors.Is(err, raft.ErrLeaderChanged), errors.Is(err, raft.ErrNoLeader), errors.Is(err, raft.ErrTimeout):
			time.Sleep(time.Duration(attempt) * releaseBackoff)
		default:
			return err
		}
	}
}

// releaseOnce makes one try at release; found says whether it saw a key of
// the node's.
func (l *leaser) releaseOnce(node gen.Atom) (found bool, err error) {
	group := l.options.Group
	kv, err := raft.Get(l, group, nodeKey(node))
	switch {
	case err == nil:
		found = true
		if lease, err := decodeLease(kv); err == nil {
			if sk, err := raft.Get(l, group, subnetKey(lease.Subnet)); err == nil && gen.Atom(sk.Value) == node {
				if _, err := raft.Delete(l, group, sk.Key); err != nil && errors.Is(err, raft.ErrNotFound) == false {
					return found, err
				}
			}
		}
		if _, err := raft.Delete(l, group, kv.Key); err != nil && errors.Is(err, raft.ErrNotFound) == false {
			return found, err
		}
	case errors.Is(err, raft.ErrNotFound) == false:
		return found, err
	}
	// A subnet the node claimed without writing its key.
	kvs, err := raft.List(l, group, keySubnets)
	if err != nil {
		return found, err
	}
	for _, kv := range kvs {
		if gen.Atom(kv.Value) != node {
			continue
		}
		found = true
		if _, err := raft.Delete(l, group, kv.Key); err != nil && errors.Is(err, raft.ErrNotFound) == false {
			return found, err
		}
	}
	if found == false {
		return false, ErrNotFound
	}
	return true, nil
}

// state records how the network is, and publishes a change.
func (l *leaser) state(ready bool, reason string) {
	if ready == l.ready && reason == l.reason {
		return
	}
	was := l.ready
	l.ready, l.reason = ready, reason
	switch {
	case ready && l.lease != nil:
		l.publish(NetworkReady{Lease: *l.lease})
	case ready == false && (was || reason != ""):
		l.publish(NetworkDown{Reason: reason})
	}
}

func (l *leaser) publish(message any) {
	if err := l.SendEvent(EventName, l.token, message); err != nil {
		l.Log().Warning("cni: publish %T: %s", message, err)
	}
}

func comparePrefix(a, b netip.Prefix) int {
	if c := a.Addr().Compare(b.Addr()); c != 0 {
		return c
	}
	return a.Bits() - b.Bits()
}
