package cni

import (
	"net/netip"
)

// requestSubnet asks the lease actor for this node's lease; it answers once
// there is one.
type requestSubnet struct {
	// Wait is unused today; EDF does not encode a struct without fields.
	Wait bool
}

// requestLeases asks for every lease, read from the raft group.
type requestLeases struct {
	All bool
}

// requestRelease frees a node's subnet.
type requestRelease struct {
	Node string
}

// requestInfo asks for the network's Info.
type requestInfo struct {
	All bool
}

// reply is the lease actor's answer. Error carries a failure across the
// wire, and Kind names its sentinel.
type reply struct {
	Lease  Lease
	Leases []Lease
	Info   Info
	Error  string
	Kind   string
}

// The sentinels a reply names in Kind.
const (
	kindNoSubnet  = "no_subnet"
	kindExhausted = "exhausted"
	kindNotFound  = "not_found"
)

// messageClaim makes the lease actor claim (or check) its subnet.
type messageClaim struct{}

// messageLease hands the network actor the node's lease.
type messageLease struct {
	lease Lease
}

// messageNetStarted asks the lease actor for the lease, for a (re)started
// network actor.
type messageNetStarted struct{}

// messageNetState tells the lease actor how the network is, to publish
// and to answer Info with.
type messageNetState struct {
	ready  bool
	reason string
}

// messageSetup makes the network actor set the network up again.
type messageSetup struct{}

// messageCheck makes the network actor check the network.
type messageCheck struct{}

// requestInspect asks an actor of the application for what HandleInspect
// reports: the radar reporter reads the actors this way.
type requestInspect struct{}

// networkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. A struct comes after the types
// it holds.
func networkTypes() []any {
	return []any{
		netip.Prefix{},
		Lease{},
		Info{},
		SubnetAssigned{},
		NetworkReady{},
		NetworkDown{},
		requestSubnet{},
		requestLeases{},
		requestRelease{},
		requestInfo{},
		reply{},
	}
}
