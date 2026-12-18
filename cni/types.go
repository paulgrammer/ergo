package cni

import (
	"errors"
	"net/netip"
	"time"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the cni application doesn't run on the
	// node asked.
	ErrNotRunning = errors.New("cni: the application is not running")
	// ErrNoSubnet is returned by Subnet while the node has no subnet yet:
	// the raft group has no leader, or the subnets are exhausted.
	ErrNoSubnet = errors.New("cni: no subnet yet")
	// ErrExhausted is the reason a node gets no subnet when every subnet of
	// ClusterCIDR is taken.
	ErrExhausted = errors.New("cni: every subnet of ClusterCIDR is taken")
	// ErrNotFound is returned by Release for a node that holds no subnet.
	ErrNotFound = errors.New("cni: no lease for the node")

	errNoOptions = errors.New("cni: missing options in the application env")
)

// Lease is a node's pod subnet.
type Lease struct {
	Node   gen.Atom
	Subnet netip.Prefix
	// Since is when the node claimed it.
	Since time.Time
}

// Info is the pod network on a node.
type Info struct {
	Node gen.Atom
	// Lease is the node's subnet; zero until it has one.
	Lease Lease
	// Ready is set once pods can be started and reached: the
	// configuration is written, and the backend routes the subnet.
	Ready bool
	// Reason is why the network isn't ready, while it isn't.
	Reason string
}

// SubnetAssigned is published to EventName when the node gets its subnet:
// one it held before, or a new one.
type SubnetAssigned struct {
	Lease Lease
}

// NetworkReady is published to EventName when the network is ready: the
// CNI configuration is written for the subnet, and the backend routes it to
// this node, so pods started from now on reach the pods of other nodes.
type NetworkReady struct {
	Lease Lease
}

// NetworkDown is published to EventName when the network stops being
// ready, or can't be set up: Reason says why. The application keeps trying.
type NetworkDown struct {
	Reason string
}
