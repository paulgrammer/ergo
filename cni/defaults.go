package cni

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "cni"

	// EventName is the node event SubnetAssigned, NetworkReady and
	// NetworkDown are published to. Subscribe with Monitor.
	EventName gen.Atom = "cni"

	// DefaultSubnetBits is the size of each node's pod subnet: a /24, 254
	// pods.
	DefaultSubnetBits = 24
	// DefaultConfDir is where the container runtime reads CNI
	// configurations.
	DefaultConfDir = "/etc/cni/net.d"
	// DefaultBinDir holds the CNI plugins.
	DefaultBinDir = "/opt/cni/bin"
	// DefaultBridge is the bridge the pods are attached to.
	DefaultBridge = "ergo0"
	// DefaultMTU is the pods' interface MTU: what a packet may be to pass
	// through tailscale's tun device (1280) and nebula's (1300) unsplit.
	DefaultMTU = 1280

	// ConfFile is the configuration written to ConfDir. Runtimes take the
	// first file in the directory by name, so it sorts ahead of the usual
	// 10-*.conflist.
	ConfFile = "05-ergo.conflist"
	// NetworkName is the CNI network's name, in the configuration.
	NetworkName = "ergo"

	// DefaultRetryInterval is the wait before trying again: to claim a
	// subnet while the raft group has no leader, or to set the network up.
	DefaultRetryInterval = 2 * time.Second
	// DefaultCheckInterval is how often the network is checked once it is
	// ready: the backend still carries the subnet, the configuration is in
	// place.
	DefaultCheckInterval = 10 * time.Second
	// DefaultRadarInterval is how often the network is reported to radar
	// (Options.Radar).
	DefaultRadarInterval = 2 * time.Second

	// callTimeout bounds the helpers' calls to the actors; Subnet waits
	// for a subnet that long.
	callTimeout = 30 * time.Second

	// The keys of the raft group's key-value store the leases are kept
	// under.
	keyPrefix  = "cni/"
	keySubnets = "cni/subnets/" // + subnet: the node holding it
	keyNodes   = "cni/nodes/"   // + node: its lease

	// releaseAttempts and releaseBackoff bound Release's retries while the
	// raft group elects a leader: waits of 250ms, 500ms, ... between tries.
	releaseAttempts = 6
	releaseBackoff  = 250 * time.Millisecond

	nameSup   gen.Atom = "cni_sup"
	nameLease gen.Atom = "cni_lease"
	nameNet   gen.Atom = "cni_net"
	nameRadar gen.Atom = "cni_radar"
)

// The plugins the configuration uses, which BinDir must hold.
var plugins = []string{"bridge", "host-local", "portmap"}
