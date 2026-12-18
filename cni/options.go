package cni

import (
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"time"
)

// Backend is how pod traffic travels between the nodes.
type Backend string

const (
	// BackendNebula routes each node's pod subnet over Nebula: the subnet
	// goes in the node's certificate as an unsafe network
	// (nebula.SetUnsafeNetworks), and the other members route it through
	// the node (nebula.Enrollment.RouteUnsafe).
	BackendNebula Backend = "nebula"
	// BackendTailscale routes each node's pod subnet over Tailscale: the
	// node advertises it as a subnet route (tailscale.AdvertiseRoutes), and
	// the other nodes accept it (tailscale.Options.AcceptRoutes).
	BackendTailscale Backend = "tailscale"
)

// Options configures the cni application.
type Options struct {
	// Group is the raft group whose key-value store holds the subnet
	// leases. Required. The raft application must run on the node with
	// this group, and every node of the pod network must use the same.
	Group string
	// ClusterCIDR is the range every pod address comes from, e.g.
	// 10.244.0.0/16. Required, IPv4. It must not overlap the networks the
	// nodes are on, nor the backend's (Nebula's or the tailnet's).
	ClusterCIDR netip.Prefix
	// SubnetBits is the size of each node's subnet, cut from ClusterCIDR.
	// Default: DefaultSubnetBits (a /24 for 254 pods).
	SubnetBits int
	// Backend carries the pod traffic between the nodes: BackendNebula or
	// BackendTailscale. Required; that application must run on the node.
	Backend Backend

	// ConfDir is where the CNI configuration (ConfFile) is written.
	// Default: DefaultConfDir.
	ConfDir string
	// BinDir must hold the bridge, host-local and portmap plugins. Default:
	// DefaultBinDir.
	BinDir string
	// Bridge is the bridge the pods are attached to. Default:
	// DefaultBridge.
	Bridge string
	// MTU of the pods' interfaces. Default: DefaultMTU.
	MTU int
	// NoMasquerade keeps the pods' source address on traffic leaving
	// ClusterCIDR. By default it is rewritten to the node's own (an
	// nftables rule), so the pods reach the outside world with no route
	// back to them.
	NoMasquerade bool

	// RetryInterval is the wait before trying again to claim a subnet or to
	// set the network up. Default: DefaultRetryInterval.
	RetryInterval time.Duration
	// CheckInterval is how often a ready network is checked. Default:
	// DefaultCheckInterval.
	CheckInterval time.Duration

	// Radar reports the network to the radar application
	// (ergo.services/application/radar), which must run on the node too: a
	// readiness signal "cni_network", and metrics. List radar before cni in
	// the node's Applications. Off by default.
	Radar bool
	// RadarInterval is how often the network is reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration

	// newBackend and newHost replace the backend and the host's network
	// setup in tests.
	newBackend func(Options) backend
	newHost    func(Options) host
}

func applyDefaults(o Options) Options {
	if o.SubnetBits == 0 {
		o.SubnetBits = DefaultSubnetBits
	}
	if o.ConfDir == "" {
		o.ConfDir = DefaultConfDir
	}
	if o.BinDir == "" {
		o.BinDir = DefaultBinDir
	}
	if o.Bridge == "" {
		o.Bridge = DefaultBridge
	}
	if o.MTU == 0 {
		o.MTU = DefaultMTU
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.CheckInterval <= 0 {
		o.CheckInterval = DefaultCheckInterval
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	if o.ClusterCIDR.IsValid() {
		o.ClusterCIDR = o.ClusterCIDR.Masked()
	}
	return o
}

// hostOf and backendOf are the host's network setup and the backend: the
// real ones unless a test replaced them.
func hostOf(o Options) host {
	if o.newHost != nil {
		return o.newHost(o)
	}
	return newSystemHost(o)
}

func backendOf(o Options) backend {
	if o.newBackend != nil {
		return o.newBackend(o)
	}
	return newBackend(o)
}

// maxSubnets bounds how many subnets ClusterCIDR may be cut into: claiming
// one walks them in order.
const maxSubnets = 1 << 16

func validate(o Options) error {
	if runtime.GOOS != "linux" && o.newHost == nil {
		return fmt.Errorf("cni: the pod network needs Linux, not %s", runtime.GOOS)
	}
	if o.Group == "" {
		return errors.New("cni: Group is required: the raft group holding the subnet leases")
	}
	if o.ClusterCIDR.IsValid() == false {
		return errors.New("cni: ClusterCIDR is required, e.g. 10.244.0.0/16")
	}
	if o.ClusterCIDR.Addr().Is4() == false {
		return fmt.Errorf("cni: ClusterCIDR %s is not IPv4", o.ClusterCIDR)
	}
	if o.SubnetBits <= o.ClusterCIDR.Bits() || o.SubnetBits > 30 {
		return fmt.Errorf("cni: SubnetBits %d must be more than ClusterCIDR's %d and at most 30",
			o.SubnetBits, o.ClusterCIDR.Bits())
	}
	if o.SubnetBits-o.ClusterCIDR.Bits() > 16 {
		return fmt.Errorf("cni: ClusterCIDR %s cut into /%d makes more than %d subnets", o.ClusterCIDR, o.SubnetBits, maxSubnets)
	}
	switch o.Backend {
	case BackendNebula, BackendTailscale:
	case "":
		if o.newBackend != nil {
			break
		}
		return errors.New("cni: Backend is required: BackendNebula or BackendTailscale")
	default:
		return fmt.Errorf("cni: unknown Backend %q", o.Backend)
	}
	if o.MTU < 576 || o.MTU > 65535 {
		return fmt.Errorf("cni: MTU %d is out of range", o.MTU)
	}
	if len(o.Bridge) > 15 {
		return fmt.Errorf("cni: bridge name %q is longer than 15 characters", o.Bridge)
	}
	return nil
}
