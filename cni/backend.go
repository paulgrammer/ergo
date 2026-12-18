package cni

import (
	"fmt"
	"net/netip"
	"slices"

	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/nebula"
	"github.com/paulgrammer/ergo/tailscale"
)

// backend routes the node's pod subnet to it from the other nodes. The
// network actor calls it; tests use a fake.
type backend interface {
	// application is the application the backend needs on the node, which
	// cni depends on; empty for none.
	application() gen.Atom
	// announce makes the other nodes route subnet to this one.
	announce(process gen.Process, subnet netip.Prefix) error
	// ready reports whether they do (as far as this node can tell): the
	// backend carries the subnet. reason says why not.
	ready(process gen.Process, subnet netip.Prefix) (ok bool, reason string)
	// event is the backend's event on this node: any message on it makes
	// the network actor check ready again.
	event(process gen.Process) gen.Event
}

func newBackend(o Options) backend {
	switch o.Backend {
	case BackendTailscale:
		return tailscaleBackend{}
	default:
		return nebulaBackend{cluster: o.ClusterCIDR}
	}
}

// nebulaBackend puts the subnet in the node's certificate as an unsafe
// network. The other members route it through this node with
// Enrollment.RouteUnsafe.
type nebulaBackend struct {
	cluster netip.Prefix
}

func (nebulaBackend) application() gen.Atom { return nebula.Name }

func (b nebulaBackend) announce(process gen.Process, subnet netip.Prefix) error {
	if info, err := nebula.GetInfo(process); err == nil {
		for _, a := range info.Addrs {
			if p, err := netip.ParsePrefix(a); err == nil && p.Masked().Overlaps(b.cluster) {
				return fmt.Errorf("cni: ClusterCIDR %s overlaps the Nebula network %s", b.cluster, p.Masked())
			}
		}
	}
	if err := nebula.SetUnsafeNetworks(process, []netip.Prefix{subnet}); err != nil {
		return fmt.Errorf("cni: nebula: %w", err)
	}
	return nil
}

func (nebulaBackend) ready(process gen.Process, subnet netip.Prefix) (bool, string) {
	info, err := nebula.GetInfo(process)
	if err != nil {
		return false, "nebula: " + err.Error()
	}
	if info.State != nebula.StateUp {
		return false, "nebula is down"
	}
	if slices.Contains(info.Unsafe, subnet.String()) == false {
		return false, fmt.Sprintf("the nebula certificate doesn't carry %s yet", subnet)
	}
	return true, ""
}

func (nebulaBackend) event(process gen.Process) gen.Event { return nebula.Event(process) }

// tailscaleBackend advertises the subnet as a subnet route. The control
// server approves it, and the other nodes accept it with AcceptRoutes.
type tailscaleBackend struct{}

func (tailscaleBackend) application() gen.Atom { return tailscale.Name }

func (tailscaleBackend) announce(process gen.Process, subnet netip.Prefix) error {
	if err := tailscale.AdvertiseRoutes(process, []netip.Prefix{subnet}); err != nil {
		return fmt.Errorf("cni: tailscale: %w", err)
	}
	return nil
}

func (tailscaleBackend) ready(process gen.Process, subnet netip.Prefix) (bool, string) {
	info, err := tailscale.GetInfo(process)
	if err != nil {
		return false, "tailscale: " + err.Error()
	}
	if info.State != tailscale.StateUp {
		return false, "tailscale is down"
	}
	if slices.Contains(info.Routes, subnet.String()) == false {
		return false, fmt.Sprintf("the control server hasn't approved the route %s yet", subnet)
	}
	return true, ""
}

func (tailscaleBackend) event(process gen.Process) gen.Event { return tailscale.Event(process) }
