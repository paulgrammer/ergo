package nebula

import (
	"errors"
	"net/netip"
	"slices"

	"ergo.services/ergo/gen"
)

// GetInfo returns the local node's Nebula Info.
func GetInfo(process gen.Process) (Info, error) {
	return Lookup(process, process.Node().Name())
}

// Lookup returns the Nebula Info of the given node. For a remote node the
// request travels over the Ergo network, so the node must be reachable (for
// example through a Route over Nebula) and run this application.
func Lookup(process gen.Process, node gen.Atom) (Info, error) {
	v, err := call(process, gen.ProcessID{Name: nameTunnel, Node: node}, requestInfo{})
	if err != nil {
		return Info{}, err
	}
	info, ok := v.(Info)
	if ok == false {
		return Info{}, errors.New("nebula: unexpected reply to info request")
	}
	return info, nil
}

// Peers returns the peers the local node currently holds Nebula tunnels to.
func Peers(process gen.Process) ([]Peer, error) {
	v, err := call(process, nameTunnel, requestPeers{})
	if err != nil {
		return nil, err
	}
	peers, ok := v.([]Peer)
	if ok == false {
		return nil, errors.New("nebula: unexpected reply to peers request")
	}
	return peers, nil
}

// Reload makes Nebula re-read its PKI files (e.g. rotated certificates) and
// apply them without dropping tunnels.
func Reload(process gen.Process) error {
	_, err := call(process, nameTunnel, requestReload{})
	return err
}

// SetUnsafeNetworks replaces the non-Nebula networks the local node is a
// gateway for (Enrollment.UnsafeNetworks) while it runs. The node renews its
// certificate with them right away; the new certificate is applied in place,
// and the signer publishes the change, so members with
// Enrollment.RouteUnsafe route the networks through this node. Each network
// must lie within the signer's AuthorityOptions.UnsafeNetworks; a refused
// request leaves the current certificate as it is. An empty list removes
// them all. It needs Enrollment, and holds until the application stops.
func SetUnsafeNetworks(process gen.Process, networks []netip.Prefix) error {
	_, err := call(process, nameEnroller, requestSetUnsafe{networks: slices.Clone(networks)})
	if errors.Is(err, ErrNotRunning) {
		return errors.New("nebula: SetUnsafeNetworks needs Enrollment and the application running")
	}
	return err
}

// Monitor subscribes the process to the local Nebula state. It receives
// MessageUp and MessageDown in HandleEvent, and gen.MessageDownEvent if the
// application stops. The current state is returned immediately (it is
// StateDown with an empty Info if Nebula has not come up yet).
func Monitor(process gen.Process) (Info, error) {
	events, err := process.MonitorEvent(Event(process))
	if err != nil {
		return Info{}, err
	}
	return lastInfo(events), nil
}

// Link is like Monitor, but the process is terminated when the application
// stops.
func Link(process gen.Process) (Info, error) {
	events, err := process.LinkEvent(Event(process))
	if err != nil {
		return Info{}, err
	}
	return lastInfo(events), nil
}

// Event returns the Nebula event of the process's node, for use with
// MonitorEvent/LinkEvent and to match gen.MessageEvent.Event in HandleEvent.
func Event(process gen.Process) gen.Event {
	return gen.Event{Name: EventName, Node: process.Node().Name()}
}

func lastInfo(events []gen.MessageEvent) Info {
	if len(events) == 0 {
		return Info{}
	}
	switch m := events[len(events)-1].Message.(type) {
	case MessageUp:
		return m.Info
	case MessageDown:
		return m.Info
	}
	return Info{}
}

// call makes a synchronous request to the tunnel actor. The actor replies with
// an error value for a failed request, which is turned back into an error here.
func call(process gen.Process, to any, request any) (any, error) {
	v, err := process.Call(to, request)
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return nil, ErrNotRunning
		}
		return nil, err
	}
	if e, ok := v.(error); ok {
		return nil, e
	}
	return v, nil
}

// MembershipOn is the event a signer node publishes Membership to, for
// MonitorEvent on another node.
func MembershipOn(signer gen.Atom) gen.Event {
	return gen.Event{Name: MembershipEvent, Node: signer}
}

// MemberAddrs returns each member's Nebula address from a Membership, or nil
// for any other message. Its signature needs nothing from this package, so
// other applications take it as a plain function: the dns application's
// Overlay.Addrs, for example.
func MemberAddrs(message any) map[gen.Atom][]netip.Addr {
	m, ok := message.(Membership)
	if ok == false {
		return nil
	}
	addrs := make(map[gen.Atom][]netip.Addr, len(m.Members))
	for _, member := range m.Members {
		prefix, err := netip.ParsePrefix(member.Addr)
		if err != nil {
			continue
		}
		addrs[member.Node] = append(addrs[member.Node], prefix.Addr())
	}
	return addrs
}
