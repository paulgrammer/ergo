package tailscale

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"slices"

	"ergo.services/ergo/gen"
)

// GetInfo returns the local node's Tailscale Info.
func GetInfo(process gen.Process) (Info, error) {
	return Lookup(process, process.Node().Name())
}

// Lookup returns the Tailscale Info of the given node. For a remote node the
// request travels over the Ergo network, so the node must be reachable and
// run this application.
func Lookup(process gen.Process, node gen.Atom) (Info, error) {
	v, err := call(process, gen.ProcessID{Name: nameNode, Node: node}, requestInfo{})
	if err != nil {
		return Info{}, err
	}
	info, ok := v.(Info)
	if ok == false {
		return Info{}, errors.New("tailscale: unexpected reply to info request")
	}
	return info, nil
}

// Peers returns the local node's peers on the tailnet: every one PeerTags
// allows, with Node set for the ones that said which Ergo node they run.
func Peers(process gen.Process) ([]Peer, error) {
	v, err := call(process, nameRouter, requestPeers{})
	if err != nil {
		return nil, err
	}
	peers, ok := v.([]Peer)
	if ok == false {
		return nil, errors.New("tailscale: unexpected reply to peers request")
	}
	return peers, nil
}

// Dial connects to addr over the tailnet ("100.101.102.103:8080", or a
// MagicDNS name), from any program on the node. In userspace mode this is the
// only way to reach the tailnet; with Tun, net.Dial works too.
func Dial(ctx context.Context, process gen.Process, network, addr string) (net.Conn, error) {
	p, err := dataPlane(process)
	if err != nil {
		return nil, err
	}
	return p.dial(ctx, network, addr)
}

// Listen listens on the tailnet only, e.g. ":8080". The listener stops
// accepting when Tailscale stops.
func Listen(process gen.Process, network, addr string) (net.Listener, error) {
	p, err := dataPlane(process)
	if err != nil {
		return nil, err
	}
	return p.listen(network, addr)
}

// HTTPClient returns an HTTP client whose requests go over the tailnet.
func HTTPClient(process gen.Process) (*http.Client, error) {
	p, err := dataPlane(process)
	if err != nil {
		return nil, err
	}
	return p.httpClient()
}

func dataPlane(process gen.Process) (plane, error) {
	v, err := call(process, nameNode, requestPlane{})
	if err != nil {
		return nil, err
	}
	r, ok := v.(replyPlane)
	if ok == false {
		return nil, errors.New("tailscale: unexpected reply to plane request")
	}
	if r.plane == nil {
		return nil, ErrDown
	}
	return r.plane, nil
}

// AdvertiseRoutes replaces the subnet routes the local node advertises
// (Options.AdvertiseRoutes) while it runs; an empty list stops advertising.
// The control server must approve them before peers use them; Info.Routes
// shows the approved ones, and MessageUp is published again when they
// change. It needs Tun. The routes hold until the application stops.
func AdvertiseRoutes(process gen.Process, routes []netip.Prefix) error {
	_, err := call(process, nameNode, requestAdvertise{routes: slices.Clone(routes)})
	return err
}

// Monitor subscribes the process to the local Tailscale state. It receives
// MessageUp and MessageDown in HandleEvent, and gen.MessageDownEvent if the
// application stops. The current state is returned immediately (StateDown
// with an empty Info if Tailscale has not come up yet).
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

// Event returns the Tailscale event of the process's node, for use with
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

// call makes a synchronous request to an actor of the application. The actor
// replies with an error value for a failed request, which is turned back into
// an error here.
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

// PeersOn is the event a node publishes PeerSet to, for MonitorEvent here or
// on another node.
func PeersOn(node gen.Atom) gen.Event {
	return gen.Event{Name: PeersEvent, Node: node}
}

// PeerAddrs returns the tailnet addresses of every Ergo node in a PeerSet,
// the publishing node included, or nil for any other message. Its signature
// needs nothing from this package, so other applications take it as a plain
// function: the dns application's Overlay.Addrs, for example.
func PeerAddrs(message any) map[gen.Atom][]netip.Addr {
	set, ok := message.(PeerSet)
	if ok == false {
		return nil
	}
	addrs := make(map[gen.Atom][]netip.Addr, len(set.Peers)+1)
	add := func(node gen.Atom, list []string) {
		for _, a := range list {
			if ip, err := netip.ParseAddr(a); err == nil {
				addrs[node] = append(addrs[node], ip)
			}
		}
	}
	if set.Node != "" {
		add(set.Node, set.Addrs)
	}
	for _, p := range set.Peers {
		if p.Node != "" {
			add(p.Node, p.Addrs)
		}
	}
	return addrs
}
