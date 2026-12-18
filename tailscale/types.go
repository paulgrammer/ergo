package tailscale

import (
	"errors"
	"time"

	"ergo.services/ergo/gen"
)

// ErrNotRunning is returned by the helpers when the application is not running
// on the target node.
var ErrNotRunning = errors.New("tailscale: application is not running")

// ErrDown is returned by Dial, Listen and HTTPClient while Tailscale is not
// up.
var ErrDown = errors.New("tailscale: not up")

// State is the Tailscale state of a node.
type State int

const (
	StateDown State = 0
	StateUp   State = 1
)

func (s State) String() string {
	if s == StateUp {
		return "up"
	}
	return "down"
}

// Info is a node's view of its own Tailscale endpoint. It crosses the wire
// (Lookup asks a remote node for its Info), so every field is EDF-encodable.
type Info struct {
	// Node is the Ergo node.
	Node gen.Atom
	// Hostname is the name this node has on the tailnet.
	Hostname string
	// DNSName is its MagicDNS name, e.g. "worker1.tailnet.ts.net." (empty
	// without MagicDNS).
	DNSName string
	// Addrs are its tailnet addresses, e.g. "100.101.102.103".
	Addrs []string
	// Tags are its ACL tags.
	Tags []string
	// Routes are the subnet routes this node serves: the ones it advertises
	// that the control server approved, e.g. "10.244.1.0/24".
	Routes []string
	// State is whether Tailscale is up.
	State State
	// Since is when State last changed.
	Since time.Time
}

// Peer is another node on the tailnet.
type Peer struct {
	// ID is the peer's stable Tailscale node ID.
	ID string
	// Node is the Ergo node running there, once the peer said so. Empty for a
	// tailnet node that runs no Ergo node with this application.
	Node gen.Atom
	// ErgoPort is that Ergo node's acceptor port, 0 if it accepts none.
	ErgoPort uint16
	// Hostname is the peer's tailnet hostname.
	Hostname string
	// DNSName is its MagicDNS name.
	DNSName string
	// Addrs are its tailnet addresses.
	Addrs []string
	// Tags are its ACL tags.
	Tags []string
	// Online is whether the control server sees it connected.
	Online bool
	// Remote is the underlay address of the direct path ("ip:port"), empty
	// while traffic goes through a DERP relay.
	Remote string
	// Relay is the peer's home DERP region.
	Relay string
	// Relayed is true when there is no direct path (yet) and traffic goes
	// through DERP.
	Relayed bool
}

// MessageUp is published to EventName when Tailscale comes up.
type MessageUp struct {
	Info Info
}

// MessageDown is published to EventName when Tailscale goes down while the
// application keeps running: logged out, key expired, or about to be
// restarted.
type MessageDown struct {
	Info   Info
	Reason string
}

// PeerSet is published to PeersEvent whenever the Ergo nodes on the tailnet
// change. Node and Addrs are this node's own; Peers are the others that said
// which Ergo node they run.
type PeerSet struct {
	Node  gen.Atom
	Addrs []string
	Peers []Peer
}
