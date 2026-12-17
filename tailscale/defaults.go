package tailscale

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// DefaultIdentityPort is the tailnet TCP port every node answers "who are
	// you" on: its Ergo node name and acceptor port. It only exists on the
	// tailnet, never on the host's interfaces.
	DefaultIdentityPort uint16 = 11250

	// DefaultTunName is the tun interface created with Options.Tun.
	DefaultTunName = "tailscale0"
	// DefaultMTU is Tailscale's own tun MTU.
	DefaultMTU = 1280

	DefaultRouteWeight int = 100

	// DefaultStartTimeout bounds one attempt to bring Tailscale up: start the
	// node, log in to the control server, get an address.
	DefaultStartTimeout time.Duration = time.Minute
	// DefaultRetryInterval is how long a failed start waits before the next.
	DefaultRetryInterval time.Duration = 3 * time.Second
	// DefaultDiscoveryInterval is how often the peers are re-read, and peers
	// that did not say who they are asked again.
	DefaultDiscoveryInterval time.Duration = 10 * time.Second
	// DefaultIdentityTimeout bounds asking one peer who it is.
	DefaultIdentityTimeout time.Duration = 5 * time.Second

	// DefaultRadarInterval is how often Tailscale is reported to radar
	// (Options.Radar).
	DefaultRadarInterval time.Duration = 5 * time.Second

	// Name is the application name.
	Name gen.Atom = "tailscale"

	// EventName is the node event the node actor publishes MessageUp and
	// MessageDown to. Subscribe with Monitor or Link.
	EventName gen.Atom = "tailscale"

	// PeersEvent is the node event the router publishes PeerSet to: the Ergo
	// nodes found on the tailnet. Subscribe with MonitorEvent(PeersOn(node)).
	PeersEvent gen.Atom = "tailscale_peers"

	nameSup    gen.Atom = "tailscale_sup"
	nameNode   gen.Atom = "tailscale_node"
	nameRouter gen.Atom = "tailscale_router"
	nameRadar  gen.Atom = "tailscale_radar"
)

// syncDelay gathers a burst of peer changes into one sync: every endpoint or
// online change of every peer is one.
const syncDelay = time.Second
