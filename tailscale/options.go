package tailscale

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"ergo.services/ergo/gen"
	"tailscale.com/ipn"
)

// Options configures the Tailscale application.
//
// The node joins a tailnet run by Tailscale's control server, or by any
// compatible one (Headscale) through ControlURL. Peers are other nodes running
// this application: each says which Ergo node it is on DefaultIdentityPort,
// and with RoutePeers the Ergo connections to them go over the tailnet.
type Options struct {
	// AuthKey logs the node in, e.g. a pre-auth key. Default: the TS_AUTHKEY
	// environment variable. It is only needed until the node has state: a node
	// that logged in before keeps its identity in Dir or Store. Without either,
	// a login URL is logged.
	AuthKey string
	// ControlURL is the control server, e.g. a Headscale URL. Default:
	// Tailscale's.
	ControlURL string
	// Hostname is this node's name on the tailnet. Default: the Ergo node name
	// with every character outside [a-z0-9-] replaced ("worker1@host1" becomes
	// "worker1-host1").
	Hostname string
	// AdvertiseTags are ACL tags the node asks for ("tag:ergo"). The control
	// server decides whether it gets them.
	AdvertiseTags []string
	// Ephemeral registers the node as ephemeral: the control server removes it
	// soon after it goes offline.
	Ephemeral bool

	// Dir keeps the node's state (its keys and login) when Store is nil.
	// Default: "ergo-tailscale/<Hostname>" in the user config directory.
	Dir string
	// Store replaces the state file, e.g. a mem.Store for an ephemeral node.
	Store ipn.StateStore

	// ListenPort is the UDP port for WireGuard. Default: chosen automatically.
	ListenPort uint16
	// AcceptRoutes uses the subnet routes other nodes advertise. With Tun,
	// the routes the control server approved for the peers are also routed
	// to the tun device in the host's route table, so every program on the
	// host (and anything it forwards for) reaches those subnets.
	AcceptRoutes bool
	// AdvertiseRoutes makes this node a subnet router for these networks:
	// peers with AcceptRoutes send traffic for them here, and the host
	// forwards it (IPv4 forwarding must be on). The control server must
	// approve the routes (Headscale: autoApprovers). Change them while the
	// node runs with the AdvertiseRoutes helper. Needs Tun: userspace mode
	// can't forward to a subnet.
	AdvertiseRoutes []netip.Prefix
	// NoSNAT keeps the source address of traffic forwarded to the advertised
	// routes, instead of rewriting it to this node's address (Tailscale's
	// --snat-subnet-routes=false), so the subnet's hosts see who connected.
	// They need a route back, as the cni application's pods have.
	NoSNAT bool

	// Tun runs Tailscale on a tun device (Linux): the node's tailnet addresses
	// are on a real interface, so every program on the host, Ergo included,
	// reaches the tailnet directly. It needs CAP_NET_ADMIN (and /dev/net/tun in
	// a container). Without it, Tailscale runs in userspace with no privileges,
	// and Ergo goes over the tailnet through forwarders on 127.0.0.1.
	Tun bool
	// TunName is the tun interface. Default: DefaultTunName.
	TunName string
	// MTU of the tun device. Default: DefaultMTU.
	MTU int

	// ErgoPort is the port of this node's Ergo acceptor that peers reach over
	// the tailnet. Default: the first acceptor's port.
	ErgoPort uint16
	// IdentityPort is the tailnet port nodes say who they are on. Every node of
	// a cluster must use the same. Default: DefaultIdentityPort.
	IdentityPort uint16

	// RoutePeers adds a static Ergo route to every peer found on the tailnet,
	// so Ergo connections to them go over it.
	RoutePeers bool
	// PeerTags limits peers to the tailnet nodes with one of these ACL tags
	// ("tag:ergo"). Default: every node.
	PeerTags []string
	// Routes are static Ergo routes over the tailnet, added when it comes up
	// and removed when it goes down.
	Routes []Route

	// Logger receives Tailscale's logs: login URLs and notices at info, the
	// backend's own at debug. Default: stderr at info.
	Logger *slog.Logger

	// StartTimeout bounds one attempt to bring Tailscale up. Default:
	// DefaultStartTimeout.
	StartTimeout time.Duration
	// RetryInterval is the wait after a failed attempt. Default:
	// DefaultRetryInterval.
	RetryInterval time.Duration
	// DiscoveryInterval is how often peers are re-read and the ones that did
	// not answer asked again. Default: DefaultDiscoveryInterval.
	DiscoveryInterval time.Duration

	// Radar reports Tailscale to the radar application
	// (ergo.services/application/radar), which must run on the node too: the
	// readiness signal "tailscale_node", down while Tailscale is, and
	// Prometheus metrics. List radar before tailscale in the node's
	// Applications. Off by default.
	Radar bool
	// RadarInterval is how often Tailscale is reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration

	// newPlane replaces the Tailscale data plane in tests.
	newPlane func(Options) plane
}

// Route makes Ergo reach the nodes whose names match Match through a host on
// the tailnet.
type Route struct {
	// Match is the regular expression node names are matched with, e.g.
	// "packager@.*".
	Match string
	// Host is the tailnet address or name of the host, e.g. "100.101.102.103".
	// With Tun, use an address: the host's resolver doesn't know MagicDNS
	// names.
	Host string
	// Port is the host's Ergo acceptor port. Default: gen.DefaultPort.
	Port uint16
	// TLS enables TLS for the Ergo connection. WireGuard already encrypts the
	// traffic, so this is usually left off.
	TLS bool
	// Cookie overrides the node cookie for this route.
	Cookie string
	// Weight is the static route weight. Default: DefaultRouteWeight.
	Weight int
}

func applyDefaults(o Options) Options {
	if o.TunName == "" {
		o.TunName = DefaultTunName
	}
	if o.MTU == 0 {
		o.MTU = DefaultMTU
	}
	if o.IdentityPort == 0 {
		o.IdentityPort = DefaultIdentityPort
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	if o.StartTimeout == 0 {
		o.StartTimeout = DefaultStartTimeout
	}
	if o.RetryInterval == 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.DiscoveryInterval == 0 {
		o.DiscoveryInterval = DefaultDiscoveryInterval
	}
	if o.RadarInterval == 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	for i := range o.Routes {
		if o.Routes[i].Port == 0 {
			o.Routes[i].Port = gen.DefaultPort
		}
		if o.Routes[i].Weight == 0 {
			o.Routes[i].Weight = DefaultRouteWeight
		}
	}
	if o.newPlane == nil {
		o.newPlane = newEngine
	}
	return o
}

// forNode fills in what depends on the Ergo node's name.
func (o Options) forNode(node gen.Atom) Options {
	if o.Hostname == "" {
		o.Hostname = Hostname(node)
	}
	if o.Dir == "" && o.Store == nil {
		if base, err := os.UserConfigDir(); err == nil {
			o.Dir = filepath.Join(base, "ergo-tailscale", o.Hostname)
		}
	}
	return o
}

// tunSupported is whether the platform has the tun device Tun needs; tests
// on other platforms turn it on to check Tun options with the fake plane.
var tunSupported = runtime.GOOS == "linux"

func validate(o Options) error {
	if o.Tun && tunSupported == false {
		return fmt.Errorf("tailscale: Tun is supported on Linux only, not %s", runtime.GOOS)
	}
	if err := validateRoutes(o, o.AdvertiseRoutes); err != nil {
		return err
	}
	if o.MTU < 576 || o.MTU > 65535 {
		return fmt.Errorf("tailscale: MTU %d is out of range", o.MTU)
	}
	for _, tag := range append(append([]string{}, o.AdvertiseTags...), o.PeerTags...) {
		if strings.HasPrefix(tag, "tag:") == false || len(tag) == len("tag:") {
			return fmt.Errorf("tailscale: tag %q does not have the form tag:name", tag)
		}
	}
	for _, r := range o.Routes {
		if r.Match == "" {
			return errors.New("tailscale: a Route has no Match")
		}
		if _, err := regexp.Compile(r.Match); err != nil {
			return fmt.Errorf("tailscale: route %q: %w", r.Match, err)
		}
		if r.Host == "" {
			return fmt.Errorf("tailscale: route %q has no Host", r.Match)
		}
	}
	if o.StartTimeout < 0 || o.RetryInterval < 0 || o.DiscoveryInterval < 0 || o.RadarInterval < 0 {
		return errors.New("tailscale: negative interval")
	}
	return nil
}

// validateRoutes checks routes to advertise: valid networks, and Tun.
func validateRoutes(o Options, routes []netip.Prefix) error {
	if len(routes) > 0 && o.Tun == false {
		return errors.New("tailscale: AdvertiseRoutes needs Tun: userspace mode can't forward to a subnet")
	}
	for _, r := range routes {
		if r.IsValid() == false {
			return errors.New("tailscale: AdvertiseRoutes holds an invalid network")
		}
	}
	return nil
}

var hostnameInvalid = regexp.MustCompile(`[^a-z0-9-]+`)

// Hostname is the tailnet hostname a node gets by default: its name in lower
// case, with every run of characters outside [a-z0-9-] replaced by "-".
func Hostname(node gen.Atom) string {
	h := hostnameInvalid.ReplaceAllString(strings.ToLower(string(node)), "-")
	h = strings.Trim(h, "-")
	if len(h) > 63 {
		h = strings.TrimRight(h[:63], "-")
	}
	if h == "" {
		h = "ergo"
	}
	return h
}
