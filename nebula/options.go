package nebula

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the Nebula application.
//
// A node gets its certificate one of two ways:
//   - Enrollment: it generates its key and a signer node issues the
//     certificate over Ergo. Leave the PKI fields empty.
//   - Configured PKI: CA, Cert and Key inline (PEM) or as files. Files are
//     re-read by Reload, which is how rotated files are picked up. Inline PEM
//     wins over a file when both are set.
type Options struct {
	// CA is one or more trusted CA certificates (PEM). More than one lets a
	// node trust both the old and the new CA during a CA rotation.
	CA     []byte
	CAFile string
	// Cert is this host's certificate (PEM). Its name and networks are this
	// host's Nebula identity and addresses.
	Cert     []byte
	CertFile string
	// Key is this host's private key (PEM).
	Key     []byte
	KeyFile string

	// Lighthouses are the lighthouses a member pins. With Enrollment the
	// signer provides them. A lighthouse leaves this empty.
	Lighthouses []Lighthouse
	// AmLighthouse makes this node a lighthouse: a stable, reachable node that
	// tells members where their peers are and coordinates hole punching.
	AmLighthouse bool
	// AdvertiseAddrs are extra underlay "host:port" addresses this node
	// announces, e.g. when it sits behind port forwarding.
	AdvertiseAddrs []string

	// ListenHost is the address the UDP socket binds to. Default: "0.0.0.0".
	ListenHost string
	// ListenPort is the UDP port. 0 picks a random port, which is fine for a
	// member. Default for a lighthouse: DefaultLighthousePort (4242).
	ListenPort int

	// AmRelay lets other nodes relay traffic through this one. Usually set on
	// lighthouses.
	AmRelay bool
	// Relays are the Nebula addresses of the relays this node may be reached
	// through when no direct path can be punched. Default: the lighthouses.
	Relays []string
	// DisableRelays stops this node from using relays at all.
	DisableRelays bool

	// TunDisabled runs Nebula without a tun device. The node can still be a
	// lighthouse or relay, and needs no privileges, but cannot send or receive
	// Nebula traffic itself. A tun device needs CAP_NET_ADMIN.
	TunDisabled bool
	// TunDevice is the tun interface name. Default: chosen by Nebula.
	TunDevice string
	// MTU of the tun device. Default: Nebula's (1300).
	MTU int

	// Firewall is the Nebula firewall. Default: AllowAll().
	Firewall *Firewall

	// Logger receives Nebula's logs. Default: stderr at warning level.
	Logger *slog.Logger

	// Routes are static Ergo routes over Nebula, added when it comes up and
	// removed when it goes down.
	Routes []Route

	// Authority makes this node a signer: it issues certificates to the nodes
	// that enroll with it and publishes the membership to MembershipEvent.
	Authority *AuthorityOptions

	// Enrollment makes this node obtain its certificate from a signer.
	Enrollment *Enrollment

	// newPlane replaces the Nebula data plane in tests.
	newPlane func(Options) plane
}

// Lighthouse is a stable, reachable Nebula node used for discovery and as a
// relay.
type Lighthouse struct {
	// Node is the lighthouse's Ergo node name, if it is an Ergo node. A signer
	// reserves Addr for it.
	Node gen.Atom
	// Addr is the lighthouse's Nebula address, e.g. "100.64.0.1".
	Addr string
	// Underlay are its reachable "host:port" UDP addresses, e.g.
	// "hub.example.com:4242".
	Underlay []string
}

// Route makes Ergo reach the nodes whose names match Match through a peer's
// Nebula address.
type Route struct {
	// Match is the regular expression node names are matched with, e.g.
	// "packager@.*".
	Match string
	// Host is the peer's Nebula address, e.g. "100.64.0.3".
	Host string
	// Port is the peer's Ergo acceptor port. Default: gen.DefaultPort (11144).
	Port uint16
	// TLS enables TLS for the Ergo connection. Nebula already encrypts the
	// traffic, so this is usually left off.
	TLS bool
	// Cookie overrides the node cookie for this route.
	Cookie string
	// Weight is the static route weight. Default: DefaultRouteWeight.
	Weight int
}

// Enrollment makes the node obtain its certificate from a signer.
type Enrollment struct {
	// Signers are the nodes running an Authority, tried in order. This node may
	// be one of them. They must be reachable over the underlay (registrar or a
	// static route): Nebula is not up before enrollment.
	Signers []gen.Atom
	// Groups are requested for this node (Nebula firewall groups).
	Groups []string
	// ErgoPort is this node's Ergo acceptor port, published to the other
	// members. Default: gen.DefaultPort.
	ErgoPort uint16
	// RouteMembers adds a static Ergo route over Nebula for every other member
	// (signers excepted, they stay on the underlay), so connections between
	// members travel inside Nebula.
	RouteMembers bool
	// RetryInterval is the delay between enrollment attempts. Default: 3s.
	RetryInterval time.Duration
	// RenewBefore is how long before expiry the certificate is renewed.
	// Default: a third of its lifetime.
	RenewBefore time.Duration

	// Renewal is scheduled with a one-shot timer at the renewal time. Timers
	// run on a clock that stops while the host is suspended (or a VM paused),
	// so a long one can fire late - possibly after the certificate expired. A
	// periodic check against the wall clock catches that and renews right away.
	//
	// RenewCheckInterval is how often the check runs. Default: 10 minutes.
	RenewCheckInterval time.Duration
	// RenewCheckSpec runs the check with the node's cron (crontab format, e.g.
	// "0 * * * *") instead of RenewCheckInterval - to run it at fixed times,
	// or to see it in the node's cron schedule. The job is named
	// CronJobRenewCheck. Missed cron runs are skipped, so keep the schedule
	// well inside RenewBefore.
	RenewCheckSpec string

	// now is the wall clock; tests move it to simulate a suspended host.
	now func() time.Time
}

// AuthorityOptions configures the certificate authority a signer node runs.
type AuthorityOptions struct {
	// Network is the network addresses are issued from, e.g. 100.64.0.0/24.
	// Required. The shared address space (100.64.0.0/10) avoids clashing with
	// the private ranges hosts already use.
	Network netip.Prefix

	// Store keeps the CA and the address leases. Default: NewMemoryStore().
	Store Store

	// CAName names a CA created on first start. Default: DefaultCAName.
	CAName string
	// CATTL is the lifetime of a CA created on first start. Default: 10 years.
	CATTL time.Duration
	// CertTTL is the lifetime of issued certificates; members renew them on
	// their own. Default: 30 days.
	CertTTL time.Duration

	// Lighthouses are handed to every member. A lighthouse with a Node gets its
	// Addr reserved for that node.
	Lighthouses []Lighthouse
	// Reserved pins nodes to fixed addresses ("100.64.0.10").
	Reserved map[gen.Atom]string

	// Authorize decides whether a node may enroll and which groups it gets.
	// Default: every node that reached the signer (it passed the Ergo cookie
	// check) is accepted with the groups it asked for.
	Authorize func(req EnrollRequest) (groups []string, err error)
}

// Firewall is the Nebula firewall. Rules are allow rules; everything else is
// dropped.
type Firewall struct {
	Outbound []FirewallRule
	Inbound  []FirewallRule
}

// FirewallRule is one Nebula firewall rule. Host, Group, Groups and CIDR select
// the peer; set exactly one. Group matches a peer holding that group; Groups
// matches a peer holding all of them.
type FirewallRule struct {
	// Port is a port, a range ("1000-2000"), or FirewallAny.
	Port string
	// Proto is "tcp", "udp", "icmp" or FirewallAny.
	Proto  string
	Host   string
	Group  string
	Groups []string
	CIDR   string
}

// AllowAll is the default firewall: any traffic to and from any Nebula host.
func AllowAll() *Firewall {
	any := FirewallRule{Port: FirewallAny, Proto: FirewallAny, Host: FirewallAny}
	return &Firewall{
		Outbound: []FirewallRule{any},
		Inbound:  []FirewallRule{any},
	}
}

func (o Options) hasPKI() bool {
	return len(o.CA) > 0 || len(o.Cert) > 0 || len(o.Key) > 0 ||
		o.CAFile != "" || o.CertFile != "" || o.KeyFile != ""
}

func applyDefaults(o Options) Options {
	if o.ListenHost == "" {
		o.ListenHost = DefaultListenHost
	}
	if o.AmLighthouse && o.ListenPort == 0 {
		o.ListenPort = DefaultLighthousePort
	}
	if o.Firewall == nil {
		o.Firewall = AllowAll()
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})).
			With("component", "nebula")
	}

	routes := make([]Route, len(o.Routes))
	for i, r := range o.Routes {
		if r.Port == 0 {
			r.Port = gen.DefaultPort
		}
		if r.Weight == 0 {
			r.Weight = DefaultRouteWeight
		}
		routes[i] = r
	}
	o.Routes = routes

	if o.Enrollment != nil {
		e := *o.Enrollment
		e.Signers = append([]gen.Atom(nil), e.Signers...)
		if e.ErgoPort == 0 {
			e.ErgoPort = gen.DefaultPort
		}
		if e.RetryInterval <= 0 {
			e.RetryInterval = DefaultRetryInterval
		}
		if e.RenewCheckInterval <= 0 {
			e.RenewCheckInterval = DefaultRenewCheckInterval
		}
		if e.now == nil {
			e.now = time.Now
		}
		o.Enrollment = &e
	}

	if o.Authority != nil {
		a := *o.Authority
		if a.Store == nil {
			a.Store = NewMemoryStore()
		}
		if a.CAName == "" {
			a.CAName = DefaultCAName
		}
		if a.CATTL <= 0 {
			a.CATTL = DefaultCATTL
		}
		if a.CertTTL <= 0 {
			a.CertTTL = DefaultCertTTL
		}
		o.Authority = &a
	}

	if o.newPlane == nil {
		o.newPlane = newEngine
	}
	return o
}

func validate(o Options) error {
	if o.Enrollment != nil {
		if len(o.Enrollment.Signers) == 0 {
			return errors.New("nebula: Enrollment.Signers is empty")
		}
		if o.hasPKI() {
			return errors.New("nebula: configure either the PKI or Enrollment, not both")
		}
	} else if o.hasPKI() == false {
		return errors.New("nebula: no PKI configured and no Enrollment")
	}
	if o.Authority != nil && o.Authority.Network.IsValid() == false {
		return errors.New("nebula: Authority.Network is required")
	}
	for _, lh := range o.Lighthouses {
		if lh.Addr == "" || len(lh.Underlay) == 0 {
			return fmt.Errorf("nebula: lighthouse %q needs a Nebula address and an underlay address", lh.Addr)
		}
	}
	return nil
}
