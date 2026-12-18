package nebula

import (
	"errors"
	"time"

	"ergo.services/ergo/gen"
)

// ErrNotRunning is returned by the helpers when the application is not running
// on the target node.
var ErrNotRunning = errors.New("nebula: application is not running")

// State is the Nebula data plane state of a node.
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

// Info is a node's view of its Nebula endpoint. It crosses the wire (Lookup
// asks a remote node for its Info), so every field is EDF-encodable.
type Info struct {
	// Node is the Ergo node.
	Node gen.Atom
	// Name is the certificate name.
	Name string
	// Addrs are this host's Nebula addresses in CIDR form, e.g. "100.64.0.2/24".
	Addrs []string
	// Groups are the certificate's groups.
	Groups []string
	// Unsafe are the non-Nebula networks the certificate makes this host a
	// gateway for, e.g. "10.244.1.0/24".
	Unsafe []string
	// State is whether the data plane is up.
	State State
	// Since is when State last changed.
	Since time.Time
}

// Peer is one remote host the node holds a Nebula tunnel to.
type Peer struct {
	// Name is the peer's certificate name.
	Name string
	// Addrs are the peer's Nebula addresses.
	Addrs []string
	// Groups are the peer's certificate groups.
	Groups []string
	// Remote is the underlay address the tunnel currently uses ("ip:port"). It is
	// empty when the tunnel runs through a relay.
	Remote string
	// Relayed is true when there is no direct underlay path and traffic goes
	// through a relay.
	Relayed bool
}

// MessageUp is published to EventName when the data plane comes up, and again
// when new credentials are applied.
type MessageUp struct {
	Info Info
}

// MessageDown is published to EventName when the data plane goes down while
// the application keeps running (it is about to be restarted).
type MessageDown struct {
	Info   Info
	Reason string
}

// EnrollRequest asks a signer for a certificate.
type EnrollRequest struct {
	// Node is the requesting node. The signer rejects a request whose Node
	// differs from the node it actually came from.
	Node gen.Atom
	// PublicKey is the X25519 key the certificate is issued for.
	PublicKey []byte
	// Groups are the groups the node asks for. The authority may change them.
	Groups []string
	// ErgoPort is the node's Ergo acceptor port, published to the other members
	// so they can route to it over Nebula.
	ErgoPort uint16
	// UnsafeNetworks are non-Nebula networks ("192.168.100.0/24") the node
	// asks to be a gateway for. Each must lie within the signer's
	// AuthorityOptions.UnsafeNetworks.
	UnsafeNetworks []string
}

// EnrollResponse is the signer's reply. Error is set when enrollment failed.
type EnrollResponse struct {
	Credentials Credentials
	Error       string
}

// Credentials are everything a node needs to join: its certificate, the
// trusted CAs and the lighthouses.
type Credentials struct {
	Node gen.Atom
	// Addr is the address issued to the node, in CIDR form.
	Addr   string
	Groups []string
	// Unsafe are the non-Nebula networks the node is a gateway for, as signed
	// into its certificate.
	Unsafe []string
	// Cert is the node's certificate (PEM).
	Cert []byte
	// Trust is the bundle of trusted CA certificates (PEM).
	Trust       []byte
	Lighthouses []Lighthouse
	NotBefore   time.Time
	NotAfter    time.Time
	// UnsafeRoutes reach other members' unsafe networks through them. They
	// come from the membership (Enrollment.RouteUnsafe), not from the signer's
	// reply.
	UnsafeRoutes []UnsafeRoute
}

// Member is an enrolled node.
type Member struct {
	Node     gen.Atom
	Addr     string
	Groups   []string
	ErgoPort uint16
	// Unsafe are the non-Nebula networks the member is a gateway for.
	Unsafe []string
}

// Membership is published by the signer to MembershipEvent whenever it
// changes: a node enrolls, or the trust bundle or lighthouses change.
type Membership struct {
	Trust       []byte
	Lighthouses []Lighthouse
	Members     []Member
	// Signing is the fingerprint of the CA that signs now. A member whose
	// certificate came from another CA renews: the signer rotated its CA.
	Signing string
}
