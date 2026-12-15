package nebula

import (
	"bytes"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"ergo.services/ergo/gen"
	"github.com/slackhq/nebula/cert"
)

// newAuthority builds the certificate authority a signer runs from its
// (defaulted) options. It loads the CA from the store, or creates one if the
// store has none, and the address leases. Only the signer actor uses it.
func newAuthority(options AuthorityOptions) (*authority, error) {
	if options.Network.IsValid() == false {
		return nil, errors.New("nebula authority: Network is required")
	}
	options.Network = options.Network.Masked()

	a := &authority{
		options:  options,
		reserved: make(map[gen.Atom]netip.Addr),
	}
	for node, addr := range options.Reserved {
		if err := a.reserve(node, addr); err != nil {
			return nil, err
		}
	}
	for _, lh := range options.Lighthouses {
		if lh.Node == "" {
			continue
		}
		if err := a.reserve(lh.Node, lh.Addr); err != nil {
			return nil, err
		}
	}

	if err := a.loadCA(); err != nil {
		return nil, err
	}
	leases, err := options.Store.LoadLeases()
	if err != nil {
		return nil, err
	}
	a.leases = leases
	return a, nil
}

type authority struct {
	options  AuthorityOptions
	cas      []CA
	trust    []byte
	reserved map[gen.Atom]netip.Addr
	leases   []Lease
}

func (a *authority) Enroll(req EnrollRequest) (Credentials, error) {
	groups := req.Groups
	if a.options.Authorize != nil {
		g, err := a.options.Authorize(req)
		if err != nil {
			return Credentials{}, err
		}
		groups = g
	}

	addr, err := a.addressFor(req.Node)
	if err != nil {
		return Credentials{}, err
	}
	prefix := netip.PrefixFrom(addr, a.options.Network.Bits())

	signing := a.cas[0]
	c, err := signPublicKey(signing.Cert, signing.Key, string(req.Node), prefix, groups, req.PublicKey, a.options.CertTTL)
	if err != nil {
		return Credentials{}, err
	}
	certPEM, err := c.MarshalPEM()
	if err != nil {
		return Credentials{}, fmt.Errorf("nebula authority: %w", err)
	}

	lease := Lease{
		Node:     req.Node,
		Addr:     prefix.String(),
		Groups:   groups,
		ErgoPort: req.ErgoPort,
		NotAfter: c.NotAfter(),
	}
	if err := a.options.Store.SaveLease(lease); err != nil {
		return Credentials{}, fmt.Errorf("nebula authority: save lease: %w", err)
	}
	a.leases = upsertLease(a.leases, lease)

	return Credentials{
		Node:        req.Node,
		Addr:        prefix.String(),
		Groups:      groups,
		Cert:        certPEM,
		Trust:       a.trust,
		Lighthouses: slices.Clone(a.options.Lighthouses),
		NotBefore:   c.NotBefore(),
		NotAfter:    c.NotAfter(),
	}, nil
}

func (a *authority) Membership() Membership {
	m := Membership{
		Trust:       a.trust,
		Lighthouses: slices.Clone(a.options.Lighthouses),
	}
	for _, l := range a.leases {
		m.Members = append(m.Members, Member{
			Node:     l.Node,
			Addr:     l.Addr,
			Groups:   l.Groups,
			ErgoPort: l.ErgoPort,
		})
	}
	slices.SortFunc(m.Members, func(x, y Member) int {
		if x.Node < y.Node {
			return -1
		}
		if x.Node > y.Node {
			return 1
		}
		return 0
	})
	return m
}

func (a *authority) reserve(node gen.Atom, addr string) error {
	ip, err := netip.ParseAddr(bareAddr(addr))
	if err != nil {
		return fmt.Errorf("nebula authority: reserved address %q for %s: %w", addr, node, err)
	}
	if a.options.Network.Contains(ip) == false {
		return fmt.Errorf("nebula authority: reserved address %s for %s is outside %s", ip, node, a.options.Network)
	}
	if other, taken := a.reservedBy(ip); taken && other != node {
		return fmt.Errorf("nebula authority: %s is reserved for both %s and %s", ip, other, node)
	}
	a.reserved[node] = ip
	return nil
}

func (a *authority) reservedBy(ip netip.Addr) (gen.Atom, bool) {
	for node, r := range a.reserved {
		if r == ip {
			return node, true
		}
	}
	return "", false
}

// addressFor returns the node's reserved address, else its leased one, else
// the lowest free address in the network.
func (a *authority) addressFor(node gen.Atom) (netip.Addr, error) {
	if ip, ok := a.reserved[node]; ok {
		return ip, nil
	}
	used := make(map[netip.Addr]bool)
	for _, ip := range a.reserved {
		used[ip] = true
	}
	for _, l := range a.leases {
		p, err := netip.ParsePrefix(l.Addr)
		if err != nil {
			continue
		}
		if l.Node == node && a.options.Network.Contains(p.Addr()) && used[p.Addr()] == false {
			return p.Addr(), nil
		}
		used[p.Addr()] = true
	}

	network := a.options.Network
	// Skip the network address; stop before the broadcast address.
	for ip := network.Addr().Next(); network.Contains(ip); ip = ip.Next() {
		if network.Contains(ip.Next()) == false {
			break
		}
		if used[ip] == false {
			return ip, nil
		}
	}
	return netip.Addr{}, fmt.Errorf("nebula authority: no free address left in %s", network)
}

func (a *authority) loadCA() error {
	cas, err := a.options.Store.LoadCAs()
	if err != nil {
		return err
	}
	if len(cas) == 0 {
		certPEM, keyPEM, err := NewCA(a.options.CAName, []netip.Prefix{a.options.Network}, a.options.CATTL)
		if err != nil {
			return err
		}
		cas = []CA{{Cert: certPEM, Key: keyPEM}}
		if err := a.options.Store.SaveCAs(cas); err != nil {
			return fmt.Errorf("nebula authority: save ca: %w", err)
		}
	}
	if len(cas[0].Key) == 0 {
		return errors.New("nebula authority: the first CA in the store has no signing key")
	}
	ca, _, err := cert.UnmarshalCertificateFromPEM(cas[0].Cert)
	if err != nil {
		return fmt.Errorf("nebula authority: parse ca: %w", err)
	}
	if time.Now().After(ca.NotAfter()) {
		return fmt.Errorf("nebula authority: ca %q expired on %s", ca.Name(), ca.NotAfter())
	}

	var trust bytes.Buffer
	for _, c := range cas {
		trust.Write(c.Cert)
	}
	a.cas = cas
	a.trust = trust.Bytes()
	return nil
}
