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
	cas      []CA     // the first one signs
	prints   []string // the fingerprints of cas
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
	unsafe, err := a.unsafeNetworks(req)
	if err != nil {
		return Credentials{}, err
	}

	addr, err := a.addressFor(req.Node)
	if err != nil {
		return Credentials{}, err
	}
	prefix := netip.PrefixFrom(addr, a.options.Network.Bits())

	signing := a.cas[0]
	c, err := signPublicKey(signing.Cert, signing.Key, string(req.Node), prefix, groups, unsafe, req.PublicKey, a.options.CertTTL)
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
		Issuer:   a.prints[0],
		Unsafe:   prefixStrings(unsafe),
	}
	if err := a.options.Store.SaveLease(lease); err != nil {
		return Credentials{}, fmt.Errorf("nebula authority: save lease: %w", err)
	}
	a.leases = upsertLease(a.leases, lease)

	return Credentials{
		Node:        req.Node,
		Addr:        prefix.String(),
		Groups:      groups,
		Unsafe:      prefixStrings(unsafe),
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
		Signing:     a.prints[0],
	}
	for _, l := range a.leases {
		m.Members = append(m.Members, Member{
			Node:     l.Node,
			Addr:     l.Addr,
			Groups:   l.Groups,
			ErgoPort: l.ErgoPort,
			Unsafe:   l.Unsafe,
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

// unsafeNetworks checks the networks a gateway asks to route for: each must
// lie within AuthorityOptions.UnsafeNetworks, and must not overlap the Nebula
// network.
func (a *authority) unsafeNetworks(req EnrollRequest) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, s := range req.UnsafeNetworks {
		n, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("nebula authority: unsafe network %q: %w", s, err)
		}
		n = n.Masked()
		if n.Overlaps(a.options.Network) {
			return nil, fmt.Errorf("nebula authority: unsafe network %s overlaps the Nebula network %s", n, a.options.Network)
		}
		allowed := slices.ContainsFunc(a.options.UnsafeNetworks, func(p netip.Prefix) bool {
			return p.Bits() <= n.Bits() && p.Contains(n.Addr())
		})
		if allowed == false {
			return nil, fmt.Errorf("nebula authority: %s may not route for %s: not within AuthorityOptions.UnsafeNetworks", req.Node, n)
		}
		out = append(out, n)
	}
	return out, nil
}

func prefixStrings(in []netip.Prefix) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, p := range in {
		out[i] = p.String()
	}
	return out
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
		// A signer that was down when a staged CA should have taken over:
		// promote it now rather than refuse to start.
		for i, c := range cas {
			if i > 0 && c.ActivateAt.IsZero() == false {
				c.ActivateAt = time.Time{}
				cas = slices.Insert(slices.Delete(cas, i, i+1), 0, c)
				if err := a.options.Store.SaveCAs(cas); err != nil {
					return fmt.Errorf("nebula authority: save ca: %w", err)
				}
				return a.use(cas)
			}
		}
		return fmt.Errorf("nebula authority: ca %q expired on %s", ca.Name(), ca.NotAfter())
	}

	return a.use(cas)
}

// use makes cas the authority's CAs: the first signs, all are trusted.
func (a *authority) use(cas []CA) error {
	var trust bytes.Buffer
	prints := make([]string, 0, len(cas))
	for _, c := range cas {
		fp, err := fingerprint(c.Cert)
		if err != nil {
			return err
		}
		prints = append(prints, fp)
		trust.Write(c.Cert)
	}
	a.cas, a.prints, a.trust = cas, prints, trust.Bytes()
	return nil
}

func fingerprint(certPEM []byte) (string, error) {
	c, _, err := cert.UnmarshalCertificateFromPEM(certPEM)
	if err != nil {
		return "", fmt.Errorf("nebula authority: parse ca: %w", err)
	}
	return c.Fingerprint()
}

// Rotation steps, as rotate reports them.
const (
	rotateStaged   = "staged"
	rotatePromoted = "promoted"
	rotateRetired  = "retired"
)

// rotate takes the next step of a CA rotation that is due at now, if any,
// and saves it to the store. See CARotation.
func (a *authority) rotate(now time.Time) (string, error) {
	r := a.options.Rotation
	if r == nil {
		return "", nil
	}
	cas := slices.Clone(a.cas)

	// Promote a staged CA whose time has come.
	for i, c := range cas {
		if i == 0 || c.ActivateAt.IsZero() || now.Before(c.ActivateAt) {
			continue
		}
		c.ActivateAt, c.SigningSince = time.Time{}, now
		cas = slices.Delete(cas, i, i+1)
		cas = slices.Insert(cas, 0, c)
		return rotatePromoted, a.save(cas)
	}

	// Retire an old CA nothing unexpired was signed by - and not before Stage
	// has passed since the promotion, so members that renewed have had the time
	// to re-handshake their tunnels with the new certificates. Until then a
	// tunnel may still run on an old one, and Nebula drops it when its CA
	// leaves the trust bundle.
	if since := cas[0].SigningSince; !since.IsZero() && now.Before(since.Add(r.Stage)) {
		return "", nil
	}
	for i := 1; i < len(cas); i++ {
		if cas[i].ActivateAt.IsZero() == false {
			continue // staged, not old
		}
		if a.inUse(a.prints[i], now) {
			continue
		}
		cas = slices.Delete(cas, i, i+1)
		return rotateRetired, a.save(cas)
	}

	// Stage a new CA when the signing one gets close to expiring.
	for _, c := range cas[1:] {
		if c.ActivateAt.IsZero() == false {
			return "", nil // one is staged already
		}
	}
	signing, _, err := cert.UnmarshalCertificateFromPEM(cas[0].Cert)
	if err != nil {
		return "", fmt.Errorf("nebula authority: parse ca: %w", err)
	}
	if signing.NotAfter().Sub(now) > r.Before {
		return "", nil
	}
	name := fmt.Sprintf("%s %s", a.options.CAName, now.UTC().Format("2006-01-02T15:04Z"))
	// Valid from now, and for CATTL from the time the rotation runs at (the
	// same moment, except in tests that move the clock).
	notBefore := time.Now()
	if now.Before(notBefore) {
		notBefore = now
	}
	certPEM, keyPEM, err := newCA(name, []netip.Prefix{a.options.Network}, notBefore, now.Add(a.options.CATTL))
	if err != nil {
		return "", err
	}
	cas = append(cas, CA{Cert: certPEM, Key: keyPEM, ActivateAt: now.Add(r.Stage)})
	return rotateStaged, a.save(cas)
}

// inUse reports whether an unexpired certificate from the CA with this
// fingerprint is still out there. A lease from before leases recorded their
// issuer counts as from any CA.
func (a *authority) inUse(print string, now time.Time) bool {
	for _, l := range a.leases {
		if (l.Issuer == print || l.Issuer == "") && l.NotAfter.After(now) {
			return true
		}
	}
	return false
}

func (a *authority) save(cas []CA) error {
	if err := a.options.Store.SaveCAs(cas); err != nil {
		return fmt.Errorf("nebula authority: save ca: %w", err)
	}
	return a.use(cas)
}

// rotation describes a rotation in progress, for inspection.
func (a *authority) rotation(now time.Time) map[string]string {
	m := map[string]string{"ca_signing": a.prints[0], "ca_trusted": fmt.Sprintf("%d", len(a.cas))}
	if c, _, err := cert.UnmarshalCertificateFromPEM(a.cas[0].Cert); err == nil {
		m["ca_not_after"] = c.NotAfter().Format(time.RFC3339)
	}
	for i, c := range a.cas {
		if i > 0 && c.ActivateAt.IsZero() == false {
			m["ca_staged_signs_at"] = c.ActivateAt.Format(time.RFC3339)
		}
	}
	old := 0
	for _, l := range a.leases {
		if l.Issuer != a.prints[0] && l.NotAfter.After(now) {
			old++
		}
	}
	m["certs_from_old_ca"] = fmt.Sprintf("%d", old)
	return m
}
