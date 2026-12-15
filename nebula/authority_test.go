package nebula

import (
	"errors"
	"net/netip"
	"testing"

	"ergo.services/ergo/gen"
	"github.com/slackhq/nebula/cert"
)

func enrollReq(t *testing.T, node gen.Atom, groups ...string) EnrollRequest {
	t.Helper()
	pub, _, err := NewHostKey()
	if err != nil {
		t.Fatal(err)
	}
	return EnrollRequest{Node: node, PublicKey: pub, Groups: groups, ErgoPort: 15000}
}

func mustAuthority(t *testing.T, o AuthorityOptions) *authority {
	t.Helper()
	a, err := newAuthority(*applyDefaults(Options{Authority: &o}).Authority)
	if err != nil {
		t.Fatalf("newAuthority: %s", err)
	}
	return a
}

// The issued certificate is what Nebula will present: it has to be signed by
// the trust bundle members get, carry the node name and the leased address,
// and be bound to the public key the node sent (its private key never moved).
func TestAuthority_IssuesVerifiableCredentials(t *testing.T) {
	a := mustAuthority(t, AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24")})
	req := enrollReq(t, "pub@host", "media")

	creds, err := a.Enroll(req)
	if err != nil {
		t.Fatalf("Enroll: %s", err)
	}
	c, _, err := cert.UnmarshalCertificateFromPEM(creds.Cert)
	if err != nil {
		t.Fatal(err)
	}
	ca, _, err := cert.UnmarshalCertificateFromPEM(creds.Trust)
	if err != nil {
		t.Fatal(err)
	}
	if c.CheckSignature(ca.PublicKey()) == false {
		t.Error("certificate not signed by the trust bundle")
	}
	if c.Name() != "pub@host" || c.Networks()[0].String() != creds.Addr || creds.Addr != "100.64.0.1/24" {
		t.Errorf("cert %s %v, creds addr %s", c.Name(), c.Networks(), creds.Addr)
	}
	if string(c.PublicKey()) != string(req.PublicKey) {
		t.Error("certificate is not bound to the requested public key")
	}
	if creds.NotAfter.IsZero() || creds.NotBefore.IsZero() {
		t.Errorf("credentials incomplete: %+v", creds)
	}
}

// Addresses are stable per node (renewal keeps them), unique across nodes,
// and never the reserved ones.
func TestAuthority_AddressAllocation(t *testing.T) {
	a := mustAuthority(t, AuthorityOptions{
		Network:     netip.MustParsePrefix("100.64.0.0/29"), // .1 - .6 usable
		Lighthouses: []Lighthouse{{Node: "hub@host", Addr: "100.64.0.1", Underlay: []string{"hub:4242"}}},
		Reserved:    map[gen.Atom]string{"db@host": "100.64.0.2"},
	})

	addr := func(node gen.Atom) string {
		c, err := a.Enroll(enrollReq(t, node))
		if err != nil {
			t.Fatalf("enroll %s: %s", node, err)
		}
		return c.Addr
	}
	if got := addr("hub@host"); got != "100.64.0.1/29" {
		t.Errorf("lighthouse got %s, want its reserved address", got)
	}
	if got := addr("db@host"); got != "100.64.0.2/29" {
		t.Errorf("reserved node got %s", got)
	}
	first := addr("a@host")
	if first != "100.64.0.3/29" {
		t.Errorf("first free address = %s", first)
	}
	if again := addr("a@host"); again != first {
		t.Errorf("renewal moved a@host from %s to %s", first, again)
	}
	addr("b@host") // .4
	addr("c@host") // .5
	addr("d@host") // .6
	if _, err := a.Enroll(enrollReq(t, "e@host")); err == nil {
		t.Error("enrolled past the end of the network (or onto the broadcast address)")
	}

	m := a.Membership()
	if len(m.Members) != 6 || m.Members[0].Node != "a@host" || m.Members[0].ErgoPort != 15000 {
		t.Errorf("membership = %+v", m.Members)
	}
	if len(m.Lighthouses) != 1 || len(m.Trust) == 0 {
		t.Errorf("membership trust/lighthouses missing: %+v", m)
	}
}

func TestAuthority_RejectsBadReservations(t *testing.T) {
	for name, o := range map[string]AuthorityOptions{
		"no network": {},
		"outside network": {
			Network:  netip.MustParsePrefix("100.64.0.0/24"),
			Reserved: map[gen.Atom]string{"a@h": "10.0.0.1"},
		},
		"double booked": {
			Network:     netip.MustParsePrefix("100.64.0.0/24"),
			Reserved:    map[gen.Atom]string{"a@h": "100.64.0.1"},
			Lighthouses: []Lighthouse{{Node: "hub@h", Addr: "100.64.0.1", Underlay: []string{"x:1"}}},
		},
	} {
		if _, err := newAuthority(*applyDefaults(Options{Authority: &o}).Authority); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestAuthority_Authorize(t *testing.T) {
	a := mustAuthority(t, AuthorityOptions{
		Network: netip.MustParsePrefix("100.64.0.0/24"),
		Authorize: func(req EnrollRequest) ([]string, error) {
			if req.Node == "evil@host" {
				return nil, errors.New("not allowed")
			}
			return []string{"granted"}, nil
		},
	})
	if _, err := a.Enroll(enrollReq(t, "evil@host")); err == nil {
		t.Error("Authorize veto ignored")
	}
	creds, err := a.Enroll(enrollReq(t, "good@host", "asked"))
	if err != nil || len(creds.Groups) != 1 || creds.Groups[0] != "granted" {
		t.Errorf("groups = %v, %v; want the authorized ones", creds.Groups, err)
	}
}

// With a file store a restarted signer keeps its CA (members keep trusting it)
// and its leases (nodes keep their addresses).
func TestAuthority_FileStoreSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	open := func() *authority {
		store, err := NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		return mustAuthority(t, AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24"), Store: store})
	}

	first := open()
	c1, err := first.Enroll(enrollReq(t, "a@host"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Enroll(enrollReq(t, "b@host")); err != nil {
		t.Fatal(err)
	}

	second := open()
	if string(second.Membership().Trust) != string(first.Membership().Trust) {
		t.Error("restarted signer created a new CA")
	}
	c2, err := second.Enroll(enrollReq(t, "a@host"))
	if err != nil {
		t.Fatal(err)
	}
	if c2.Addr != c1.Addr {
		t.Errorf("a@host moved from %s to %s across a restart", c1.Addr, c2.Addr)
	}
	if len(second.Membership().Members) != 2 {
		t.Errorf("leases lost: %+v", second.Membership().Members)
	}
}
