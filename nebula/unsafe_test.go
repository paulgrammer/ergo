package nebula

import (
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/slackhq/nebula/cert"
)

// The signer signs a gateway's unsafe networks into its certificate and
// publishes them, but only within AuthorityOptions.UnsafeNetworks.
func TestUnsafe_Authority(t *testing.T) {
	a := mustAuthority(t, AuthorityOptions{
		Network:        netip.MustParsePrefix("100.64.0.0/24"),
		UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("192.168.0.0/16")},
	})

	req := enrollReq(t, "gw@site")
	req.UnsafeNetworks = []string{"192.168.100.7/24"} // masked on the way in
	creds, err := a.Enroll(req)
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := cert.UnmarshalCertificateFromPEM(creds.Cert)
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.Prefix{netip.MustParsePrefix("192.168.100.0/24")}
	if reflect.DeepEqual(c.UnsafeNetworks(), want) == false {
		t.Errorf("certificate unsafe networks %v, want %v", c.UnsafeNetworks(), want)
	}
	if reflect.DeepEqual(creds.Unsafe, []string{"192.168.100.0/24"}) == false {
		t.Errorf("credentials unsafe networks %v", creds.Unsafe)
	}
	m := a.Membership()
	if len(m.Members) != 1 || reflect.DeepEqual(m.Members[0].Unsafe, []string{"192.168.100.0/24"}) == false {
		t.Errorf("membership: %+v", m.Members)
	}

	for name, network := range map[string]string{
		"outside the allowed networks": "10.10.0.0/24",
		"wider than allowed":           "192.0.0.0/8",
		"the Nebula network":           "100.64.0.0/25",
		"not a network":                "nope",
	} {
		req := enrollReq(t, "bad@site")
		req.UnsafeNetworks = []string{network}
		if _, err := a.Enroll(req); err == nil {
			t.Errorf("%s: %s accepted", name, network)
		}
	}

	// No allowed networks, no gateways.
	none := mustAuthority(t, AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24")})
	if _, err := none.Enroll(req); err == nil || strings.Contains(err.Error(), "UnsafeNetworks") == false {
		t.Errorf("gateway accepted without AuthorityOptions.UnsafeNetworks: %v", err)
	}
}

// Each unsafe network is routed through every member that is a gateway to it,
// except networks this node is a gateway to itself.
func TestUnsafe_RoutesFromMembership(t *testing.T) {
	m := Membership{Members: []Member{
		{Node: "self@a", Addr: "100.64.0.2/24", Unsafe: []string{"10.1.0.0/24"}},
		{Node: "b@b", Addr: "100.64.0.4/24", Unsafe: []string{"10.2.0.0/24"}},
		{Node: "c@c", Addr: "100.64.0.3/24", Unsafe: []string{"10.2.0.0/24", "10.3.0.0/24"}},
		{Node: "d@d", Addr: "100.64.0.5/24", Unsafe: []string{"10.1.0.0/24"}},
		{Node: "e@e", Addr: "100.64.0.6/24"},
	}}
	got := unsafeRoutes("self@a", m)
	want := []UnsafeRoute{
		{Route: "10.2.0.0/24", Via: []string{"100.64.0.3", "100.64.0.4"}},
		{Route: "10.3.0.0/24", Via: []string{"100.64.0.3"}},
	}
	if reflect.DeepEqual(got, want) == false {
		t.Errorf("routes\n got %+v\nwant %+v", got, want)
	}
}

func TestRender_UnsafeRoutes(t *testing.T) {
	m := renderMap(t, Options{UnsafeRoutes: []UnsafeRoute{
		{Route: "10.2.0.0/24", Via: []string{"100.64.0.3/24"}, MTU: 1300},
		{Route: "10.3.0.0/24", Via: []string{"100.64.0.3", "100.64.0.4"}, Metric: 5},
	}})
	routes, _ := get(m, "tun", "unsafe_routes").([]any)
	if len(routes) != 2 {
		t.Fatalf("unsafe_routes: %v", get(m, "tun", "unsafe_routes"))
	}
	one := routes[0].(map[string]any)
	if one["route"] != "10.2.0.0/24" || one["via"] != "100.64.0.3" || one["mtu"] != 1300 {
		t.Errorf("single gateway: %v", one)
	}
	two := routes[1].(map[string]any)
	via, _ := two["via"].([]any)
	if len(via) != 2 || via[1].(map[string]any)["gateway"] != "100.64.0.4" || two["metric"] != 5 {
		t.Errorf("several gateways: %v", two)
	}

	// The default firewall lets a gateway forward both ways: inbound rules
	// cover the unsafe networks as destinations, outbound ones as sources.
	in, _ := get(m, "firewall", "inbound").([]any)
	if len(in) != 1 || in[0].(map[string]any)["local_cidr"] != "any" {
		t.Errorf("inbound: %v", in)
	}
	out, _ := get(m, "firewall", "outbound").([]any)
	if len(out) != 1 || out[0].(map[string]any)["local_cidr"] != "any" {
		t.Errorf("outbound: %v", out)
	}

	if m := renderMap(t, Options{TunDisabled: true, UnsafeRoutes: []UnsafeRoute{{Route: "10.2.0.0/24", Via: []string{"100.64.0.3"}}}}); get(m, "tun", "unsafe_routes") != nil {
		t.Error("unsafe routes rendered without a tun device")
	}
}

func TestUnsafe_Validation(t *testing.T) {
	enroll := &Enrollment{Signers: []gen.Atom{"s@h"}}
	for name, o := range map[string]Options{
		"route without gateway": {Enrollment: enroll, UnsafeRoutes: []UnsafeRoute{{Route: "10.0.0.0/24"}}},
		"bad route":             {Enrollment: enroll, UnsafeRoutes: []UnsafeRoute{{Route: "10.0.0.0", Via: []string{"100.64.0.3"}}}},
		"bad gateway":           {Enrollment: enroll, UnsafeRoutes: []UnsafeRoute{{Route: "10.0.0.0/24", Via: []string{"gw"}}}},
		"allowed overlaps": {Enrollment: enroll, Authority: &AuthorityOptions{
			Network: netip.MustParsePrefix("100.64.0.0/24"), UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("100.64.0.0/16")}}},
	} {
		if err := validate(applyDefaults(o)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Over real Ergo connections: a gateway enrolls with its unsafe network, and a
// member with RouteUnsafe reloads Nebula with a route through it.
func TestUnsafe_MemberRoutesThroughGateway(t *testing.T) {
	c := newCluster(t)
	so := Options{
		Authority: &AuthorityOptions{
			Network:        netip.MustParsePrefix("100.64.0.0/24"),
			UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("192.168.100.0/24")},
			Reserved:       map[gen.Atom]string{c.signer: "100.64.0.1", c.memberName("gw-"): "100.64.0.9"},
		},
		Enrollment: &Enrollment{Signers: []gen.Atom{c.signer}, RetryInterval: 100 * time.Millisecond},
	}
	newFakePlane().install(&so)
	c.start(c.signer, c.signerPort, so)

	member := newFakePlane()
	mo := Options{Enrollment: &Enrollment{Signers: []gen.Atom{c.signer}, RouteUnsafe: true, RetryInterval: 100 * time.Millisecond}}
	member.install(&mo)
	c.start(c.memberName("m-"), freePort(t), mo)
	eventually(t, "member up", func() bool { s, _, _ := member.counts(); return s == 1 })

	gateway := newFakePlane()
	gwPort := freePort(t)
	gwo := Options{Enrollment: &Enrollment{
		Signers: []gen.Atom{c.signer}, ErgoPort: gwPort, RetryInterval: 100 * time.Millisecond,
		UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("192.168.100.0/24")},
	}}
	gateway.install(&gwo)
	c.start(c.memberName("gw-"), gwPort, gwo)

	want := []UnsafeRoute{{Route: "192.168.100.0/24", Via: []string{"100.64.0.9"}}}
	eventually(t, "route through the gateway", func() bool {
		last := member.lastApplied()
		return reflect.DeepEqual(last.UnsafeRoutes, want)
	})
	if s, _, _ := member.counts(); s != 1 {
		t.Errorf("the new route restarted the data plane (%d starts)", s)
	}
	if got := gateway.lastApplied().Unsafe; reflect.DeepEqual(got, []string{"192.168.100.0/24"}) == false {
		t.Errorf("gateway credentials: %v", got)
	}
}
