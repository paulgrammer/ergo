package nebula

import (
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

func freePort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

type cluster struct {
	t          *testing.T
	signer     gen.Atom
	signerPort uint16
	suffix     string
}

func newCluster(t *testing.T) *cluster {
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	return &cluster{t: t, signer: gen.Atom("signer" + suffix + "@localhost"), signerPort: freePort(t), suffix: suffix}
}

func (c *cluster) start(name gen.Atom, port uint16, options Options) gen.Node {
	c.t.Helper()
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Network.Cookie = "nebula-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		c.t.Fatalf("start %s: %s", name, err)
	}
	c.t.Cleanup(node.Stop)
	if name != c.signer {
		// The underlay route to the signer: enrollment cannot use Nebula.
		route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: c.signerPort}}
		if err := node.Network().AddRoute(memberMatch(c.signer), route, 10); err != nil {
			c.t.Fatal(err)
		}
	}
	return node
}

func (c *cluster) memberName(name string) gen.Atom {
	return gen.Atom(name + c.suffix + "@localhost")
}

func (c *cluster) member(name string, port uint16, f *fakePlane) gen.Node {
	o := Options{
		Enrollment: &Enrollment{
			Signers:       []gen.Atom{c.signer},
			ErgoPort:      port,
			RouteMembers:  true,
			RetryInterval: 100 * time.Millisecond,
		},
	}
	f.install(&o)
	return c.start(c.memberName(name), port, o)
}

// The full lifecycle over real Ergo connections: a signer that enrolls itself,
// members that enroll remotely, renewal before expiry, and routes between
// members that follow the membership the signer publishes.
func TestEnrollment_Cluster(t *testing.T) {
	c := newCluster(t)
	signerPlane := newFakePlane()
	so := Options{
		Authority: &AuthorityOptions{
			Network: netip.MustParsePrefix("100.64.0.0/24"),
			CertTTL: 3 * time.Second, // renewal after ~2s
			// Fixed addresses keep the assertions independent of the order in
			// which the members manage to enroll.
			Reserved: map[gen.Atom]string{
				c.signer:            "100.64.0.1",
				c.memberName("m1-"): "100.64.0.2",
				c.memberName("m2-"): "100.64.0.3",
			},
		},
		Enrollment: &Enrollment{
			Signers:       []gen.Atom{c.signer},
			RetryInterval: 100 * time.Millisecond,
		},
	}
	signerPlane.install(&so)
	c.start(c.signer, c.signerPort, so)

	b1, b2 := newFakePlane(), newFakePlane()
	p1, p2 := freePort(t), freePort(t)
	m1 := c.member("m1-", p1, b1)
	m2 := c.member("m2-", p2, b2)

	for _, b := range []*fakePlane{signerPlane, b1, b2} {
		eventually(t, "every node enrolled and started", func() bool {
			starts, _, _ := b.counts()
			return starts == 1
		})
	}

	// m1 routes to m2 over its Nebula address (and the other way round), but
	// keeps reaching the signer over the underlay.
	eventually(t, "member routes", func() bool {
		routes, _ := m1.Network().Route(m2.Name())
		return len(routes) == 1 && routes[0].Route.Host == "100.64.0.3" && routes[0].Route.Port == p2
	})
	eventually(t, "member routes back", func() bool {
		routes, _ := m2.Network().Route(m1.Name())
		return len(routes) == 1 && routes[0].Route.Host == "100.64.0.2" && routes[0].Route.Port == p1
	})
	if routes, _ := m1.Network().Route(c.signer); len(routes) != 1 || routes[0].Route.Host != "localhost" {
		t.Errorf("the signer route moved off the underlay: %+v", routes)
	}

	// Lookup reaches another node's tunnel actor across the network. (Not m2:
	// Ergo now dials it at its Nebula address, which a fake data plane lacks.)
	pid, events := spawnProbe(t, m1)
	next(t, events)
	got := run(t, m1, pid, func(p gen.Process) any {
		info, err := Lookup(p, c.signer)
		if err != nil {
			return err
		}
		return info
	})
	if info, ok := got.(Info); ok == false || info.Name != string(c.signer) ||
		info.State != StateUp || info.Addrs[0] != "100.64.0.1/24" {
		t.Errorf("Lookup(signer) = %v", got)
	}

	// Renewal: credentials are applied again in place, without a restart.
	eventually(t, "renewal", func() bool { return b1.appliedCount() >= 2 })
	if starts, _, _ := b1.counts(); starts != 1 {
		t.Errorf("renewal restarted the data plane (%d starts)", starts)
	}
}

// A node may only enroll as itself: the signer checks the claimed node against
// the node the request arrived from.
func TestEnrollment_RejectsImpersonation(t *testing.T) {
	c := newCluster(t)
	so := configured(t, newFakePlane())
	so.Authority = &AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24")}
	c.start(c.signer, c.signerPort, so)
	m := c.start(gen.Atom("plain"+c.suffix+"@localhost"), freePort(t), configured(t, newFakePlane()))

	pid, events := spawnProbe(t, m)
	next(t, events)
	got := run(t, m, pid, func(p gen.Process) any {
		v, err := p.Call(gen.ProcessID{Name: nameSigner, Node: c.signer},
			EnrollRequest{Node: "victim@localhost", PublicKey: make([]byte, 32)})
		if err != nil {
			return err
		}
		return v
	})
	resp, ok := got.(EnrollResponse)
	if ok == false || resp.Error == "" {
		t.Fatalf("impersonation accepted: %v", got)
	}
}
