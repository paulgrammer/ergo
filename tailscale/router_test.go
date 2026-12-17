package tailscale

import (
	"bufio"
	"fmt"
	"net"
	"net/netip"
	"testing"

	"ergo.services/ergo/gen"
)

// echoServer answers every line with the line, so a test can see where a
// connection ends up.
func echoServer(t *testing.T, prefix string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				s := bufio.NewScanner(c)
				for s.Scan() {
					fmt.Fprintf(c, "%s%s\n", prefix, s.Text())
				}
			}()
		}
	}()
	return l.Addr().String()
}

func roundTrip(t *testing.T, addr, line string) string {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintf(c, "%s\n", line)
	reply, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		t.Fatalf("read from %s: %s", addr, err)
	}
	return reply[:len(reply)-1]
}

func routeTo(t *testing.T, node gen.Node, name gen.Atom) (gen.Route, bool) {
	t.Helper()
	routes, err := node.Network().Route(name)
	if err != nil || len(routes) == 0 {
		return gen.Route{}, false
	}
	return routes[0].Route, true
}

// A peer that says which Ergo node it runs gets a route, through a forwarder
// that reaches its acceptor over the tailnet; it goes when the peer leaves.
func TestRouter_DiscoversAndRoutesPeers(t *testing.T) {
	fake := newFakePlane()
	o := testOptions(fake)
	o.RoutePeers = true
	node := startNode(t, o)
	pid, _ := spawnProbe(t, node)
	eventually(t, "watch", fake.watching)

	// alice's acceptor, as seen over the tailnet.
	acceptor := echoServer(t, "alice:")
	fake.route("100.64.0.2", 15000, acceptor)
	alice := fakePeer(t, fake, "n-alice", "100.64.0.2", identity{Node: "alice@host", Port: 15000})
	stranger := Peer{ID: "n-phone", Hostname: "phone", Addrs: []string{"100.64.0.3"}, Online: true}
	fake.setPeers(alice, stranger)

	eventually(t, "a route to alice", func() bool {
		_, ok := routeTo(t, node, "alice@host")
		return ok
	})
	r, _ := routeTo(t, node, "alice@host")
	if r.Host != "127.0.0.1" {
		t.Fatalf("route = %+v, want a loopback forwarder", r)
	}
	if got := roundTrip(t, fmt.Sprintf("127.0.0.1:%d", r.Port), "hi"); got != "alice:hi" {
		t.Fatalf("through the forwarder: %q", got)
	}

	got := run(t, node, pid, func(p gen.Process) any {
		peers, err := Peers(p)
		if err != nil {
			return err
		}
		return peers
	})
	peers := got.([]Peer)
	if len(peers) != 2 || peers[0].Node != "alice@host" || peers[0].ErgoPort != 15000 || peers[1].Node != "" {
		t.Fatalf("Peers = %+v, want alice identified and the phone not", peers)
	}

	fake.setPeers(stranger)
	eventually(t, "alice's route gone", func() bool {
		_, ok := routeTo(t, node, "alice@host")
		return ok == false
	})
}

// PeerTags limits the peers to the tagged ones.
func TestRouter_PeerTags(t *testing.T) {
	fake := newFakePlane()
	o := testOptions(fake)
	o.RoutePeers = true
	o.PeerTags = []string{"tag:ergo"}
	node := startNode(t, o)
	eventually(t, "watch", fake.watching)

	tagged := fakePeer(t, fake, "n-a", "100.64.0.2", identity{Node: "a@host", Port: 15000}, "tag:ergo")
	untagged := fakePeer(t, fake, "n-b", "100.64.0.3", identity{Node: "b@host", Port: 15000}, "tag:other")
	fake.setPeers(tagged, untagged)

	eventually(t, "a route to a", func() bool {
		_, ok := routeTo(t, node, "a@host")
		return ok
	})
	if _, ok := routeTo(t, node, "b@host"); ok {
		t.Error("untagged peer b got a route")
	}
	if got := inspect(t, node, nameRouter)["peers"]; got != "1" {
		t.Errorf("router peers = %s, want 1", got)
	}
}

// A peer that doesn't answer yet is asked again, and routed once it does.
func TestRouter_RetriesIdentity(t *testing.T) {
	fake := newFakePlane()
	o := testOptions(fake)
	o.RoutePeers = true
	node := startNode(t, o)
	eventually(t, "watch", fake.watching)

	fake.setPeers(Peer{ID: "n-late", Addrs: []string{"100.64.0.4"}, Online: true})
	eventually(t, "a failed attempt", func() bool {
		return inspect(t, node, nameRouter)["discovery_failures"] != "0"
	})
	// Now it answers; the periodic sync asks again.
	fakePeer(t, fake, "n-late", "100.64.0.4", identity{Node: "late@host", Port: 15000})
	eventually(t, "a route to late", func() bool {
		_, ok := routeTo(t, node, "late@host")
		return ok
	})
}

// Subscribers get the Ergo nodes on the tailnet, this one included, which is
// what the dns application's Overlay takes.
func TestRouter_PublishesPeerSet(t *testing.T) {
	fake := newFakePlane()
	node := startNode(t, testOptions(fake))
	_, events := spawnProbe(t, node)
	nextUp(t, events)
	eventually(t, "watch", fake.watching)

	sub := &peerSetProbe{sets: make(chan PeerSet, 16)}
	if _, err := node.Spawn(func() gen.ProcessBehavior { return sub }, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	fake.setPeers(fakePeer(t, fake, "n-a", "100.64.0.2", identity{Node: "a@host", Port: 15000}))

	var set PeerSet
	eventually(t, "a PeerSet with a", func() bool {
		select {
		case set = <-sub.sets:
		default:
		}
		return len(set.Peers) == 1
	})
	addrs := PeerAddrs(set)
	if a := addrs["a@host"]; len(a) != 1 || a[0] != netip.MustParseAddr("100.64.0.2") {
		t.Errorf("PeerAddrs[a] = %v", a)
	}
	if self := addrs[node.Name()]; len(self) != 2 {
		t.Errorf("PeerAddrs[self] = %v, want both of its addresses", self)
	}
	if PeerAddrs("something else") != nil {
		t.Error("PeerAddrs of another message is not nil")
	}
}

// Static routes are only useful while Tailscale is up: they are installed with
// it and gone when the application stops.
func TestRouter_StaticRoutesFollowTailscale(t *testing.T) {
	fake := newFakePlane()
	acceptor := echoServer(t, "db:")
	fake.route("100.64.0.9", 15000, acceptor)
	o := testOptions(fake)
	o.Routes = []Route{{Match: "db@.*", Host: "100.64.0.9", Port: 15000}}
	node := startNode(t, o)

	eventually(t, "the static route", func() bool {
		_, ok := routeTo(t, node, "db@host")
		return ok
	})
	r, _ := routeTo(t, node, "db@host")
	if got := roundTrip(t, fmt.Sprintf("%s:%d", r.Host, r.Port), "q"); got != "db:q" {
		t.Fatalf("through the static route: %q", got)
	}

	if err := node.ApplicationStop(Name); err != nil {
		t.Fatalf("stop application: %s", err)
	}
	if _, ok := routeTo(t, node, "db@host"); ok {
		t.Error("route survived Tailscale")
	}
}

type peerSetProbe struct {
	probe
	sets chan PeerSet
}

func (p *peerSetProbe) Init(args ...any) error {
	events, err := p.MonitorEvent(PeersOn(p.Node().Name()))
	if err != nil {
		return err
	}
	for _, e := range events {
		p.sets <- e.Message.(PeerSet)
	}
	return nil
}

func (p *peerSetProbe) HandleEvent(message gen.MessageEvent) error {
	if set, ok := message.Message.(PeerSet); ok {
		p.sets <- set
	}
	return nil
}
