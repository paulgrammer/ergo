package nebula

import (
	"bytes"
	"fmt"
	"net/netip"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
)

// Three signers share a Store and elect a leader: only it issues, members
// fall through the others to it, and when its node stops, another takes
// over with the same CA and leases, and members keep getting the membership.
func TestSigners_Leader(t *testing.T) {
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	name := func(n string) gen.Atom { return gen.Atom(n + suffix + "@localhost") }
	signers := []gen.Atom{name("s1-"), name("s2-"), name("s3-")}
	ports := map[gen.Atom]uint16{}
	for _, s := range signers {
		ports[s] = freePort(t)
	}

	start := func(n gen.Atom, port uint16, o Options) gen.Node {
		t.Helper()
		nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(o)}}
		nopt.Log.Level = gen.LogLevelError
		nopt.Network.Cookie = "nebula-test"
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
		node, err := ergo.StartNode(n, nopt)
		if err != nil {
			t.Fatalf("start %s: %s", n, err)
		}
		t.Cleanup(node.Stop)
		for _, s := range signers {
			if s == n {
				continue
			}
			route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: ports[s]}}
			if err := node.Network().AddRoute(memberMatch(s), route, 10); err != nil {
				t.Fatal(err)
			}
		}
		return node
	}

	// One store, seen by each signer through a wrapper counting its writes.
	store := NewMemoryStore()
	saves := map[gen.Atom]*countingStore{}
	nodes := map[gen.Atom]gen.Node{}
	startSigner := func(s gen.Atom) {
		saves[s] = &countingStore{Store: store}
		o := Options{
			Authority: &AuthorityOptions{
				Network: netip.MustParsePrefix("100.64.0.0/24"),
				Store:   saves[s],
				Signers: signers,
			},
			// Each signer is a member too, enrolled by whichever leads.
			Enrollment: &Enrollment{Signers: signers, RetryInterval: 100 * time.Millisecond},
		}
		newFakePlane().install(&o)
		nodes[s] = start(s, ports[s], o)
	}

	// Alone, s1 can't lead (two of three must see each other), so it must
	// not touch the empty store: signers starting together would each create
	// a CA, and the leader could sign with one the store doesn't hold.
	startSigner(signers[0])
	time.Sleep(300 * time.Millisecond) // longer than an election timeout
	if n := saves[signers[0]].count(); n != 0 {
		t.Fatalf("a signer that doesn't lead wrote to the store %d times", n)
	}
	startSigner(signers[1])
	startSigner(signers[2])

	// inspect asks a signer what it reports, from a probe on its node.
	inspect := func(s gen.Atom) map[string]string {
		node := nodes[s]
		pid, events := spawnProbe(t, node)
		next(t, events)
		v := run(t, node, pid, func(p gen.Process) any {
			v, err := p.Call(gen.ProcessID{Name: nameSigner, Node: s}, requestInspect{})
			if err != nil {
				return err
			}
			return v
		})
		info, _ := v.(map[string]string)
		return info
	}
	leaderOf := func(alive []gen.Atom) gen.Atom {
		var leading []gen.Atom
		for _, s := range alive {
			if inspect(s)["leading"] == "true" {
				leading = append(leading, s)
			}
		}
		if len(leading) != 1 {
			return ""
		}
		for _, s := range alive {
			if inspect(s)["leader"] != string(leading[0]) {
				return "" // not everyone knows yet
			}
		}
		return leading[0]
	}

	var first gen.Atom
	eventually(t, "one leader the others know", func() bool { first = leaderOf(signers); return first != "" })

	member := func(n string) (gen.Node, *fakePlane) {
		f := newFakePlane()
		o := Options{Enrollment: &Enrollment{
			Signers:       signers, // the leader isn't first for all of them
			ErgoPort:      freePort(t),
			RouteMembers:  true,
			RetryInterval: 100 * time.Millisecond,
		}}
		f.install(&o)
		return start(name(n), o.Enrollment.ErgoPort, o), f
	}
	m1, f1 := member("m1-")
	eventually(t, "m1 enrolled", func() bool { return f1.appliedCount() >= 1 })
	if c := f1.lastApplied(); c.Addr == "" {
		t.Fatalf("m1 credentials: %+v", c)
	}
	for _, s := range signers {
		if issued := inspect(s)["issued"]; s != first && issued != "0" {
			t.Errorf("%s issued %s; only the leader %s should have", s, issued, first)
		}
	}

	// The leader's node stops: another signer leads, from the shared store.
	nodes[first].Stop()
	var alive []gen.Atom
	for _, s := range signers {
		if s != first {
			alive = append(alive, s)
		}
	}
	var second gen.Atom
	eventually(t, "a new leader", func() bool { second = leaderOf(alive); return second != "" })

	m2, f2 := member("m2-")
	eventually(t, "m2 enrolled", func() bool { return f2.appliedCount() >= 1 })
	a1, a2 := f1.lastApplied().Addr, f2.lastApplied().Addr
	if a1 == a2 {
		t.Errorf("m1 and m2 both got %s: the new leader didn't use the shared leases", a1)
	}
	if inspect(second)["issued"] == "0" {
		t.Error("the new leader didn't issue m2's certificate")
	}
	if len(f1.lastApplied().Trust) == 0 || string(f1.lastApplied().Trust) != string(f2.lastApplied().Trust) {
		t.Error("the new leader trusts another CA: it didn't load the shared one")
	}
	cas, _ := store.LoadCAs()
	if len(cas) != 1 || bytes.Contains(f1.lastApplied().Trust, cas[0].Cert) == false {
		t.Errorf("m1 trusts a CA that isn't the stored one (%d stored)", len(cas))
	}

	// m1 watched the stopped leader; it watches another signer now, and
	// learns about m2 from the membership it relays.
	ip2 := netip.MustParsePrefix(a2).Addr().String()
	eventually(t, "m1 routes to m2", func() bool {
		routes, _ := m1.Network().Route(m2.Name())
		return len(routes) == 1 && routes[0].Route.Host == ip2
	})
}

type countingStore struct {
	Store
	mu sync.Mutex
	n  int
}

func (c *countingStore) SaveCAs(cas []CA) error {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return c.Store.SaveCAs(cas)
}

func (c *countingStore) SaveLease(l Lease) error {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return c.Store.SaveLease(l)
}

func (c *countingStore) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}
