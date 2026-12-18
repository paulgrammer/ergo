package cni

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/raft"
)

// Three nodes of one raft group start together and race for the first
// subnet: each ends up with its own, and the group holds three leases.
func TestLeases_Distinct(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	var nodes []*testNode
	for _, n := range names {
		nodes = append(nodes, c.start(n, testOptions(t)))
	}
	seen := map[netip.Prefix]gen.Atom{}
	for _, n := range nodes {
		lease := n.waitReady(t)
		if lease.Node != n.name || inCluster(n.options, lease.Subnet) != nil {
			t.Fatalf("%s: lease %+v", n.name, lease)
		}
		if other, dup := seen[lease.Subnet]; dup {
			t.Fatalf("%s and %s both hold %s", other, n.name, lease.Subnet)
		}
		seen[lease.Subnet] = n.name
	}
	leases, _ := nodes[0].run(t, func(p gen.Process) any { l, _ := Leases(p); return l }).([]Lease)
	if len(leases) != 3 {
		t.Fatalf("leases: %+v", leases)
	}
	for _, l := range leases {
		if seen[l.Subnet] != l.Node || l.Since.IsZero() {
			t.Errorf("lease %+v", l)
		}
	}
	// Another node's, over the Ergo network.
	got := nodes[0].run(t, func(p gen.Process) any {
		l, err := SubnetOn(p, names[2])
		if err != nil {
			return err
		}
		return l
	})
	if l, ok := got.(Lease); ok == false || seen[l.Subnet] != names[2] {
		t.Errorf("SubnetOn: %v", got)
	}
	info, _ := nodes[1].run(t, func(p gen.Process) any { i, _ := GetInfoOn(p, names[0]); return i }).(Info)
	if info.Node != names[0] || info.Ready == false || seen[info.Lease.Subnet] != names[0] {
		t.Errorf("GetInfoOn: %+v", info)
	}
}

// Many claims at once, from every node, for subnets of a small range: the
// compare-and-swap lets one claim win each subnet, and the rest move on.
func TestLeases_Race(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	var nodes []*testNode
	for _, n := range names {
		nodes = append(nodes, c.start(n, testOptions(t)))
	}
	for _, n := range nodes {
		n.waitReady(t)
	}
	// Each node claims for 5 more names, all at once, as its lease actor
	// does: CAS on the first free subnet, the next on a lost race.
	o := applyDefaults(testOptions(t))
	type result struct {
		owner  string
		subnet netip.Prefix
		err    error
	}
	results := make(chan result, 15)
	for i, n := range nodes {
		for j := range 5 {
			owner := string(names[i]) + "/" + string(rune('a'+j))
			go func() {
				got := n.run(t, func(p gen.Process) any {
					for k := range subnetCount(o) {
						s := subnetAt(o, k)
						_, err := raft.CompareAndSwap(p, testGroup, subnetKey(s), 0, []byte(owner))
						if errors.Is(err, raft.ErrRevisionMismatch) {
							continue
						}
						return result{owner, s, err}
					}
					return result{owner, netip.Prefix{}, ErrExhausted}
				})
				results <- got.(result)
			}()
		}
	}
	taken := map[netip.Prefix]string{}
	for range 15 {
		r := <-results
		if r.err != nil {
			t.Fatalf("%s: %s", r.owner, r.err)
		}
		if other, dup := taken[r.subnet]; dup {
			t.Fatalf("%s and %s both claimed %s", other, r.owner, r.subnet)
		}
		taken[r.subnet] = r.owner
	}
	// The nodes' own leases are untouched.
	for _, n := range nodes {
		if info := n.info(t); info.Ready == false {
			t.Errorf("%s: %+v", n.name, info)
		}
	}
}

// A node that restarts keeps its subnet. One that is gone for good is
// released, and its subnet is free for the next node.
func TestLeases_RestartAndRelease(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	var nodes []*testNode
	for _, n := range names {
		nodes = append(nodes, c.start(n, testOptions(t)))
	}
	leaseC := nodes[2].waitReady(t)
	nodes[0].waitReady(t)

	c.stop(names[2])
	restarted := c.start(names[2], testOptions(t))
	if lease := restarted.waitReady(t); lease.Subnet != leaseC.Subnet || lease.Since.Equal(leaseC.Since) == false {
		t.Fatalf("restarted with %+v, had %+v", lease, leaseC)
	}

	// Release refuses the node's own subnet, and a node with none.
	if err, _ := nodes[0].run(t, func(p gen.Process) any { return Release(p, names[0]) }).(error); err == nil {
		t.Error("released its own subnet")
	}
	if err, _ := nodes[0].run(t, func(p gen.Process) any { return Release(p, "nobody@nowhere") }).(error); errors.Is(err, ErrNotFound) == false {
		t.Errorf("released a node with no lease: %v", err)
	}

	// c goes for good: released, its subnet is free.
	c.stop(names[2])
	if err, _ := nodes[0].run(t, func(p gen.Process) any { return Release(p, names[2]) }).(error); err != nil {
		t.Fatalf("release: %s", err)
	}
	leases, _ := nodes[0].run(t, func(p gen.Process) any { l, _ := Leases(p); return l }).([]Lease)
	if len(leases) != 2 {
		t.Fatalf("leases after release: %+v", leases)
	}
	for _, l := range leases {
		if l.Node == names[2] || l.Subnet == leaseC.Subnet {
			t.Errorf("still held: %+v", l)
		}
	}
	got := nodes[0].run(t, func(p gen.Process) any {
		_, err := raft.Get(p, testGroup, subnetKey(leaseC.Subnet))
		return err
	})
	if errors.Is(got.(error), raft.ErrNotFound) == false {
		t.Errorf("the subnet key is still there: %v", got)
	}
}

// The subnets run out: the node that gets none says why, and isn't ready.
func TestLeases_Exhausted(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	small := func() Options {
		o := testOptions(t)
		o.ClusterCIDR, o.SubnetBits = netip.MustParsePrefix("10.244.0.0/29"), 30 // two subnets
		return o
	}
	var nodes []*testNode
	for _, n := range names {
		nodes = append(nodes, c.start(n, small()))
	}
	eventually(t, "two leases and one exhausted", func() bool {
		ready, exhausted := 0, 0
		for _, n := range nodes {
			info := n.info(t)
			if info.Ready {
				ready++
			} else if strings.Contains(info.Reason, ErrExhausted.Error()) {
				exhausted++
			}
		}
		return ready == 2 && exhausted == 1
	})
}

// The network actor's part, over a lease: the configuration is written,
// forwarding turned on, the masquerade rule set for the subnet, the backend
// handed the subnet, NetworkReady published once it routes it. Stopping the
// application removes the rule and the configuration.
func TestNetwork_Setup(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	o := testOptions(t)
	a := c.start(names[0], o)
	a.backend.set(func(f *fakeBackend) { f.hold = true })
	a.monitor(t)
	c.start(names[1], testOptions(t))
	c.start(names[2], testOptions(t))

	assigned := nextOf[SubnetAssigned](t, a.events)
	subnet := assigned.Lease.Subnet
	eventually(t, "the backend gets the subnet", func() bool { return a.backend.last() == subnet })
	if down := nextOf[NetworkDown](t, a.events); strings.Contains(down.Reason, "not routed") == false {
		t.Errorf("while the backend doesn't route it: %+v", down)
	}
	conf, err := os.ReadFile(filepath.Join(o.ConfDir, ConfFile))
	if err != nil || strings.Contains(string(conf), subnet.String()) == false {
		t.Fatalf("configuration: %s %v", conf, err)
	}
	a.backend.set(func(f *fakeBackend) { f.hold = false })
	if ready := nextOf[NetworkReady](t, a.events); ready.Lease.Subnet != subnet {
		t.Errorf("ready: %+v", ready)
	}
	forwarding, masq, _ := a.host.snapshot()
	if forwarding == 0 || len(masq) == 0 || masq[0] != [2]netip.Prefix{subnet, testCluster} {
		t.Errorf("host: forwarding %d, masquerade %v", forwarding, masq)
	}

	// The backend loses the route: down, and announced again.
	a.backend.set(func(f *fakeBackend) { f.announced = nil })
	nextOf[NetworkDown](t, a.events)
	nextOf[NetworkReady](t, a.events)

	if err := a.ApplicationStop(Name); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(o.ConfDir, ConfFile)); os.IsNotExist(err) == false {
		t.Errorf("configuration left behind: %v", err)
	}
	if _, _, unmasq := a.host.snapshot(); unmasq != 1 {
		t.Errorf("masquerade rule removed %d times", unmasq)
	}
}

// NoMasquerade leaves the rule out; a missing plugin keeps the network down
// until it is there.
func TestNetwork_NoMasqueradeAndPlugins(t *testing.T) {
	names := testNames("a", "b", "c")
	c := newCluster(t, names...)
	o := testOptions(t)
	o.NoMasquerade = true
	if err := os.Remove(filepath.Join(o.BinDir, "portmap")); err != nil {
		t.Fatal(err)
	}
	a := c.start(names[0], o)
	c.start(names[1], testOptions(t))
	c.start(names[2], testOptions(t))
	eventually(t, "down for the plugin", func() bool {
		return strings.Contains(a.info(t).Reason, "portmap plugin")
	})
	if err := os.WriteFile(filepath.Join(o.BinDir, "portmap"), nil, 0o755); err != nil {
		t.Fatal(err)
	}
	a.waitReady(t)
	if _, masq, _ := a.host.snapshot(); len(masq) != 0 {
		t.Errorf("masquerade rule with NoMasquerade: %v", masq)
	}
}
