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

// SetUnsafeNetworks renews at once: the new certificate carries the network
// and is applied in place, Info shows it, and a member with RouteUnsafe
// routes the network through the gateway. Clearing the networks takes the
// route away again, and a network the signer doesn't allow is refused
// without touching the certificate.
func TestSetUnsafeNetworks(t *testing.T) {
	c := newCluster(t)
	so := Options{
		Authority: &AuthorityOptions{
			Network:        netip.MustParsePrefix("100.64.0.0/24"),
			UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("10.244.0.0/16")},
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

	gateway := newFakePlane()
	gwPort := freePort(t)
	gwo := Options{Enrollment: &Enrollment{Signers: []gen.Atom{c.signer}, ErgoPort: gwPort, RetryInterval: 100 * time.Millisecond}}
	gateway.install(&gwo)
	gw := c.start(c.memberName("gw-"), gwPort, gwo)
	eventually(t, "gateway enrolled", func() bool { return gateway.appliedCount() == 1 })
	eventually(t, "member enrolled", func() bool { return member.appliedCount() >= 1 })
	pid, events := spawnProbe(t, gw)
	next(t, events) // the current state

	subnet := netip.MustParsePrefix("10.244.3.0/24")
	if err, _ := run(t, gw, pid, func(p gen.Process) any { return SetUnsafeNetworks(p, []netip.Prefix{subnet}) }).(error); err != nil {
		t.Fatalf("SetUnsafeNetworks: %s", err)
	}
	// The enroller hands the certificate to the tunnel, which applies it.
	eventually(t, "new certificate applied", func() bool { return len(gateway.lastApplied().Unsafe) == 1 })
	creds := gateway.lastApplied()
	crt, _, err := cert.UnmarshalCertificateFromPEM(creds.Cert)
	if err != nil {
		t.Fatal(err)
	}
	if got := crt.UnsafeNetworks(); reflect.DeepEqual(got, []netip.Prefix{subnet}) == false {
		t.Fatalf("certificate unsafe networks %v, want %v", got, []netip.Prefix{subnet})
	}
	if starts, _, _ := gateway.counts(); starts != 1 {
		t.Errorf("the new certificate restarted the data plane (%d starts)", starts)
	}
	up, ok := next(t, events).(MessageUp)
	if ok == false || reflect.DeepEqual(up.Info.Unsafe, []string{subnet.String()}) == false {
		t.Errorf("want MessageUp with the network, got %#v", up)
	}
	info := run(t, gw, pid, func(p gen.Process) any { i, _ := GetInfo(p); return i }).(Info)
	if reflect.DeepEqual(info.Unsafe, []string{subnet.String()}) == false {
		t.Errorf("info unsafe networks %v", info.Unsafe)
	}

	want := []UnsafeRoute{{Route: subnet.String(), Via: []string{"100.64.0.9"}}}
	eventually(t, "member routes through the gateway", func() bool {
		return reflect.DeepEqual(member.lastApplied().UnsafeRoutes, want)
	})

	// Outside AuthorityOptions.UnsafeNetworks: refused, nothing changes.
	time.Sleep(100 * time.Millisecond) // the membership reload settles
	applied := gateway.appliedCount()
	err, _ = run(t, gw, pid, func(p gen.Process) any {
		return SetUnsafeNetworks(p, []netip.Prefix{netip.MustParsePrefix("192.168.7.0/24")})
	}).(error)
	if err == nil || strings.Contains(err.Error(), "UnsafeNetworks") == false {
		t.Errorf("a network the signer doesn't allow: %v", err)
	}
	if gateway.appliedCount() != applied {
		t.Error("a refused request changed the certificate")
	}

	// The same networks again: nothing to renew.
	if err, _ := run(t, gw, pid, func(p gen.Process) any { return SetUnsafeNetworks(p, []netip.Prefix{subnet}) }).(error); err != nil {
		t.Fatal(err)
	}
	if gateway.appliedCount() != applied {
		t.Error("renewed for the networks it already has")
	}

	// None: the route goes away.
	if err, _ := run(t, gw, pid, func(p gen.Process) any { return SetUnsafeNetworks(p, nil) }).(error); err != nil {
		t.Fatal(err)
	}
	eventually(t, "certificate without networks", func() bool { return len(gateway.lastApplied().Unsafe) == 0 })
	eventually(t, "member route removed", func() bool { return len(member.lastApplied().UnsafeRoutes) == 0 })
}

// Without Enrollment there is no certificate to renew.
func TestSetUnsafeNetworks_NeedsEnrollment(t *testing.T) {
	node := startNode(t, configured(t, newFakePlane()))
	pid, events := spawnProbe(t, node)
	next(t, events)
	err, _ := run(t, node, pid, func(p gen.Process) any {
		return SetUnsafeNetworks(p, []netip.Prefix{netip.MustParsePrefix("10.244.3.0/24")})
	}).(error)
	if err == nil || strings.Contains(err.Error(), "Enrollment") == false {
		t.Errorf("without Enrollment: %v", err)
	}
}
