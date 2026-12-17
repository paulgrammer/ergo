package tailscale

import (
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"tailscale.com/ipn/store/mem"
	"tailscale.com/net/netns"
	"tailscale.com/tailcfg"
	"tailscale.com/tstest/integration"
	"tailscale.com/tstest/integration/testcontrol"
	"tailscale.com/types/logger"
)

// startControl runs a control server and a DERP relay in the test process,
// like tsnet's own tests do.
func startControl(t *testing.T) string {
	t.Helper()
	netns.SetEnabled(false)
	t.Cleanup(func() { netns.SetEnabled(true) })

	derpMap := integration.RunDERPAndSTUN(t, logger.Discard, "127.0.0.1")
	control := &testcontrol.Server{
		DERPMap:        derpMap,
		DNSConfig:      &tailcfg.DNSConfig{Proxied: true},
		MagicDNSDomain: "tail-scale.ts.net",
		Logf:           logger.Discard,
	}
	control.HTTPTestServer = httptest.NewUnstartedServer(control)
	control.HTTPTestServer.Start()
	t.Cleanup(control.HTTPTestServer.Close)
	return control.HTTPTestServer.URL
}

type pong struct{ act.Actor }

func (p *pong) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return fmt.Sprintf("pong from %s", p.Node().Name()), nil
}

// Two Ergo nodes join a tailnet with no routes configured. Each finds the
// other through its identity, and an Ergo call between them goes over
// Tailscale: through the userspace forwarders, as the routes show.
func TestTailscale_ErgoOverTailnet(t *testing.T) {
	if testing.Short() {
		t.Skip("runs real Tailscale nodes")
	}
	controlURL := startControl(t)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)

	start := func(name gen.Atom) gen.Node {
		o := Options{
			ControlURL: controlURL,
			Store:      new(mem.Store),
			Ephemeral:  true,
			Dir:        t.TempDir(),
			RoutePeers: true,
			// Long: the peers are found from the netmap changes, not by
			// polling.
			DiscoveryInterval: time.Minute,
			Logger:            quiet,
		}
		nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(o)}}
		nopt.Log.Level = gen.LogLevelError
		nopt.Network.Cookie = "tailscale-test"
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: freeTCPPort(t), PortRange: 1}}
		node, err := ergo.StartNode(name, nopt)
		if err != nil {
			t.Fatalf("start %s: %s", name, err)
		}
		t.Cleanup(node.Stop)
		return node
	}
	alice := start(gen.Atom("alice" + suffix + "@localhost"))
	bob := start(gen.Atom("bob" + suffix + "@localhost"))
	if _, err := bob.SpawnRegister("pong", func() gen.ProcessBehavior { return &pong{} }, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(60 * time.Second)
	for {
		routes, _ := alice.Network().Route(bob.Name())
		if len(routes) == 1 {
			if r := routes[0].Route; r.Host != "127.0.0.1" {
				t.Fatalf("route to bob = %+v, want a loopback forwarder", r)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("alice never found bob: %v", inspect(t, alice, nameRouter))
		}
		time.Sleep(200 * time.Millisecond)
	}

	caller, err := alice.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, make(chan any, 16))
	if err != nil {
		t.Fatal(err)
	}
	reply := run(t, alice, caller, func(p gen.Process) any {
		v, err := p.CallWithTimeout(gen.ProcessID{Name: "pong", Node: bob.Name()}, "ping", 30)
		if err != nil {
			return err
		}
		return v
	})
	if want := fmt.Sprintf("pong from %s", bob.Name()); reply != want {
		t.Fatalf("call over the tailnet: %v, want %q", reply, want)
	}

	// Lookup asks bob for its Info over the same connection.
	info := run(t, alice, caller, func(p gen.Process) any {
		info, err := Lookup(p, bob.Name())
		if err != nil {
			return err
		}
		return info
	})
	if i, ok := info.(Info); ok == false || i.State != StateUp || len(i.Addrs) == 0 {
		t.Fatalf("Lookup(bob) = %v", info)
	}
}
