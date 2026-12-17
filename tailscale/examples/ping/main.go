// Command ping is the smallest use of the tailscale application: Ergo nodes
// that join a tailnet and call each other over it, with no routes or
// addresses configured.
//
// Each node logs in to the control server with a pre-auth key, finds the
// other Ergo nodes on the tailnet, and calls their "pong" process every few
// seconds. With RoutePeers, those Ergo calls go over Tailscale.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"tailscale.com/ipn/store/mem"

	"github.com/paulgrammer/ergo/tailscale"
)

func main() {
	control := flag.String("control", "http://headscale:8080", "the control server")
	keyFile := flag.String("authkey-file", "/keys/authkey", "file holding the pre-auth key")
	tun := flag.Bool("tun", false, "run Tailscale on a tun device (needs NET_ADMIN)")
	flag.Parse()

	host, _ := os.Hostname()
	name := gen.Atom("ping@" + host)

	options := tailscale.Options{
		AuthKey:    waitForKey(*keyFile),
		ControlURL: *control,
		// Nothing to keep between runs: the control server forgets the node
		// once it is gone.
		Ephemeral:  true,
		Store:      new(mem.Store),
		Dir:        "/tmp/tailscale",
		RoutePeers: true, // Ergo to the other nodes goes over Tailscale
		Tun:        *tun,
	}

	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{tailscale.CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "tailscale-ping"
	// Every interface: with -tun, peers reach the acceptor on the tun device.
	// In userspace mode they reach it through a forwarder on 127.0.0.1.
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	node.SpawnRegister("pong", func() gen.ProcessBehavior { return &pong{} }, gen.ProcessOptions{})
	node.Spawn(func() gen.ProcessBehavior { return &ping{} }, gen.ProcessOptions{})
	node.Wait()
}

// waitForKey reads the pre-auth key the control server's setup writes.
func waitForKey(path string) string {
	for {
		b, err := os.ReadFile(path)
		if key := strings.TrimSpace(string(b)); err == nil && key != "" {
			return key
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// pong answers pings.
type pong struct{ act.Actor }

func (p *pong) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return fmt.Sprintf("pong from %s", p.Node().Name()), nil
}

type tick struct{}

// ping follows the Ergo nodes found on the tailnet and calls their pong.
type ping struct {
	act.Actor
	nodes []tailscale.Peer
}

func (p *ping) Init(args ...any) error {
	// Monitor returns the current state and delivers MessageUp/MessageDown.
	if _, err := tailscale.Monitor(p); err != nil {
		return err
	}
	// The router publishes the Ergo nodes it finds.
	events, err := p.MonitorEvent(tailscale.PeersOn(p.Node().Name()))
	if err != nil {
		return err
	}
	if len(events) > 0 {
		p.nodes = events[len(events)-1].Message.(tailscale.PeerSet).Peers
	}
	p.SendAfter(p.PID(), tick{}, 3*time.Second)
	return nil
}

func (p *ping) HandleEvent(message gen.MessageEvent) error {
	switch m := message.Message.(type) {
	case tailscale.MessageUp:
		p.Log().Info("tailscale up: %s %v", m.Info.Hostname, m.Info.Addrs)
	case tailscale.MessageDown:
		p.Log().Warning("tailscale down: %s", m.Reason)
	case tailscale.PeerSet:
		p.nodes = m.Peers
	}
	return nil
}

func (p *ping) HandleMessage(from gen.PID, message any) error {
	paths := map[gen.Atom]string{}
	if peers, err := tailscale.Peers(p); err == nil {
		for _, peer := range peers {
			paths[peer.Node] = "direct " + peer.Remote
			if peer.Relayed {
				paths[peer.Node] = "relayed by DERP " + peer.Relay
			}
		}
	}
	for _, n := range p.nodes {
		start := time.Now()
		reply, err := p.Call(gen.ProcessID{Name: "pong", Node: n.Node}, "ping")
		if err != nil {
			p.Log().Info("%s (%s): %s", n.Node, strings.Join(n.Addrs, ","), err)
			continue
		}
		p.Log().Info("%s (%s): %v in %s, %s", n.Node, strings.Join(n.Addrs, ","), reply,
			time.Since(start).Round(time.Microsecond), paths[n.Node])
	}
	p.SendAfter(p.PID(), tick{}, 3*time.Second)
	return nil
}
