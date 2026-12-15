// Command ping is the smallest use of the nebula application: a hub and
// members that call each other over Nebula.
//
//	hub     the signer (issues certificates and Nebula addresses), the
//	        lighthouse and the relay
//	member  enrolls with the hub - no certificates to configure - and, once
//	        Nebula is up, calls the other members' "pong" process every few
//	        seconds. With RouteMembers, those Ergo calls go over Nebula.
package main

import (
	"flag"
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/nebula"
)

func main() {
	role := flag.String("role", "", "hub or member")
	hub := flag.String("hub", "hub@hub", "the hub's Ergo node name")
	hubAddr := flag.String("hub-addr", "hub", "the hub's host")
	flag.Parse()

	host, _ := os.Hostname()
	name := gen.Atom(*role + "@" + host)
	hubNode := gen.Atom(*hub)

	var options nebula.Options
	switch *role {
	case "hub":
		options = nebula.Options{
			AmLighthouse: true,
			AmRelay:      true,
			TunDisabled:  true, // the hub only signs and relays
			Authority: &nebula.AuthorityOptions{
				Network: netip.MustParsePrefix("100.64.0.0/24"),
				Lighthouses: []nebula.Lighthouse{{
					Node:     hubNode,
					Addr:     "100.64.0.1",
					Underlay: []string{fmt.Sprintf("%s:%d", *hubAddr, nebula.DefaultLighthousePort)},
				}},
			},
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{hubNode}},
		}
		name = hubNode
	case "member":
		options = nebula.Options{
			Enrollment: &nebula.Enrollment{
				Signers:      []gen.Atom{hubNode},
				Groups:       []string{"member"},
				RouteMembers: true, // Ergo routes to the other members, over Nebula
			},
		}
	default:
		fmt.Fprintln(os.Stderr, "-role must be hub or member")
		os.Exit(2)
	}

	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{nebula.CreateApp(options)}}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "nebula-ping"
	// Every interface: members are reached on their Nebula address.
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *role == "member" {
		// Enrollment goes over the underlay: Nebula isn't up yet.
		route := gen.NetworkRoute{Route: gen.Route{Host: *hubAddr, Port: gen.DefaultPort}}
		node.Network().AddRoute("^"+regexp.QuoteMeta(*hub)+"$", route, 10)
		node.SpawnRegister("pong", func() gen.ProcessBehavior { return &pong{} }, gen.ProcessOptions{})
		node.Spawn(func() gen.ProcessBehavior { return &ping{} }, gen.ProcessOptions{}, hubNode)
	}
	node.Wait()
}

// pong answers pings.
type pong struct{ act.Actor }

func (p *pong) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return fmt.Sprintf("pong from %s", p.Node().Name()), nil
}

type tick struct{}

// ping waits for Nebula, learns the other members from the hub's membership,
// and calls their pong.
type ping struct {
	act.Actor
	members []nebula.Member
}

func (p *ping) Init(args ...any) error {
	// Monitor returns the current state and delivers MessageUp/MessageDown.
	if _, err := nebula.Monitor(p); err != nil {
		return err
	}
	// The signer publishes who is enrolled, with their Nebula addresses.
	events, err := p.MonitorEvent(gen.Event{Name: nebula.MembershipEvent, Node: args[0].(gen.Atom)})
	if err == nil && len(events) > 0 {
		p.members = events[len(events)-1].Message.(nebula.Membership).Members
	}
	p.SendAfter(p.PID(), tick{}, 3*time.Second)
	return nil
}

func (p *ping) HandleEvent(message gen.MessageEvent) error {
	switch m := message.Message.(type) {
	case nebula.MessageUp:
		p.Log().Info("nebula up: %s %v", m.Info.Name, m.Info.Addrs)
	case nebula.MessageDown:
		p.Log().Warning("nebula down: %s", m.Reason)
	case nebula.Membership:
		p.members = m.Members
	}
	return nil
}

func (p *ping) HandleMessage(from gen.PID, message any) error {
	paths := map[string]string{}
	if peers, err := nebula.Peers(p); err == nil {
		for _, peer := range peers {
			paths[peer.Name] = "direct"
			if peer.Relayed {
				paths[peer.Name] = "relayed by the hub"
			}
		}
	}
	for _, m := range p.members {
		if m.Node == p.Node().Name() || m.Groups == nil || m.Groups[0] != "member" {
			continue
		}
		start := time.Now()
		reply, err := p.Call(gen.ProcessID{Name: "pong", Node: m.Node}, "ping")
		if err != nil {
			p.Log().Info("%s (%s): %s", m.Node, m.Addr, err)
			continue
		}
		p.Log().Info("%s (%s): %v in %s, %s", m.Node, m.Addr, reply, time.Since(start).Round(time.Microsecond), paths[string(m.Node)])
	}
	p.SendAfter(p.PID(), tick{}, 3*time.Second)
	return nil
}
