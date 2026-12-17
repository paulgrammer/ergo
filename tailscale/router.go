package tailscale

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// peersTimeout bounds reading the peers from tsnet.
const peersTimeout = 5 * time.Second

// router finds the Ergo nodes on the tailnet and routes Ergo to them: it reads
// the peers whenever the netmap changes (and every DiscoveryInterval), asks
// each new one who it is on IdentityPort, and with RoutePeers adds a static
// route per node. It publishes what it found to PeersEvent.
//
// In userspace mode a route points at a forwarder on 127.0.0.1 that dials the
// peer over Tailscale; in tun mode, at the peer's tailnet address.
type router struct {
	act.Actor

	options Options
	plane   plane
	token   gen.Ref

	up   bool
	self Info

	peers  map[string]*peerEntry   // by Tailscale node ID
	routed map[gen.Atom]*peerEntry // the entry each node's route goes to
	static []staticRoute

	syncScheduled bool
	published     *PeerSet

	failures uint64
}

// peerEntry is one tailnet peer: what Tailscale says about it, and what it
// said about itself.
type peerEntry struct {
	peer Peer
	// addr is the tailnet address it is reached on.
	addr     string
	tls      bool
	fetching bool
	attempts int // failed in a row
	retryAt  time.Time
	// route is the route target while one is installed.
	route string
	fwd   *forwarder
}

type staticRoute struct {
	match string
	fwd   *forwarder
}

type messageTick struct{}

func factoryRouter() gen.ProcessBehavior {
	return &router{}
}

func (r *router) Init(args ...any) error {
	if len(args) < 2 {
		return fmt.Errorf("tailscale router: expected 2 args (options, plane), got %d", len(args))
	}
	options, ok := args[0].(Options)
	if ok == false {
		return fmt.Errorf("tailscale router: args[0] is not tailscale.Options")
	}
	p, ok := args[1].(plane)
	if ok == false {
		return fmt.Errorf("tailscale router: args[1] is not the data plane")
	}
	r.options = options
	r.plane = p
	r.peers = make(map[string]*peerEntry)
	r.routed = make(map[gen.Atom]*peerEntry)

	// Buffered, so a subscriber gets the current set at once.
	token, err := r.RegisterEvent(PeersEvent, gen.EventOptions{Buffer: 1})
	if err != nil {
		return fmt.Errorf("tailscale router: register event %q: %w", PeersEvent, err)
	}
	r.token = token

	// After a restart Tailscale may be up already: ask.
	r.Send(nameNode, messageRouterStarted{})
	r.SendAfter(r.PID(), messageTick{}, r.options.DiscoveryInterval)
	return nil
}

func (r *router) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messagePlaneUp:
		r.self = m.info
		if r.up == false {
			r.up = true
			r.addStatic()
		}
		r.sync()

	case messagePlaneDown:
		if r.up {
			r.up = false
			r.teardown()
			r.publish()
		}

	case messagePeersChanged:
		if r.syncScheduled == false {
			r.syncScheduled = true
			r.SendAfter(r.PID(), messageSync{}, syncDelay)
		}

	case messageSync:
		r.syncScheduled = false
		r.sync()

	case messageTick:
		r.sync()
		r.SendAfter(r.PID(), messageTick{}, r.options.DiscoveryInterval)

	case messageIdentity:
		r.identified(m)
	}
	return nil
}

func (r *router) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch request.(type) {
	case requestInspect:
		return r.HandleInspect(from), nil
	case requestPeers:
		return r.list(false), nil
	}
	return gen.ErrUnsupported, nil
}

func (r *router) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return r.HandleCall(from, ref, request)
}

func (r *router) Terminate(reason error) {
	r.teardown()
}

func (r *router) HandleInspect(from gen.PID, item ...string) map[string]string {
	var nodes, routes []string
	for _, e := range r.peers {
		if e.peer.Node != "" {
			nodes = append(nodes, string(e.peer.Node))
		}
		if e.route != "" {
			routes = append(routes, string(e.peer.Node)+"="+e.route)
		}
	}
	slices.Sort(nodes)
	slices.Sort(routes)
	static := make([]string, 0, len(r.static))
	for _, s := range r.static {
		static = append(static, s.match)
	}
	return map[string]string{
		"up":                 strconv.FormatBool(r.up),
		"peers":              strconv.Itoa(len(r.peers)),
		"nodes":              strings.Join(nodes, ","),
		"routes":             strings.Join(routes, ","),
		"routed":             strconv.Itoa(len(r.routed)),
		"static_routes":      strings.Join(static, ","),
		"discovery_failures": strconv.FormatUint(r.failures, 10),
	}
}

// sync makes the peers, and the routes to them, follow the tailnet.
func (r *router) sync() {
	if r.up == false {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), peersTimeout)
	list, err := r.plane.peers(ctx)
	cancel()
	if err != nil {
		r.Log().Warning("tailscale: read peers: %s", err)
		return
	}

	now := time.Now()
	seen := make(map[string]bool, len(list))
	for _, p := range list {
		if r.member(p) == false {
			continue
		}
		seen[p.ID] = true
		addr := pickAddr(p.Addrs)
		e := r.peers[p.ID]
		if e == nil {
			e = &peerEntry{}
			r.peers[p.ID] = e
		}
		if e.addr != addr {
			// A new address: what it said, and the route, were for the old one.
			r.unroute(e)
			e.peer.Node, e.peer.ErgoPort = "", 0
			e.fetching = false
			e.attempts = 0
			e.retryAt = time.Time{}
		}
		node, port := e.peer.Node, e.peer.ErgoPort
		e.peer = p
		e.peer.Node, e.peer.ErgoPort = node, port
		e.addr = addr

		if addr != "" && e.peer.Node == "" && e.fetching == false && now.Before(e.retryAt) == false {
			r.fetch(p.ID, e)
		}
	}
	for id, e := range r.peers {
		if seen[id] == false {
			r.unroute(e)
			delete(r.peers, id)
		}
	}
	r.publish()
}

// member is whether a tailnet peer may be an Ergo peer (PeerTags).
func (r *router) member(p Peer) bool {
	if len(r.options.PeerTags) == 0 {
		return true
	}
	for _, t := range p.Tags {
		if slices.Contains(r.options.PeerTags, t) {
			return true
		}
	}
	return false
}

// fetch asks a peer who it is, on a separate goroutine.
func (r *router) fetch(id string, e *peerEntry) {
	e.fetching = true
	node, pid, p := r.Node(), r.PID(), r.plane
	addr, port := e.addr, r.options.IdentityPort
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), DefaultIdentityTimeout)
		defer cancel()
		ident, err := fetchIdentity(ctx, p.dial, addr, port)
		node.Send(pid, messageIdentity{id: id, addr: addr, identity: ident, err: err})
	}()
}

func (r *router) identified(m messageIdentity) {
	e := r.peers[m.id]
	if e == nil || e.addr != m.addr || e.fetching == false {
		return // gone, or moved, since it was asked
	}
	e.fetching = false
	if m.err != nil {
		// Most likely it is still starting: ask again soon, then less often.
		r.failures++
		e.attempts++
		delay := min(time.Second<<min(e.attempts-1, 6), r.options.DiscoveryInterval)
		e.retryAt = time.Now().Add(delay)
		r.SendAfter(r.PID(), messageSync{}, delay)
		r.Log().Debug("tailscale: ask %s (%s) who it is: %s", e.peer.Hostname, e.addr, m.err)
		return
	}
	e.attempts = 0
	node := gen.Atom(m.identity.Node)
	e.peer.Node = node
	e.peer.ErgoPort = m.identity.Port
	e.tls = m.identity.TLS
	if node == r.Node().Name() {
		r.Log().Warning("tailscale: peer %s (%s) runs a node named like this one: %s", e.peer.Hostname, e.addr, node)
		r.publish()
		return
	}
	r.Log().Info("tailscale: found %s on %s (%s)", node, e.peer.Hostname, e.addr)
	if other := r.routed[node]; other != nil && other != e {
		// The node moved to another tailnet node (it restarted with new
		// state, say): the newest wins.
		r.unroute(other)
	}
	r.route(e)
	r.publish()
}

// route adds the Ergo route to a peer's node, with RoutePeers.
func (r *router) route(e *peerEntry) {
	if r.options.RoutePeers == false || e.peer.ErgoPort == 0 || e.route != "" {
		return
	}
	host, port := e.addr, e.peer.ErgoPort
	if r.options.Tun == false {
		fwd, err := r.forward(net.JoinHostPort(e.addr, strconv.Itoa(int(port))))
		if err != nil {
			r.Log().Warning("tailscale: forward to %s: %s", e.peer.Node, err)
			return
		}
		e.fwd = fwd
		host, port = "127.0.0.1", fwd.port()
	}
	if err := r.addRoute(memberMatch(e.peer.Node), host, port, e.tls, "", DefaultRouteWeight); err != nil {
		r.Log().Warning("tailscale: add route %s -> %s:%d: %s", e.peer.Node, host, port, err)
		if e.fwd != nil {
			e.fwd.close()
			e.fwd = nil
		}
		return
	}
	e.route = net.JoinHostPort(host, strconv.Itoa(int(port)))
	r.routed[e.peer.Node] = e
}

func (r *router) unroute(e *peerEntry) {
	if e.route != "" {
		r.removeRoute(memberMatch(e.peer.Node))
		if r.routed[e.peer.Node] == e {
			delete(r.routed, e.peer.Node)
		}
		e.route = ""
	}
	if e.fwd != nil {
		e.fwd.close()
		e.fwd = nil
	}
}

// forward listens on 127.0.0.1 and forwards to target over the tailnet.
func (r *router) forward(target string) (*forwarder, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := r.plane
	return newForwarder(l, func(ctx context.Context) (net.Conn, error) {
		return p.dial(ctx, "tcp", target)
	}), nil
}

func (r *router) addStatic() {
	for _, s := range r.options.Routes {
		host, port := s.Host, s.Port
		var fwd *forwarder
		if r.options.Tun == false {
			f, err := r.forward(net.JoinHostPort(s.Host, strconv.Itoa(int(s.Port))))
			if err != nil {
				r.Log().Warning("tailscale: forward route %q to %s:%d: %s", s.Match, s.Host, s.Port, err)
				continue
			}
			fwd = f
			host, port = "127.0.0.1", f.port()
		}
		if err := r.addRoute(s.Match, host, port, s.TLS, s.Cookie, s.Weight); err != nil {
			r.Log().Warning("tailscale: add route %q -> %s:%d: %s", s.Match, s.Host, s.Port, err)
			if fwd != nil {
				fwd.close()
			}
			continue
		}
		r.static = append(r.static, staticRoute{match: s.Match, fwd: fwd})
	}
}

// teardown removes every route and forwarder and forgets the peers: they are
// found again when Tailscale is back.
func (r *router) teardown() {
	for id, e := range r.peers {
		r.unroute(e)
		delete(r.peers, id)
	}
	for _, s := range r.static {
		r.removeRoute(s.match)
		if s.fwd != nil {
			s.fwd.close()
		}
	}
	r.static = nil
}

func (r *router) addRoute(match, host string, port uint16, tls bool, cookie string, weight int) error {
	route := gen.NetworkRoute{
		Route:  gen.Route{Host: host, Port: port, TLS: tls},
		Cookie: cookie,
	}
	return r.Node().Network().AddRoute(match, route, weight)
}

func (r *router) removeRoute(match string) {
	if err := r.Node().Network().RemoveRoute(match); err != nil {
		r.Log().Warning("tailscale: remove route %q: %s", match, err)
	}
}

// list returns the peers sorted by ID: every one, or only the Ergo nodes.
func (r *router) list(nodesOnly bool) []Peer {
	peers := make([]Peer, 0, len(r.peers))
	for _, e := range r.peers {
		if nodesOnly && e.peer.Node == "" {
			continue
		}
		peers = append(peers, e.peer)
	}
	slices.SortFunc(peers, func(a, b Peer) int { return strings.Compare(a.ID, b.ID) })
	return peers
}

// publish sends the Ergo nodes on the tailnet to PeersEvent, if they changed.
// Paths (direct or relayed) change all the time and are left out: they are
// for Peers, not for subscribers.
func (r *router) publish() {
	set := PeerSet{Node: r.Node().Name()}
	if r.up {
		set.Addrs = r.self.Addrs
		for _, p := range r.list(true) {
			set.Peers = append(set.Peers, Peer{
				ID: p.ID, Node: p.Node, ErgoPort: p.ErgoPort,
				Hostname: p.Hostname, DNSName: p.DNSName, Addrs: p.Addrs, Tags: p.Tags,
			})
		}
	}
	if r.published != nil && reflect.DeepEqual(*r.published, set) {
		return
	}
	r.published = &set
	if err := r.SendEvent(PeersEvent, r.token, set); err != nil {
		r.Log().Warning("tailscale: publish peers: %s", err)
	}
}

// pickAddr is the address a peer is reached on: its IPv4 one, which every
// tailnet node has, else the first.
func pickAddr(addrs []string) string {
	for _, a := range addrs {
		if ip, err := netip.ParseAddr(a); err == nil && ip.Is4() {
			return a
		}
	}
	if len(addrs) > 0 {
		return addrs[0]
	}
	return ""
}

// memberMatch is the static route pattern matching exactly one node name.
func memberMatch(node gen.Atom) string {
	return "^" + regexp.QuoteMeta(string(node)) + "$"
}
