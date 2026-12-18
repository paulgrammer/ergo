package nebula

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// tunnel owns the Nebula data plane: it starts it, applies credentials and
// membership to it in place, publishes its state to EventName, installs the
// Ergo routes over it, answers Info/Peers/Reload requests, and stops
// everything in Terminate.
//
// With configured credentials the data plane starts in Init. With Enrollment
// it starts when the enroller delivers the first credentials.
type tunnel struct {
	act.Actor

	options Options
	plane   plane
	token   gen.Ref

	state   State
	since   time.Time
	running bool

	// gen identifies the current data plane start, so an exit notification from
	// a data plane that was already stopped is recognized as stale.
	gen uint64

	creds      *Credentials
	membership *Membership

	routes       []string            // matches of Options.Routes installed
	memberRoutes map[gen.Atom]string // node -> Nebula host of member routes installed
	reloads      uint64
	restarts     uint64 // data plane replaced for a new address
}

func factoryTunnel() gen.ProcessBehavior {
	return &tunnel{}
}

func (t *tunnel) Init(args ...any) error {
	if len(args) < 2 {
		return fmt.Errorf("nebula tunnel: expected 2 args (options, plane), got %d", len(args))
	}
	options, ok := args[0].(Options)
	if ok == false {
		return fmt.Errorf("nebula tunnel: args[0] is not nebula.Options")
	}
	p, ok := args[1].(plane)
	if ok == false {
		return fmt.Errorf("nebula tunnel: args[1] is not the data plane")
	}
	t.options = options
	t.plane = p
	t.memberRoutes = make(map[gen.Atom]string)

	// Buffer the last state change, so a process subscribing after Nebula
	// came up still learns about it from Monitor/Link.
	token, err := t.RegisterEvent(EventName, gen.EventOptions{Buffer: 1})
	if err != nil {
		return fmt.Errorf("nebula tunnel: register event %q: %w", EventName, err)
	}
	t.token = token

	if options.Enrollment != nil {
		// Wait for credentials. After a restart the enroller already has them,
		// so ask for them again (on first start it does not exist yet).
		t.Send(nameEnroller, messageTunnelStarted{})
		return nil
	}
	return t.start()
}

func (t *tunnel) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageCredentials:
		creds := m.credentials
		if t.membership != nil {
			creds = t.withMembership(creds, *t.membership)
		}
		return t.apply(creds)

	case messageMembership:
		t.membership = &m.membership
		// Most membership changes are new members, which only affect routes.
		if t.creds != nil {
			if next := t.withMembership(*t.creds, m.membership); sameConfig(*t.creds, next) == false {
				if err := t.apply(next); err != nil {
					return err
				}
			}
		}
		t.syncMemberRoutes()

	case messagePlaneExit:
		if m.gen != t.gen {
			return nil // a data plane we already stopped
		}
		reason := "exited"
		if m.reason != nil {
			reason = m.reason.Error()
		}
		t.Log().Error("nebula data plane exited: %s", reason)
		t.running = false
		t.down(reason)
		// Let the supervisor restart us, which starts a fresh data plane.
		return fmt.Errorf("nebula: data plane exited: %s", reason)
	}
	return nil
}

func (t *tunnel) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch request.(type) {
	case requestInspect:
		return t.HandleInspect(from), nil
	case requestInfo:
		return t.info(), nil
	case requestPeers:
		return t.plane.peers(), nil
	case requestReload:
		if t.running == false {
			return fmt.Errorf("nebula: data plane is not running"), nil
		}
		if err := t.plane.reload(); err != nil {
			return err, nil
		}
		t.reloads++
		t.Log().Info("nebula configuration reloaded")
		// Addresses or groups may have changed with a new certificate.
		t.publish(MessageUp{Info: t.info()})
		// A nil result means "reply later" to Ergo, so reply with a value.
		return true, nil
	}
	return gen.ErrUnsupported, nil
}

// HandleCallName serves requests addressed by name (the helpers use the
// registered name, and Lookup a gen.ProcessID on a remote node).
func (t *tunnel) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return t.HandleCall(from, ref, request)
}

func (t *tunnel) Terminate(reason error) {
	t.removeRoutes()
	t.removeMemberRoutes()
	t.gen++ // whatever Wait returns now is stale
	t.plane.stop()
	t.Log().Info("nebula stopped: %s", reason)
}

func (t *tunnel) HandleInspect(from gen.PID, item ...string) map[string]string {
	info := t.info()
	members := make([]string, 0, len(t.memberRoutes))
	for node, host := range t.memberRoutes {
		members = append(members, string(node)+"="+host)
	}
	slices.Sort(members)
	return map[string]string{
		"name":          info.Name,
		"state":         info.State.String(),
		"since":         info.Since.Format(time.RFC3339),
		"addrs":         strings.Join(info.Addrs, ","),
		"unsafe":        strings.Join(info.Unsafe, ","),
		"groups":        strings.Join(info.Groups, ","),
		"peers":         fmt.Sprintf("%d", len(t.plane.peers())),
		"routes":        strings.Join(t.routes, ","),
		"member_routes": strings.Join(members, ","),
		"reloads":       fmt.Sprintf("%d", t.reloads),
		"restarts":      fmt.Sprintf("%d", t.restarts),
	}
}

// apply installs credentials: before the first start they are what Nebula
// starts with; afterwards they are applied in place.
func (t *tunnel) apply(creds Credentials) error {
	err := t.plane.apply(creds)
	if errors.Is(err, errRestart) {
		previous := ""
		if t.creds != nil {
			previous = t.creds.Addr
		}
		t.creds = &creds
		return t.restart(fmt.Sprintf("address changed from %s to %s", previous, creds.Addr))
	}
	if err != nil {
		if t.running {
			// Keep the data plane on the credentials it has; the enroller
			// renews again before they run out.
			t.Log().Error("nebula: apply credentials: %s", err)
			return nil
		}
		return fmt.Errorf("nebula: apply credentials: %w", err)
	}
	t.creds = &creds
	if t.running == false {
		return t.start()
	}
	t.reloads++
	t.publish(MessageUp{Info: t.info()})
	return nil
}

func (t *tunnel) start() error {
	if err := t.plane.start(); err != nil {
		t.plane.stop()
		return fmt.Errorf("nebula: start: %w", err)
	}
	t.gen++
	t.watch(t.gen)
	t.running = true

	t.state = StateUp
	t.since = time.Now()
	t.addRoutes()
	t.syncMemberRoutes()

	info := t.info()
	t.Log().Info("nebula is up: name=%s addrs=%s", info.Name, strings.Join(info.Addrs, ","))
	t.publish(MessageUp{Info: info})
	return nil
}

// restart replaces the data plane, for credentials Nebula can't reload in
// place: a new address.
func (t *tunnel) restart(reason string) error {
	t.Log().Warning("nebula: restarting the data plane: %s", reason)
	t.gen++ // the exit of the plane being stopped is not a crash
	t.running = false
	t.plane.stop()
	t.down(reason)
	t.restarts++
	return t.start()
}

func (t *tunnel) down(reason string) {
	t.removeRoutes()
	t.removeMemberRoutes()
	t.state = StateDown
	t.since = time.Now()
	t.publish(MessageDown{Info: t.info(), Reason: reason})
}

// watch waits for the data plane to exit on a separate goroutine. Process
// methods may only be used from the actor's own callbacks, so the goroutine
// reports through the node, which is safe to use from anywhere.
func (t *tunnel) watch(generation uint64) {
	node := t.Node()
	pid := t.PID()
	p := t.plane
	go func() {
		reason := p.wait()
		node.Send(pid, messagePlaneExit{gen: generation, reason: reason})
	}()
}

func (t *tunnel) addRoutes() {
	for _, r := range t.options.Routes {
		if err := t.addRoute(r.Match, r.Host, r.Port, r.TLS, r.Cookie, r.Weight); err != nil {
			t.Log().Warning("nebula: add route %q -> %s:%d: %s", r.Match, r.Host, r.Port, err)
			continue
		}
		t.routes = append(t.routes, r.Match)
	}
}

func (t *tunnel) removeRoutes() {
	for _, match := range t.routes {
		t.removeRoute(match)
	}
	t.routes = nil
}

// syncMemberRoutes makes the static routes to the other members match the
// latest membership, while Nebula is up.
func (t *tunnel) syncMemberRoutes() {
	e := t.options.Enrollment
	if e == nil || e.RouteMembers == false || t.running == false || t.membership == nil {
		return
	}
	self := t.Node().Name()
	want := make(map[gen.Atom]Member)
	for _, m := range t.membership.Members {
		// Signers stay on the underlay: enrollment and renewal must not depend
		// on the Nebula network they set up.
		if m.Node == self || slices.Contains(e.Signers, m.Node) {
			continue
		}
		want[m.Node] = m
	}

	for node, host := range t.memberRoutes {
		if m, ok := want[node]; ok && bareAddr(m.Addr) == host {
			continue
		}
		t.removeRoute(memberMatch(node))
		delete(t.memberRoutes, node)
	}
	for node, m := range want {
		if _, ok := t.memberRoutes[node]; ok {
			continue
		}
		host := bareAddr(m.Addr)
		port := m.ErgoPort
		if port == 0 {
			port = gen.DefaultPort
		}
		if err := t.addRoute(memberMatch(node), host, port, false, "", DefaultRouteWeight); err != nil {
			t.Log().Warning("nebula: add member route %s -> %s:%d: %s", node, host, port, err)
			continue
		}
		t.memberRoutes[node] = host
	}
}

func (t *tunnel) removeMemberRoutes() {
	for node := range t.memberRoutes {
		t.removeRoute(memberMatch(node))
	}
	clear(t.memberRoutes)
}

func (t *tunnel) addRoute(match, host string, port uint16, tls bool, cookie string, weight int) error {
	route := gen.NetworkRoute{
		Route: gen.Route{
			Host: host,
			Port: port,
			TLS:  tls,
		},
		Cookie: cookie,
	}
	return t.Node().Network().AddRoute(match, route, weight)
}

func (t *tunnel) removeRoute(match string) {
	if err := t.Node().Network().RemoveRoute(match); err != nil {
		t.Log().Warning("nebula: remove route %q: %s", match, err)
	}
}

func (t *tunnel) info() Info {
	info := t.plane.info()
	info.Node = t.Node().Name()
	info.State = t.state
	info.Since = t.since
	return info
}

func (t *tunnel) publish(message any) {
	if err := t.SendEvent(EventName, t.token, message); err != nil {
		t.Log().Warning("nebula: publish %T: %s", message, err)
	}
}

// withMembership returns creds with the trust bundle and lighthouses of the
// latest membership, so a CA rotation or a new lighthouse reaches Nebula, and
// with routes to the members' unsafe networks (Enrollment.RouteUnsafe).
func (t *tunnel) withMembership(creds Credentials, m Membership) Credentials {
	if len(m.Trust) > 0 {
		creds.Trust = m.Trust
	}
	if len(m.Lighthouses) > 0 {
		creds.Lighthouses = m.Lighthouses
	}
	if e := t.options.Enrollment; e != nil && e.RouteUnsafe {
		creds.UnsafeRoutes = unsafeRoutes(t.Node().Name(), m)
	}
	return creds
}

// unsafeRoutes routes every unsafe network in the membership through the
// members that are gateways to it. A network this node is a gateway for
// itself is left out: it is local here.
func unsafeRoutes(self gen.Atom, m Membership) []UnsafeRoute {
	local := make(map[string]bool)
	via := make(map[string][]string)
	for _, member := range m.Members {
		for _, n := range member.Unsafe {
			if member.Node == self {
				local[n] = true
				continue
			}
			via[n] = append(via[n], bareAddr(member.Addr))
		}
	}
	var routes []UnsafeRoute
	for n, gateways := range via {
		if local[n] {
			continue
		}
		slices.Sort(gateways)
		routes = append(routes, UnsafeRoute{Route: n, Via: gateways})
	}
	slices.SortFunc(routes, func(a, b UnsafeRoute) int { return strings.Compare(a.Route, b.Route) })
	return routes
}

// sameConfig reports whether next carries nothing Nebula does not already
// have (a new member, for one, does not need the data plane reloaded).
func sameConfig(creds, next Credentials) bool {
	return bytes.Equal(creds.Trust, next.Trust) &&
		reflect.DeepEqual(creds.Lighthouses, next.Lighthouses) &&
		reflect.DeepEqual(creds.UnsafeRoutes, next.UnsafeRoutes)
}

// memberMatch is the static route pattern matching exactly one node name.
func memberMatch(node gen.Atom) string {
	return "^" + regexp.QuoteMeta(string(node)) + "$"
}
