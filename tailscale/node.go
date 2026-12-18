package tailscale

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// selfTimeout bounds reading this node's own status from tsnet.
const selfTimeout = 5 * time.Second

// nodeActor owns Tailscale: it brings it up (retrying until it can), follows
// its state and publishes it to EventName, serves this node's identity on
// the tailnet, forwards the tailnet's Ergo port to the local acceptor in
// userspace mode, and tells the router when the peers may have changed.
type nodeActor struct {
	act.Actor

	options Options
	plane   plane
	token   gen.Ref

	state State
	since time.Time
	info  Info

	// gen identifies the current start attempt and the data plane it brings
	// up, so a message from an earlier one is recognized as stale.
	gen     uint64
	cancel  context.CancelFunc
	ctx     context.Context
	running bool

	// The local Ergo acceptor peers reach.
	ergo  identity
	local string

	ident   *http.Server
	inbound *forwarder

	starts    uint64
	failures  uint64
	lastError string
}

func factoryNode() gen.ProcessBehavior {
	return &nodeActor{}
}

func (n *nodeActor) Init(args ...any) error {
	if len(args) < 2 {
		return fmt.Errorf("tailscale node: expected 2 args (options, plane), got %d", len(args))
	}
	options, ok := args[0].(Options)
	if ok == false {
		return fmt.Errorf("tailscale node: args[0] is not tailscale.Options")
	}
	p, ok := args[1].(plane)
	if ok == false {
		return fmt.Errorf("tailscale node: args[1] is not the data plane")
	}
	n.options = options
	n.plane = p

	// Buffer the last state change, so a process subscribing after Tailscale
	// came up still learns about it from Monitor/Link.
	token, err := n.RegisterEvent(EventName, gen.EventOptions{Buffer: 1})
	if err != nil {
		return fmt.Errorf("tailscale node: register event %q: %w", EventName, err)
	}
	n.token = token
	n.ergo, n.local = n.acceptor()
	n.since = time.Now()

	n.launch()
	return nil
}

// acceptor finds the Ergo acceptor peers reach: the one on Options.ErgoPort,
// or the first. local is where the inbound forwarder reaches it.
func (n *nodeActor) acceptor() (identity, string) {
	id := identity{Node: string(n.Node().Name()), Version: Version.Release}
	acceptors, _ := n.Node().Network().Acceptors()
	for _, a := range acceptors {
		info := a.Info()
		host, p, err := net.SplitHostPort(info.Interface)
		if err != nil {
			continue
		}
		port, err := strconv.ParseUint(p, 10, 16)
		if err != nil {
			continue
		}
		if n.options.ErgoPort != 0 && uint16(port) != n.options.ErgoPort {
			continue
		}
		id.Port = uint16(port)
		id.TLS = info.TLS
		switch host {
		case "", "0.0.0.0", "::":
			host = "127.0.0.1"
		}
		return id, net.JoinHostPort(host, p)
	}
	if n.options.ErgoPort != 0 {
		// Not one of ours (another process, or set up later): take it as given.
		id.Port = n.options.ErgoPort
		return id, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(n.options.ErgoPort)))
	}
	// No acceptor: peers can't connect to this node, only it to them.
	return id, ""
}

// launch starts an attempt to bring Tailscale up, on a goroutine: it can take
// a while (logging in), and the actor stays responsive meanwhile.
func (n *nodeActor) launch() {
	if n.cancel != nil {
		n.cancel()
	}
	n.gen++
	generation := n.gen
	ctx, cancel := context.WithCancel(context.Background())
	n.ctx, n.cancel = ctx, cancel

	node, pid, p, timeout := n.Node(), n.PID(), n.plane, n.options.StartTimeout
	go func() {
		sctx, scancel := context.WithTimeout(ctx, timeout)
		err := p.start(sctx)
		scancel()
		node.Send(pid, messageStarted{gen: generation, err: err})
	}()
}

func (n *nodeActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageStarted:
		if m.gen != n.gen {
			return nil
		}
		if m.err != nil {
			n.failures++
			n.lastError = m.err.Error()
			n.Log().Warning("tailscale: start: %s (retrying in %s)", m.err, n.options.RetryInterval)
			n.SendAfter(n.PID(), messageRetry{gen: m.gen}, n.options.RetryInterval)
			return nil
		}
		n.starts++
		n.running = true
		n.lastError = ""
		if err := n.serve(); err != nil {
			return err
		}
		n.watch(m.gen)
		n.up()

	case messageRetry:
		if m.gen == n.gen && n.running == false {
			n.launch()
		}

	case messageState:
		if m.gen != n.gen {
			return nil
		}
		if m.running {
			n.up()
		} else {
			n.down("tailscale is " + m.state)
		}

	case messageNetmap:
		if m.gen == n.gen {
			n.Send(nameRouter, messagePeersChanged{})
			n.refresh()
		}

	case messagePlaneExit:
		if m.gen != n.gen {
			return nil
		}
		reason := "exited"
		if m.reason != nil {
			reason = m.reason.Error()
		}
		n.Log().Error("tailscale: data plane: %s", reason)
		n.down(reason)
		// Let the supervisor restart us, which starts Tailscale again.
		return fmt.Errorf("tailscale: data plane: %s", reason)

	case messageRouterStarted:
		if n.state == StateUp {
			n.Send(from, messagePlaneUp{info: n.currentInfo()})
		}
	}
	return nil
}

func (n *nodeActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case requestInspect:
		return n.HandleInspect(from), nil
	case requestInfo:
		return n.currentInfo(), nil
	case requestPlane:
		if n.running == false {
			return replyPlane{}, nil
		}
		return replyPlane{plane: n.plane}, nil
	case requestAdvertise:
		if len(r.routes) == 0 && n.options.Tun == false {
			return true, nil
		}
		if err := validateRoutes(n.options, r.routes); err != nil {
			return err, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), selfTimeout)
		defer cancel()
		if err := n.plane.advertise(ctx, r.routes); err != nil {
			return fmt.Errorf("tailscale: advertise routes: %w", err), nil
		}
		n.Log().Info("tailscale: advertising %v", r.routes)
		return true, nil
	}
	return gen.ErrUnsupported, nil
}

// HandleCallName serves requests addressed by name (the helpers use the
// registered name, and Lookup a gen.ProcessID on a remote node).
func (n *nodeActor) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return n.HandleCall(from, ref, request)
}

func (n *nodeActor) Terminate(reason error) {
	n.gen++ // whatever the goroutines send now is stale
	if n.cancel != nil {
		n.cancel()
	}
	n.unserve()
	n.plane.stop()
	if n.state == StateUp {
		n.Send(nameRouter, messagePlaneDown{})
	}
	n.Log().Info("tailscale stopped: %s", reason)
}

func (n *nodeActor) HandleInspect(from gen.PID, item ...string) map[string]string {
	info := n.currentInfo()
	mode := "userspace"
	if n.options.Tun {
		mode = "tun " + n.options.TunName
	}
	return map[string]string{
		"state":          info.State.String(),
		"since":          info.Since.Format(time.RFC3339),
		"hostname":       info.Hostname,
		"dns_name":       info.DNSName,
		"addrs":          strings.Join(info.Addrs, ","),
		"tags":           strings.Join(info.Tags, ","),
		"mode":           mode,
		"ergo_port":      strconv.Itoa(int(n.ergo.Port)),
		"identity_port":  strconv.Itoa(int(n.options.IdentityPort)),
		"starts":         strconv.FormatUint(n.starts, 10),
		"start_failures": strconv.FormatUint(n.failures, 10),
		"last_error":     n.lastError,
	}
}

// serve answers identity requests on the tailnet and, in userspace mode,
// forwards the tailnet's Ergo port to the local acceptor. In tun mode the
// acceptor is reached directly on the tun interface.
func (n *nodeActor) serve() error {
	l, err := n.plane.listen("tcp", ":"+strconv.Itoa(int(n.options.IdentityPort)))
	if err != nil {
		return fmt.Errorf("tailscale: listen on identity port %d: %w", n.options.IdentityPort, err)
	}
	n.ident = serveIdentity(l, n.ergo)

	if n.options.Tun || n.local == "" {
		return nil
	}
	l, err = n.plane.listen("tcp", ":"+strconv.Itoa(int(n.ergo.Port)))
	if err != nil {
		return fmt.Errorf("tailscale: listen on Ergo port %d: %w", n.ergo.Port, err)
	}
	local := n.local
	n.inbound = newForwarder(l, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", local)
	})
	return nil
}

func (n *nodeActor) unserve() {
	if n.ident != nil {
		n.ident.Close()
		n.ident = nil
	}
	if n.inbound != nil {
		n.inbound.close()
		n.inbound = nil
	}
}

// watch follows the backend state and the netmap on a separate goroutine.
// Process methods may only be used from the actor's own callbacks, so the
// goroutine reports through the node, which is safe to use from anywhere.
func (n *nodeActor) watch(generation uint64) {
	node, pid, p, ctx := n.Node(), n.PID(), n.plane, n.ctx
	go func() {
		err := p.watch(ctx,
			func(running bool, state string) {
				node.Send(pid, messageState{gen: generation, running: running, state: state})
			},
			func() { node.Send(pid, messageNetmap{gen: generation}) },
		)
		if ctx.Err() != nil {
			return // stopped on purpose
		}
		node.Send(pid, messagePlaneExit{gen: generation, reason: err})
	}()
}

func (n *nodeActor) up() {
	ctx, cancel := context.WithTimeout(n.ctx, selfTimeout)
	info, err := n.plane.self(ctx)
	cancel()
	if err != nil {
		n.Log().Warning("tailscale: read own status: %s", err)
	} else {
		n.info = info
	}
	if n.state == StateUp {
		return
	}
	n.state = StateUp
	n.since = time.Now()
	info = n.currentInfo()
	n.Log().Info("tailscale is up: hostname=%s addrs=%s", info.Hostname, strings.Join(info.Addrs, ","))
	n.publish(MessageUp{Info: info})
	n.Send(nameRouter, messagePlaneUp{info: info})
}

// refresh reads this node's status again after a netmap change, and
// publishes MessageUp when the routes it serves changed: the control server
// approved or withdrew one.
func (n *nodeActor) refresh() {
	if n.state != StateUp {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, selfTimeout)
	info, err := n.plane.self(ctx)
	cancel()
	if err != nil {
		return
	}
	changed := slices.Equal(info.Routes, n.info.Routes) == false
	n.info = info
	if changed {
		n.Log().Info("tailscale: serving routes %v", info.Routes)
		n.publish(MessageUp{Info: n.currentInfo()})
	}
}

func (n *nodeActor) down(reason string) {
	if n.state == StateDown {
		return
	}
	n.state = StateDown
	n.since = time.Now()
	n.Log().Warning("tailscale is down: %s", reason)
	n.publish(MessageDown{Info: n.currentInfo(), Reason: reason})
	n.Send(nameRouter, messagePlaneDown{})
}

func (n *nodeActor) currentInfo() Info {
	info := n.info
	info.Node = n.Node().Name()
	info.State = n.state
	info.Since = n.since
	return info
}

func (n *nodeActor) publish(message any) {
	if err := n.SendEvent(EventName, n.token, message); err != nil {
		n.Log().Warning("tailscale: publish %T: %s", message, err)
	}
}
