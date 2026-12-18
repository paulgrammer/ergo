package tailscale

import "net/netip"

// requestInfo asks the node actor for its Info. It crosses the wire when
// Lookup targets a remote node.
type requestInfo struct {
	// Peers is unused; EDF does not encode a struct without fields.
	Peers bool
}

// requestPeers asks the router for the peers on the tailnet.
type requestPeers struct{}

// requestPlane asks the node actor for the data plane, so Dial, Listen and
// HTTPClient run in the caller, not in the actor. Local only.
type requestPlane struct{}

// replyPlane carries the data plane back; nil while Tailscale is down.
type replyPlane struct {
	plane plane
}

// requestAdvertise asks the node actor to advertise other routes. Local
// only.
type requestAdvertise struct {
	routes []netip.Prefix
}

// requestInspect asks an actor on this node for what HandleInspect reports,
// by name: the radar reporter reads the actors this way.
type requestInspect struct{}

// messageStarted is sent by the start goroutine when an attempt to bring
// Tailscale up ends. gen is the attempt it belongs to: a result for an
// attempt the actor already gave up on is ignored.
type messageStarted struct {
	gen uint64
	err error
}

// messageRetry starts another attempt after a failed one.
type messageRetry struct {
	gen uint64
}

// messageState is sent by the watch goroutine when the backend state changes:
// running is whether it is Running, state its name.
type messageState struct {
	gen     uint64
	running bool
	state   string
}

// messageNetmap is sent by the watch goroutine when the netmap changes.
type messageNetmap struct {
	gen uint64
}

// messagePlaneExit is sent when the watch on a running data plane ends.
type messagePlaneExit struct {
	gen    uint64
	reason error
}

// The node actor tells the router whether Tailscale is up, and when the peers
// may have changed.
type (
	messagePlaneUp      struct{ info Info }
	messagePlaneDown    struct{}
	messagePeersChanged struct{}
)

// messageRouterStarted asks the node actor for the current state, so a
// (re)started router catches up.
type messageRouterStarted struct{}

// messageSync makes the router read the peers again.
type messageSync struct{}

// messageIdentity is sent by an identity fetch: what the peer at addr said it
// is, or why it could not be asked.
type messageIdentity struct {
	id       string
	addr     string
	identity identity
	err      error
}

// networkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. Order matters: a struct must be
// registered after the types it embeds.
func networkTypes() []any {
	return []any{
		State(0),
		Info{},
		Peer{},
		MessageUp{},
		MessageDown{},
		PeerSet{},
		requestInfo{},
	}
}
