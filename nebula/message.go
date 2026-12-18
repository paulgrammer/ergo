package nebula

import "net/netip"

// requestInfo asks the tunnel actor for its Info. It crosses the wire when
// Lookup targets a remote node.
type requestInfo struct {
	// Peers is unused today; EDF does not encode a struct without fields.
	Peers bool
}

// requestPeers asks the tunnel actor for its current peers.
type requestPeers struct{}

// requestSetUnsafe asks the enroller to renew with other unsafe networks.
type requestSetUnsafe struct {
	networks []netip.Prefix
}

// requestReload asks the tunnel actor to reload Nebula's configuration.
type requestReload struct{}

// messagePlaneExit is sent by the wait goroutine when the data plane exits.
// gen is the start generation it belongs to, so the exit of a data plane the
// actor already stopped (and maybe restarted) is ignored.
type messagePlaneExit struct {
	gen    uint64
	reason error
}

// messageCredentials hands the tunnel freshly issued credentials.
type messageCredentials struct {
	credentials Credentials
}

// messageMembership hands the tunnel the latest membership.
type messageMembership struct {
	membership Membership
}

// messageTunnelStarted tells the enroller a (re)started tunnel needs the
// credentials and membership it already holds.
type messageTunnelStarted struct{}

// messageEnroll triggers an enrollment attempt; renew marks a renewal.
type messageEnroll struct {
	renew bool
}

// messageRenewCheck triggers the periodic wall-clock renewal check.
type messageRenewCheck struct{}

// messageWatch triggers a (re)subscription to the signer's membership event.
type messageWatch struct{}

// requestInspect asks an actor on this node for what HandleInspect reports,
// by name: the radar reporter reads the actors this way.
type requestInspect struct{}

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
		requestInfo{},
		Lighthouse{},
		UnsafeRoute{},
		Member{},
		Credentials{},
		Membership{},
		EnrollRequest{},
		EnrollResponse{},
	}
}
