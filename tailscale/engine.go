package tailscale

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"

	"github.com/tailscale/wireguard-go/tun"
	"tailscale.com/ipn"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tsnet"
	"tailscale.com/types/logger"
)

// plane is the data plane the actors drive. engine (embedded tsnet) is the
// implementation; tests substitute a fake to exercise the actors without a
// control server.
//
// start and watch run on goroutines of their own; stop is called by the node
// actor; the rest may be called from anywhere.
type plane interface {
	// start brings Tailscale up: logged in, with an address. It can be called
	// again after stop.
	start(ctx context.Context) error
	// stop takes it down. It waits for a start in progress (whose context the
	// caller cancels first) to return.
	stop()
	// advertise replaces the subnet routes advertised; they are kept for the
	// next start too.
	advertise(ctx context.Context, routes []netip.Prefix) error
	// watch reports backend state changes and netmap changes until ctx is
	// done (it returns nil then) or the data plane goes away.
	watch(ctx context.Context, state func(running bool, name string), netmap func()) error
	self(ctx context.Context) (Info, error)
	peers(ctx context.Context) ([]Peer, error)
	dial(ctx context.Context, network, addr string) (net.Conn, error)
	listen(network, addr string) (net.Listener, error)
	httpClient() (*http.Client, error)
}

// engine runs Tailscale in the node process with tsnet: no tailscaled, no
// state outside Dir or Store.
type engine struct {
	options Options

	// startMu is held while a start runs, so stop waits for it: tsnet must not
	// be closed while it is starting.
	startMu sync.Mutex

	mu     sync.Mutex
	srv    *tsnet.Server
	dev    tun.Device
	routes []netip.Prefix // advertised
	// peerRoutes are the peers' subnet routes installed on the tun device
	// (Tun and AcceptRoutes).
	peerRoutes []netip.Prefix
}

func newEngine(options Options) plane {
	return &engine{options: options, routes: slices.Clone(options.AdvertiseRoutes)}
}

func (e *engine) start(ctx context.Context) error {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	o := e.options
	srv := &tsnet.Server{
		Dir:           o.Dir,
		Store:         o.Store,
		Hostname:      o.Hostname,
		Ephemeral:     o.Ephemeral,
		AuthKey:       o.AuthKey,
		ControlURL:    o.ControlURL,
		Port:          o.ListenPort,
		AdvertiseTags: o.AdvertiseTags,
		Logf:          logf(o.Logger, slog.LevelDebug),
		UserLogf:      logf(o.Logger, slog.LevelInfo),
	}
	var dev tun.Device
	if o.Tun {
		d, err := createTun(o.TunName, o.MTU)
		if err != nil {
			return fmt.Errorf("tailscale: create tun %s: %w", o.TunName, err)
		}
		dev = d
		srv.Tun = dev
	}
	fail := func(err error) error {
		srv.Close()
		if dev != nil {
			dev.Close()
		}
		return err
	}

	status, err := srv.Up(ctx)
	if err != nil {
		return fail(err)
	}
	e.mu.Lock()
	routes := slices.Clone(e.routes)
	e.mu.Unlock()
	if prefs := startPrefs(o, routes); prefs != nil {
		lc, err := srv.LocalClient()
		if err != nil {
			return fail(err)
		}
		if _, err := lc.EditPrefs(ctx, prefs); err != nil {
			return fail(fmt.Errorf("tailscale: set preferences: %w", err))
		}
	}
	if dev != nil {
		if err := configureTun(o.TunName, status.TailscaleIPs); err != nil {
			return fail(fmt.Errorf("tailscale: configure tun %s: %w", o.TunName, err))
		}
	}
	if err := ctx.Err(); err != nil {
		// Given up on while it was coming up.
		return fail(err)
	}

	e.mu.Lock()
	e.srv = srv
	e.dev = dev
	e.mu.Unlock()
	return nil
}

// startPrefs are the preferences a start sets, or nil for none.
func startPrefs(o Options, routes []netip.Prefix) *ipn.MaskedPrefs {
	prefs := &ipn.MaskedPrefs{}
	if o.AcceptRoutes {
		prefs.RouteAll, prefs.RouteAllSet = true, true
	}
	if len(routes) > 0 {
		prefs.AdvertiseRoutes, prefs.AdvertiseRoutesSet = routes, true
	}
	if o.NoSNAT {
		prefs.NoSNAT, prefs.NoSNATSet = true, true
	}
	if prefs.RouteAllSet || prefs.AdvertiseRoutesSet || prefs.NoSNATSet {
		return prefs
	}
	return nil
}

func (e *engine) advertise(ctx context.Context, routes []netip.Prefix) error {
	e.mu.Lock()
	e.routes = slices.Clone(routes)
	srv := e.srv
	e.mu.Unlock()
	if srv == nil {
		return nil // the next start advertises them
	}
	lc, err := srv.LocalClient()
	if err != nil {
		return err
	}
	prefs := &ipn.MaskedPrefs{Prefs: ipn.Prefs{AdvertiseRoutes: slices.Clone(routes)}, AdvertiseRoutesSet: true}
	_, err = lc.EditPrefs(ctx, prefs)
	return err
}

// syncPeerRoutes routes the subnets the control server approved for the
// peers to the tun device, with Tun and AcceptRoutes: tsnet doesn't run
// tailscaled's router, which would.
func (e *engine) syncPeerRoutes(ctx context.Context) {
	if e.options.Tun == false || e.options.AcceptRoutes == false {
		return
	}
	srv, err := e.server()
	if err != nil {
		return
	}
	lc, err := srv.LocalClient()
	if err != nil {
		return
	}
	st, err := lc.Status(ctx)
	if err != nil {
		e.options.Logger.Warn("tailscale: read peers' routes: " + err.Error())
		return
	}
	var want []netip.Prefix
	for _, ps := range st.Peer {
		if ps.PrimaryRoutes == nil {
			continue
		}
		for _, r := range ps.PrimaryRoutes.All() {
			if r.Bits() == 0 || slices.Contains(want, r) {
				continue // exit nodes are not followed
			}
			want = append(want, r)
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.srv != srv {
		return
	}
	installed, err := syncTunRoutes(e.options.TunName, e.peerRoutes, want)
	e.peerRoutes = installed
	if err != nil {
		e.options.Logger.Warn("tailscale: route peers' subnets: " + err.Error())
	}
}

func (e *engine) stop() {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	e.mu.Lock()
	srv, dev := e.srv, e.dev
	e.srv, e.dev = nil, nil
	e.peerRoutes = nil
	e.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
	if dev != nil {
		// Closing the device removes the interface, with its addresses and
		// routes. tsnet may have closed it already; a second Close is harmless.
		dev.Close()
	}
}

func (e *engine) server() (*tsnet.Server, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.srv == nil {
		return nil, ErrDown
	}
	return e.srv, nil
}

func (e *engine) watch(ctx context.Context, state func(bool, string), netmap func()) error {
	srv, err := e.server()
	if err != nil {
		return err
	}
	lc, err := srv.LocalClient()
	if err != nil {
		return err
	}
	// Peers added, replaced or removed. The legacy whole-netmap notification
	// is only sent on some platforms: opt out of it.
	w, err := lc.WatchIPNBus(ctx, ipn.NotifyInitialState|ipn.NotifyPeerChanges|ipn.NotifyNoNetMap)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer w.Close()
	for {
		n, err := w.Next()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if n.ErrMessage != nil {
			// The backend reports it in the state that follows; the message
			// itself may say more.
			e.options.Logger.Warn("tailscale: " + *n.ErrMessage)
		}
		if n.State != nil {
			state(*n.State == ipn.Running, n.State.String())
		}
		if len(n.PeersChanged) > 0 || len(n.PeersRemoved) > 0 || n.SelfChange != nil || n.State != nil {
			e.syncPeerRoutes(ctx)
		}
		if len(n.PeersChanged) > 0 || len(n.PeersRemoved) > 0 || n.SelfChange != nil {
			netmap()
		}
	}
}

func (e *engine) self(ctx context.Context) (Info, error) {
	srv, err := e.server()
	if err != nil {
		return Info{}, err
	}
	lc, err := srv.LocalClient()
	if err != nil {
		return Info{}, err
	}
	st, err := lc.StatusWithoutPeers(ctx)
	if err != nil {
		return Info{}, err
	}
	info := Info{Addrs: addrStrings(st.TailscaleIPs)}
	if st.Self != nil {
		info.Hostname = st.Self.HostName
		info.DNSName = st.Self.DNSName
		info.Tags = tags(st.Self)
		if st.Self.PrimaryRoutes != nil {
			for _, r := range st.Self.PrimaryRoutes.All() {
				info.Routes = append(info.Routes, r.String())
			}
			slices.Sort(info.Routes)
		}
	}
	return info, nil
}

func (e *engine) peers(ctx context.Context) ([]Peer, error) {
	srv, err := e.server()
	if err != nil {
		return nil, err
	}
	lc, err := srv.LocalClient()
	if err != nil {
		return nil, err
	}
	st, err := lc.Status(ctx)
	if err != nil {
		return nil, err
	}
	peers := make([]Peer, 0, len(st.Peer))
	for _, ps := range st.Peer {
		peers = append(peers, Peer{
			ID:       string(ps.ID),
			Hostname: ps.HostName,
			DNSName:  ps.DNSName,
			Addrs:    addrStrings(ps.TailscaleIPs),
			Tags:     tags(ps),
			Online:   ps.Online,
			Remote:   ps.CurAddr,
			Relay:    ps.Relay,
			Relayed:  ps.CurAddr == "",
		})
	}
	slices.SortFunc(peers, func(a, b Peer) int { return strings.Compare(a.ID, b.ID) })
	return peers, nil
}

func (e *engine) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	srv, err := e.server()
	if err != nil {
		return nil, err
	}
	return srv.Dial(ctx, network, addr)
}

func (e *engine) listen(network, addr string) (net.Listener, error) {
	srv, err := e.server()
	if err != nil {
		return nil, err
	}
	return srv.Listen(network, addr)
}

func (e *engine) httpClient() (*http.Client, error) {
	srv, err := e.server()
	if err != nil {
		return nil, err
	}
	return srv.HTTPClient(), nil
}

func tags(ps *ipnstate.PeerStatus) []string {
	if ps.Tags == nil || ps.Tags.Len() == 0 {
		return nil
	}
	return ps.Tags.AsSlice()
}

func addrStrings(addrs []netip.Addr) []string {
	s := make([]string, 0, len(addrs))
	for _, a := range addrs {
		s = append(s, a.String())
	}
	return s
}

// logf sends tsnet's printf-style logs to l at level, formatting only what l
// keeps: the backend logs a lot.
func logf(l *slog.Logger, level slog.Level) logger.Logf {
	return func(format string, args ...any) {
		if l.Enabled(context.Background(), level) == false {
			return
		}
		msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
		l.Log(context.Background(), level, msg, "app", "tailscale")
	}
}
