package nebula

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	slack "github.com/slackhq/nebula"
	"github.com/slackhq/nebula/cert"
	slackconfig "github.com/slackhq/nebula/config"
)

// plane is the data plane the tunnel actor drives. engine (embedded Nebula) is
// the implementation; tests substitute a fake to exercise the actors without
// tun devices or Nebula's own races.
//
// Everything but wait is called from the tunnel/enroller actors; wait runs on
// its own goroutine.
type plane interface {
	start() error
	wait() error
	stop()
	reload() error
	info() Info
	peers() []Peer
	publicKey() ([]byte, error)
	apply(c Credentials) error
}

// engine runs Nebula in-process: the config is rendered in memory and the
// data plane is a nebula.Control, so no nebula binary or config file is used.
type engine struct {
	options Options

	mu      sync.Mutex
	control *slack.Control
	config  *slackconfig.C
	host    cert.Certificate

	// Enrollment: the host keypair generated here (the private key never
	// leaves the node) and the latest credentials issued for it.
	keyPub   []byte
	keyPriv  []byte
	enrolled *Credentials

	// gateway is set while the Gateway forwarding is in place.
	gateway bool
}

func newEngine(options Options) plane {
	return &engine{options: options}
}

func (e *engine) start() error {
	p, host, err := e.loadPKI()
	if err != nil {
		return err
	}
	raw, err := render(e.effective(), p)
	if err != nil {
		return err
	}

	c := slackconfig.NewC(e.options.Logger)
	if err := c.LoadString(raw); err != nil {
		return fmt.Errorf("nebula: load config: %w", err)
	}
	control, err := slack.Main(c, false, "ergo-nebula-"+Version.Release, e.options.Logger, nil)
	if err != nil {
		return fmt.Errorf("nebula: %w", err)
	}
	if err := control.Start(); err != nil {
		control.Stop()
		return fmt.Errorf("nebula: start: %w", err)
	}
	if err := e.syncGateway(host); err != nil {
		control.Stop()
		return err
	}

	e.mu.Lock()
	e.control = control
	e.config = c
	e.host = host
	e.mu.Unlock()
	return nil
}

// syncGateway sets up the Gateway forwarding for the unsafe networks in the
// host certificate, or removes it when there are none left.
func (e *engine) syncGateway(host cert.Certificate) error {
	g := e.options.Gateway
	if g == nil {
		return nil
	}
	if len(host.UnsafeNetworks()) == 0 {
		if e.gateway {
			e.gateway = false
			return teardownGateway()
		}
		return nil
	}
	if err := setupGateway(host.Networks(), host.UnsafeNetworks(), g.Masquerade); err != nil {
		return err
	}
	e.gateway = true
	return nil
}

// wait blocks until the data plane started last exits. It returns nil for an
// exit caused by stop.
func (e *engine) wait() error {
	e.mu.Lock()
	control := e.control
	e.mu.Unlock()
	if control == nil {
		return nil // stopped before wait got to it
	}
	return control.Wait()
}

func (e *engine) stop() {
	e.mu.Lock()
	control := e.control
	e.control = nil
	e.config = nil
	e.mu.Unlock()
	if control == nil {
		return
	}
	if e.gateway {
		e.gateway = false
		if err := teardownGateway(); err != nil {
			e.options.Logger.Warn("nebula gateway: remove masquerade rules", "error", err)
		}
	}
	control.Stop()
	done := make(chan struct{})
	go func() {
		control.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(stopTimeout):
		e.options.Logger.Warn("nebula did not finish stopping in time, leaving its readers behind",
			"timeout", stopTimeout)
	}
}

// reload re-reads the PKI (files, or the latest credentials) and applies the
// config in place, without dropping tunnels.
func (e *engine) reload() error {
	e.mu.Lock()
	c := e.config
	e.mu.Unlock()
	if c == nil {
		return errors.New("nebula: not started")
	}

	p, host, err := e.loadPKI()
	if err != nil {
		return err
	}
	raw, err := render(e.effective(), p)
	if err != nil {
		return err
	}
	if err := c.ReloadConfigString(raw); err != nil {
		return fmt.Errorf("nebula: reload config: %w", err)
	}

	if err := e.syncGateway(host); err != nil {
		return err
	}
	e.mu.Lock()
	e.host = host
	e.mu.Unlock()
	return nil
}

func (e *engine) info() Info {
	e.mu.Lock()
	host := e.host
	e.mu.Unlock()
	if host == nil {
		return Info{}
	}
	info := Info{
		Name:   host.Name(),
		Groups: append([]string(nil), host.Groups()...),
	}
	for _, n := range host.Networks() {
		info.Addrs = append(info.Addrs, n.String())
	}
	for _, n := range host.UnsafeNetworks() {
		info.Unsafe = append(info.Unsafe, n.String())
	}
	return info
}

func (e *engine) peers() []Peer {
	e.mu.Lock()
	control := e.control
	e.mu.Unlock()
	if control == nil {
		return nil
	}

	hosts := control.ListHostmapHosts(false)
	peers := make([]Peer, 0, len(hosts))
	for _, h := range hosts {
		peer := Peer{}
		for _, a := range h.VpnAddrs {
			peer.Addrs = append(peer.Addrs, a.String())
		}
		if h.Cert != nil {
			peer.Name = h.Cert.Name()
			peer.Groups = append([]string(nil), h.Cert.Groups()...)
		}
		if h.CurrentRemote.IsValid() {
			peer.Remote = h.CurrentRemote.String()
		} else {
			peer.Relayed = true
		}
		peers = append(peers, peer)
	}
	return peers
}

// publicKey returns the key enrollment requests a certificate for. The keypair
// is generated once and reused for renewals.
func (e *engine) publicKey() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.keyPub == nil {
		pub, priv, err := NewHostKey()
		if err != nil {
			return nil, err
		}
		e.keyPub, e.keyPriv = pub, priv
	}
	return e.keyPub, nil
}

// apply installs issued credentials and, while Nebula runs, reloads it in place.
func (e *engine) apply(credentials Credentials) error {
	if _, _, err := cert.UnmarshalCertificateFromPEM(credentials.Cert); err != nil {
		return fmt.Errorf("nebula: parse issued certificate: %w", err)
	}

	e.mu.Lock()
	if e.keyPriv == nil {
		e.mu.Unlock()
		return errors.New("nebula: credentials applied before a key was generated")
	}
	previous := e.enrolled
	e.enrolled = &credentials
	running := e.config != nil
	e.mu.Unlock()

	if running == false {
		return nil
	}
	if previous != nil && previous.Addr != credentials.Addr {
		// Nebula reloads a new certificate in place only for the same
		// address; a new address needs a new data plane.
		return errRestart
	}
	if err := e.reload(); err != nil {
		e.mu.Lock()
		e.enrolled = previous
		e.mu.Unlock()
		return err
	}
	return nil
}

// errRestart is apply's answer when the credentials took, but the data plane
// must be restarted to use them.
var errRestart = errors.New("nebula: restart needed")

// effective returns the options with the lighthouses from enrollment merged in.
func (e *engine) effective() Options {
	e.mu.Lock()
	defer e.mu.Unlock()
	o := e.options
	if e.enrolled != nil && len(e.enrolled.Lighthouses) > 0 {
		o.Lighthouses = e.enrolled.Lighthouses
	}
	if e.enrolled != nil && len(e.enrolled.UnsafeRoutes) > 0 {
		o.UnsafeRoutes = append(slices.Clone(o.UnsafeRoutes), e.enrolled.UnsafeRoutes...)
	}
	return o
}

// loadPKI returns the PEM material - issued credentials when enrolled,
// otherwise inline PEM, otherwise files - and the parsed host certificate,
// which is this node's Nebula identity.
func (e *engine) loadPKI() (pki, cert.Certificate, error) {
	e.mu.Lock()
	enrolled := e.enrolled
	keyPriv := e.keyPriv
	e.mu.Unlock()

	var p pki
	if enrolled != nil {
		p = pki{
			ca:   enrolled.Trust,
			cert: enrolled.Cert,
			key:  cert.MarshalPrivateKeyToPEM(cert.Curve_CURVE25519, keyPriv),
		}
	} else {
		var err error
		if p.ca, err = pemOrFile("ca", e.options.CA, e.options.CAFile); err != nil {
			return pki{}, nil, err
		}
		if p.cert, err = pemOrFile("cert", e.options.Cert, e.options.CertFile); err != nil {
			return pki{}, nil, err
		}
		if p.key, err = pemOrFile("key", e.options.Key, e.options.KeyFile); err != nil {
			return pki{}, nil, err
		}
	}
	host, _, err := cert.UnmarshalCertificateFromPEM(p.cert)
	if err != nil {
		return pki{}, nil, fmt.Errorf("nebula: parse host certificate: %w", err)
	}
	return p, host, nil
}

func pemOrFile(what string, inline []byte, file string) ([]byte, error) {
	if len(inline) > 0 {
		return inline, nil
	}
	if file == "" {
		return nil, fmt.Errorf("nebula: %s is required (inline PEM or file)", what)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("nebula: read %s: %w", what, err)
	}
	return data, nil
}
