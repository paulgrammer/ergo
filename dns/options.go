package dns

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application's name.
	Name = "dns"

	DefaultZone            = "ergo.internal."
	DefaultListen          = "127.0.0.1:5353"
	DefaultTTL             = 5 * time.Second
	DefaultRefreshInterval = 5 * time.Second
	DefaultCheckTimeout    = 2 * time.Second
	DefaultLookupTimeout   = 2 * time.Second
	DefaultRadarInterval   = 2 * time.Second

	nameSup  = "dns_sup"
	nameZone = "dns_zone"
)

// Options configures the application.
type Options struct {
	// Zone is the domain the server answers for. Default: DefaultZone.
	Zone string
	// Listen is the address for UDP and TCP. Default: DefaultListen. Port 53
	// needs root or CAP_NET_BIND_SERVICE.
	Listen string
	// TTL of the answers. Short, so that clients follow changes. Default:
	// DefaultTTL.
	TTL time.Duration

	// Services are names for sets of instances, with a port and an optional
	// health check: "<name>.svc.<zone>" (A and AAAA) and
	// "_<name>._tcp.<zone>" (SRV).
	Services map[string]Service

	// Overlay gives nodes' addresses on an overlay network (Nebula's, for
	// example), used before the registrar's routes.
	Overlay *Overlay

	// Forward lists upstream servers ("10.0.0.2:53") for names outside the
	// zone. Without any, those are refused.
	Forward []string

	// RefreshInterval is how often services' instances are looked up and
	// checked. Default: DefaultRefreshInterval.
	RefreshInterval time.Duration
	// CheckTimeout limits a health check. Default: DefaultCheckTimeout.
	CheckTimeout time.Duration

	// Radar reports to the radar application, which must run on the node
	// too, listed before dns: a readiness signal and metrics.
	Radar bool
	// RadarInterval is how often the metrics are reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration
}

// Service is a name for the nodes running an application.
type Service struct {
	// Application the instances run. Nodes where it isn't running, or whose
	// application has a negative weight (out of rotation), aren't instances.
	Application gen.Atom
	// Tags an instance's application must all have ("canary").
	Tags []gen.Atom
	// Port for SRV records.
	Port uint16
	// Check is an HTTP URL or "tcp://host:port" an instance must answer to
	// be served: 2xx for HTTP, a connection for TCP. {addr} is the
	// instance's address, {port} the service's Port and {node} the node
	// name. Empty: no check.
	Check string
	// Probe is a health check in Go, run instead of Check.
	Probe func(ctx context.Context, node gen.Atom, addr netip.Addr) error
}

// Overlay is a source of addresses on an overlay network: an event, and a
// function that reads node addresses from its messages.
type Overlay struct {
	// Event publishing the addresses, e.g. nebula.MembershipOn(signer).
	Event gen.Event
	// Addrs reads them from one of its messages, nil for other messages,
	// e.g. nebula.MemberAddrs.
	Addrs func(message any) map[gen.Atom][]netip.Addr
}

var labelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

func applyDefaults(o Options) Options {
	if o.Zone == "" {
		o.Zone = DefaultZone
	}
	o.Zone = strings.ToLower(o.Zone)
	if strings.HasSuffix(o.Zone, ".") == false {
		o.Zone += "."
	}
	if o.Listen == "" {
		o.Listen = DefaultListen
	}
	if o.TTL <= 0 {
		o.TTL = DefaultTTL
	}
	if o.RefreshInterval <= 0 {
		o.RefreshInterval = DefaultRefreshInterval
	}
	if o.CheckTimeout <= 0 {
		o.CheckTimeout = DefaultCheckTimeout
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	return o
}

func validate(o Options) error {
	for name, s := range o.Services {
		if labelRe.MatchString(name) == false {
			return fmt.Errorf("dns: service %q: not a DNS label (lower case letters, digits and -)", name)
		}
		if s.Application == "" {
			return fmt.Errorf("dns: service %q has no Application", name)
		}
		if s.Check != "" && strings.HasPrefix(s.Check, "http://") == false &&
			strings.HasPrefix(s.Check, "https://") == false && strings.HasPrefix(s.Check, "tcp://") == false {
			return fmt.Errorf("dns: service %q: Check must be http://, https:// or tcp://", name)
		}
	}
	if o.Overlay != nil && o.Overlay.Addrs == nil {
		return errors.New("dns: Overlay has no Addrs function")
	}
	return nil
}
